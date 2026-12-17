import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { createServer, type Server } from "http";
import type { AddressInfo } from "net";
import { tmpdir } from "os";
import { join } from "path";
import { expect, test, type Locator, type Page } from "@playwright/test";
import { API_URL, authHeaders, closeFlow, getAuthToken, nodeIdsByType } from "./helpers/api";
import { dismissTutorial, login } from "./helpers/canvas";

// Asking the data in the assistant dock's one chat, against the real router, answer engine and
// worker. The model is a scripted OpenAI-compatible server on loopback, saved as the openai provider
// through the API: the router's call is answered "data", a profile's call gets a summary and three
// questions, and an ask's call gets code that totals the amounts per city. No real model is called.
// A core that already holds an openai provider is left alone: the spec skips rather than replace it.

const SALES =
  "city,amount\nQorvath,4817.25\nLindmere,1296.5\nQorvath,1000\nTessaly,312.75\nLindmere,7.5\n";
const SENTENCE = "Highest total first: Qorvath: 5,817.25, Lindmere: 1,304.00 and Tessaly: 312.75.";
const QUESTION = "Which city sold the most?";
const SUMMARY = "Sales amounts by city.";

type ChatBody = { messages: { role?: string; content?: unknown }[] };

const textOf = (content: unknown): string => (typeof content === "string" ? content : "");

/** The answer of the next "open the flow behind this answer" request. */
const taskOpened = (page: Page) =>
  page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      /\/ai\/assistant\/tasks\/[^/]+\/open$/.test(new URL(response.url()).pathname),
  );

/** The body of the next ask the browser starts. */
const askSent = (page: Page) =>
  page.waitForRequest(
    (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/assistant/ask"),
  );

/** Answers the router, a profile and an ask, each told apart by its system prompt. */
function scriptedModel(seen: string[], asks: string[]): Server {
  return createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const chat = JSON.parse(body || "{}") as ChatBody;
      const system = textOf((chat.messages ?? []).find((m) => m.role === "system")?.content);
      const prompt = (chat.messages ?? [])
        .filter((m) => m.role === "user")
        .map((m) => textOf(m.content))
        .join("\n");
      let content: string;
      if (system.startsWith("You are an intent classifier")) {
        seen.push("route");
        content = JSON.stringify({
          kind: "data",
          confidence: 0.95,
          follow: false,
          reason: "asks for rows worked out from the data",
        });
      } else if (system.startsWith("You describe a table")) {
        seen.push("profile");
        content = JSON.stringify({
          summary: SUMMARY,
          questions: [QUESTION, "Which city sold the least?", "How many sales did each city make?"],
        });
      } else {
        seen.push("ask");
        asks.push(prompt);
        const source = /^(\w+) = ff\.read_(?:csv|catalog_table)\(/m.exec(prompt)?.[1] ?? "sales";
        const code =
          `answer = ${source}.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))` +
          `.sort(["total"], descending=[True])`;
        content = "```python\n" + code + "\n```";
      }
      response.writeHead(200, { "Content-Type": "application/json" });
      response.end(
        JSON.stringify({
          id: "chatcmpl-scripted",
          object: "chat.completion",
          created: Math.floor(Date.now() / 1000),
          model: "scripted-model",
          choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
          usage: { prompt_tokens: 10, completion_tokens: 10, total_tokens: 20 },
        }),
      );
    });
  });
}

/** Opens the dock: one chat, no tabs. */
async function openDock(page: Page): Promise<Locator> {
  await page.getByTestId("topbar-assistant").click();
  const dock = page.getByTestId("assistant-dock");
  await expect(dock).toBeVisible();
  await expect(page.getByTestId("assistant-mode-ask")).toHaveCount(0);
  await expect(page.getByTestId("assistant-mode-chat")).toHaveCount(0);
  return dock;
}

/** Sends the question from the chat's box and answers the body of the ask it starts. */
async function askInChat(page: Page, dock: Locator) {
  await dock.locator(".ai-assistant__textarea").fill(QUESTION);
  const send = dock.getByRole("button", { name: "Send", exact: true });
  await expect(send).toBeEnabled({ timeout: 30_000 });
  const asked = askSent(page);
  await send.click();
  return (await asked).postDataJSON() as Record<string, unknown>;
}

test.describe("Asking the data in the assistant's one chat", () => {
  const seen: string[] = [];
  const asks: string[] = [];
  const openedFlows: number[] = [];
  let model: Server | null = null;
  let savedProvider = false;
  let token: string;
  let dir: string | null = null;
  let tableId: number | null = null;
  const tableName = `ask_one_box_${Date.now()}_sales`;

  test.beforeAll(async ({ request }) => {
    token = await getAuthToken(request);
    const headers = authHeaders(token);
    const providers = await request.get(`${API_URL}/ai/providers`, { headers });
    expect(providers.ok(), await providers.text()).toBe(true);
    type Provider = { provider: string; credential: unknown };
    const openai = ((await providers.json()) as Provider[]).find((p) => p.provider === "openai");
    test.skip(
      openai?.credential != null,
      "this core already has an OpenAI provider saved; the spec would replace it, so it runs only on a core without one",
    );
    const worker = await request.get(`${API_URL}/system/worker_pool`, { headers });
    test.skip(
      !worker.ok(),
      `no worker answers (${worker.status()}): the ask runs on flowfile_worker`,
    );

    dir = mkdtempSync(join(tmpdir(), "flowfile-e2e-ask-"));
    const csvPath = join(dir, "sales.csv");
    writeFileSync(csvPath, SALES);
    const ns = await request.get(`${API_URL}/catalog/default-namespace-id`, { headers });
    const table = await request.post(`${API_URL}/catalog/tables`, {
      headers,
      data: { name: tableName, file_path: csvPath, namespace_id: ns.ok() ? await ns.json() : null },
    });
    expect(table.ok(), await table.text()).toBe(true);
    tableId = ((await table.json()) as { id: number }).id;

    model = scriptedModel(seen, asks);
    await new Promise<void>((resolve) => model!.listen(0, "127.0.0.1", resolve));
    const port = (model.address() as AddressInfo).port;
    const saved = await request.post(`${API_URL}/ai/providers/openai`, {
      headers,
      data: {
        api_key: "sk-scripted",
        api_base: `http://127.0.0.1:${port}/v1`,
        default_model: "scripted-model",
      },
    });
    expect(saved.ok(), await saved.text()).toBe(true);
    savedProvider = true;
  });

  test.afterAll(async ({ request }) => {
    const headers = authHeaders(token);
    for (const flowId of openedFlows) await closeFlow(request, token, flowId);
    if (savedProvider) await request.delete(`${API_URL}/ai/providers/openai`, { headers });
    if (tableId !== null) await request.delete(`${API_URL}/catalog/tables/${tableId}`, { headers });
    if (model) await new Promise<void>((resolve) => model!.close(() => resolve()));
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  test("a dropped file, a question, a verdict, the flow behind it, History and Forget", async ({
    page,
    request,
  }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);

    // A CSV dropped anywhere on the panel joins the chat's sources.
    await page.evaluate((content) => {
      const target = document.querySelector("[data-testid='assistant-dock']");
      if (!target) throw new Error("no dock");
      const data = new DataTransfer();
      data.items.add(new File([content], "sales.csv", { type: "text/csv" }));
      for (const kind of ["dragenter", "dragover", "drop"]) {
        target.dispatchEvent(
          new DragEvent(kind, { bubbles: true, cancelable: true, dataTransfer: data }),
        );
      }
    }, SALES);
    await expect(dock.getByTestId("chat-source")).toContainText("sales");
    await expect(page.getByTestId("assistant-mode-ask")).toHaveCount(0);

    // The question reads the file, and its answer card lands in the chat.
    const body = await askInChat(page, dock);
    expect(body).toMatchObject({ question: QUESTION, table_ids: [], find_tables: false });
    expect(body.files).toHaveLength(1);
    const card = dock.getByTestId("chat-answer").last();
    await expect(card.getByTestId("answer-sentence")).toHaveText(SENTENCE, { timeout: 120_000 });
    await expect(card.getByTestId("answer-label")).toHaveText("New answer");
    await expect(card.getByTestId("answer-checks")).toContainText("1 model call");
    await expect(card.getByTestId("answer-table")).toContainText("Qorvath");
    expect(seen).toContain("route");
    expect(asks[0]).toContain(QUESTION);

    // A thumb is kept on the task.
    await card.getByTestId("answer-right").click();
    await expect(card.getByTestId("answer-verdict")).toContainText("You marked this right.");
    const listed = await request.get(`${API_URL}/ai/assistant/tasks`, {
      headers: authHeaders(token),
    });
    expect(listed.ok()).toBe(true);
    const [newest] = await listed.json();
    expect(newest.verdict?.verdict).toBe("right");
    expect(newest.sentence).toBe(SENTENCE);

    // Pressing the lit thumb again takes the verdict back.
    await expect(card.getByTestId("answer-right")).toHaveAttribute("aria-pressed", "true");
    await card.getByTestId("answer-right").click();
    await expect(card.getByTestId("answer-verdict")).toContainText("Was this right?");
    await expect(card.getByTestId("answer-right")).toHaveAttribute("aria-pressed", "false");
    const relisted = await request.get(`${API_URL}/ai/assistant/tasks`, {
      headers: authHeaders(token),
    });
    const [unjudged] = await relisted.json();
    expect(unjudged.id).toBe(newest.id);
    expect(unjudged.verdict ?? null).toBeNull();

    // Open the flow: a draft in the Designer holding the answer's nodes, in the same conversation.
    const opened = taskOpened(page);
    await card.getByTestId("answer-open-flow").click();
    const flowId = (await (await opened).json()).flow_id as number;
    openedFlows.push(flowId);
    await expect(page).toHaveURL(/#\/main\/designer/);
    await expect(page.locator(".vue-flow__node")).toHaveCount(3, { timeout: 30_000 });
    const types = await nodeIdsByType(request, token, flowId);
    expect(Object.keys(types).sort()).toEqual(["group_by", "read", "sort"]);
    await expect(dock.getByTestId("chat-answer")).toHaveCount(1);
    await expect(dock.getByTestId("answer-sentence")).toHaveText(SENTENCE);
    await expect(dock.locator(".ai-message.is-user").filter({ hasText: QUESTION })).toHaveCount(1);

    // Opened again from the Designer, the new draft gets a tab of its own, and the same conversation stays.
    const tabs = page.locator(".flow-tab");
    await expect(page.locator(".flow-tab.active")).toHaveCount(1);
    const before = await tabs.count();
    const reopened = taskOpened(page);
    await dock.getByTestId("answer-open-flow").click();
    const secondId = (await (await reopened).json()).flow_id as number;
    openedFlows.push(secondId);
    expect(secondId).not.toBe(flowId);
    await expect(tabs).toHaveCount(before + 1, { timeout: 15_000 });
    const sessions = await request.get(`${API_URL}/active_flowfile_sessions/`, {
      headers: authHeaders(token),
    });
    type Session = { flow_id: number; name: string; display_name?: string | null };
    const second = ((await sessions.json()) as Session[]).find((flow) => flow.flow_id === secondId);
    await expect(page.locator(".flow-tab.active .tab-name")).toHaveText(
      second?.display_name || second?.name || "",
    );
    await expect(dock.getByTestId("chat-answer")).toHaveCount(1);
    await expect(dock.getByTestId("answer-sentence")).toHaveText(SENTENCE);

    // History is on the AI page; opened there, a row's card shows inside History and the chat stays as it was.
    await dock.getByTestId("chat-history").click();
    await expect(page).toHaveURL(/tab=history/);
    const history = page.getByTestId("history");
    const answerRow = history.getByTestId("history-row").filter({ hasText: QUESTION });
    await expect(answerRow).toHaveCount(1);
    await expect(answerRow).toContainText(SENTENCE);
    if (process.env.ASSISTANT_SCREENS) {
      await page.screenshot({ path: `${process.env.ASSISTANT_SCREENS}/history-on-ai-page.png` });
    }
    const chatCards = dock.locator(".ai-assistant__messages [data-testid='chat-answer']");
    const chatMessages = dock.locator(".ai-assistant__messages .ai-message");
    const messagesBefore = await chatMessages.count();
    const cardsBefore = await chatCards.count();
    await answerRow.click();
    const detail = history.getByTestId("history-detail");
    await expect(detail.getByTestId("answer-sentence")).toHaveText(SENTENCE);
    await expect(chatMessages).toHaveCount(messagesBefore);
    await expect(chatCards).toHaveCount(cardsBefore);
    await detail.getByTestId("history-back").click();
    await expect(answerRow).toBeVisible();
    await expect(chatMessages).toHaveCount(messagesBefore);

    // Continue in the chat puts that card in the chat as its last message.
    await answerRow.click();
    await detail.getByTestId("history-continue").click();
    await expect(chatMessages).toHaveCount(messagesBefore + 1);
    await expect(chatCards).toHaveCount(cardsBefore + 1);

    // Forget this: every card of the answer says so, and its row leaves History.
    await dock.getByTestId("answer-forget").first().click();
    await expect(dock.getByTestId("answer-card")).toHaveCount(0);
    await expect(dock.getByTestId("chat-answer-line").first()).toHaveText(
      "This answer is no longer kept.",
    );
    await expect(history.getByTestId("history-list")).not.toContainText("Loading…");
    await expect(answerRow).toHaveCount(0);
  });

  test("a table added by hand: what is in it, then a question over it", async ({ page }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);

    await dock.getByTestId("chat-pick-table").click();
    await dock.getByTestId("ask-table-search").fill(tableName);
    await dock.getByTestId("ask-table-option").filter({ hasText: tableName }).click();
    await dock.getByTestId("ask-table-done").click();
    await expect(dock.getByTestId("chat-source")).toContainText(tableName);

    // "What's in this table?" puts the profile's card in the chat, without the router.
    const routed = seen.filter((s) => s === "route").length;
    await dock.getByTestId("chat-profile").click();
    const profile = dock.getByTestId("chat-answer").last();
    await expect(profile.getByTestId("answer-sentence")).toContainText("5 rows and 2 columns", {
      timeout: 120_000,
    });
    await expect(profile.getByTestId("profile-summary")).toContainText(SUMMARY);
    expect(seen).toContain("profile");
    expect(seen.filter((s) => s === "route").length).toBe(routed);

    // A question over the table: the ask reads it and its card names it.
    const body = await askInChat(page, dock);
    expect(body).toMatchObject({
      question: QUESTION,
      table_ids: [tableId],
      files: [],
      find_tables: false,
    });
    const card = dock.getByTestId("chat-answer").last();
    await expect(card.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    await expect(card.getByTestId("sent-pill")).toContainText(tableName);
  });
});
