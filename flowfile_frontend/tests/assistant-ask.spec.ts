import { createServer, type Server } from "http";
import type { AddressInfo } from "net";
import { expect, test, type Page } from "@playwright/test";
import { API_URL, authHeaders, closeFlow, getAuthToken, nodeIdsByType } from "./helpers/api";
import { dismissTutorial, login } from "./helpers/canvas";

// "Ask your data" in the assistant dock, against the real answer engine and worker. The model is a
// scripted OpenAI-compatible server on loopback, saved as the openai provider through the API: it
// answers every call with code that totals the amounts per city. No real model is called. A core
// that already holds an openai provider is left alone: the spec skips rather than replace its key.

const SALES =
  "city,amount\nQorvath,4817.25\nLindmere,1296.5\nQorvath,1000\nTessaly,312.75\nLindmere,7.5\n";
const SENTENCE = "Highest total first: Qorvath: 5,817.25, Lindmere: 1,304.00 and Tessaly: 312.75.";

type ChatBody = { messages: { role?: string; content?: unknown }[] };

/** The answer of the next "open the flow behind this answer" request. */
const taskOpened = (page: Page) =>
  page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      /\/ai\/assistant\/tasks\/[^/]+\/open$/.test(new URL(response.url()).pathname),
  );

/** Answers each chat completion with code over the file variable the question's data names. */
function scriptedModel(prompts: string[]): Server {
  return createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const chat = JSON.parse(body || "{}") as ChatBody;
      const prompt = (chat.messages ?? [])
        .filter((m) => m.role === "user")
        .map((m) => (typeof m.content === "string" ? m.content : ""))
        .join("\n");
      prompts.push(prompt);
      const source = /^(\w+) = ff\.read_csv\(/m.exec(prompt)?.[1] ?? "sales";
      const code =
        `answer = ${source}.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))` +
        `.sort(["total"], descending=[True])`;
      response.writeHead(200, { "Content-Type": "application/json" });
      response.end(
        JSON.stringify({
          id: "chatcmpl-scripted",
          object: "chat.completion",
          created: Math.floor(Date.now() / 1000),
          model: "scripted-model",
          choices: [
            {
              index: 0,
              message: { role: "assistant", content: "```python\n" + code + "\n```" },
              finish_reason: "stop",
            },
          ],
          usage: { prompt_tokens: 10, completion_tokens: 10, total_tokens: 20 },
        }),
      );
    });
  });
}

test.describe("Ask your data in the dock", () => {
  const prompts: string[] = [];
  const openedFlows: number[] = [];
  let model: Server | null = null;
  let savedProvider = false;
  let token: string;

  test.beforeAll(async ({ request }) => {
    token = await getAuthToken(request);
    const providers = await request.get(`${API_URL}/ai/providers`, { headers: authHeaders(token) });
    expect(providers.ok(), await providers.text()).toBe(true);
    type Provider = { provider: string; credential: unknown };
    const openai = ((await providers.json()) as Provider[]).find((p) => p.provider === "openai");
    test.skip(
      openai?.credential != null,
      "this core already has an OpenAI provider saved; the spec would replace it, so it runs only on a core without one",
    );
    const worker = await request.get(`${API_URL}/system/worker_pool`, {
      headers: authHeaders(token),
    });
    test.skip(
      !worker.ok(),
      `no worker answers (${worker.status()}): the ask runs on flowfile_worker`,
    );

    model = scriptedModel(prompts);
    await new Promise<void>((resolve) => model!.listen(0, "127.0.0.1", resolve));
    const port = (model.address() as AddressInfo).port;
    const saved = await request.post(`${API_URL}/ai/providers/openai`, {
      headers: authHeaders(token),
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
    for (const flowId of openedFlows) await closeFlow(request, token, flowId);
    if (savedProvider) {
      await request.delete(`${API_URL}/ai/providers/openai`, { headers: authHeaders(token) });
    }
    if (model) await new Promise<void>((resolve) => model!.close(() => resolve()));
  });

  test("a dropped file, a question, the sentence and the flow behind it", async ({
    page,
    request,
  }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");

    // 1. Open the dock.
    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    await expect(dock).toBeVisible();

    // 2. Drop a CSV on it: the dock switches to "Ask your data" with the file as the source.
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
    await expect(page.getByTestId("assistant-mode-ask")).toHaveAttribute("aria-pressed", "true");
    await expect(page.getByTestId("ask-source")).toContainText("sales");

    // 3 and 4. Ask one question.
    await page.getByTestId("ask-question").fill("Which city sold the most?");
    await expect(page.getByTestId("ask-send")).toBeEnabled({ timeout: 30_000 });
    await page.getByTestId("ask-send").click();

    await expect(page.getByTestId("answer-sentence")).toHaveText(SENTENCE, { timeout: 120_000 });
    await expect(page.getByTestId("answer-label")).toHaveText("New answer");
    await expect(page.getByTestId("answer-checks")).toContainText("1 model call");
    await expect(page.getByTestId("answer-table")).toContainText("Qorvath");
    expect(prompts.length).toBeGreaterThan(0);
    expect(prompts[0]).toContain("Which city sold the most?");

    // A thumb is kept on the task and shows in My answers.
    await page.getByTestId("answer-right").click();
    await expect(page.getByTestId("answer-verdict")).toContainText("You marked this right.");
    const listed = await request.get(`${API_URL}/ai/assistant/tasks`, {
      headers: authHeaders(token),
    });
    expect(listed.ok()).toBe(true);
    const [newest] = await listed.json();
    expect(newest.verdict?.verdict).toBe("right");
    expect(newest.sentence).toBe(SENTENCE);

    // Pressing the lit thumb again takes the verdict back.
    await expect(page.getByTestId("answer-right")).toHaveAttribute("aria-pressed", "true");
    await page.getByTestId("answer-right").click();
    await expect(page.getByTestId("answer-verdict")).toContainText("Was this right?");
    await expect(page.getByTestId("answer-right")).toHaveAttribute("aria-pressed", "false");
    const relisted = await request.get(`${API_URL}/ai/assistant/tasks`, {
      headers: authHeaders(token),
    });
    const [unjudged] = await relisted.json();
    expect(unjudged.id).toBe(newest.id);
    expect(unjudged.verdict ?? null).toBeNull();

    // Open the flow: a draft in the Designer holding the answer's nodes.
    const opened = taskOpened(page);
    await page.getByTestId("answer-open-flow").click();
    const flowId = (await (await opened).json()).flow_id as number;
    openedFlows.push(flowId);
    await expect(page).toHaveURL(/#\/main\/designer/);
    await expect(page.locator(".vue-flow__node")).toHaveCount(3, { timeout: 30_000 });
    const types = await nodeIdsByType(request, token, flowId);
    expect(Object.keys(types).sort()).toEqual(["group_by", "read", "sort"]);
    // The answer stays in the dock beside the opened flow.
    await expect(page.getByTestId("answer-sentence")).toHaveText(SENTENCE);

    // Opened again from the Designer, the new draft gets a tab of its own, and that tab is lit.
    const tabs = page.locator(".flow-tab");
    await expect(page.locator(".flow-tab.active")).toHaveCount(1);
    const before = await tabs.count();
    const reopened = taskOpened(page);
    await page.getByTestId("answer-open-flow").click();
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

    // Forget this: the card goes, and so does its row in My answers.
    const answerRow = page
      .getByTestId("ask-answer-row")
      .filter({ hasText: "Which city sold the most?" });
    await page.getByTestId("ask-my-answers").click();
    await expect(answerRow).toHaveCount(1);
    await page.getByTestId("ask-my-answers").click();
    await expect(page.getByTestId("answer-card")).toHaveCount(1);
    await page.getByTestId("answer-forget").click();
    await expect(page.getByTestId("answer-card")).toHaveCount(0);
    await page.getByTestId("ask-my-answers").click();
    await expect(page.getByTestId("ask-answers")).not.toContainText("Loading…");
    await expect(answerRow).toHaveCount(0);
  });
});
