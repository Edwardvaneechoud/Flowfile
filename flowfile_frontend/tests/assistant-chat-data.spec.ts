import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { createServer, type Server } from "http";
import type { AddressInfo } from "net";
import { tmpdir } from "os";
import { join } from "path";
import { expect, test, type Page } from "@playwright/test";
import { API_URL, BASE_URL, authHeaders, closeFlow, createFlow, getAuthToken } from "./helpers/api";
import { dismissTutorial, login, openFlow } from "./helpers/canvas";
import { postEditor } from "./helpers/flows";

// A data question typed in the assistant dock's chat, against the real router, answer engine and
// worker. The model is a scripted OpenAI-compatible server on loopback, saved as the openai
// provider through the API: the router's call is answered "data", the table pick names the table
// seeded here (none for a question that names no city), the ask's call gets code that totals
// the amounts per city, and the agent's one-call script sends the open flow back with a step
// that does the same. No real model is called. A core that already holds an openai provider is
// left alone: the spec skips.

const SALES =
  "city,amount\nQorvath,4817.25\nLindmere,1296.5\nQorvath,1000\nTessaly,312.75\nLindmere,7.5\n";
const QUESTION = "Which city sold the most?";
// The table pick finds no table for this one.
const UNPLACED = "Which place sold the most?";

type ChatBody = { messages: { role?: string; content?: unknown }[] };

const textOf = (content: unknown): string => (typeof content === "string" ? content : "");

/** Answers the router, the table pick and the ask, each told apart by its system prompt. */
function scriptedModel(tableName: string, seen: string[]): Server {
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
          reason: "asks for rows worked out from a table",
        });
      } else if (system.startsWith("You choose the catalog tables")) {
        seen.push("pick");
        const name = prompt.includes(UNPLACED)
          ? undefined
          : prompt
              .split("\n")
              .map((line) => /^- (.+?)(?::\s|$)/.exec(line)?.[1] ?? "")
              .find((n) => n === tableName || n.endsWith(`.${tableName}`));
        content = JSON.stringify(
          name ? { tables: [name] } : { tables: [], none: "No table holds cities." },
        );
      } else if (system.startsWith("You are Flowfile's flow editor")) {
        // the flow as it is, then a step that totals the amounts per city
        seen.push("agent");
        const flow = /## Current flow\n```python\n([\s\S]*?)\n```/.exec(prompt)?.[1] ?? "";
        const last = [...flow.matchAll(/^(\w+) = /gm)].pop()?.[1] ?? "df";
        const step = `totals = ${last}.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))`;
        content = "```python\n# Totals the amounts per city.\n" + flow + "\n" + step + "\n```";
      } else {
        seen.push("ask");
        const source = /^(\w+) = ff\.read_catalog_table\(/m.exec(prompt)?.[1] ?? "sales";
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

/** The body of the next ask the browser starts. */
const askSent = (page: Page) =>
  page.waitForRequest(
    (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/assistant/ask"),
  );

/** Opens the dock and sends the question from its chat. */
async function askInChat(page: Page, question = QUESTION) {
  await page.getByTestId("topbar-assistant").click();
  const dock = page.getByTestId("assistant-dock");
  await expect(dock).toBeVisible();
  await dock.locator(".ai-assistant__textarea").fill(question);
  const send = dock.getByRole("button", { name: "Send", exact: true });
  await expect(send).toBeEnabled({ timeout: 30_000 });
  const asked = askSent(page);
  await send.click();
  return { dock, body: (await asked).postDataJSON() as Record<string, unknown> };
}

test.describe("The assistant asks the data", () => {
  const seen: string[] = [];
  let model: Server | null = null;
  let savedProvider = false;
  let token: string;
  let dir: string | null = null;
  let tableId: number | null = null;
  const tableName = `chat_data_${Date.now()}_sales`;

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

    dir = mkdtempSync(join(tmpdir(), "flowfile-e2e-chat-data-"));
    const csvPath = join(dir, "sales.csv");
    writeFileSync(csvPath, SALES);
    const ns = await request.get(`${API_URL}/catalog/default-namespace-id`, { headers });
    const table = await request.post(`${API_URL}/catalog/tables`, {
      headers,
      data: { name: tableName, file_path: csvPath, namespace_id: ns.ok() ? await ns.json() : null },
    });
    expect(table.ok(), await table.text()).toBe(true);
    tableId = ((await table.json()) as { id: number }).id;

    model = scriptedModel(tableName, seen);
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
    if (savedProvider) await request.delete(`${API_URL}/ai/providers/openai`, { headers });
    if (tableId !== null) await request.delete(`${API_URL}/catalog/tables/${tableId}`, { headers });
    if (model) await new Promise<void>((resolve) => model!.close(() => resolve()));
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  test("on a table's page the answer card lands in the chat and names the table", async ({
    page,
  }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    const hash = `#/main/catalog?tab=catalog&tableId=${tableId}`;
    await login(page, token, hash);
    // The first navigation can land before the router listens for the hash; open the table again.
    await page.goto(`${BASE_URL}/${hash}`);
    await page.waitForLoadState("load");
    await expect(page.locator(".catalog-detail")).toContainText(tableName);

    const { dock, body } = await askInChat(page);
    expect(body).toMatchObject({ question: QUESTION, table_ids: [tableId], find_tables: false });

    const card = dock.getByTestId("chat-answer");
    await expect(card.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    // the table it was given shows as the pill it had above the box, without a chosen mark
    await expect(card.getByTestId("sent-pill")).toContainText(tableName);
    await expect(card.getByTestId("sent-looked")).toHaveCount(0);
    expect(seen).toContain("route");
    expect(seen).toContain("ask");
  });

  test("with no table open the assistant chooses one and the card says so", async ({ page }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");

    const { dock, body } = await askInChat(page);
    expect(body).toMatchObject({ question: QUESTION, table_ids: [], find_tables: true });

    const card = dock.getByTestId("chat-answer");
    await expect(card.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    await expect(card.getByTestId("sent-looked")).toContainText(`chose ${tableName}`);
    await expect(card.getByTestId("sent-pill")).toContainText("chosen");
    expect(seen).toContain("pick");
  });

  test("when no table fits, the card asks which table to use and a pick asks again", async ({
    page,
  }) => {
    test.setTimeout(240_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");

    const { dock, body } = await askInChat(page, UNPLACED);
    expect(body).toMatchObject({ question: UNPLACED, table_ids: [], find_tables: true });

    const first = dock.getByTestId("chat-answer").first();
    await expect(first.getByTestId("answer-ask-back")).toHaveText("Which table should I use?", {
      timeout: 120_000,
    });
    // the question takes the place of the next step
    await expect(first.getByTestId("answer-next")).toHaveCount(0);
    const picker = first.getByTestId("ask-table-picker");
    await expect(picker).toBeVisible();
    await expect(picker.getByTestId("ask-table-done")).toHaveCount(0);
    await picker.getByTestId("ask-table-search").fill(tableName);
    const option = picker.getByTestId("ask-table-option").filter({ hasText: tableName });

    const asked = askSent(page);
    await option.click();
    const again = (await asked).postDataJSON() as Record<string, unknown>;
    expect(again).toMatchObject({ question: UNPLACED, files: [], table_ids: [tableId] });
    expect(again.find_tables ?? false).toBe(false);
    expect(again.follows ?? null).toBeNull();

    await expect(first.getByTestId("answer-asked-again")).toHaveText(
      `Asked again with ${tableName}.`,
    );
    await expect(first.getByTestId("ask-table-picker")).toHaveCount(0);
    const second = dock.getByTestId("chat-answer").nth(1);
    await expect(second.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    await expect(second.getByTestId("sent-pill").first()).toContainText(tableName);
  });

  test("in a flow the question adds a step, and Show the answer opens that step's rows", async ({
    page,
    request,
  }) => {
    test.setTimeout(240_000);
    const headers = authHeaders(token);
    // a model name the agent counts as strong, so it sends the flow back as one script
    const port = (model!.address() as AddressInfo).port;
    const strong = await request.post(`${API_URL}/ai/providers/openai`, {
      headers,
      data: {
        api_key: "sk-scripted",
        api_base: `http://127.0.0.1:${port}/v1`,
        default_model: "gpt-6-luna",
      },
    });
    expect(strong.ok(), await strong.text()).toBe(true);

    const flowName = `chat_data_flow_${Date.now()}`;
    const flowId = await createFlow(request, token, flowName);
    try {
      await postEditor(request, token, "/editor/add_node/", {
        flow_id: flowId,
        node_id: 1,
        node_type: "manual_input",
        pos_x: 100,
        pos_y: 200,
      });
      await postEditor(
        request,
        token,
        "/update_settings/",
        { node_type: "manual_input" },
        {
          flow_id: flowId,
          node_id: 1,
          raw_data_format: {
            columns: [
              { name: "city", data_type: "String" },
              { name: "amount", data_type: "Float64" },
            ],
            data: [
              ["Qorvath", "Lindmere", "Qorvath", "Tessaly", "Lindmere"],
              [4817.25, 1296.5, 1000, 312.75, 7.5],
            ],
          },
        },
      );
      await dismissTutorial(page);
      await openFlow(page, token, flowId, flowName);

      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      await expect(dock).toBeVisible();
      await dock.locator(".ai-assistant__textarea").fill(QUESTION);
      const send = dock.getByRole("button", { name: "Send", exact: true });
      await expect(send).toBeEnabled({ timeout: 30_000 });
      await send.click();

      await expect(dock.getByTestId("agent-run-answer-hint")).toHaveText(
        "Accept the change to see the answer.",
        { timeout: 120_000 },
      );
      await expect(dock.getByTestId("agent-run-show-answer")).toHaveCount(0);
      await dock.getByRole("button", { name: "Accept", exact: true }).click();

      const show = dock.getByTestId("agent-run-show-answer");
      await expect(show).toBeVisible({ timeout: 30_000 });
      await show.click();
      const data = page.locator("#bottomDock");
      await expect(data.locator(".dp-status-bar")).toContainText("showing 3 of 3 rows", {
        timeout: 120_000,
      });
      await expect(data).toContainText("Qorvath");
      await expect(data).toContainText("5817.25");
      expect(seen).toContain("agent");

      // after a reload the run still knows its change was accepted and which step answers
      await page.reload();
      await page.waitForLoadState("load");
      await page.locator(".flow-tab", { hasText: flowName }).first().click();
      await expect(page.locator(".flow-tab.active")).toContainText(flowName);
      await page.locator(".vue-flow").waitFor();
      await page.getByTestId("topbar-assistant").click();
      const again = page.getByTestId("assistant-dock").getByTestId("agent-run-show-answer");
      await expect(again).toBeVisible({ timeout: 30_000 });
      await expect(page.getByTestId("agent-run-answer-hint")).toHaveCount(0);
      await again.click();
      await expect(data.locator(".dp-status-bar")).toContainText("showing 3 of 3 rows", {
        timeout: 120_000,
      });
      await expect(data).toContainText("5817.25");
    } finally {
      await closeFlow(request, token, flowId);
    }
  });
});
