import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import { createServer, type Server, type ServerResponse } from "http";
import type { AddressInfo } from "net";
import { tmpdir } from "os";
import { join } from "path";
import { expect, test, type APIRequestContext, type Locator, type Page } from "@playwright/test";
import {
  API_URL,
  BASE_URL,
  authHeaders,
  closeFlow,
  createFlow,
  flowEdges,
  getAuthToken,
  nodeIdsByType,
} from "./helpers/api";
import { dismissTutorial, login, openFlow } from "./helpers/canvas";
import { buildSalaryFlow, postEditor, setFilterValue } from "./helpers/flows";

// A data question typed in the assistant dock's chat, against the real router, answer engine and
// worker. The model is a scripted OpenAI-compatible server on loopback, saved as the openai
// provider through the API: the router's call is answered "data", the table pick names the table
// seeded here (none for a question that names no city), the ask's call gets code that totals
// the amounts per city or salaries in the current flow. A question about which data there is is answered "catalog" and the chat
// streams a reply naming the table the catalog lists. With no flow open, a question on joining the
// sales to a second table seeded here gets a written reply that ends as the chat's last ending rule
// says; asked to build it, the ask joins the two tables, and a count that follows the reply joins
// them too. A catalog reply naming both tables is followed by a question about "those sources", which
// the chat answers from the two tables rather than the catalog; a question that reads two ways gets
// the model's readings as buttons. No real model is called. A core that already holds an openai
// provider is left alone: the spec skips. ASSISTANT_SCREENS=<dir> saves pictures of the panel there.

const SALES =
  "city,amount\nQorvath,4817.25\nLindmere,1296.5\nQorvath,1000\nTessaly,312.75\nLindmere,7.5\n";
// Tessaly has no region, so four sales join.
const REGIONS = "city,region\nQorvath,North\nLindmere,South\n";
const QUESTION = "Which city sold the most?";
// The table pick finds no table for this one.
const UNPLACED = "Which place sold the most?";
// The router reads this one as asking which data there is, which the chat answers from the catalog.
const WHICH_DATA = "What data do we have on sales?";
// In a flow the agent finds no step to add for this one, so its run stages nothing.
const NO_STEP = "Which city sold the most, in the sales table?";
const TOTAL = "What is the sum of salary?";
const MAXIMUM = "And the highest salary?";
// The router reads this one as chat: the reply says how, in words.
const JOIN_QUESTION = "How do I join sales to the regions?";
// With no flow open the router reads this one as a request to build what the reply described.
const BUILD_IT = "Implement it in a flow";
// The router reads this one as a data question that only makes sense with the reply above.
const HOW_MANY_JOIN = "How many records join";
const JOIN_REPLY =
  "Read sales and regions with two **Read from Catalog** steps, then join them with a **Join** step on city.";
// The ending the no-flow chat asks for, and the agent-mode footer it replaces.
const BUILD_OFFER = `Say "do it" and I'll build this as a new flow.`;
const AGENT_FOOTER = `Say "do it" or "implement" to auto-switch to agent mode and stage this for you.`;
// The router reads this one as asking which data there is; the reply names both tables.
const WHICH_BOTH = "What data do we have on sales and regions?";
// The router reads this one as chat about the tables the reply above named.
const ALIGN = "How do those sources align?";
const FOLLOW_HEADING = "## The tables this chat is about";
// The ask's model finds two readings of this one as likely, and asks which.
const BEST = "Which city is the best?";
const BY_TOTAL = "Rank cities by total amount";
const BY_COUNT = "Rank cities by number of sales";

const SCREENS = process.env.ASSISTANT_SCREENS;

/** A picture of the panel, when ASSISTANT_SCREENS names a folder, with `top` scrolled to its top. */
async function shoot(page: Page, name: string, top?: Locator) {
  if (!SCREENS) return;
  mkdirSync(SCREENS, { recursive: true });
  await top?.evaluate((el) => el.scrollIntoView({ block: "start" }));
  await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
  await page.mouse.move(400, 600);
  await expect(page.locator(".el-popper.is-dark:visible")).toHaveCount(0);
  await page.getByTestId("assistant-dock").screenshot({ path: join(SCREENS, `${name}.png`) });
}

type ChatBody = { messages: { role?: string; content?: unknown }[]; stream?: boolean };
/** The parts of an ask's body the cases read. */
type AskSentBody = {
  table_ids: number[];
  follows?: string | null;
  turns?: { role: string; content: string }[];
};
/** One call the scripted model answered: which, its system messages and its user messages. */
type Heard = { kind: string; system: string; prompt: string };

const textOf = (content: unknown): string => (typeof content === "string" ? content : "");

/** A streamed reply, as an OpenAI-compatible server sends one: its words in two chunks, then done. */
function streamReply(response: ServerResponse, content: string) {
  const chunk = (delta: Record<string, unknown>, finish: string | null) =>
    `data: ${JSON.stringify({
      id: "chatcmpl-scripted",
      object: "chat.completion.chunk",
      created: Math.floor(Date.now() / 1000),
      model: "scripted-model",
      choices: [{ index: 0, delta, finish_reason: finish }],
    })}\n\n`;
  const half = Math.floor(content.length / 2);
  response.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
  response.write(chunk({ role: "assistant", content: content.slice(0, half) }, null));
  response.write(chunk({ content: content.slice(half) }, null));
  response.write(chunk({}, "stop"));
  response.end("data: [DONE]\n\n");
}

/** Answers the router, the table pick, the ask and the chat, each told apart by its system prompt;
 * every call is kept in `heard`. */
function scriptedModel(
  tableName: string,
  regionsName: string,
  seen: string[],
  heard: Heard[],
): Server {
  return createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const chat = JSON.parse(body || "{}") as ChatBody;
      const system = textOf((chat.messages ?? []).find((m) => m.role === "system")?.content);
      const rules = (chat.messages ?? [])
        .filter((m) => m.role === "system")
        .map((m) => textOf(m.content))
        .join("\n");
      const prompt = (chat.messages ?? [])
        .filter((m) => m.role === "user")
        .map((m) => textOf(m.content))
        .join("\n");
      const latest = textOf((chat.messages ?? []).filter((m) => m.role === "user").pop()?.content);
      const hear = (kind: string) => {
        seen.push(kind);
        heard.push({ kind, system: rules, prompt });
      };
      if (chat.stream) {
        hear("chat");
        if (latest.includes(JOIN_QUESTION)) {
          // the reply ends as the last ending rule it was given says
          const offersBuild =
            rules.lastIndexOf(BUILD_OFFER) >
            Math.max(
              rules.lastIndexOf("auto-switch to agent mode"),
              rules.lastIndexOf("MODE OVERRIDE"),
            );
          streamReply(response, `${JOIN_REPLY} ${offersBuild ? BUILD_OFFER : AGENT_FOOTER}`);
          return;
        }
        // a table's full name, as the prompt's line starting with `lead` writes it
        const fullName = (lead: string, name: string): string | undefined =>
          new RegExp(`^${lead}(\\S*${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")})\\b`, "m").exec(
            prompt,
          )?.[1];
        if (latest.includes(WHICH_BOTH) || latest.includes(ALIGN)) {
          // both tables, by the names the catalog lists, or the tables the chat is about
          const [sales, regions] = [tableName, regionsName].map((n) =>
            fullName(latest.includes(ALIGN) ? "Table " : "- ", n),
          );
          streamReply(
            response,
            !sales || !regions
              ? "I see no such tables."
              : latest.includes(ALIGN)
                ? `\`${sales}\` and \`${regions}\` share the city column, which could join them.`
                : `Sales are in \`${sales}\` and regions in \`${regions}\`.`,
          );
          return;
        }
        // the chat names the table the catalog lists, by its full name
        const full = fullName("- ", tableName);
        streamReply(
          response,
          full
            ? `Your sales are in \`${full}\`: one row per sale with its city and amount.`
            : "I see no table about sales.",
        );
        return;
      }
      let content: string;
      if (system.startsWith("You are an intent classifier")) {
        hear("route");
        content = JSON.stringify(
          latest.includes(WHICH_DATA) || latest.includes(WHICH_BOTH)
            ? {
                kind: "catalog",
                confidence: 0.9,
                follow: false,
                profile: false,
                reason: "asks which data there is about sales",
              }
            : latest.includes(JOIN_QUESTION) || latest.includes(ALIGN)
              ? {
                  kind: "chat",
                  confidence: 0.9,
                  follow: false,
                  reason: "asks how to join two tables",
                }
              : latest.includes(BUILD_IT)
                ? {
                    kind: "build",
                    confidence: 0.95,
                    follow: true,
                    reason: "asks to build what the reply described",
                  }
                : latest.includes(HOW_MANY_JOIN) || latest.includes(MAXIMUM)
                  ? {
                      kind: "data",
                      confidence: 0.95,
                      follow: true,
                      reason: "a count that only makes sense with the reply on joining the tables",
                    }
                  : {
                      kind: "data",
                      confidence: 0.95,
                      follow: false,
                      reason: "asks for rows worked out from a table",
                    },
        );
      } else if (system.startsWith("You choose the catalog tables")) {
        hear("pick");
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
        hear("agent");
        const flow = /## Current flow\n```python\n([\s\S]*?)\n```/.exec(prompt)?.[1] ?? "";
        if (!flow && prompt.includes(BUILD_IT)) {
          // new draft flow built from the offered catalog tables
          const calls = [...prompt.matchAll(/`(ff\.read_catalog_table\([^`]+\))`/g)].map(
            (m) => m[1],
          );
          const salesCall = calls.find((c) => !c.includes(regionsName)) ?? calls[0];
          const regionsCall = calls.find((c) => c.includes(regionsName)) ?? calls[1];
          content =
            "```python\n# Reads sales and regions and joins them on city.\n" +
            "import flowfile as ff\n" +
            `sales = ${salesCall}\n` +
            `regions = ${regionsCall}\n` +
            'joined = sales.join(regions, left_on="city", right_on="city", how="left")\n```';
        } else if (prompt.includes(NO_STEP)) {
          content = "```python\n# This flow reads no sales table.\n" + flow + "\n```";
        } else if (prompt.includes(QUESTION)) {
          // the flow as it is, then a step that totals the amounts per city
          const last = [...flow.matchAll(/^(\w+) = /gm)].pop()?.[1] ?? "df";
          const step = `totals = ${last}.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))`;
          content = "```python\n# Totals the amounts per city.\n" + flow + "\n" + step + "\n```";
        } else {
          content = "```python\n" + flow + "\n```";
        }
      } else {
        hear("ask");
        const question = /^## Question\n(.*)$/m.exec(prompt)?.[1] ?? "";
        const frames = [...prompt.matchAll(/^(\w+) = ff\.read_catalog_table\(/gm)].map((m) => m[1]);
        const source = frames[0] ?? "sales";
        const sales = frames.find((v) => !v.endsWith("_regions")) ?? source;
        const regions = frames.find((v) => v.endsWith("_regions"));
        // the two tables joined, or the joined sales counted; else the amounts totalled per city
        const code = prompt.includes("# step is the FlowFrame")
          ? `answer = step.group_by([]).agg(ff.col("salary").${question === MAXIMUM ? "max" : "sum"}().alias("salary_value"))`
          : regions && question.includes(BUILD_IT)
            ? `answer = ${sales}.join(${regions}, on="city", how="left")`
            : regions && question.includes(HOW_MANY_JOIN)
              ? `answer = ${sales}.join(${regions}, on="city", how="inner")` +
                `.group_by([]).agg(ff.col("city").count().alias("records"))`
              : `answer = ${source}.group_by(["city"]).agg(ff.col("amount").sum().alias("total"))` +
                `.sort(["total"], descending=[True])`;
        // a question read two ways asks which; a reading picked on the card offers the other one
        const unclear = {
          answer: "Best could mean the highest total or the most sales.",
          options: [BY_TOTAL, BY_COUNT],
        };
        content = prompt.includes(BY_TOTAL)
          ? "```python\n# Or: " + BY_COUNT + "\n" + code + "\n```"
          : question === BEST
            ? "```json\n" + JSON.stringify(unclear) + "\n```"
            : "```python\n" + code + "\n```";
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

/** Sends a message from the open dock's chat. */
async function sendInDock(dock: Locator, text: string) {
  await dock.locator(".ai-assistant__textarea").fill(text);
  const send = dock.getByRole("button", { name: "Send", exact: true });
  await expect(send).toBeEnabled({ timeout: 30_000 });
  await send.click();
}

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
  const heard: Heard[] = [];
  let model: Server | null = null;
  let savedProvider = false;
  let token: string;
  let dir: string | null = null;
  let tableId: number | null = null;
  let regionsId: number | null = null;
  const stamp = Date.now();
  const tableName = `chat_data_${stamp}_sales`;
  const regionsName = `chat_data_${stamp}_regions`;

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
    const ns = await request.get(`${API_URL}/catalog/default-namespace-id`, { headers });
    const namespaceId = ns.ok() ? await ns.json() : null;
    const register = async (name: string, file: string, rows: string): Promise<number> => {
      const csvPath = join(dir!, file);
      writeFileSync(csvPath, rows);
      const table = await request.post(`${API_URL}/catalog/tables`, {
        headers,
        data: { name, file_path: csvPath, namespace_id: namespaceId },
      });
      expect(table.ok(), await table.text()).toBe(true);
      return ((await table.json()) as { id: number }).id;
    };
    tableId = await register(tableName, "sales.csv", SALES);
    regionsId = await register(regionsName, "regions.csv", REGIONS);

    model = scriptedModel(tableName, regionsName, seen, heard);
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
    if (regionsId !== null) {
      await request.delete(`${API_URL}/catalog/tables/${regionsId}`, { headers });
    }
    if (model) await new Promise<void>((resolve) => model!.close(() => resolve()));
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  test("a failed question keeps its draft and picked table for a retry", async ({ page }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    await dock.getByTestId("chat-pick-table").click();
    await dock.getByTestId("ask-table-option").filter({ hasText: tableName }).click();
    await dock.getByTestId("ask-table-done").click();
    await page.route(
      "**/ai/assistant/ask",
      (route) =>
        route.fulfill({
          status: 503,
          json: { detail: "Try again." },
        }),
      { times: 1 },
    );
    await sendInDock(dock, QUESTION);
    await expect(dock.locator(".ai-assistant__textarea")).toHaveValue(QUESTION);
    await expect(dock.getByTestId("chat-source")).toContainText(tableName);
    const sent = askSent(page);
    await dock.getByRole("button", { name: "Send", exact: true }).click();
    expect((await sent).postDataJSON().table_ids).toEqual([tableId]);
    await expect(dock.getByTestId("answer-sentence").last()).toContainText("Qorvath", {
      timeout: 60000,
    });
    await expect(dock.getByTestId("chat-source")).toHaveCount(0);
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
    // the table list starts shrunk to a few suggestions; its toggle shows the whole list with the
    // search field focused, and shrinks it again
    const picker = first.getByTestId("ask-table-picker");
    const toggle = first.getByTestId("answer-tables-toggle");
    const suggested = first.getByTestId("answer-table-suggestion");
    await expect(picker).toHaveCount(0);
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(suggested.filter({ hasText: tableName })).toHaveCount(1);
    await shoot(page, "card-shrunk");
    await toggle.click();
    await expect(toggle).toHaveAttribute("aria-expanded", "true");
    await expect(picker).toBeVisible();
    await expect(picker.getByTestId("ask-table-search")).toBeFocused();
    await expect(picker.getByTestId("ask-table-done")).toHaveCount(0);
    await expect(
      picker.getByTestId("ask-table-option").filter({ hasText: tableName }),
    ).toBeVisible();
    await expect(suggested).toHaveCount(0);
    await shoot(page, "card-expanded");
    await toggle.click();
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(picker).toHaveCount(0);

    const asked = askSent(page);
    await suggested.filter({ hasText: tableName }).click();
    const again = (await asked).postDataJSON() as Record<string, unknown>;
    expect(again).toMatchObject({ question: UNPLACED, files: [], table_ids: [tableId] });
    expect(again.find_tables ?? false).toBe(false);
    expect(again.follows ?? null).toBeNull();

    await expect(first.getByTestId("answer-asked-again")).toHaveText(
      `Asked again with ${tableName}.`,
    );
    await expect(first.getByTestId("ask-table-picker")).toHaveCount(0);
    await expect(first.getByTestId("answer-tables-toggle")).toHaveCount(0);
    const second = dock.getByTestId("chat-answer").nth(1);
    await expect(second.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    await expect(second.getByTestId("sent-pill").first()).toContainText(tableName);
  });

  test("a question that reads two ways offers the model's readings, and one asks again", async ({
    page,
  }) => {
    test.setTimeout(240_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");

    const { dock } = await askInChat(page, BEST);
    const first = dock.getByTestId("chat-answer").first();
    await expect(first.getByTestId("answer-message")).toHaveText(
      "The question can be read in more than one way.",
      { timeout: 120_000 },
    );
    await expect(first).toContainText("Which do you mean?");
    await expect(first.getByTestId("answer-option")).toHaveText([BY_TOTAL, BY_COUNT]);
    await shoot(page, "card-options", first.getByTestId("answer-message"));

    const asked = askSent(page);
    await first.getByTestId("answer-option").first().click();
    const body = (await asked).postDataJSON() as AskSentBody;
    expect(body).toMatchObject({ question: `${BEST}\n${BY_TOTAL}`, table_ids: [tableId] });
    await expect(first.getByTestId("answer-option-asked")).toHaveText(`Asked again: ${BY_TOTAL}.`);

    // the new card shows the question it asked, and offers the reading the model gave besides
    const second = dock.getByTestId("chat-answer").nth(1);
    await expect(second.locator(".answer-card__question")).toContainText(BEST);
    await expect(second.locator(".answer-card__question")).toContainText(BY_TOTAL);
    await expect(second.getByTestId("answer-sentence")).toContainText("Qorvath", {
      timeout: 120_000,
    });
    await expect(second).toContainText("Another way to read it:");
    await expect(second.getByTestId("answer-option")).toHaveText([BY_COUNT]);
    await shoot(page, "answer-other-reading", second.locator(".answer-card__question"));
  });

  test("a question about which data there is gets a written reply from the catalog, and its table joins the next question", async ({
    page,
  }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");

    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    await expect(dock).toBeVisible();
    await dock.locator(".ai-assistant__textarea").fill(WHICH_DATA);
    const send = dock.getByRole("button", { name: "Send", exact: true });
    await expect(send).toBeEnabled({ timeout: 30_000 });
    const streamed = page.waitForRequest(
      (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/chat/stream"),
    );
    await send.click();
    expect(((await streamed).postDataJSON() as Record<string, unknown>).catalog).toBe(true);

    const tables = dock.getByTestId("chat-catalog-tables");
    await expect(tables).toContainText(tableName, { timeout: 120_000 });
    await expect(dock.getByTestId("chat-answer")).toHaveCount(0);
    await expect(dock.getByTestId("sent-looked")).toHaveText(
      new RegExp(`^Looked at \\d+ tables?; chose ${tableName}\\.$`),
    );

    const add = tables.getByTestId("chat-catalog-add");
    await expect(add).toBeInViewport();
    await add.click();
    await expect(dock.getByTestId("chat-sources").getByTestId("chat-source")).toContainText(
      tableName,
    );
    await expect(add).toHaveText("Added");
    await expect(add).toBeDisabled();
    expect(seen).toContain("chat");
  });

  test("after a catalog reply names two tables, a question about those sources reads them instead of the catalog", async ({
    page,
  }) => {
    test.setTimeout(180_000);
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    await expect(dock).toBeVisible();
    const replies = dock
      .locator(".ai-message.is-assistant")
      .filter({ has: page.locator(".ai-message__markdown") });

    await sendInDock(dock, WHICH_BOTH);
    const named = replies.last().getByTestId("chat-catalog-tables");
    await expect(named).toContainText(regionsName, { timeout: 120_000 });
    await expect(named).toContainText(tableName);

    const streamed = page.waitForRequest(
      (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/chat/stream"),
    );
    await sendInDock(dock, ALIGN);
    const body = (await streamed).postDataJSON() as { catalog?: boolean; follow_tables?: number[] };
    expect(body.catalog).toBe(false);
    expect([...(body.follow_tables ?? [])].sort()).toEqual([tableId, regionsId].sort());

    const reply = replies.last();
    await expect(reply).toContainText("share the city column", { timeout: 120_000 });
    await expect(reply.getByTestId("sent-pill").filter({ hasText: tableName })).toHaveCount(1);
    await expect(reply.getByTestId("sent-pill").filter({ hasText: regionsName })).toHaveCount(1);
    // the model read both tables under their own heading, and no catalog
    const prompt = heard.filter((h) => h.kind === "chat" && h.prompt.includes(ALIGN)).pop()?.prompt;
    const about = prompt?.slice(prompt.indexOf(FOLLOW_HEADING)) ?? "";
    expect(about.startsWith(FOLLOW_HEADING)).toBe(true);
    expect(about).toMatch(new RegExp(`^Table \\S*${tableName}$`, "m"));
    expect(about).toMatch(new RegExp(`^Table \\S*${regionsName}$`, "m"));
    expect(prompt).not.toContain("## The catalog");
    await shoot(page, "follow-up-reply");
  });

  /** On the sales table's page, with the regions added to the row, the join question gets a written
   * reply naming both tables. */
  async function joinReply(page: Page) {
    await dismissTutorial(page);
    const hash = `#/main/catalog?tab=catalog&tableId=${tableId}`;
    await login(page, token, hash);
    await page.goto(`${BASE_URL}/${hash}`);
    await page.waitForLoadState("load");
    await expect(page.locator(".catalog-detail")).toContainText(tableName);

    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    await expect(dock).toBeVisible();
    await expect(dock.getByTestId("assistant-chip")).toHaveCount(1);
    await dock.getByTestId("chat-pick-table").click();
    const picker = dock.getByTestId("ask-table-picker");
    await picker.getByTestId("ask-table-search").fill(regionsName);
    await picker.getByTestId("ask-table-option").filter({ hasText: regionsName }).click();
    await picker.getByTestId("ask-table-done").click();
    await expect(dock.getByTestId("chat-source").filter({ hasText: regionsName })).toHaveCount(1);

    const streamed = page.waitForRequest(
      (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/chat/stream"),
    );
    await sendInDock(dock, JOIN_QUESTION);
    const refs = ((await streamed).postDataJSON() as { page?: { refs?: unknown[] } }).page?.refs;
    expect(refs).toEqual(
      expect.arrayContaining([
        { kind: "table", id: tableId },
        { kind: "table", id: regionsId },
      ]),
    );
    const reply = dock
      .locator(".ai-message.is-assistant")
      .filter({ has: page.locator(".ai-message__markdown") })
      .last();
    await expect(reply).toContainText(JOIN_REPLY.replace(/\*\*/g, ""), { timeout: 120_000 });
    await expect(reply.getByTestId("sent-pill").filter({ hasText: tableName })).toHaveCount(1);
    await expect(reply.getByTestId("sent-pill").filter({ hasText: regionsName })).toHaveCount(1);
    await expect(dock.getByTestId("chat-answer")).toHaveCount(0);
    return { dock, reply };
  }

  /** The ask's prompt for a question, as the scripted model received it. */
  const askPromptFor = (question: string): string =>
    heard.filter((h) => h.kind === "ask" && h.prompt.includes(`## Question\n${question}`)).pop()
      ?.prompt ?? "";

  test("on a catalog page, a build opens the flow, accepts from another page, survives reload and Save As in one chat", async ({
    page,
    request,
  }) => {
    test.setTimeout(240_000);
    const port = (model!.address() as AddressInfo).port;
    const strong = await request.post(`${API_URL}/ai/providers/openai`, {
      headers: authHeaders(token),
      data: {
        api_key: "sk-scripted",
        api_base: `http://127.0.0.1:${port}/v1`,
        default_model: "gpt-6-luna",
      },
    });
    expect(strong.ok(), await strong.text()).toBe(true);
    const { dock, reply } = await joinReply(page);
    // no flow is open, so the reply offers to build the steps instead of pointing at agent mode
    await expect(reply).toContainText(BUILD_OFFER);
    await expect(reply).not.toContainText("agent mode");
    const chat = heard.filter((h) => h.kind === "chat" && h.prompt.includes(JOIN_QUESTION)).pop();
    expect(chat?.system).toContain(BUILD_OFFER);
    expect(chat?.system).not.toContain("MODE OVERRIDE");

    const routed = page.waitForResponse(
      (r) => r.request().method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/route"),
    );
    const created = page.waitForResponse(
      (r) =>
        r.request().method() === "POST" &&
        new URL(r.url()).pathname.endsWith("/editor/create_flow/"),
    );
    const agentStarted = page.waitForRequest(
      (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/ai/agent/start"),
    );
    await sendInDock(dock, BUILD_IT);
    expect(await (await routed).json()).toMatchObject({
      verdict: "agent",
      kind: "build",
      follow: true,
    });
    const flowId = (await (await created).json()) as number;
    const startBody = (await agentStarted).postDataJSON() as {
      flow_id: number;
      asked: string;
      prompt: string;
      table_ids?: number[];
    };
    expect(startBody.flow_id).toBe(flowId);
    expect(startBody.asked).toBe(BUILD_IT);
    expect(startBody.prompt).toContain(JOIN_QUESTION);
    expect([...(startBody.table_ids ?? [])].sort()).toEqual([tableId, regionsId].sort());

    const savedName = `saved_sales_join_${stamp}`;
    let savedFlowId: number | null = null;
    let savedCatalogId: number | null = null;
    const expectSameChat = async (d: Locator) => {
      const said = d.locator(".ai-message.is-user");
      await expect(said.filter({ hasText: JOIN_QUESTION })).toHaveCount(1);
      await expect(said.filter({ hasText: BUILD_IT })).toHaveCount(1);
      await expect(said.filter({ hasText: "[Accepted]" })).toHaveCount(1);
    };

    try {
      // Opens the new draft flow in the Designer in the same conversation (no copy, no NEW_FLOW_LINE).
      await expect(page).toHaveURL(/#\/main\/designer/, { timeout: 30_000 });
      const panel = dock.getByTestId("ai-diff-panel");
      const accept = panel.getByRole("button", { name: /^Accept\b/ });
      await expect(accept).toBeVisible({ timeout: 120_000 });
      await expect(dock).not.toContainText("I opened a new flow in the Designer");

      // Leave the Designer while the change is staged: the box names the flow and accepts off-screen.
      await page.evaluate(() => {
        window.location.hash = "#/main/catalog";
      });
      await expect(page).toHaveURL(/#\/main\/catalog/);
      await expect(panel.getByTestId("ai-diff-target-flow")).toBeVisible();
      await expect(panel.getByTestId("ai-diff-open-flow")).toHaveText("Open the flow");

      await accept.click();
      await expect(panel.getByRole("button", { name: /^Accept\b/ })).toHaveCount(0, {
        timeout: 30_000,
      });
      await expect(page).toHaveURL(/#\/main\/catalog/);
      await expectSameChat(dock);

      // Go back to the flow from the run's button: the canvas has all 3 accepted nodes.
      const goBtn = dock.getByTestId("agent-run-go-to-flow");
      await expect(goBtn).toHaveText("Go to the flow", { timeout: 15_000 });
      await shoot(
        page,
        "build-on-catalog-before-open",
        dock.locator(".ai-message.is-user").first(),
      );
      await goBtn.click();

      await expect(page).toHaveURL(/#\/main\/designer/, { timeout: 30_000 });
      await expect(page.locator(".vue-flow__node")).toHaveCount(3, { timeout: 30_000 });
      const types = await nodeIdsByType(request, token, flowId);
      expect(Object.keys(types).sort()).toEqual(["catalog_reader", "join"]);
      expect(types.catalog_reader).toHaveLength(2);
      await expectSameChat(dock);

      // Reload: the same conversation is still there.
      await page.reload();
      await page.waitForLoadState("load");
      await expect(page.locator(".vue-flow__node")).toHaveCount(3, { timeout: 30_000 });
      await page.getByTestId("topbar-assistant").click();
      const reloadedDock = page.getByTestId("assistant-dock");
      await expect(reloadedDock).toBeVisible();
      await expectSameChat(reloadedDock);

      // Save under a new name (Save As mints a new flow id): the same conversation stays intact.
      await page.getByRole("button", { name: "More save options" }).click();
      await page.locator("[data-tutorial='save-as-btn']").click();
      const dialog = page.getByRole("dialog", { name: "Save Flow" });
      await expect(dialog).toBeVisible({ timeout: 15_000 });
      await dialog.locator(".sidebar-btn", { hasText: "Catalog" }).click();
      const nameInput = dialog.locator('input[placeholder="my_flow"]');
      await expect(nameInput).toBeVisible();
      await nameInput.fill(savedName);
      const saveBtn = dialog.getByTestId("save-dialog-catalog-save");
      await expect(saveBtn).toBeEnabled({ timeout: 15_000 });
      const savedResp = page.waitForResponse(
        (r) => r.request().method() === "POST" && new URL(r.url()).pathname.includes("/save_flow"),
        { timeout: 30_000 },
      );
      await saveBtn.click();
      const savedJson = (await (await savedResp).json()) as
        | number
        | { flow_id?: number; id?: number };
      if (typeof savedJson === "number") savedFlowId = savedJson;
      else if (typeof savedJson?.flow_id === "number") savedFlowId = savedJson.flow_id;
      await expect(dialog).toBeHidden({ timeout: 15_000 });
      await expect(page.locator(".flow-tab.active .tab-name")).toContainText(savedName, {
        timeout: 15_000,
      });
      await expectSameChat(reloadedDock);

      // Leave the Designer: the run's button still points to the rekeyed saved flow.
      await page.evaluate(() => {
        window.location.hash = "#/main/home";
      });
      await expect(page).toHaveURL(/#\/main\/home/);
      await expectSameChat(reloadedDock);
      const goBack = reloadedDock.getByTestId("agent-run-go-to-flow");
      await expect(goBack).toBeVisible({ timeout: 15_000 });
      await expect(reloadedDock.getByTestId("agent-run-flow")).toContainText(savedName);
      await goBack.click();
      await expect(page).toHaveURL(/#\/main\/designer/, { timeout: 15_000 });
      await expect(page.locator(".flow-tab.active .tab-name")).toContainText(savedName);

      // Look up any catalog registration we created so teardown deletes it.
      const regs = await request.get(`${API_URL}/catalog/flows`, { headers: authHeaders(token) });
      if (regs.ok()) {
        const match = ((await regs.json()) as Array<{ id: number; name: string }>).find(
          (f) => f.name === savedName,
        );
        if (match) savedCatalogId = match.id;
      }
    } finally {
      await closeFlow(request, token, flowId);
      if (savedFlowId !== null && savedFlowId !== flowId) {
        await closeFlow(request, token, savedFlowId);
      }
      if (savedCatalogId !== null) {
        await request.delete(`${API_URL}/catalog/flows/${savedCatalogId}`, {
          headers: authHeaders(token),
        });
      }
      await request.post(`${API_URL}/ai/providers/openai`, {
        headers: authHeaders(token),
        data: {
          api_key: "sk-scripted",
          api_base: `http://127.0.0.1:${port}/v1`,
          default_model: "scripted-model",
        },
      });
    }
  });

  test("after a reply about two tables, a question that follows it asks over those tables with the chat so far", async ({
    page,
  }) => {
    test.setTimeout(240_000);
    const { dock } = await joinReply(page);

    // another selection: the page's table and the one added leave the row
    await page.evaluate(() => {
      window.location.hash = "#/main/catalog?tab=catalog";
    });
    await expect(dock.getByTestId("assistant-chip")).toHaveCount(0);
    await expect(dock.getByTestId("chat-source")).toHaveCount(0);
    // the reply's tables stay at hand as dashed chips
    const chips = dock.getByTestId("chat-follow-chip");
    await expect(chips).toHaveCount(2);
    await expect(chips.filter({ hasText: tableName })).toHaveCount(1);
    await expect(chips.filter({ hasText: regionsName })).toHaveCount(1);
    await expect(chips.first().locator(".context-chip__label")).toHaveAttribute(
      "title",
      /Read again if your question is about them/,
    );

    const picks = seen.filter((s) => s === "pick").length;
    const asked = askSent(page);
    await sendInDock(dock, HOW_MANY_JOIN);
    const body = (await asked).postDataJSON() as AskSentBody;
    expect(body).toMatchObject({ question: HOW_MANY_JOIN, files: [], find_tables: false });
    expect(body.follows ?? null).toBeNull();
    expect([...body.table_ids].sort()).toEqual([tableId, regionsId].sort());
    expect(body.turns?.[0]).toEqual({ role: "user", content: JOIN_QUESTION });

    const card = dock.getByTestId("chat-answer").last();
    await expect(card.getByTestId("answer-sentence")).toContainText("4", { timeout: 120_000 });
    await expect(card.getByTestId("sent-pill").filter({ hasText: tableName })).toHaveCount(1);
    await expect(card.getByTestId("sent-pill").filter({ hasText: regionsName })).toHaveCount(1);
    expect(seen.filter((s) => s === "pick").length).toBe(picks);

    // the ask's model read the chat so far, the reply included, right before the question
    const prompt = askPromptFor(HOW_MANY_JOIN);
    expect(prompt).toContain(`## The chat so far\n- The person: ${JOIN_QUESTION}`);
    expect(prompt).toContain("- The assistant: Read sales and regions");
    expect(prompt.indexOf("## The chat so far")).toBeLessThan(prompt.indexOf("## Question"));
  });

  test("Ask answers a build on Home and the keyboard skips unavailable Build", async ({ page }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    const dock = page.getByTestId("assistant-dock");
    const mode = dock.getByRole("combobox", { name: "Assistant mode" });
    const field = dock.locator(".ai-assistant__textarea");
    await expect(mode).toHaveValue("auto");
    await expect(mode.locator("option[value=agent]")).toBeDisabled();
    // the box is disabled until the providers are read, and a key pressed in it then goes nowhere
    await expect(field).toBeEnabled();
    await field.press("Control+Shift+M");
    await expect(mode).toHaveValue("chat");
    const calls = seen.length;
    const chat = page.waitForRequest(
      (r) => r.method() === "POST" && r.url().endsWith("/ai/chat/stream"),
    );
    await sendInDock(dock, BUILD_IT);
    expect((await chat).postDataJSON().chat_mode).toBe("chat");
    await expect(dock.locator(".ai-message__markdown").last()).toBeVisible();
    await expect(dock.getByTestId("chat-build-new-flow")).toHaveCount(0);
    await expect(page).toHaveURL(/main\/home/);
    expect(seen.slice(calls)).toEqual(["route", "chat"]);
    await field.press("Control+Shift+M");
    await expect(mode).toHaveValue("auto");
  });

  test("Build shows Live up front and preserves the draft when the flow goes away", async ({
    page,
    request,
  }) => {
    const name = "chat_modes_" + Date.now();
    const id = await createFlow(request, token, name);
    try {
      await dismissTutorial(page);
      await openFlow(page, token, id, name);
      const designer = page.url();
      await page.goto(new URL("#/main/ai?tab=assistant", designer).href);
      const toggle = page.getByTestId("ai-card-toggle-card-flows");
      if ((await toggle.getAttribute("aria-expanded")) !== "true") await toggle.click();
      const choice = (value: string) =>
        page.locator('input[name="ai-agent-surface"][value="' + value + '"]');
      await choice("agent_live").check();
      await page.goto(designer);
      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      const mode = dock.getByRole("combobox", { name: "Assistant mode" });
      await expect(mode).toHaveValue("auto");
      await mode.selectOption("agent");
      await expect(mode.locator("option:checked")).toHaveText("Build · Live");
      await expect(dock.getByText(/Live applies changes/).last()).toBeVisible();
      const field = dock.locator(".ai-assistant__textarea");
      await field.fill("Sort the rows");
      await expect(dock.getByRole("button", { name: "Apply live" })).toBeEnabled();
      await page.goto(new URL("#/main/ai?tab=assistant", designer).href);
      await expect(mode.locator("option:checked")).toBeDisabled();
      await expect(dock.getByRole("button", { name: "Send", exact: true })).toBeDisabled();
      await field.press("Enter");
      await expect(field).toHaveValue("Sort the rows");
      if ((await toggle.getAttribute("aria-expanded")) !== "true") await toggle.click();
      await choice("simple").check();
      await page.goto(designer);
      await expect(mode).toHaveValue("simple");
      await expect(dock.getByRole("button", { name: "Build", exact: true })).toBeEnabled();
      await expect(dock.getByRole("button", { name: "Apply live" })).toHaveCount(0);
    } finally {
      await closeFlow(request, token, id);
    }
  });

  test("in Ask mode a flow question and its follow-up read the filtered output until Add calculation", async ({
    page,
    request,
  }) => {
    const name = `chat_output_${Date.now()}`;
    const id = await createFlow(request, token, name);
    try {
      await buildSalaryFlow(request, token, id);
      await dismissTutorial(page);
      await openFlow(page, token, id, name);
      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      await dock.getByRole("combobox", { name: "Assistant mode" }).selectOption("chat");
      const calls = seen.length;
      const sent = askSent(page);
      await sendInDock(dock, TOTAL);
      expect((await sent).postDataJSON().flow_output).toEqual({ flow_id: id });
      await expect(dock.getByTestId("answer-sentence").first()).toContainText("230,000", {
        timeout: 60000,
      });
      await expect(dock.getByTestId("answer-output")).toContainText("Filter #2");
      const next = askSent(page);
      await sendInDock(dock, MAXIMUM);
      expect((await next).postDataJSON().follows).toBeTruthy();
      await expect(dock.getByTestId("answer-sentence").last()).toContainText("90,000", {
        timeout: 60000,
      });
      expect(await flowEdges(request, token, id)).toEqual(["1->2"]);
      await expect(dock.getByTestId("ai-diff-panel")).toHaveCount(0);
      await dock.getByTestId("answer-add-calculation").first().click();
      await expect(dock.getByTestId("answer-added")).toBeVisible();
      const ids = await nodeIdsByType(request, token, id);
      expect(ids.group_by).toHaveLength(1);
      expect(await flowEdges(request, token, id)).toContain(`2->${ids.group_by[0]}`);
      expect(seen.slice(calls)).toEqual(["route", "ask", "route", "ask"]);
    } finally {
      await closeFlow(request, token, id);
    }
  });

  test("in Ask mode a selected step takes precedence and an edited source blocks a stale addition", async ({
    page,
    request,
  }) => {
    const name = `chat_selected_${Date.now()}`;
    const id = await createFlow(request, token, name);
    try {
      await buildSalaryFlow(request, token, id);
      await dismissTutorial(page);
      await openFlow(page, token, id, name);
      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      await dock.getByRole("combobox", { name: "Assistant mode" }).selectOption("chat");
      await page.locator(".vue-flow__node[data-id='1']").dispatchEvent("dblclick");
      await expect(dock.getByTestId("assistant-chip")).toHaveCount(2);
      const sent = askSent(page);
      await sendInDock(dock, TOTAL);
      expect((await sent).postDataJSON().flow_output).toEqual({ flow_id: id, node_id: 1 });
      await expect(dock.getByTestId("answer-sentence").first()).toContainText("280,000", {
        timeout: 60000,
      });
      await page.locator(".vue-flow__node[data-id='2']").dispatchEvent("dblclick");
      await sendInDock(dock, TOTAL);
      await expect(dock.getByTestId("answer-sentence").last()).toContainText("230,000", {
        timeout: 60000,
      });
      await setFilterValue(request, token, id, "80000");
      await dock.getByTestId("answer-add-calculation").last().click();
      await expect(dock.getByTestId("answer-error")).toContainText("changed");
      expect(await flowEdges(request, token, id)).toEqual(["1->2"]);
    } finally {
      await closeFlow(request, token, id);
    }
  });

  /** A flow holding the sales as typed rows, with a model name the agent counts as strong, so it
   * sends the flow back as one script. */
  async function salesFlow(request: APIRequestContext, flowName: string): Promise<number> {
    const port = (model!.address() as AddressInfo).port;
    const strong = await request.post(`${API_URL}/ai/providers/openai`, {
      headers: authHeaders(token),
      data: {
        api_key: "sk-scripted",
        api_base: `http://127.0.0.1:${port}/v1`,
        default_model: "gpt-6-luna",
      },
    });
    expect(strong.ok(), await strong.text()).toBe(true);
    const flowId = await createFlow(request, token, flowName);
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
    return flowId;
  }

  test("in a flow the question adds a step, and Show the answer opens that step's rows", async ({
    page,
    request,
  }) => {
    test.setTimeout(240_000);
    const flowName = `chat_data_flow_${Date.now()}`;
    const flowId = await salesFlow(request, flowName);
    try {
      await dismissTutorial(page);
      await openFlow(page, token, flowId, flowName);

      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      await expect(dock).toBeVisible();
      await dock.locator(".ai-assistant__textarea").fill(QUESTION);
      const send = dock.getByRole("button", { name: "Send", exact: true });
      await expect(send).toBeEnabled({ timeout: 30_000 });
      await send.click();

      const hint = dock.getByTestId("agent-run-answer-hint");
      await expect(hint).toHaveText("Accept the change to see the answer.", { timeout: 120_000 });
      await expect(dock.getByTestId("agent-run-show-answer")).toHaveCount(0);
      // the proposed change sits under the run's answer line and above the box the person types in
      const panel = dock.getByTestId("ai-diff-panel");
      await expect(panel).toBeVisible();
      await expect
        .poll(async () => {
          const [line, box, input] = await Promise.all([
            hint.boundingBox(),
            panel.boundingBox(),
            dock.locator(".ai-assistant__textarea").boundingBox(),
          ]);
          if (!line || !box || !input) return "not laid out";
          return box.y >= line.y + line.height && box.y + box.height <= input.y
            ? "between"
            : `line ends ${line.y + line.height}, box ${box.y} to ${box.y + box.height}, input ${input.y}`;
        })
        .toBe("between");
      await panel.getByRole("button", { name: "Accept", exact: true }).click();

      const show = dock.getByTestId("agent-run-show-answer");
      await expect(show).toBeVisible({ timeout: 30_000 });
      await show.click();
      const data = page.locator("#bottomDock");
      await expect(data.locator(".dp-status-bar")).toContainText("Showing 3 of 3 rows", {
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
      await expect(data.locator(".dp-status-bar")).toContainText("Showing 3 of 3 rows", {
        timeout: 120_000,
      });
      await expect(data).toContainText("5817.25");
    } finally {
      await closeFlow(request, token, flowId);
    }
  });

  test("in a flow a question no step can answer is answered from the tables instead", async ({
    page,
    request,
  }) => {
    test.setTimeout(240_000);
    const flowName = `chat_data_no_step_${Date.now()}`;
    const flowId = await salesFlow(request, flowName);
    try {
      await dismissTutorial(page);
      await openFlow(page, token, flowId, flowName);
      await page.getByTestId("topbar-assistant").click();
      const dock = page.getByTestId("assistant-dock");
      await expect(dock).toBeVisible();
      await dock.locator(".ai-assistant__textarea").fill(NO_STEP);
      const send = dock.getByRole("button", { name: "Send", exact: true });
      await expect(send).toBeEnabled({ timeout: 30_000 });
      await send.click();

      // the run adds no step, says so, and offers the tables
      const offer = dock.getByTestId("agent-run-ask-tables");
      await expect(offer).toBeVisible({ timeout: 120_000 });
      await expect(dock.locator(".ai-agent-run")).toContainText("Nothing to stage.");
      await expect(dock.getByTestId("ai-diff-panel")).toHaveCount(0);
      const routed = seen.filter((s) => s === "route").length;

      const asked = askSent(page);
      await offer.click();
      const body = (await asked).postDataJSON() as Record<string, unknown>;
      expect(body).toMatchObject({
        question: NO_STEP,
        files: [],
        table_ids: [],
        find_tables: true,
        near: { flow_id: flowId },
      });
      await expect(offer).toHaveCount(0);
      const card = dock.getByTestId("chat-answer").last();
      await expect(card.getByTestId("answer-sentence")).toContainText("Qorvath", {
        timeout: 120_000,
      });
      await expect(card.getByTestId("sent-looked")).toContainText(`chose ${tableName}`);
      // the run's own lines stay, and the router was not asked again
      await expect(dock.locator(".ai-agent-run")).toContainText("Nothing to stage.");
      expect(seen.filter((s) => s === "route").length).toBe(routed);
    } finally {
      await closeFlow(request, token, flowId);
    }
  });
});
