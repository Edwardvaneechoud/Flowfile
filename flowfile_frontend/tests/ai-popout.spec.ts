import { mkdirSync } from "fs";
import { createServer, type Server, type ServerResponse } from "http";
import type { AddressInfo } from "net";
import { join } from "path";
import { expect, test, type Locator, type Page } from "@playwright/test";
import {
  API_URL,
  authHeaders,
  closeFlow,
  createFlow,
  getAuthToken,
  nodeIdsByType,
} from "./helpers/api";
import { dismissTutorial, login, minimizePalette } from "./helpers/canvas";
import { buildSalaryFlow, postEditor } from "./helpers/flows";

/**
 * The assistant pops out of its dock into one app-wide window (`#/popout/ai`), opened with
 * `window.open` in web mode. Popping out is a move: the dock closes and the AI button only focuses
 * the window. The window follows what the main window shows (or stays on a page while locked), its
 * commands that navigate run in the main window, entries the main window starts land in it, and Dock
 * back or a close brings the conversation home, each message once.
 *
 * The model is a scripted OpenAI-compatible server on loopback, saved as the openai provider through
 * the API: the router answers "chat", a chat streams a reply naming the message, a paste gets a small
 * FlowFrame script. A core that already holds an openai provider is left alone: the spec skips.
 * AI_POPOUT_SCREENS=<dir> saves pictures of both windows there.
 *
 * Prerequisites (web mode): core (API_URL) with a worker, and the web app (TEST_URL).
 */

const SCREENS = process.env.AI_POPOUT_SCREENS;
const DOCK = "assistant-dock";

type ChatBody = { messages: { role?: string; content?: unknown }[]; stream?: boolean };

const textOf = (content: unknown): string => (typeof content === "string" ? content : "");

const PASTE = "SELECT city FROM sales WHERE amount > 10";
const PASTE_REPLY = [
  "```python",
  "import flowfile as ff",
  'sales = ff.read_csv("sales.csv")',
  'big = sales.filter(ff.col("amount") > 10)',
  "```",
].join("\n");

/** A reply streamed as an OpenAI-compatible server sends one: its words in two chunks, then done. */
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
  return () => {
    response.write(chunk({ content: content.slice(half) }, null));
    response.write(chunk({}, "stop"));
    response.end("data: [DONE]\n\n");
  };
}

/** The scripted model; a chat whose message holds "slow" waits for `release()` before it ends. */
function scriptedModel() {
  const held: (() => void)[] = [];
  const server: Server = createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const chat = JSON.parse(body || "{}") as ChatBody;
      const system = textOf((chat.messages ?? []).find((m) => m.role === "system")?.content);
      const latest = textOf((chat.messages ?? []).filter((m) => m.role === "user").pop()?.content);
      if (chat.stream) {
        const words = /\b(Hello \w+|Slow \w+)/.exec(latest)?.[1] ?? "the node";
        const finish = streamReply(response, `Scripted reply to ${words}.`);
        if (/\bSlow\b/.test(latest)) held.push(finish);
        else finish();
        return;
      }
      let content: string;
      if (system.startsWith("You are an intent classifier")) {
        content = JSON.stringify({
          kind: "chat",
          confidence: 0.95,
          follow: false,
          reason: "a conversation",
        });
      } else if (system.startsWith("You are Flowfile's paste-to-flow assistant")) {
        content = PASTE_REPLY;
      } else {
        content = "Scripted.";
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
  return {
    server,
    /** How many slow replies wait for `release`. */
    holding: () => held.length,
    release: () => {
      for (const finish of held.splice(0)) finish();
    },
  };
}

async function shoot(target: Page | Locator, name: string) {
  if (!SCREENS) return;
  mkdirSync(SCREENS, { recursive: true });
  await target.screenshot({ path: join(SCREENS, `${name}.png`) });
}

/** The trail's messages as text, in order. */
const trail = (root: Locator) =>
  root.locator(".ai-assistant__messages .ai-message").allInnerTexts();

const userMessages = (root: Locator, text: string) =>
  root.locator(".ai-assistant__messages .ai-message.is-user").filter({ hasText: text });

const replies = (root: Locator, text: string) =>
  root
    .locator(".ai-assistant__messages .ai-message:not(.is-user)")
    .filter({ hasText: `Scripted reply to ${text}.` });

async function openDock(page: Page): Promise<Locator> {
  const dock = page.getByTestId(DOCK);
  if (!(await dock.isVisible())) await page.getByTestId("topbar-assistant").click();
  await expect(dock).toBeVisible();
  return dock;
}

/** Sends `text` from the chat box under `root` and waits for its reply. */
async function send(root: Locator, text: string, { wait = true } = {}) {
  await root.locator(".ai-assistant__textarea").fill(text);
  const button = root.getByRole("button", { name: "Send", exact: true });
  await expect(button).toBeEnabled({ timeout: 30_000 });
  await button.click();
  await expect(userMessages(root, text)).toHaveCount(1);
  if (wait) await expect(replies(root, text)).toHaveCount(1, { timeout: 30_000 });
}

async function popOut(page: Page): Promise<{ popup: Page; ai: Locator }> {
  const opened = page.waitForEvent("popup");
  await page.getByTestId(DOCK).getByTestId("assistant-dock-popout").click();
  const popup = await opened;
  await popup.waitForLoadState("load");
  const ai = popup.getByTestId("ai-window");
  await expect(ai.locator(".ai-assistant__textarea")).toBeVisible({ timeout: 20_000 });
  return { popup, ai };
}

/** The x/y boxes of the header's buttons: one row means every top within a pixel of the first. */
async function headerIsOneRow(header: Locator) {
  const buttons = header.locator("button:visible");
  const boxes = await buttons.evaluateAll((els) =>
    els.map((el) => {
      const r = el.getBoundingClientRect();
      return { top: r.top, bottom: r.bottom, right: r.right };
    }),
  );
  expect(boxes.length).toBeGreaterThan(2);
  const headerBox = await header.boundingBox();
  for (const box of boxes) {
    expect(Math.abs(box.top - boxes[0].top)).toBeLessThanOrEqual(1);
    expect(box.bottom).toBeLessThanOrEqual(headerBox!.y + headerBox!.height + 0.5);
    expect(box.right).toBeLessThanOrEqual(headerBox!.x + headerBox!.width + 0.5);
  }
}

test.describe("The assistant in its own window", () => {
  test.use({ viewport: { width: 1600, height: 1000 } });

  const model = scriptedModel();
  let savedProvider = false;
  let token: string;
  const flows: number[] = [];
  let flowA: { id: number; name: string };
  let flowB: { id: number; name: string };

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
    await new Promise<void>((resolve) => model.server.listen(0, "127.0.0.1", resolve));
    const port = (model.server.address() as AddressInfo).port;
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

  test.beforeEach(async ({ request }) => {
    const stamp = Date.now();
    flowA = { id: 0, name: `ai_popout_a_${stamp}` };
    flowA.id = await createFlow(request, token, flowA.name);
    await buildSalaryFlow(request, token, flowA.id);
    flowB = { id: 0, name: `ai_popout_b_${stamp}` };
    flowB.id = await createFlow(request, token, flowB.name);
    await postEditor(request, token, "/editor/add_node/", {
      flow_id: flowB.id,
      node_id: 1,
      node_type: "manual_input",
      pos_x: 100,
      pos_y: 200,
    });
    flows.push(flowA.id, flowB.id);
  });

  test.afterEach(async ({ request }) => {
    for (const id of flows.splice(0)) await closeFlow(request, token, id);
  });

  test.afterAll(async ({ request }) => {
    if (savedProvider) {
      await request.delete(`${API_URL}/ai/providers/openai`, { headers: authHeaders(token) });
    }
    await new Promise<void>((resolve) => model.server.close(() => resolve()));
  });

  /** The designer on flow A, its tabs listing both flows. */
  async function openDesigner(page: Page) {
    await dismissTutorial(page);
    await login(page, token, "#/main/designer", flowA.id);
    await page.locator(".flow-tab", { hasText: flowA.name }).first().click();
    await expect(page.locator(".flow-tab.active")).toContainText(flowA.name);
    await page.locator(".vue-flow").waitFor();
    await minimizePalette(page);
  }

  test("pops out as a move: the conversation goes along once, and the AI button only focuses it", async ({
    page,
  }) => {
    const undelivered: string[] = [];
    page.on("console", (message) => {
      if (/not delivered|not handed/.test(message.text())) undelivered.push(message.text());
    });
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Hello one");
    await send(dock, "Hello two");

    const { popup, ai } = await popOut(page);
    expect(new URL(popup.url()).hash).toMatch(/^#\/popout\/ai/);
    await expect(page.getByTestId(DOCK)).toHaveCount(0);
    await expect(page.getByTestId("topbar-assistant-out")).toBeVisible();

    for (const text of ["Hello one", "Hello two"]) {
      await expect(userMessages(ai, text)).toHaveCount(1);
      await expect(replies(ai, text)).toHaveCount(1);
    }
    expect(await trail(ai)).toHaveLength(4);

    // The AI button and Cmd/Ctrl+K focus the window; neither reopens the dock.
    await page.getByTestId("topbar-assistant").click();
    await page.keyboard.press("Control+k");
    await page.waitForTimeout(500);
    await expect(page.getByTestId(DOCK)).toHaveCount(0);
    expect(popup.isClosed()).toBe(false);

    // A message sent in the window shows there once.
    await send(ai, "Hello three");
    expect(await trail(ai)).toHaveLength(6);
    // Nothing was sent to the window before it listened.
    expect(undelivered).toEqual([]);
  });

  test("context follows the main window, Lock holds it, unlock catches up", async ({ page }) => {
    await openDesigner(page);
    await page.locator(".flow-tab", { hasText: flowB.name }).first().click();
    await expect(page.locator(".flow-tab.active")).toContainText(flowB.name);
    await page.locator(".flow-tab", { hasText: flowA.name }).first().click();
    await expect(page.locator(".flow-tab.active")).toContainText(flowA.name);
    await openDock(page);
    const { popup, ai } = await popOut(page);
    const chips = ai.getByTestId("assistant-chip");
    const box = ai.locator(".ai-assistant__textarea");
    const mentions = popup.locator(".ai-mention-autocomplete__label");

    const mentionLabels = async () => {
      await box.fill("@node:");
      await box.press("End");
      await expect(mentions.first()).toBeVisible();
      const labels = await mentions.allInnerTexts();
      await box.fill("");
      return labels;
    };

    await expect(chips).toHaveText(["This flow"]);
    const onA = await mentionLabels();
    expect(onA).toHaveLength(2);

    // Switching flows in the main window changes what the window offers.
    await page.locator(".flow-tab", { hasText: flowB.name }).first().click();
    await expect.poll(mentionLabels).toHaveLength(1);

    // A node selected in the main window becomes the window's chip.
    await page.locator('.vue-flow__node[data-id="1"]').click();
    await expect(chips).toHaveCount(2);
    const nodeChip = await chips.nth(1).innerText();

    // Locked, the window stays on that page while the main window moves on.
    await ai.getByTestId("ai-window-follow").click();
    await expect(ai.getByTestId("ai-window-follow")).toHaveAttribute("aria-pressed", "true");
    await page.locator(".flow-tab", { hasText: flowA.name }).first().click();
    await expect(page.locator(".flow-tab.active")).toContainText(flowA.name);
    await page.waitForTimeout(500);
    expect(await mentionLabels()).toHaveLength(1);
    await expect(chips.nth(1)).toHaveText(nodeChip);

    // Unlocked, it catches up with the main window.
    await ai.getByTestId("ai-window-follow").click();
    await expect.poll(mentionLabels).toHaveLength(2);
    await expect(chips).toHaveText(["This flow"]);
  });

  test("a change staged and accepted in the window lands on the main window's canvas", async ({
    page,
    request,
  }) => {
    await openDesigner(page);
    await openDock(page);
    const { ai } = await popOut(page);
    await expect(page.locator(".vue-flow__node")).toHaveCount(2);

    await ai.getByTestId("paste-open").click();
    await ai.getByTestId("paste-text").fill(PASTE);
    await ai.getByTestId("paste-start").click();
    const panel = ai.getByTestId("ai-diff-panel");
    await expect(panel).toBeVisible({ timeout: 60_000 });
    await panel.getByRole("button", { name: "Accept", exact: true }).click();
    await expect(page.locator(".vue-flow__node")).toHaveCount(4, { timeout: 30_000 });
    const types = await nodeIdsByType(request, token, flowA.id);
    expect(types.read).toHaveLength(1);
  });

  test("the window's navigating actions run in the main window", async ({ page }) => {
    await openDesigner(page);
    await openDock(page);
    const { popup, ai } = await popOut(page);

    // All AI settings, from the model popover.
    await ai.getByRole("button", { name: "Model and AI settings" }).click();
    await popup.getByRole("button", { name: "All AI settings" }).click();
    await expect(page).toHaveURL(/#\/main\/ai\?tab=assistant/);
    expect(popup.isClosed()).toBe(false);

    // History, from its header button.
    await ai.getByTestId("chat-history").click();
    await expect(page).toHaveURL(/tab=history/);

    // A paste off the Designer opens its new flow there, in the main window.
    await ai.getByTestId("paste-open").click();
    await ai.getByTestId("paste-text").fill(PASTE);
    const pasted = popup.waitForResponse((r) => r.url().endsWith("/ai/assistant/paste_flow"));
    await ai.getByTestId("paste-start").click();
    const drafted = (await (await pasted).json()) as { flow_id: number };
    flows.push(drafted.flow_id);
    await expect(ai.getByTestId("ai-diff-panel")).toBeVisible({ timeout: 60_000 });
    await expect(page).toHaveURL(/#\/main\/designer/);
    await expect(page.locator(".flow-tab.active")).toBeVisible();
  });

  test("an entry the main window starts lands in the window", async ({ page }) => {
    await openDesigner(page);
    await openDock(page);
    const { ai } = await popOut(page);

    // The node drawer's AI action: Explain, streamed into the window's chat.
    await page.locator('.vue-flow__node[data-id="2"]').dblclick();
    await page.getByRole("button", { name: "AI actions for this node" }).click();
    await page.locator(".ai-inline-actions-popper").getByText("Explain", { exact: true }).click();
    await expect(
      ai.locator(".ai-assistant__messages .ai-message:not(.is-user)").last(),
    ).toContainText("Scripted reply", { timeout: 30_000 });
    await expect(page.getByTestId(DOCK)).toHaveCount(0);
  });

  test("Dock back brings the whole trail home once; a later message and a reload keep it once", async ({
    page,
  }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Hello one");
    const { popup, ai } = await popOut(page);
    await send(ai, "Hello two");

    await ai.getByTestId("ai-window-dock-back").click();
    await expect.poll(() => popup.isClosed()).toBe(true);
    const back = page.getByTestId(DOCK);
    await expect(back).toBeVisible({ timeout: 10_000 });
    for (const text of ["Hello one", "Hello two"]) {
      await expect(userMessages(back, text)).toHaveCount(1);
      await expect(replies(back, text)).toHaveCount(1);
    }
    await expect(page.getByTestId("topbar-assistant-out")).toHaveCount(0);

    await send(back, "Hello three");
    expect(await trail(back)).toHaveLength(6);

    await page.reload();
    await page.waitForLoadState("load");
    const reloaded = await openDock(page);
    await expect(userMessages(reloaded, "Hello three")).toHaveCount(1);
    expect(await trail(reloaded)).toHaveLength(6);
  });

  test("closing the window leaves the dock closed and the conversation intact", async ({
    page,
  }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Hello one");
    const { popup, ai } = await popOut(page);
    await send(ai, "Hello two");

    await popup.close();
    await expect(page.getByTestId("topbar-assistant-out")).toHaveCount(0, { timeout: 5_000 });
    await expect(page.getByTestId(DOCK)).toHaveCount(0);
    const again = await openDock(page);
    for (const text of ["Hello one", "Hello two"]) {
      await expect(userMessages(again, text)).toHaveCount(1);
      await expect(replies(again, text)).toHaveCount(1);
    }
  });

  test("the header stays one row in a small window and at the dock's narrowest", async ({
    page,
  }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Hello one");

    // The dock at its minimum width: dragged far past it.
    const edge = page.getByTestId("assistant-dock-edge");
    const at = (await edge.boundingBox())!;
    await page.mouse.move(at.x + at.width / 2, at.y + at.height / 2);
    await page.mouse.down();
    await page.mouse.move(at.x + 600, at.y + at.height / 2, { steps: 10 });
    await page.mouse.up();
    const narrow = (await dock.boundingBox())!.width;
    expect(narrow).toBeLessThan(420);
    await headerIsOneRow(page.getByTestId("assistant-dock-header"));
    await shoot(dock, "dock-narrowest");

    const { popup, ai } = await popOut(page);
    await popup.setViewportSize({ width: 360, height: 480 });
    await headerIsOneRow(ai.getByTestId("ai-window-header"));
    await shoot(popup, "ai-window-360x480");
  });

  test("the main window knows the window's response is under way", async ({ page }) => {
    await openDesigner(page);
    await openDock(page);
    const { ai } = await popOut(page);
    await send(ai, "Slow two", { wait: false });
    await expect.poll(model.holding).toBe(1);

    await page.locator('.vue-flow__node[data-id="2"]').dblclick();
    await page.getByRole("button", { name: "AI actions for this node" }).click();
    const actions = page.locator(".ai-inline-actions-popper");
    await expect(actions.getByRole("status")).toContainText("Another AI request is running");
    model.release();
    await expect(replies(ai, "Slow two")).toHaveCount(1, { timeout: 30_000 });
    await expect(actions.getByRole("status")).toHaveCount(0, { timeout: 10_000 });
  });

  test("a reloaded main window takes up the open window again", async ({ page }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Hello one");
    const { popup, ai } = await popOut(page);

    await page.reload();
    await page.waitForLoadState("load");
    await expect(page.getByTestId("topbar-assistant-out")).toBeVisible({ timeout: 10_000 });
    await expect(page.getByTestId(DOCK)).toHaveCount(0);
    await send(ai, "Hello two");

    await ai.getByTestId("ai-window-dock-back").click();
    await expect.poll(() => popup.isClosed()).toBe(true);
    const back = page.getByTestId(DOCK);
    await expect(back).toBeVisible({ timeout: 10_000 });
    for (const text of ["Hello one", "Hello two"]) {
      await expect(userMessages(back, text)).toHaveCount(1);
      await expect(replies(back, text)).toHaveCount(1);
    }
  });

  test("Pop out is off while a response streams", async ({ page }) => {
    await dismissTutorial(page);
    await login(page, token, "#/main/home");
    const dock = await openDock(page);
    await send(dock, "Slow one", { wait: false });
    await expect.poll(model.holding).toBe(1);
    await expect(dock.getByTestId("assistant-dock-popout")).toBeDisabled();
    // Half the reply is on screen: the response is streaming.
    await expect(dock.locator(".ai-assistant__messages")).toContainText("Scripted repl");
    await dock.getByTestId("assistant-dock-popout").click({ force: true });
    await page.waitForTimeout(300);
    expect(page.context().pages()).toHaveLength(1);
    model.release();
    await expect(replies(dock, "Slow one")).toHaveCount(1, { timeout: 30_000 });
    await expect(dock.getByTestId("assistant-dock-popout")).toBeEnabled();
  });
});
