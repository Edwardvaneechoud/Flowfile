import {
  expect,
  test,
  type APIRequestContext,
  type BrowserContext,
  type Page,
} from "@playwright/test";
import { API_URL, BASE_URL, authHeaders, getAuthToken } from "./helpers/api";
import { dismissTutorial, login } from "./helpers/canvas";

/**
 * Building a custom node from the assistant's one chat: the offer on another page, the Node Designer
 * answering the request as a card in the same chat, Apply and Save; Custom Nodes → Build with AI; and
 * the question about unsaved designer work. `/ai/providers`, `/ai/route` and `/ai/node_designer/turn`
 * are stubbed; everything else (the designer, saving the file) is real.
 *
 * Prerequisites: core running (API_URL) and the web UI (TEST_URL). A designer page holds requests
 * open, so the tests wait for `load` and for elements, never for `networkidle`.
 */

type Json = Record<string, unknown>;

const NODE_NAME = "E2E AI Trim";
const NODE_FILE = "e2e_ai_trim.py";
const REQUEST = "create a custom node that trims the spaces around text";

/** `newNodeFirst` answers the first node turn with `new_node`, every later one with the proposal.
 * Given a context, the stubs hold for every window of it. */
async function stubAi(page: Page | BrowserContext, options: { newNodeFirst?: boolean } = {}) {
  await page.route(/\/ai\/providers(\?|$)/, (route) =>
    route
      .fulfill({
        json: [
          {
            provider: "openai",
            supports_tools: true,
            supports_streaming: true,
            default_model: "gpt-test",
            surfaces: {},
            status: "configured",
            credential: null,
          },
        ],
      })
      .catch(() => undefined),
  );
  await page.route(/\/ai\/route(\?|$)/, (route) =>
    route
      .fulfill({
        json: {
          verdict: "chat",
          kind: "chat",
          confidence: 0.95,
          reason: "a custom node",
          latency_ms: 1,
          node: true,
        },
      })
      .catch(() => undefined),
  );
  const turns: Json[] = [];
  await page.route(/\/ai\/node_designer\/turn(\?|$)/, async (route) => {
    const body = route.request().postDataJSON() as Json;
    turns.push(body);
    if (options.newNodeFirst && turns.length === 1) {
      await route
        .fulfill({
          json: {
            request_id: body.request_id,
            draft_id: body.draft_id,
            revision: body.revision,
            kind: "new_node",
            message: "A node that removes @ characters from a text column.",
            questions: [],
            matches: [],
            proposal: null,
            base_fingerprint: "fp",
            reason: null,
            record_id: null,
            provider: "openai",
            model: "gpt-test",
            sent: null,
          },
        })
        .catch(() => undefined);
      return;
    }
    const design = body.design as Json & { sections: Json[] };
    const sections = design.sections.length
      ? design.sections
      : [
          {
            name: "settings",
            title: "Settings",
            description: null,
            hidden: false,
            layout: "vertical",
            components: [],
          },
        ];
    const [first, ...rest] = sections as (Json & { components: Json[] })[];
    const candidate = {
      ...design,
      node_name: NODE_NAME,
      intro: "Trims the spaces around text.",
      sections: [
        {
          ...first,
          components: [
            ...first.components,
            {
              component_type: "TextInput",
              name: "trim_chars",
              label: "Characters to trim",
              default: " ",
              placeholder: null,
            },
          ],
        },
        ...rest,
      ],
    };
    await route
      .fulfill({
        json: {
          request_id: body.request_id,
          draft_id: body.draft_id,
          revision: body.revision,
          kind: "proposal",
          message: "",
          questions: [],
          matches: [],
          proposal: {
            candidate,
            summary: "Names the node and adds a field for the characters to trim.",
            warnings: [],
            capabilities: [],
            review: {
              form: [
                {
                  kind: "added",
                  target: "control",
                  section: first.name,
                  control: "trim_chars",
                  label: "Characters to trim",
                  details: [],
                },
              ],
              code: [],
              process_lines: [],
              controls: [{ section: first.name, control: "trim_chars" }],
            },
            operations: 2,
          },
          base_fingerprint: "fp",
          reason: null,
          record_id: null,
          provider: "openai",
          model: "gpt-test",
          sent: null,
        },
      })
      .catch(() => undefined);
  });
  return { turns };
}

async function start(page: Page, token: string, hash: string) {
  await dismissTutorial(page);
  // A kept chat or designer draft from an earlier run would change what the page shows.
  await page.addInitScript(() => {
    for (const key of Object.keys(localStorage)) {
      if (key.includes("flowfile.ai.chat") || key.includes("nodeDesigner.draft.")) {
        localStorage.removeItem(key);
      }
    }
  });
  await login(page, token, hash);
}

async function deleteNode(request: APIRequestContext, token: string) {
  await request.delete(`${API_URL}/user_defined_components/delete-custom-node/${NODE_FILE}`, {
    headers: authHeaders(token),
  });
}

const nodeChip = (page: Page) =>
  page.getByTestId("assistant-chip").filter({ has: page.locator(".fa-puzzle-piece") });

test.describe("Build a custom node from the chat", () => {
  let token: string;

  test.use({ viewport: { width: 1600, height: 900 } });

  test.beforeAll(async ({ request }) => {
    token = await getAuthToken(request);
    await deleteNode(request, token);
  });

  test.afterAll(async ({ request }) => {
    await deleteNode(request, token);
  });

  test("the offer opens the Node Designer, the request comes back as a card, Apply and Save write the node", async ({
    page,
    request,
  }) => {
    const { turns } = await stubAi(page);
    await start(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    const box = page.locator(".ai-assistant__textarea");
    await expect(box).toBeEnabled({ timeout: 15000 });
    await box.fill(REQUEST);
    await box.press("Enter");

    await expect(page.getByText("This sounds like a new custom node.")).toBeVisible();
    await expect(page.getByTestId("chat-node-answer")).toBeVisible();
    await page.getByTestId("chat-build-node").click();

    await expect(page).toHaveURL(/nodeDesigner/);
    await expect(nodeChip(page)).toContainText("New node", { timeout: 15000 });
    await expect(page.getByTestId("nd-review")).toBeVisible({ timeout: 15000 });
    expect(turns).toHaveLength(1);
    expect(turns[0].prompt).toBe(REQUEST);
    expect(turns[0].replaceable_test_inputs).toEqual([0]);
    // the first node turn of the draft may be offered nodes that exist, whatever the chat holds
    expect(turns[0].offer_matches).toBe(true);
    // the offer is answered, and the request is not typed twice
    await expect(page.getByTestId("chat-build-node")).toHaveCount(0);
    await expect(page.locator(".ai-message.is-user").filter({ hasText: REQUEST })).toHaveCount(1);

    await page.getByTestId("nd-apply").click();
    await expect(page.locator("#node-name")).toHaveValue(NODE_NAME);
    await expect(page.getByTestId("nd-applied")).toBeVisible();
    await expect(page.getByTestId("nd-undo")).toBeEnabled();
    await expect(nodeChip(page)).toContainText(NODE_NAME);
    await expect(nodeChip(page)).toContainText("Unsaved");

    await page.getByTestId("designer-save").click();
    await expect
      .poll(
        async () => {
          const response = await request.get(
            `${API_URL}/user_defined_components/get-custom-node/${NODE_FILE}`,
            { headers: authHeaders(token) },
          );
          return response.ok() ? await response.text() : "";
        },
        { timeout: 15000 },
      )
      .toContain("trim_chars");
  });

  test("Custom Nodes → Build with AI opens the designer on a new node with the chip", async ({
    page,
  }) => {
    const { turns } = await stubAi(page);
    await start(page, token, "#/main/catalog?tab=customNodes");
    await page.getByTestId("custom-nodes-build-ai").click();

    await expect(page).toHaveURL(/nodeDesigner/);
    await expect(page.getByTestId("assistant-dock")).toBeVisible();
    await expect(nodeChip(page)).toContainText("New node");
    await expect(nodeChip(page)).toContainText("New");
    await expect(page.locator(".ai-assistant__textarea")).toHaveAttribute(
      "placeholder",
      "What should this node do?",
    );
    await expect(page.locator(".ai-assistant__mode-select")).toHaveCount(0);
    expect(turns).toHaveLength(0);

    // a message here builds the node, with no router and no offer
    await page.locator(".ai-assistant__textarea").fill("trim the text");
    await page.locator(".ai-assistant__textarea").press("Enter");
    await expect(page.getByTestId("nd-review")).toBeVisible();
    expect(turns).toHaveLength(1);
    await expect(page.getByTestId("chat-build-node")).toHaveCount(0);
  });

  test("with unsaved designer work the question shows, and closing it changes nothing", async ({
    page,
  }) => {
    await stubAi(page);
    await start(page, token, "#/main/nodeDesigner");
    await page.locator("#node-name").fill("Unsaved work");

    await page.goto(`${BASE_URL}/#/main/catalog?tab=customNodes`);
    // the designer's own leave guard: leave, keeping the draft
    await page.getByRole("button", { name: "Leave" }).click();
    await expect(page.getByTestId("custom-nodes-build-ai")).toBeVisible({ timeout: 15000 });

    await page.getByTestId("custom-nodes-build-ai").click();
    const dialog = page.locator(".el-message-box");
    await expect(dialog).toContainText("unsaved work");
    await expect(dialog.getByRole("button", { name: "Discard and start new" })).toBeVisible();
    await expect(dialog.getByRole("button", { name: "Open the unsaved node" })).toBeVisible();
    await dialog.getByRole("button", { name: /Close/ }).click();

    await expect(dialog).toBeHidden();
    await expect(page).toHaveURL(/tab=customNodes/);
    await page.getByTestId("custom-nodes-new").click();
    await page
      .locator(".el-message-box")
      .getByRole("button", { name: "Open the unsaved node" })
      .click();
    await expect(page).toHaveURL(/nodeDesigner/);
    await expect(page.locator("#node-name")).toHaveValue("Unsaved work");
  });

  test("on a server with no flow open a node request is still offered, and other messages are not sorted", async ({
    page,
  }) => {
    await stubAi(page);
    // the browser takes the install for a server from core's mode
    await page.route(/\/health\/status(\?|$)/, async (route) => {
      const response = await route.fetch();
      await route.fulfill({ response, json: { ...(await response.json()), mode: "docker" } });
    });
    await page.route(/\/ai\/chat\/stream(\?|$)/, (route) => route.abort().catch(() => undefined));
    let sorted = 0;
    page.on("request", (r) => {
      if (/\/ai\/route(\?|$)/.test(r.url())) sorted += 1;
    });
    await start(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    const box = page.locator(".ai-assistant__textarea");
    await expect(box).toBeEnabled({ timeout: 15000 });

    const stream = page.waitForRequest(/\/ai\/chat\/stream(\?|$)/);
    await box.fill("what is a join?");
    await box.press("Enter");
    await stream;
    expect(sorted).toBe(0);

    await box.fill(REQUEST);
    await box.press("Enter");
    await expect(page.getByText("This sounds like a new custom node.")).toBeVisible();
    await expect(page.getByTestId("chat-build-node")).toBeVisible();
    expect(sorted).toBe(1);
  });

  test("with the node chip removed a build request is answered in writing and the page stays", async ({
    page,
  }) => {
    const { turns } = await stubAi(page);
    // registered last, so it answers before stubAi's route
    await page.route(/\/ai\/route(\?|$)/, (route) =>
      route
        .fulfill({
          json: {
            verdict: "agent",
            kind: "build",
            confidence: 0.95,
            reason: "a build request",
            latency_ms: 1,
            follow: false,
          },
        })
        .catch(() => undefined),
    );
    await page.route(/\/ai\/chat\/stream(\?|$)/, (route) => route.abort().catch(() => undefined));
    let created = 0;
    page.on("request", (r) => {
      if (/\/editor\/create_flow\//.test(r.url())) created += 1;
    });
    await start(page, token, "#/main/nodeDesigner");
    await page.locator("#node-name").fill("Holds a node");
    await page.getByTestId("topbar-assistant").click();
    await expect(nodeChip(page)).toContainText("Holds a node", { timeout: 15000 });
    await nodeChip(page).locator(".context-chip__remove").click();
    await expect(nodeChip(page)).toHaveCount(0);

    const stream = page.waitForRequest(/\/ai\/chat\/stream(\?|$)/);
    const box = page.locator(".ai-assistant__textarea");
    await box.fill("Can you create a step that uppercases all string values");
    await box.press("Enter");
    await stream;

    await expect(page).toHaveURL(/nodeDesigner/);
    expect(created).toBe(0);
    expect(turns).toHaveLength(0);
  });

  test("a request for another node asks first, and Start a new node answers it on a new draft", async ({
    page,
  }) => {
    const ANOTHER = "create another node that removes @ from a string";
    const { turns } = await stubAi(page, { newNodeFirst: true });
    await start(page, token, "#/main/nodeDesigner");
    await page.locator("#node-name").fill("Holds a node");
    await page.getByTestId("topbar-assistant").click();
    await expect(nodeChip(page)).toContainText("Holds a node", { timeout: 15000 });
    const box = page.locator(".ai-assistant__textarea");
    await box.fill(ANOTHER);
    await box.press("Enter");

    await expect(page.getByTestId("nd-start-another")).toBeVisible({ timeout: 15000 });
    await expect(page.getByTestId("nd-change-this")).toBeVisible();
    await expect(page.getByTestId("nd-apply")).toHaveCount(0);
    // the open node stays as it is
    await expect(page.locator("#node-name")).toHaveValue("Holds a node");
    expect(turns).toHaveLength(1);
    expect((turns[0].design as Json).node_name).toBe("Holds a node");

    await page.getByTestId("nd-start-another").click();
    await page
      .locator(".el-message-box")
      .getByRole("button", { name: "Discard and start new" })
      .click();

    await expect(nodeChip(page)).toContainText("New node", { timeout: 15000 });
    await expect(page.getByTestId("nd-review")).toBeVisible({ timeout: 15000 });
    expect(turns).toHaveLength(2);
    expect(turns[1].prompt).toBe(ANOTHER);
    expect(turns[1].file_name).toBeNull();
    expect(turns[1].change_this).toBeUndefined();
    const fresh = turns[1].design as Json & { sections: { components: Json[] }[] };
    expect(fresh.node_name).toBe("");
    expect(fresh.sections.every((section) => section.components.length === 0)).toBe(true);
    // the request is not typed twice, and the old card shows what was chosen
    await expect(page.locator(".ai-message.is-user").filter({ hasText: ANOTHER })).toHaveCount(1);
    await expect(page.getByTestId("nd-start-another")).toHaveCount(0);
    await expect(page.getByText("Started a new node.")).toBeVisible();
  });
  test("from the assistant's own window the offer opens the designer in the app window, and Apply and Undo change its draft", async ({
    page,
  }) => {
    const { turns } = await stubAi(page.context());
    await start(page, token, "#/main/home");
    await page.getByTestId("topbar-assistant").click();
    await expect(page.locator(".ai-assistant__textarea")).toBeEnabled({ timeout: 15000 });
    const opened = page.waitForEvent("popup");
    await page.getByTestId("assistant-dock").getByTestId("assistant-dock-popout").click();
    const popup = await opened;
    await popup.waitForLoadState("load");
    const ai = popup.getByTestId("ai-window");
    const box = ai.locator(".ai-assistant__textarea");
    await expect(box).toBeEnabled({ timeout: 20000 });
    await box.fill(REQUEST);
    await box.press("Enter");

    await expect(ai.getByText("This sounds like a new custom node.")).toBeVisible();
    await ai.getByTestId("chat-build-node").click();

    // the designer opens where the app is, and the request is answered in the assistant's window
    await expect(page).toHaveURL(/nodeDesigner/);
    await expect(nodeChip(popup)).toContainText("New node", { timeout: 15000 });
    await expect(ai.getByTestId("nd-review")).toBeVisible({ timeout: 15000 });
    expect(turns).toHaveLength(1);
    expect(turns[0].prompt).toBe(REQUEST);
    expect(turns[0].replaceable_test_inputs).toEqual([0]);
    await expect(ai.locator(".ai-message.is-user").filter({ hasText: REQUEST })).toHaveCount(1);

    await ai.getByTestId("nd-apply").click();
    await expect(page.locator("#node-name")).toHaveValue(NODE_NAME);
    await expect(ai.getByTestId("nd-applied")).toBeVisible();
    await expect(nodeChip(popup)).toContainText(NODE_NAME);

    // Undo takes the change back out of the app window's draft
    await expect(ai.getByTestId("nd-undo")).toBeEnabled();
    await ai.getByTestId("nd-undo").click();
    await expect(page.locator("#node-name")).toHaveValue("");
    await expect(ai.getByText("Undid the AI change.")).toBeVisible();

    // the designer's own Build with AI brings the assistant's window forward, and is not switched off
    await expect(page.getByTestId("designer-build-ai")).toBeEnabled();
  });
});
