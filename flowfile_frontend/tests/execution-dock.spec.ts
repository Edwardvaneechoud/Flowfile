import { APIRequestContext, expect, Page, test } from "@playwright/test";
import {
  API_URL,
  authHeaders,
  closeFlow,
  createFlow,
  getAuthToken,
  lastRunStart,
  waitForRun,
} from "./helpers/api";
import { clickRun, minimizePalette, openFlow } from "./helpers/canvas";
import { buildSalaryFlow, postEditor } from "./helpers/flows";

/**
 * The bottom dock (Results · Data · Logs) keeps a run's outcome and its error in view: the failed
 * node's row opens in place in Results, a red node keeps its error, a run never takes the open tab
 * away, and the dock header carries the outcome on every tab.
 */

/** Development mode keeps every node's data for the preview. */
async function useDevelopmentMode(request: APIRequestContext, token: string, flowId: number) {
  const headers = authHeaders(token);
  const settings = await request.get(`${API_URL}/flow_settings?flow_id=${flowId}`, { headers });
  expect(settings.ok()).toBe(true);
  await postEditor(
    request,
    token,
    "/flow_settings",
    {},
    { ...(await settings.json()), execution_mode: "Development" },
  );
}

/** The salary flow plus a formula (node 3) that reads a misspelled column, in Development mode. */
async function buildFailingFlow(request: APIRequestContext, token: string, flowId: number) {
  await buildSalaryFlow(request, token, flowId);
  await useDevelopmentMode(request, token, flowId);
  await postEditor(request, token, "/editor/add_node/", {
    flow_id: flowId,
    node_id: 3,
    node_type: "formula",
    pos_x: 700,
    pos_y: 200,
  });
  await postEditor(
    request,
    token,
    "/editor/connect_node/",
    { flow_id: flowId },
    {
      input_connection: { node_id: 3, connection_class: "input-0" },
      output_connection: { node_id: 2, connection_class: "output-0" },
    },
  );
  await postEditor(
    request,
    token,
    "/update_settings/",
    { node_type: "formula" },
    {
      flow_id: flowId,
      node_id: 3,
      depending_on_id: 2,
      functions: [{ field: { name: "adjusted", data_type: "Auto" }, function: "[salry] + 1" }],
    },
  );
}

const dockTab = (page: Page, label: string) =>
  page.locator("#bottomDock .dragitem-tab", { hasText: label });

test("a formula failure stays visible through logs, an upstream preview, edits and a rerun", async ({
  page,
  request,
}) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const token = await getAuthToken(request);
  const name = "dock_formula_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildFailingFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    const failed = await waitForRun(request, token, flowId, before);
    expect(failed.success).toBe(false);

    // Results opens with the outcome on top and the failed row open in place.
    const dock = page.locator("#bottomDock");
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    const headline = dock.locator(".run-summary--headline");
    await expect(headline).toContainText("Flow stopped at", { timeout: 12000 });
    await expect(dock.locator(".dock-status .run-summary")).toContainText("Stopped at");
    const row = dock.locator('.results [data-node-row="3"]');
    await expect(row).toHaveClass(/tone-failed/);
    await expect(row).toHaveClass(/open/);
    const card = row.locator(".execution-strip");
    await expect(card).toContainText("salry", { timeout: 12000 });
    await expect(card.getByRole("button", { name: "Fix with AI" })).toBeVisible();
    await expect(dock.locator(".results")).not.toContainText("#3");
    const widget = await page.locator(".layout-widget-wrapper").boundingBox();
    expect(widget!.y + widget!.height).toBeLessThanOrEqual((await dock.boundingBox())!.y);

    // The dock is wide enough for the log beside Results; View logs targets node 3's error there.
    const log = dock.locator("#dock-log-pane");
    await expect(log).toBeVisible();
    const viewport = page.locator(".vue-flow__transformationpane");
    const beforeLocate = await viewport.getAttribute("style");
    await card.getByRole("button", { name: "View logs" }).click();
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(log.locator(".log-target")).toContainText("Showing");
    const line = log.locator(".log-lines .line.targeted.error").first();
    await expect(line).toBeVisible();
    await expect(card).toBeVisible();
    expect((await card.boundingBox())!.x).toBeLessThan((await line.boundingBox())!.x);
    const only = log.getByRole("checkbox", { name: /Only lines from/ });
    await expect(only).toBeChecked();
    await expect(log.locator(".log-lines .line:not(.targeted)")).toHaveCount(0);

    // Hiding the log beside Results keeps the target for the Logs tab's next visit.
    await dock.getByTestId("dock-beside-logs").click();
    await expect(log).toBeHidden();
    await expect(card).toBeVisible();
    await dock.getByTestId("dock-beside-logs").click();
    await expect(only).toBeChecked();
    await line.locator(".node-link").click();
    await expect(page.locator("#rightDrawer")).toBeHidden();
    await expect(page.locator('.vue-flow__node[data-id="3"]')).toHaveClass(/selected/);
    await expect(viewport).toHaveAttribute("style", beforeLocate!);

    // Showing the same node again pulses it, though it is already selected.
    await line.locator(".node-link").click();
    await expect(page.locator('.vue-flow__node[data-id="3"] .locate-ring')).toBeVisible();

    // View input previews node 2 beside the failure, which stays on Results.
    await card.getByRole("button", { name: "View input" }).click();
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    const table = dock.locator(".table-container");
    await expect(table).toHaveAttribute("data-node-id", "2");
    const preview = dock.locator(".dp-status-bar");
    await expect(preview).toContainText("3 of 3 rows");
    await expect(card).toContainText("salry");
    await expect(dock.locator(".dock-status .run-summary")).toContainText("Stopped at");

    // Clicking the red node opens its settings and brings its error back on Results.
    await page.locator('.vue-flow__node[data-id="3"]').click();
    await expect(page.locator("#rightDrawer")).toBeVisible();
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(card).toBeVisible();
    await expect(card).toContainText("salry");

    await card.getByRole("button", { name: "Edit settings" }).click();
    const expression = page.locator("#rightDrawer .entry-editor .cm-content");
    await expect(expression).toContainText("salry");
    await expression.click();
    await page.keyboard.press("ControlOrMeta+a");
    await page.keyboard.insertText("[salary] + 1");
    await expect(expression).toHaveText("[salary] + 1");
    await expect(page.locator("#rightDrawer")).toBeVisible();
    await expect(card).toContainText("salry");

    // A rerun while Data is shown stays on Data; the dock header carries the outcome.
    await dockTab(page, "Data").click();
    await expect(preview).toBeVisible();
    await clickRun(page);
    const fixed = await waitForRun(request, token, flowId, failed.start_time);
    expect(fixed.success).toBe(true);
    await expect(dockTab(page, "Data")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator(".dock-status .run-summary")).toContainText("Flow finished");
    await expect(dock.locator(".dock-status .run-summary")).toHaveClass(/tone-success/);
    await expect(dock.locator(".execution-strip")).toHaveCount(0);
    await expect(page.locator(".el-notification", { hasText: "Flow finished" })).toHaveCount(0);
    await dockTab(page, "Results").click();
    await expect(headline).toContainText("Flow finished");
    await expect(dock.locator(".results")).not.toContainText("Previous run");
    await expect(dock.locator('.results [data-node-row="3"]')).toHaveClass(/tone-success/);
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("a run that fails while Data is shown keeps the data and reports the failure", async ({
  page,
  request,
}) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const token = await getAuthToken(request);
  const name = "dock_beside_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildFailingFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const dock = page.locator("#bottomDock");
    await page.locator('.vue-flow__node[data-id="1"]').dblclick();
    await expect(dockTab(page, "Data")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator(".table-container")).toHaveAttribute("data-node-id", "1");

    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    const failed = await waitForRun(request, token, flowId, before);
    expect(failed.success).toBe(false);

    await expect(dockTab(page, "Data")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator(".dock-status .run-summary")).toContainText("Stopped at", {
      timeout: 12000,
    });
    // A node that succeeded shows its data full width, with no failure pane beside it.
    await expect(dock.locator(".side-pane--compact")).toHaveCount(0);
    await expect(dock.locator(".table-container")).toHaveAttribute("data-node-id", "1");
    // The failure toast says where the flow stopped and opens Results on that failure.
    const toast = page.locator(".el-notification", { hasText: "Flow stopped at" }).first();
    await expect(toast).toBeVisible();
    await toast.click();
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator('.results [data-node-row="3"]')).toHaveClass(/open/);

    // With the dock closed, a click on the red node opens it on that failure, as its tooltip says.
    await dock.locator('.minimal-button[title="Minimize"]').first().click();
    await expect(dock).toBeHidden();
    await page.locator(".vue-flow__pane").click({ position: { x: 40, y: 40 } });
    await expect(page.locator("#rightDrawer")).toBeHidden();
    await page.locator('.vue-flow__node[data-id="3"]').click();
    await expect(page.locator("#rightDrawer")).toBeVisible();
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator('.results [data-node-row="3"] .execution-strip')).toBeVisible();
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("the open dock follows single clicks, the closed dock waits for a double-click", async ({
  page,
  request,
}) => {
  const token = await getAuthToken(request);
  const name = "dock_selection_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildSalaryFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const input = page.locator('.vue-flow__node[data-id="1"]');
    const filter = page.locator('.vue-flow__node[data-id="2"]');
    const dock = page.locator("#bottomDock");
    await input.click();
    await expect(page.locator("#rightDrawer")).toBeVisible();
    await expect(dock).toBeHidden();
    await input.dblclick();
    const table = dock.locator(".table-container");
    await expect(table).toHaveAttribute("data-node-id", "1");
    await filter.click();
    await expect(table).toHaveAttribute("data-node-id", "2");
    const fetch = table.getByRole("button", { name: "Fetch data" });
    await expect(fetch).toBeInViewport();
    await fetch.click();
    await expect(table.locator(".dp-status-bar")).toContainText("3 of 3 rows", { timeout: 15000 });
    // A fetch is not a flow run: the dock header has no run to report.
    await expect(dock.locator(".dock-status .run-summary")).toHaveCount(0);
    await input.click();
    await expect(table).toHaveAttribute("data-node-id", "1");
    await expect(dockTab(page, "Data")).toHaveAttribute("aria-pressed", "true");

    // Run Now from a node's menu shows that node's data, not an empty Results tab.
    await dockTab(page, "Results").click();
    await filter.click({ button: "right" });
    await page.getByText("Run Now", { exact: true }).click();
    await expect(dockTab(page, "Data")).toHaveAttribute("aria-pressed", "true");
    await expect(table).toHaveAttribute("data-node-id", "2");
    await expect(table.locator(".dp-status-bar")).toContainText("rows", { timeout: 15000 });
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("a wide Results tab shows a node's data or the log beside it", async ({ page, request }) => {
  await page.setViewportSize({ width: 1600, height: 900 });
  const token = await getAuthToken(request);
  const name = "dock_beside_data_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildSalaryFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const dock = page.locator("#bottomDock");
    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    await waitForRun(request, token, flowId, before);
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator("#dock-log-pane")).toBeVisible();

    // A canvas click previews the node beside Results; the run stays in view.
    await page.locator('.vue-flow__node[data-id="1"]').click();
    await expect(dock.locator("#dock-data-pane")).toBeVisible();
    await expect(dock.locator("#dock-data-pane .table-container")).toHaveAttribute(
      "data-node-id",
      "1",
    );
    await expect(dockTab(page, "Results")).toHaveAttribute("aria-pressed", "true");
    await expect(dock.locator(".results")).toBeVisible();
    await expect(dock.getByTestId("dock-beside-data")).toHaveAttribute("aria-pressed", "true");

    // The Logs button swaps the side pane back to the log; pressing it again closes the pane.
    await dock.getByTestId("dock-beside-logs").click();
    await expect(dock.locator("#dock-log-pane")).toBeVisible();
    await expect(dock.locator("#dock-data-pane")).toBeHidden();
    await dock.getByTestId("dock-beside-logs").click();
    await expect(dock.locator("#dock-log-pane")).toBeHidden();
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("Full table shows a node's data over the canvas and goes back to Results", async ({
  page,
  request,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const token = await getAuthToken(request);
  const name = "dock_full_table_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildSalaryFlow(request, token, flowId);
    await useDevelopmentMode(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    await waitForRun(request, token, flowId, before);
    const dock = page.locator("#bottomDock");
    const table = dock.locator("#dock-data-pane");
    const results = dock.locator(".results");
    const button = dock.getByTestId("dock-full-table");
    await expect(button).toHaveCount(0);

    const row = dock.locator('.results [data-node-row="1"]');
    await row.locator(".row-head").click();
    await row
      .locator(".row-actions")
      .getByRole("button", { name: /Preview data/ })
      .click();
    await expect(table.locator(".dp-counts")).toBeVisible();
    const small = (await table.boundingBox())!;

    await button.click();
    await expect(results).toBeHidden();
    await expect(button).toContainText("Exit full table");
    const canvas = (await page.locator("main").last().boundingBox())!;
    await expect
      .poll(async () => (await table.boundingBox())!.width)
      .toBeGreaterThan(canvas.width - 10);
    expect((await table.boundingBox())!.height).toBeGreaterThan(small.height * 2);
    await expect(table.locator(".dp-counts")).toBeVisible();

    await button.click();
    await expect(results).toBeVisible();
    await expect(table).toBeVisible();
    await expect.poll(async () => (await table.boundingBox())!.width).toBeCloseTo(small.width, 0);
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("only a saved change asks for a rerun, and settings open out of a full-screen dock", async ({
  page,
  request,
}) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const token = await getAuthToken(request);
  const name = "dock_changed_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildSalaryFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    const first = await waitForRun(request, token, flowId, before);
    const dock = page.locator("#bottomDock");
    const changed = dock.getByText("You changed settings after this run.");

    // Full screen: the row's Open settings brings the drawer in view.
    await dock.locator("[data-tooltip-text='Toggle Full Screen']").click();
    const row = dock.locator('.results [data-node-row="2"]');
    await row.locator(".row-head").click();
    await row
      .locator(".row-actions")
      .getByRole("button", { name: /Open settings/ })
      .click();
    const value = page.locator('#rightDrawer input[type="text"]:visible').last();
    await value.click();
    await expect(value).toBeFocused();
    await expect(changed).toHaveCount(0);

    await value.fill("80000");
    await page.locator("#rightDrawer").getByRole("button", { name: "Apply" }).click();
    await expect(changed).toBeVisible();
    await dock.getByRole("button", { name: "Run again" }).click();
    await waitForRun(request, token, flowId, first.start_time);
    await expect(changed).toHaveCount(0);
    await expect(dock.locator(".dock-status .run-summary")).toContainText("Flow finished");
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("a failure toast clicked on another page opens the failure in the designer", async ({
  page,
  request,
}) => {
  const token = await getAuthToken(request);
  const name = "dock_elsewhere_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildFailingFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await clickRun(page);
    await page.locator('nav a[href="#/main/home"]').click();
    const toast = page.locator(".el-notification", { hasText: "Flow stopped at" }).first();
    await expect(toast).toBeVisible({ timeout: 15000 });
    await expect(page).toHaveURL(/#\/main\/home/);
    await toast.click();
    await expect(page).toHaveURL(/#\/main\/designer/);
    await expect(page.locator('#bottomDock .results [data-node-row="3"]')).toHaveClass(/open/);
    await expect(page.locator("#bottomDock .execution-strip")).toBeInViewport();
  } finally {
    await closeFlow(request, token, flowId);
  }
});

test("the log shows only the nodes picked, and keeps them over a rerun", async ({
  page,
  request,
}) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const token = await getAuthToken(request);
  const name = "dock_log_filter_" + Date.now();
  const flowId = await createFlow(request, token, name);
  try {
    await buildFailingFlow(request, token, flowId);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    const before = await lastRunStart(request, token, flowId);
    await clickRun(page);
    const first = await waitForRun(request, token, flowId, before);
    await dockTab(page, "Logs").click();

    const dock = page.locator("#bottomDock");
    const lines = dock.locator(".log-lines .line");
    await expect(dock.locator(".log-lines .run-separator")).toContainText("Run started: 3 nodes");
    await expect(lines.last()).toContainText("2 nodes succeeded, 1 failed");
    const all = await lines.count();

    // Two nodes from the menu, the first by keyboard; each row names one of them.
    const menu = page.getByTestId("log-node-filter-menu");
    await dock.getByTestId("log-node-filter").focus();
    await page.keyboard.press("Enter");
    await expect(menu.getByRole("checkbox").first()).toBeFocused();
    await page.keyboard.press("Tab");
    await page.keyboard.press("Tab");
    await page.keyboard.press("Space");
    await expect(menu.getByRole("checkbox", { name: "(#2)" })).toBeChecked();
    await menu.locator("label", { hasText: "(#3)" }).click();
    await expect(dock.getByTestId("log-node-filter")).toContainText("2 picked");
    await expect.poll(() => lines.count()).toBeLessThan(all);
    for (const row of await lines.all())
      await expect(row.locator(".source")).toContainText(/#[23]\)/);

    // Only its errors, then the pick outlives a rerun while the error filter does not.
    await menu.locator("label", { hasText: "(#2)" }).click();
    await page.keyboard.press("Escape");
    await expect(menu).toBeHidden();
    await dock.getByRole("button", { name: "1 error" }).click();
    await expect(lines).toHaveCount(1);
    await expect(lines.first()).toContainText("salry");
    await clickRun(page);
    await waitForRun(request, token, flowId, first.start_time);
    await expect(dock.getByTestId("log-node-filter")).toContainText("(#3)");
    await expect.poll(() => lines.count()).toBeGreaterThan(1);
    for (const row of await lines.all()) await expect(row.locator(".source")).toContainText("(#3)");
    await expect(page.locator('.vue-flow__node[data-id="3"]')).toBeVisible();
  } finally {
    await closeFlow(request, token, flowId);
  }
});
