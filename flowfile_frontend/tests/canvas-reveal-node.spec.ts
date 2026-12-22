import { test, expect, Locator, Page } from "@playwright/test";

import { closeFlow, createFlow, getAuthToken } from "./helpers/api";
import { dismissTutorial, minimizePalette, openFlow } from "./helpers/canvas";
import { postEditor } from "./helpers/flows";

/**
 * When Settings or the Data dock opens over the node it was opened for, the canvas slides the
 * node back into view once the click is over, so the node can be double-clicked for its data.
 *
 * Prerequisites (web mode):
 *   1. Backend: `poetry run flowfile_core` (port 63578, or API_URL)
 *   2. Frontend: `npm run dev:web` (port 8080, or TEST_URL)
 *   3. Run: `npx playwright test tests/canvas-reveal-node.spec.ts`
 */

type Box = { x: number; y: number; width: number; height: number };

const node = (page: Page, id: string) => page.locator(`.vue-flow__node[data-id="${id}"]`);

const boxOf = async (locator: Locator): Promise<Box> => {
  const box = await locator.boundingBox();
  if (!box) throw new Error("element has no box");
  return box;
};

const overlaps = (a: Box, b: Box) =>
  a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;

test.use({ viewport: { width: 1400, height: 800 } });

test.describe("Canvas reveals the node a panel opens over", () => {
  let token: string;
  let flowId: number;

  test.beforeEach(async ({ page, request }) => {
    token = await getAuthToken(request);
    const name = `reveal_node_${Date.now()}`;
    flowId = await createFlow(request, token, name);
    // Node 1 stays clear of every panel, node 2 sits where Settings opens, node 3 where the Data dock does.
    for (const [id, x, y] of [
      [1, 300, 150],
      [2, 1000, 150],
      [3, 300, 620],
    ]) {
      await postEditor(request, token, "/editor/add_node/", {
        flow_id: flowId,
        node_id: id,
        node_type: "manual_input",
        pos_x: x,
        pos_y: y,
      });
    }
    await dismissTutorial(page);
    await openFlow(page, token, flowId, name);
    await minimizePalette(page);
    await expect(page.locator(".vue-flow__node")).toHaveCount(3);
  });

  test.afterEach(async ({ request }) => {
    await closeFlow(request, token, flowId);
  });

  test("a click slides the node out from under Settings, then a double-click opens its data", async ({
    page,
  }) => {
    const settings = page.locator("#rightDrawer");
    await node(page, "2").click();
    await expect(settings).toBeVisible();
    await expect(page.locator("#bottomDock")).toBeHidden();
    expect(overlaps(await boxOf(node(page, "2")), await boxOf(settings))).toBe(true);

    await expect
      .poll(async () => overlaps(await boxOf(node(page, "2")), await boxOf(settings)))
      .toBe(false);
    const revealed = await boxOf(node(page, "2"));
    expect(revealed.x + revealed.width).toBeLessThanOrEqual((await boxOf(settings)).x);

    await node(page, "2").dblclick();
    const dock = page.locator("#bottomDock");
    await expect(dock).toBeVisible();
    await expect(settings).toBeVisible();
    await page.waitForTimeout(800);
    expect(overlaps(await boxOf(node(page, "2")), await boxOf(settings))).toBe(false);
    expect(overlaps(await boxOf(node(page, "2")), await boxOf(dock))).toBe(false);
  });

  test("a double-click slides a node the Data dock covers up", async ({ page }) => {
    await node(page, "3").dblclick();
    const dock = page.locator("#bottomDock");
    await expect(dock).toBeVisible();
    expect(overlaps(await boxOf(node(page, "3")), await boxOf(dock))).toBe(true);

    await expect
      .poll(async () => overlaps(await boxOf(node(page, "3")), await boxOf(dock)))
      .toBe(false);
    expect(overlaps(await boxOf(node(page, "3")), await boxOf(page.locator("#rightDrawer")))).toBe(
      false,
    );
  });

  test("a node no panel covers does not move", async ({ page }) => {
    const viewport = page.locator(".vue-flow__transformationpane");
    const before = await viewport.getAttribute("style");
    await node(page, "1").click();
    await expect(page.locator("#rightDrawer")).toBeVisible();
    await page.waitForTimeout(800);
    expect(await viewport.getAttribute("style")).toBe(before);
  });
});
