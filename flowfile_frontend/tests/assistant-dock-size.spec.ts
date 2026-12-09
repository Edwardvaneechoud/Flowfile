import { mkdirSync } from "fs";
import { join } from "path";
import { expect, test, type Locator, type Page } from "@playwright/test";
import { BASE_URL, getAuthToken } from "./helpers/api";
import { dismissTutorial, login } from "./helpers/canvas";
import { seedCharts, type SeededCharts } from "./helpers/charts";

// The assistant panel docked, dragged wider, floating and docked again, on the Catalog with a table
// open. DOCK_SIZE_SCREENS=<dir> also saves a picture of each state there.

const SCREENS = process.env.DOCK_SIZE_SCREENS;

async function shoot(page: Page, name: string) {
  if (!SCREENS) return;
  mkdirSync(SCREENS, { recursive: true });
  // No focus or hover left to hold a tooltip open in the picture.
  await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
  await page.mouse.move(80, 880);
  await expect(page.locator(".el-popper.is-dark:visible")).toHaveCount(0);
  await page.screenshot({ path: join(SCREENS, `${name}.png`) });
}

async function box(locator: Locator) {
  const found = await locator.boundingBox();
  if (!found) throw new Error("not on screen");
  return found;
}

/** Drags from the middle of `locator` by `dx`, `dy` in small steps, like a hand would. */
async function drag(page: Page, locator: Locator, dx: number, dy: number, at?: { x: number }) {
  const b = await box(locator);
  const x = at ? b.x + at.x : b.x + b.width / 2;
  const y = b.y + b.height / 2;
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + dx, y + dy, { steps: 12 });
  await page.mouse.up();
}

test.describe("Assistant panel size and place", () => {
  let token: string;
  let seeded: SeededCharts | null = null;

  test.beforeAll(async ({ request }) => {
    token = await getAuthToken(request);
    seeded = await seedCharts(request, token, `dock size ${Date.now()}`);
  });

  test.afterAll(async ({ request }) => {
    await seeded?.cleanup(request);
  });

  test("drag it wider, keep the width, float it, move it, dock it back", async ({ page }) => {
    await page.setViewportSize({ width: 1600, height: 900 });
    await dismissTutorial(page);
    const catalog = `#/main/catalog?tab=catalog&tableId=${seeded!.tableId}`;
    await login(page, token, catalog);
    // The first navigation can land before the router listens for the hash; open the table again.
    await page.goto(`${BASE_URL}/${catalog}`);
    await page.waitForLoadState("load");
    await expect(page.locator(".catalog-detail")).toContainText(seeded!.tableName);

    const dock = page.getByTestId("assistant-dock");
    const pageArea = page.locator(".app-layout__page");
    await page.getByTestId("topbar-assistant").click();
    await expect(dock).toHaveAttribute("data-placement", "right");
    expect(Math.round((await box(dock)).width)).toBe(420);
    await shoot(page, "1-default-width");

    // The page-facing edge widens it, and the page narrows beside it instead of being covered.
    const room = (await box(pageArea)).width + (await box(dock)).width;
    await drag(page, page.getByTestId("assistant-dock-edge"), -300, 0);
    await expect.poll(async () => Math.round((await box(dock)).width)).toBe(720);
    const wide = await box(dock);
    const besideIt = await box(pageArea);
    expect(besideIt.x + besideIt.width).toBeLessThanOrEqual(wide.x + 1);
    expect(Math.round(besideIt.width + wide.width)).toBe(Math.round(room));
    await shoot(page, "2-dragged-wide");

    await page.reload();
    await page.waitForLoadState("load");
    await page.getByTestId("topbar-assistant").click();
    await expect(dock).toHaveAttribute("data-placement", "right");
    expect(Math.round((await box(dock)).width)).toBe(720);

    // Float: a window over the page, which gets its full width back.
    await page.getByRole("button", { name: "Float", exact: true }).click();
    await expect(dock).toHaveAttribute("data-placement", "floating");
    await expect.poll(async () => Math.round((await box(pageArea)).width)).toBe(Math.round(room));
    const lifted = await box(dock);

    // Moved by its header, clear of the page edges, so it stays floating.
    await drag(page, page.getByTestId("assistant-dock-header"), -200, 60, { x: 120 });
    await expect(dock).toHaveAttribute("data-placement", "floating");
    const moved = await box(dock);
    expect(Math.round(moved.x - lifted.x)).toBe(-200);
    expect(Math.round(moved.y - lifted.y)).toBe(60);
    expect(Math.round(moved.width)).toBe(Math.round(lifted.width));

    // Everything inside still answers: the tabs, the open table's chip, and Cmd/Ctrl+K.
    await page.getByTestId("assistant-mode-chat").click();
    await expect(page.getByTestId("assistant-mode-chat")).toHaveAttribute("aria-pressed", "true");
    await expect(page.getByTestId("assistant-chip").first()).toBeVisible();
    await page.getByTestId("assistant-mode-ask").click();
    await expect(page.getByTestId("assistant-mode-ask")).toHaveAttribute("aria-pressed", "true");
    await page.keyboard.press("Control+k");
    await expect(dock).toBeHidden();
    await page.keyboard.press("Control+k");
    await expect(dock).toHaveAttribute("data-placement", "floating");
    expect(await box(dock)).toEqual(moved);
    await shoot(page, "3-floating");

    // The same button docks it again, on the side it sits on, at the width it had there.
    await page.getByRole("button", { name: "Dock", exact: true }).click();
    await expect(dock).toHaveAttribute("data-placement", "right");
    await expect.poll(async () => Math.round((await box(dock)).width)).toBe(720);

    // A double-click on the edge gives back the default width.
    await page.getByTestId("assistant-dock-edge").dblclick();
    await expect.poll(async () => Math.round((await box(dock)).width)).toBe(420);
  });
});
