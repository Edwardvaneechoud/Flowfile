// The side menu and the top bar: one labelled row per page, folding to one icon per section.
//
// Prerequisites (no webServer block in the config):
// 1. Backend: poetry run flowfile_core (port 63578)
// 2. Frontend: npm run dev:web (or the preview server, TEST_URL=http://localhost:4173)
// 3. Run: npx playwright test tests/sidebar.spec.ts
import { test, expect, Page } from "@playwright/test";

import { getAuthToken } from "./helpers/api";
import { login } from "./helpers/canvas";

const rail = (page: Page) => page.locator(".app-rail");
const row = (page: Page, key: string) => page.locator(`[data-testid="rail-${key}"]`);
const section = (page: Page, key: string) => page.locator(`[data-testid="rail-section-${key}"]`);
const toggle = (page: Page) => page.locator('[data-testid="topbar-menu-toggle"]');

async function openHome(page: Page, token: string) {
  await login(page, token, "#/main/home");
  await row(page, "home").waitFor();
}

test.describe("side menu", () => {
  let token: string;

  test.beforeAll(async ({ request }) => {
    token = await getAuthToken(request);
  });

  test("a row opens its page and is the one marked current", async ({ page }) => {
    await openHome(page, token);
    await expect(row(page, "home")).toHaveAttribute("aria-current", "page");

    await row(page, "sql").click();
    await expect(page).toHaveURL(/#\/main\/catalog\?tab=sql/);
    await expect(row(page, "sql")).toHaveAttribute("aria-current", "page");
    await expect(page.locator('.app-rail__item[aria-current="page"]')).toHaveCount(1);

    await row(page, "connections").click();
    await expect(page).toHaveURL(/#\/main\/connections\?tab=overview/);
    await expect(row(page, "connections")).toHaveAttribute("aria-current", "page");
  });

  test("the Catalog row stays lit on Favorites, which has no row of its own", async ({ page }) => {
    await login(page, token, "#/main/catalog?tab=favorites");
    await expect(row(page, "catalog")).toHaveAttribute("aria-current", "page");
  });

  test("Compute and Preferences open one page with a tab bar each", async ({ page }) => {
    await openHome(page, token);
    const tabs = page.locator(".settings-tab");

    await row(page, "compute").click();
    await expect(page).toHaveURL(/#\/main\/compute\?tab=kernels/);
    await expect(tabs.filter({ hasText: "Python Kernels" })).toBeVisible();
    await expect(tabs.filter({ hasText: "Privacy" })).toHaveCount(0);

    await row(page, "preferences").click();
    await expect(row(page, "preferences")).toHaveAttribute("aria-current", "page");
    await expect(tabs.filter({ hasText: "Privacy" })).toBeVisible();
    await expect(tabs.filter({ hasText: "Python Kernels" })).toHaveCount(0);
  });

  test("the top bar folds the menu to one icon per section, and a reload keeps the choice", async ({
    page,
  }) => {
    await openHome(page, token);
    const open = (await rail(page).boundingBox())!.width;
    await expect(row(page, "designer").locator(".app-rail__label")).toBeVisible();

    await toggle(page).click();
    await expect(rail(page)).toHaveClass(/is-collapsed/);
    await expect.poll(async () => (await rail(page).boundingBox())!.width).toBeLessThan(open / 2);
    await expect(page.locator(".app-rail__item")).toHaveCount(6);

    await row(page, "designer").hover();
    await expect(page.getByRole("tooltip", { name: "Designer" })).toBeVisible();

    await page.reload();
    await row(page, "home").waitFor();
    await expect(rail(page)).toHaveClass(/is-collapsed/);

    await toggle(page).click();
    await expect(rail(page)).not.toHaveClass(/is-collapsed/);
  });

  test("a folded section lists its pages, and its icon opens the first", async ({ page }) => {
    await openHome(page, token);
    await toggle(page).click();

    await section(page, "catalog").hover();
    const menu = page.locator(".app-rail-flyout:visible");
    await expect(menu.locator(".app-rail-flyout__row")).toHaveText([
      "Catalog",
      "SQL",
      "Notebook",
      "Dashboards",
    ]);
    await menu.locator('[data-testid="rail-sql"]').click();
    await expect(page).toHaveURL(/#\/main\/catalog\?tab=sql/);
    await expect(section(page, "catalog")).toHaveClass(/is-active/);

    await section(page, "settings").click();
    await expect(page).toHaveURL(/#\/main\/connections\?tab=overview/);
    await expect(section(page, "settings")).toHaveClass(/is-active/);
    await expect(page.locator(".app-rail__item.is-active")).toHaveCount(1);

    await toggle(page).click();
  });

  test("the menu's edge drags it wider, narrower and down to icons", async ({ page }) => {
    // Wide enough that the window does not cap the menu under its own maximum.
    await page.setViewportSize({ width: 1440, height: 900 });
    await openHome(page, token);
    const width = async () => Math.round((await rail(page).boundingBox())!.width);
    const dragTo = async (x: number) => {
      const edge = (await page.locator('[data-testid="rail-resizer"]').boundingBox())!;
      await page.mouse.move(edge.x + edge.width / 2, 400);
      await page.mouse.down();
      await page.mouse.move(x, 400, { steps: 6 });
      await page.mouse.up();
    };

    await dragTo(250);
    await expect.poll(width).toBe(250);
    await page.reload();
    await row(page, "home").waitFor();
    await expect.poll(width).toBe(250);

    await dragTo(900);
    await expect.poll(width).toBe(320);
    await dragTo(120);
    await expect.poll(width).toBe(144);

    await dragTo(60);
    await expect(rail(page)).toHaveClass(/is-collapsed/);
    await dragTo(200);
    await expect(rail(page)).not.toHaveClass(/is-collapsed/);
    await expect.poll(width).toBe(200);

    await page.locator('[data-testid="rail-resizer"]').dblclick();
    await expect.poll(width).toBe(168);
  });

  test("a narrow window gets the icons, with no toggle and no edge to drag", async ({ page }) => {
    await page.setViewportSize({ width: 1100, height: 720 });
    await openHome(page, token);
    await expect(rail(page)).toHaveClass(/is-collapsed/);
    await expect(toggle(page)).toHaveCount(0);
    await expect(page.locator('[data-testid="rail-resizer"]')).toHaveCount(0);
  });

  test("a phone-width window keeps the menu off the page until the top bar opens it", async ({
    page,
  }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await openHome(page, token);
    await expect(rail(page)).not.toBeInViewport();
    expect((await page.locator(".app-layout__page").boundingBox())!.width).toBe(390);

    await toggle(page).click();
    await expect(rail(page)).toBeInViewport();
    await expect(row(page, "sql").locator(".app-rail__label")).toBeVisible();

    await row(page, "sql").click();
    await expect(page).toHaveURL(/#\/main\/catalog\?tab=sql/);
    await expect(rail(page)).not.toBeInViewport();
  });

  test("the top bar's search opens the search palette", async ({ page }) => {
    await openHome(page, token);
    await page.locator('[data-testid="topbar-search"]').click();
    await expect(page.locator('[data-testid="global-search"]')).toBeVisible();
  });
});
