// E2E coverage for the Node Designer: WYSIWYG build -> dry-run test -> save ->
// palette placement, browse/edit round-trip with the dirty guard, and the
// Catalog "Custom Nodes" tab deep link.
//
// Prerequisites (same as web-flow.spec.ts — no webServer block in the config):
// 1. Start backend: poetry run flowfile_core AND poetry run flowfile_worker (dry-run executes in the worker)
// 2. Start frontend: npm run dev:web (from flowfile_frontend)
// 3. Run: npx playwright test tests/node-designer.spec.ts
// Not wired into make targets or CI yet — run explicitly.
import { test, expect, APIRequestContext, Locator, Page } from '@playwright/test';
import { dismissTutorial, openFlow } from './helpers/canvas';
import { createFlow, closeFlow } from './helpers/api';
import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

const BASE_URL = process.env.TEST_URL || 'http://localhost:8080';
const API_URL = process.env.API_URL || 'http://localhost:63578';

const NODE_NAME = 'E2E Upper';
const NODE_FILE = 'e2e_upper.py';
const NODE_CATEGORY = 'E2E Tools';

const REORDER_NODE_NAME = 'E2E Reorder';
const REORDER_NODE_FILE = 'e2e_reorder.py';

const PUBLISH_A_NAME = 'E2E Publish A';
const PUBLISH_A_FILE = 'e2e_publish_a.py';
const PUBLISH_B_NAME = 'E2E Publish B';
const PUBLISH_B_FILE = 'e2e_publish_b.py';

const JOIN_NODE_NAME = 'E2E Join';
const JOIN_NODE_FILE = 'e2e_join.py';

const README_PLACEHOLDER = /Markdown shown on your node/;

async function getAuthToken(request: APIRequestContext): Promise<string> {
  const tokenResponse = await request.post(`${API_URL}/auth/token`);
  if (!tokenResponse.ok()) {
    throw new Error(`Failed to get auth token: ${tokenResponse.status()}`);
  }
  const tokenData = await tokenResponse.json();
  return tokenData.access_token;
}

async function navigateWithAuth(page: Page, token: string, targetUrl: string) {
  await page.goto(targetUrl);
  await page.waitForLoadState('load');
  const expirationTime = Date.now() + 60 * 60 * 1000;
  await page.evaluate(
    ({ token, expiration }: { token: string; expiration: number }) => {
      localStorage.setItem('auth_token', token);
      localStorage.setItem('auth_token_expiration', expiration.toString());
      // A stale designer draft would trigger the restore banner and change the flow.
      Object.keys(localStorage)
        .filter((key) => key.startsWith('nodeDesigner.draft.'))
        .forEach((key) => localStorage.removeItem(key));
    },
    { token, expiration: expirationTime },
  );
  await page.reload();
  await page.waitForLoadState('load');
}

async function deleteNodeIfExists(request: APIRequestContext, token: string, file = NODE_FILE) {
  await request.delete(`${API_URL}/user_defined_components/delete-custom-node/${file}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
}

/** Group keys in the order the WYSIWYG canvas renders them. */
async function groupOrder(page: Page): Promise<string[]> {
  return page.locator('.section-header-name').allTextContents();
}

async function designerAction(page: Page, action: 'new' | 'browse' | 'publish' | 'view-code') {
  await page.getByTestId('designer-more').click();
  await page.getByTestId('designer-' + action).click();
}

/** Name + category + save, from a designer already open on a blank node. */
async function saveBlankNode(page: Page, name: string) {
  await page.locator('#node-name').fill(name);
  await page.locator('[data-testid="node-category-select"]').click();
  await page.locator('[data-testid="node-category-select"] input').fill(NODE_CATEGORY);
  await page.keyboard.press('Enter');
  await page.locator('[data-testid="designer-save"]').click();
  await expect(page).toHaveURL(/openFile=/);
}

/** Sets Number of inputs in the open node settings and commits it. */
async function setInputCount(page: Page, count: number) {
  const field = page.locator('#node-inputs');
  await field.fill(String(count));
  await field.press('Enter');
}

/** Replaces the selected port's sample table through Paste CSV. */
async function pasteSample(panel: Locator, csv: string) {
  await panel
    .getByRole('button', { name: /Paste CSV/i })
    .first()
    .click();
  await panel.locator('.csv-textarea').first().fill(csv);
  await panel.locator('.csv-apply').first().click();
}

async function cellValues(panel: Locator): Promise<string[]> {
  return panel
    .locator('.sample-grid .cell-input')
    .evaluateAll((cells) => cells.map((cell) => (cell as HTMLInputElement).value));
}

function rowsOf(output: { columns: { name: string }[]; rows: unknown[] }) {
  return output.rows.map((row) =>
    Array.isArray(row)
      ? Object.fromEntries(output.columns.map((col, i) => [col.name, row[i]]))
      : (row as Record<string, unknown>),
  );
}

/** Left and right insets of the workbench's edges, relative to the designer itself. */
async function paneEdges(page: Page) {
  return page.evaluate(() => {
    const rect = (el: Element | null | undefined) => {
      const r = el?.getBoundingClientRect();
      return r && r.width > 0 ? r : null;
    };
    const root = document.querySelector('.node-designer-container')!.getBoundingClientRect();
    const left = (el: Element | null | undefined) => {
      const r = rect(el);
      return r ? Math.round(r.left - root.left) : null;
    };
    const right = (el: Element | null | undefined) => {
      const r = rect(el);
      return r ? Math.round(root.right - r.right) : null;
    };
    // The folded settings rail sits right of the parts, so their ends are read against the centre.
    const centre = document.querySelector('.workbench .center')!.getBoundingClientRect();
    const end = (el: Element | null | undefined) => {
      const r = rect(el);
      return r ? Math.round(centre.right - r.right) : null;
    };
    const form = document.querySelector('[data-testid=pane-form]');
    const code = document.querySelector('[data-testid=pane-code]');
    const identity = [...document.querySelectorAll('.designer-header .identity > *')].find(rect);
    const edges: Record<string, number | null> = {
      width: Math.round(root.width),
      header: left(identity),
      save: right(document.querySelector('[data-testid=designer-save]')),
      result: left(document.querySelector('.dock-head h2')),
      resultEnd: end(document.querySelector('[data-testid=expand-result]')),
      heading: left(form?.querySelector('.pane-head > :first-child')),
      group: left(form?.querySelector('.listbox-wrapper')),
      addGroup: left(form?.querySelector('[data-testid=add-group-trailing]')),
      editorEnd: end(code?.querySelector('.code-editor-wrap')),
    };
    // With one pane showing, Code starts at the gutter too.
    if (!rect(form)) edges.editor = left(code?.querySelector('.code-editor-wrap'));
    return edges;
  });
}

/** Resizes the window until the designer itself is `width` px wide. */
async function setDesignerWidth(page: Page, width: number) {
  for (let attempt = 0; attempt < 4; attempt++) {
    const current = await page
      .locator('.node-designer-container')
      .evaluate((el) => el.getBoundingClientRect().width);
    if (Math.round(current) === width) return;
    const viewport = page.viewportSize()!;
    await page.setViewportSize({
      width: viewport.width + Math.floor(width - current),
      height: viewport.height,
    });
    // The side menu and the dock animate their width.
    await page.waitForTimeout(300);
  }
}

// The GET returns "" for both "no sidecar" and "empty tombstone", so only the file
// itself distinguishes them. Local-core runs only; skipped when the storage dir is
// somewhere this process cannot see (Docker).
const storageRoot = process.env.FLOWFILE_STORAGE_DIR || join(homedir(), '.flowfile');
const prepDirVisible = existsSync(join(storageRoot, 'user_defined_nodes'));
const readmeSidecar = (stem: string) =>
  join(storageRoot, 'user_defined_nodes', 'screenshots', stem, 'README.md');

async function readPublishReadme(
  request: APIRequestContext,
  token: string,
  stem: string,
): Promise<string> {
  const response = await request.get(`${API_URL}/community_nodes/readme/${stem}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  if (!response.ok()) return '';
  return (await response.json()).readme ?? '';
}

test.describe('Node Designer E2E', () => {
  let authToken: string;

  // Wide enough for Form and Code side by side with node settings docked.
  test.use({ viewport: { width: 1440, height: 900 } });

  test.beforeEach(async ({ page }) => {
    await dismissTutorial(page);
  });

  test.beforeAll(async ({ request }) => {
    authToken = await getAuthToken(request);
    await deleteNodeIfExists(request, authToken);
    for (const file of [PUBLISH_A_FILE, PUBLISH_B_FILE, REORDER_NODE_FILE, JOIN_NODE_FILE]) {
      await deleteNodeIfExists(request, authToken, file);
    }
  });

  test.afterAll(async ({ request }) => {
    await deleteNodeIfExists(request, authToken);
    for (const file of [PUBLISH_A_FILE, PUBLISH_B_FILE, REORDER_NODE_FILE, JOIN_NODE_FILE]) {
      await deleteNodeIfExists(request, authToken, file);
    }
  });

  test('a code-only file can still be edited as a full file', async ({ page }) => {
    await page.route('**/get-custom-node/custom.py', (route) =>
      route.fulfill({
        json: {
          file_name: 'custom.py',
          code: 'class HandwrittenNode: pass',
          parse_result: { mode: 'code_only', issues: [], designer_state: null },
        },
      }),
    );
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner?openFile=custom.py`);
    await expect(page.getByTestId('pane-code')).toBeVisible();
    await expect(page.getByTestId('pane-form')).toHaveCount(0);
    await expect(page.locator('.node-preview')).toHaveCount(0);
    await expect(page.locator('.code-editor-wrap .cm-content')).toContainText('HandwrittenNode');
    await expect(page.locator('.code-editor-wrap .signature-code')).toHaveCount(0);
  });

  test('restores a draft and guards a same-page file switch', async ({ page }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.locator('#node-name').fill('Still working');
    await expect
      .poll(() =>
        page.evaluate(() =>
          Object.keys(localStorage).some(
            (key) =>
              key.includes('nodeDesigner.draft.') &&
              localStorage.getItem(key)?.includes('Still working'),
          ),
        ),
      )
      .toBe(true);
    await page.reload();
    await page.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(page.locator('#node-name')).toHaveValue('Still working');
    await page.evaluate(() => {
      location.hash = '#/main/nodeDesigner?openFile=other.py';
    });
    await page.getByRole('button', { name: 'Stay' }).click();
    await expect(page.locator('#node-name')).toHaveValue('Still working');
    await expect(page).not.toHaveURL(/other\.py/);
  });

  test('previews the selected icon and live test columns with the assistant docked', async ({
    page,
  }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.getByTestId('topbar-assistant').click();
    // Beside the assistant there is room for one of Form and Code, and panels open over it.
    await expect(page.getByRole('tab', { name: 'Form' })).toHaveAttribute('aria-selected', 'true');
    await page.getByTestId('designer-settings').click();
    await page.locator('#node-name').fill('Trim text');
    await page.locator('.current-icon').click();
    const icon = page.getByAltText('data_cleansing.svg', { exact: true }).first();
    const url = await icon.getAttribute('src');
    expect(url).toBeTruthy();
    await icon.click();
    await expect(page.locator('.designer-header img')).toHaveAttribute('src', url!);
    await expect(page.locator('.node-preview .current img')).toHaveAttribute('src', url!);
    await page.getByRole('button', { name: 'Close node settings' }).click();

    await page.getByTestId('add-control-trigger').click();
    await page.getByTestId('add-control-ColumnSelector').click();
    await expect(page.locator('.control-inspector')).toBeVisible();
    await page.setViewportSize({ width: 1280, height: 800 });
    await page.getByRole('button', { name: 'Close control' }).click();
    await expect(page.locator('.inspector')).toBeHidden();
    await page.getByText('Preview', { exact: true }).click();
    await expect(page.getByTestId('add-control-trigger')).toBeHidden();

    // An input's table opens in the dock under the form, which stays where it was.
    const form = page.getByTestId('pane-form');
    await page.getByTestId('manual-input-0').click();
    const data = page.getByTestId('input-data-panel');
    await expect(data).toBeVisible();
    await expect(form).toBeVisible();
    await expect(page.locator('.inspector')).toBeHidden();
    // The one source is marked, and the table under it carries its name.
    await expect(page.getByTestId('manual-input-0')).toHaveAttribute('aria-current', 'true');
    await expect(page.getByTestId('manual-input-0')).toContainText('Test data');
    await expect(page.getByTestId('input-data-title')).toHaveText('Test data');
    await data.locator('.col-name-input').fill('city');
    await data.locator('.col-name-input').blur();
    await expect(
      page.getByRole('checkbox', { name: 'Save test setup with node' }),
    ).not.toBeChecked();
    await form.locator('.el-select').first().click();
    await expect(page.getByRole('option', { name: /^city/ })).toBeVisible();
    await page.keyboard.press('Escape');
    await page.getByTestId('designer-settings').click();
    await expect(page.locator('#node-name')).toBeFocused();
    await page.keyboard.press('Escape');
    await expect(page.getByTestId('designer-settings')).toBeFocused();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });

  test('escape steps back through panel, expanded part and selection', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 });
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.getByTestId('add-control-trigger').first().click();
    await page.getByTestId('add-control-TextInput').click();
    const title = page.locator('#node-designer-inspector-title');
    const settings = page.getByTestId('designer-settings');
    const nameField = page.locator('#node-name');
    const popover = page.getByTestId('props-popover');
    const selected = page.locator('.control-chrome.selected');

    // A selected control's properties float beside it, not in the node's settings panel.
    await expect(popover.getByRole('heading')).toHaveText('Control');
    await expect(popover.locator('.control-inspector')).toBeVisible();
    await expect(page.locator('.inspector')).toBeHidden();
    const control = (await selected.boundingBox())!;
    const beside = (await popover.boundingBox())!;
    expect(beside.x).toBeGreaterThanOrEqual(control.x + control.width);
    expect(Math.abs(beside.y - control.y)).toBeLessThan(80);
    // A press in the code puts them away; selecting the control brings them back.
    await page.locator('.code-editor-wrap .signature-code').click();
    await expect(popover).toBeHidden();
    await expect(selected).toHaveCount(1);
    await page.getByTestId('pane-form').locator('.component-item').first().click();
    await expect(popover).toBeVisible();

    // With room for one pane they sit under the control, and node settings open over both.
    await page.getByTestId('topbar-assistant').click();
    await expect(page.getByRole('tab', { name: 'Form' })).toBeVisible();
    // Any press outside the popover puts it away, the top bar's included.
    await expect(popover).toBeHidden();
    await page.getByTestId('pane-form').locator('.component-item').first().click();
    await expect(popover).toBeVisible();
    const under = (await popover.boundingBox())!;
    const narrow = (await selected.boundingBox())!;
    expect(under.y).toBeGreaterThanOrEqual(narrow.y + narrow.height);
    // Escape closes the popover and keeps the control selected.
    await page.keyboard.press('Escape');
    await expect(popover).toBeHidden();
    await expect(selected).toHaveCount(1);
    // Then node settings, then the selection, one step per press.
    await settings.click();
    await expect(title).toHaveText('Node settings');
    await expect(nameField).toBeFocused();
    await page.keyboard.press('Escape');
    await expect(page.locator('.inspector')).toBeHidden();
    await expect(settings).toBeFocused();
    await expect(selected).toHaveCount(1);
    await page.keyboard.press('Escape');
    await expect(selected).toHaveCount(0);

    // From Preview, with the keyboard.
    await page.getByText('Preview', { exact: true }).click();
    await settings.focus();
    await page.keyboard.press('Enter');
    await expect(nameField).toBeFocused();
    await page.keyboard.press('Escape');
    await expect(page.locator('.inspector')).toBeHidden();
    await expect(page.getByRole('radio', { name: 'Preview' })).toBeChecked();

    // With room for one pane, settings open over Code and leave it showing.
    await page.getByRole('tab', { name: 'Code' }).click();
    await settings.click();
    await expect(nameField).toBeFocused();
    await expect(page.getByTestId('pane-code')).toBeVisible();
    await page.getByRole('button', { name: 'Close node settings' }).click();
    await expect(settings).toBeFocused();
    await expect(page.getByPlaceholder(/Ask a question/)).toBeInViewport();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );

    // Side by side: the port count opens Inputs & outputs, and a part can take the whole room.
    await page.getByTestId('topbar-assistant').click();
    await expect(page.getByRole('tab', { name: 'Code' })).toHaveCount(0);
    // The folded panel is a labelled rail; the header's button shows and hides it too.
    const rail = page.getByTestId('settings-rail');
    await expect(rail).toContainText('Node settings');
    await rail.click();
    await expect(nameField).toBeFocused();
    await expect(settings).toHaveAttribute('aria-pressed', 'true');
    await expect(rail).toBeHidden();
    await settings.click();
    await expect(page.locator('.inspector')).toBeHidden();
    await expect(settings).toHaveAttribute('aria-pressed', 'false');
    await expect(rail).toBeVisible();
    await page.getByTestId('designer-ports').click();
    await expect(page.locator('#node-inputs')).toBeFocused();
    await page.keyboard.press('Escape');
    await expect(page.getByTestId('designer-ports')).toBeFocused();
    await page.getByTestId('expand-code').click();
    await expect(page.getByTestId('pane-form')).toBeHidden();
    await expect(page.locator('.node-preview')).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(page.getByTestId('pane-form')).toBeVisible();
    await page.getByTestId('expand-result').click();
    await expect(page.getByTestId('pane-code')).toBeHidden();
    await expect(page.getByTestId('result-dock')).toContainText('No results yet');
    await page.keyboard.press('Escape');
    await expect(page.getByTestId('pane-code')).toBeVisible();
  });

  test('every part starts and ends on the same gutter', async ({ page }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.locator('#node-name').fill('Edges');
    await page.keyboard.press('Escape');
    // A new node's empty form says it is optional and offers nothing but controls.
    await expect(page.getByTestId('form-optional')).toContainText('Optional');
    await expect(page.getByRole('button', { name: 'Open existing node' })).toHaveCount(0);
    const check = async (width: number, gutter: number) => {
      await setDesignerWidth(page, width);
      const tabs = page.getByRole('tab', { name: 'Code' });
      const panes = (await tabs.count()) ? ['Form', 'Code'] : [null];
      for (const pane of panes) {
        if (pane) await page.getByRole('tab', { name: pane }).click();
        const edges = await paneEdges(page);
        for (const [edge, inset] of Object.entries(edges)) {
          if (edge === 'width' || inset === null) continue;
          expect(
            Math.abs(inset - gutter),
            `${edge} with ${pane ?? 'both'}: ${JSON.stringify(edges)}`,
          ).toBeLessThan(2);
        }
      }
    };
    await check(1100, 16);
    await page.getByTestId('topbar-menu-toggle').click();
    await page.waitForTimeout(300);
    await check(1100, 16);
    await check(860, 16);
    await check(820, 16);
    await check(819, 12);
    await page.getByTestId('topbar-assistant').click();
    await check(640, 12);
    // Move to the left lives in the dock header's panel menu.
    await page.getByTestId('assistant-dock-more').click();
    await page.getByTestId('assistant-dock-side').click();
    await expect(page.getByTestId('assistant-dock')).toHaveAttribute('data-placement', 'left');
    await check(639, 12);
    await check(900, 16);

    // The side panel's heading, fields and close button share one inset.
    await page.getByTestId('designer-settings').click();
    const inset = await page.locator('.inspector').evaluate((aside) => {
      const box = aside.getBoundingClientRect();
      const field = aside.querySelector('#node-name')!.getBoundingClientRect();
      const heading = aside.querySelector('.inspector-head h2')!.getBoundingClientRect();
      const close = aside.querySelector('.close-inspector')!.getBoundingClientRect();
      return [
        heading.left - box.left,
        field.left - box.left,
        box.right - close.right,
        box.right - field.right,
      ];
    });
    for (const value of inset) expect(Math.abs(value - 12)).toBeLessThanOrEqual(2);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });

  test('each input has its own source and test table, sent in port order', async ({
    page,
    request,
  }) => {
    await page.setViewportSize({ width: 1680, height: 900 });
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.locator('#node-name').fill(JOIN_NODE_NAME);
    await page.locator('[data-testid="node-category-select"]').click();
    await page.locator('[data-testid="node-category-select"] input').fill(NODE_CATEGORY);
    await page.keyboard.press('Enter');

    await page.getByTestId('designer-ports').click();
    await expect(page.locator('#node-inputs')).toBeFocused();
    await setInputCount(page, 2);
    await page.getByPlaceholder('input 0').fill('Orders');
    await page.getByPlaceholder('input 1').fill('Customers');
    await page.getByRole('button', { name: 'Close node settings' }).click();

    const orders = page.getByTestId('manual-input-0');
    const customers = page.getByTestId('manual-input-1');
    const data = page.getByTestId('input-data-panel');
    await expect(orders).toContainText('Orders');
    await expect(customers).toContainText('Customers');

    // An input opens its table in the dock, left of the output; Form and Code stay in place.
    await expect(page.getByTestId('result-toggle')).toHaveAttribute('aria-expanded', 'false');
    await customers.click();
    await expect(data).toBeVisible();
    const tables = await data.boundingBox();
    const out = await page.getByTestId('output-panel').boundingBox();
    expect(tables!.x + tables!.width).toBeLessThanOrEqual(out!.x);
    await expect(page.getByTestId('pane-form')).toBeVisible();
    await expect(page.getByTestId('pane-code')).toBeVisible();
    await expect(customers).toHaveAttribute('aria-current', 'true');
    await expect(page.getByTestId('input-data-title')).toContainText('Customers');
    await pasteSample(data, 'customer_id,name\n7,Ada');
    await orders.click();
    await pasteSample(data, 'customer_id,amount\n7,40\n8,12');
    await expect(orders).toContainText('2 rows · 2 columns');
    await expect(customers).toContainText('1 row · 2 columns');

    await customers.click();
    await data.locator('.sample-grid .cell-input').nth(1).fill('Grace');
    await page.getByTestId('result-toggle').click();
    await expect(data).toBeHidden();
    await customers.click();
    await expect(data.locator('.sample-grid .cell-input').nth(1)).toHaveValue('Grace');
    await data.getByRole('tab', { name: /Orders/ }).click();
    await expect(orders).toHaveAttribute('aria-current', 'true');
    expect(await cellValues(data)).toEqual(['7', '40', '8', '12']);
    await data.getByRole('tab', { name: /Orders/ }).focus();
    await page.keyboard.press('ArrowRight');
    await expect(data.getByRole('tab', { name: /Customers/ })).toBeFocused();
    await expect(customers).toHaveAttribute('aria-current', 'true');
    expect(await cellValues(data)).toEqual(['7', 'Grace']);

    await page.locator('.code-editor-wrap .cm-content').click();
    const mod = process.platform === 'darwin' ? 'Meta' : 'Control';
    await page.keyboard.press(`${mod}+A`);
    await page.keyboard.type(
      '    return inputs[0].join(inputs[1], on="customer_id", how="left", maintain_order="left")',
    );

    const runs: any[] = [];
    page.on('request', (r) => {
      if (r.method() === 'POST' && r.url().includes('/dry-run')) runs.push(r.postDataJSON());
    });
    const output = page.getByTestId('preview-output-0');
    const dock = page.getByTestId('result-dock');
    await expect(output).toContainText('Not run yet');
    // The run shortcut works from inside the editor.
    const responded = page.waitForResponse((r) => r.url().includes('/dry-run'));
    await page.keyboard.press(`${mod}+Enter`);
    const result = await (await responded).json();
    expect(runs).toHaveLength(1);
    expect(runs[0].sample_inputs).toEqual([
      {
        columns: [
          { name: 'customer_id', data_type: 'Int64' },
          { name: 'amount', data_type: 'Int64' },
        ],
        data: [
          [7, 8],
          [40, 12],
        ],
      },
      {
        columns: [
          { name: 'customer_id', data_type: 'Int64' },
          { name: 'name', data_type: 'String' },
        ],
        data: [[7], ['Grace']],
      },
    ]);
    expect(result.success).toBe(true);
    const names = Object.fromEntries(
      rowsOf(result.outputs[0]).map((row) => [row.customer_id, row.name]),
    );
    expect(names).toEqual({ 7: 'Grace', 8: null });
    await expect(dock.getByTestId('result-cell-name-0')).toHaveText('Grace');
    await expect(page.getByTestId('result-status')).toHaveText('2 rows · 3 columns');
    await expect(output).toContainText('2 rows · 3 columns');
    await expect(page.locator('.code-editor-wrap .cm-content')).toContainText('maintain_order');

    // Saved with examples, both tables come back in port order.
    await dock.getByRole('checkbox', { name: 'Save test setup with node' }).check();
    await page.getByTestId('designer-save').click();
    await expect(page).toHaveURL(new RegExp(`openFile=${JOIN_NODE_FILE}`));
    await navigateWithAuth(
      page,
      authToken,
      `${BASE_URL}/#/main/nodeDesigner?openFile=${JOIN_NODE_FILE}`,
    );
    await expect(page.locator('#node-name')).toHaveValue(JOIN_NODE_NAME, { timeout: 15000 });
    await expect(orders).toContainText('2 rows · 2 columns');
    await orders.click();
    expect(await cellValues(data)).toEqual(['7', '40', '8', '12']);
    await customers.click();
    expect(await cellValues(data)).toEqual(['7', 'Grace']);

    // Cancelling a reduction keeps both ports; confirming selects the nearest one left.
    await page.getByTestId('designer-ports').click();
    await setInputCount(page, 1);
    const confirm = page.locator('.el-message-box');
    await expect(confirm).toContainText('Customers');
    await confirm.getByRole('button', { name: 'Keep input' }).click();
    await expect(page.locator('#node-inputs')).toHaveValue('2');
    await expect(page.getByPlaceholder('input 1')).toHaveValue('Customers');
    await customers.click();
    expect(await cellValues(data)).toEqual(['7', 'Grace']);

    // Without examples the saved file holds neither dataset.
    await dock.getByRole('checkbox', { name: 'Save test setup with node' }).uncheck();
    await page.getByTestId('designer-save').click();
    await expect(page.locator('.dirty')).toHaveCount(0);
    const saved = await request.get(
      `${API_URL}/user_defined_components/get-custom-node/${JOIN_NODE_FILE}`,
      { headers: { Authorization: `Bearer ${authToken}` } },
    );
    const savedCode: string = (await saved.json()).code;
    expect(savedCode).toContain('Customers');
    for (const value of ['Grace', 'Ada', '"amount"']) expect(savedCode).not.toContain(value);

    await page.getByTestId('designer-ports').click();
    await setInputCount(page, 1);
    await confirm.getByRole('button', { name: 'Remove input' }).click();
    await expect(page.locator('#node-inputs')).toHaveValue('1');
    await expect(customers).toHaveCount(0);
    await orders.click();
    expect(await cellValues(data)).toEqual(['7', '40', '8', '12']);
  });

  test('ten inputs keep one source each in a scrollable list', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 });
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await page.getByTestId('designer-ports').click();
    await setInputCount(page, 10);
    await page.getByPlaceholder('input 3').fill('Orders');
    await page.getByPlaceholder('input 4').fill('Orders');
    await page.getByPlaceholder('input 9').fill('A very long input name that has to be truncated');
    await page.keyboard.press('Escape');

    const sources = page.locator('[data-testid^="manual-input-"]');
    await expect(sources).toHaveCount(10);
    await expect(page.getByTestId('manual-input-0')).toContainText('Input 0');
    await expect(page.getByTestId('manual-input-3')).toContainText('Orders (3)');
    await expect(page.getByTestId('manual-input-4')).toContainText('Orders (4)');
    await expect(page.getByTestId('manual-input-9')).toHaveAttribute(
      'title',
      'Input 9: A very long input name that has to be truncated',
    );
    const list = page.locator('.node-preview .sources');
    expect(await list.evaluate((el) => el.scrollHeight > el.clientHeight)).toBe(true);
    await expect(page.locator('.node-preview .current')).toBeInViewport();
    // Every input and the output has a handle on the node; only sources in view draw an edge.
    await expect(page.locator('.node-preview .handle')).toHaveCount(11);
    const drawn = await page.locator('.node-preview .edge').count();
    expect(drawn).toBeGreaterThan(1);
    expect(drawn).toBeLessThan(11);

    // Each output is a node of its own, fed from its own handle.
    await page.getByTestId('designer-ports').click();
    await page.locator('#node-outputs').fill('2');
    await page.locator('#node-outputs').press('Enter');
    await page.keyboard.press('Escape');
    await expect(page.locator('[data-testid^="preview-output-"]')).toHaveCount(2);
    await expect(page.getByTestId('preview-output-1')).toContainText('Not run yet');
    await expect(page.locator('.node-preview .handle')).toHaveCount(12);
    const card = await page.locator('.node-preview .current').boundingBox();
    expect(card!.height).toBeLessThanOrEqual(200);

    await page.getByTestId('manual-input-9').click();
    const data = page.getByTestId('input-data-panel');
    await expect(data.getByRole('tab', { name: /A very long input name/ })).toHaveAttribute(
      'aria-selected',
      'true',
    );
    await expect(page.getByTestId('pane-form')).toBeVisible();
    await expect(page.getByTestId('manual-input-9')).toHaveAttribute('aria-current', 'true');
    await expect(page.getByTestId('manual-input-9')).toBeInViewport();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });

  test('build a node visually, dry-run it, save it, and find it in the palette', async ({
    page,
    request,
  }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);

    // Identity: name + created-on-the-fly category.
    await page.locator('#node-name').fill(NODE_NAME);
    await page.locator('[data-testid="node-category-select"]').click();
    await page.locator('[data-testid="node-category-select"] input').fill(NODE_CATEGORY);
    await page.keyboard.press('Enter');

    // WYSIWYG form: add a TextInput control to the seeded Settings group.
    await page.locator('[data-testid="add-control-trigger"]').first().click();
    await page.locator('[data-testid="add-control-TextInput"]').click();
    await page.keyboard.press('Escape');

    // Code: body-only editor under the read-only signature header, beside the form.
    await expect(page.locator('.code-editor-wrap .signature-code')).toContainText('def process');
    const editor = page.locator('.code-editor-wrap .cm-content');
    await editor.click();
    await page.keyboard.press(process.platform === 'darwin' ? 'Meta+A' : 'Control+A');
    await page.keyboard.type(
      '    return inputs[0].with_columns(pl.col("name").str.to_uppercase().alias("upper"))',
    );

    // Test data for the input, then run and read the result in the dock.
    await page.getByTestId('manual-input-0').click();
    const data = page.getByTestId('input-data-panel');
    await pasteSample(data, 'name\nalice\nbob');
    // Run test is in the header and on the result bar, where the result shows.
    await expect(page.getByTestId('test-run')).toBeEnabled();
    const dock = page.getByTestId('result-dock');
    await dock.getByRole('button', { name: 'Run test' }).click();
    await expect(dock.locator('[data-testid="dry-run-results"]')).toBeVisible({ timeout: 60000 });
    await expect(dock.locator('[data-testid="result-cell-upper-0"]')).toHaveText(/ALICE/);

    // The node opens its settings form, as on a flow's canvas; a press outside closes it.
    const node = page.getByTestId('preview-node');
    const preview = page.getByTestId('node-form-popover');
    await node.click();
    await expect(preview.getByRole('heading')).toHaveText('Settings preview');
    await expect(preview.locator('input').first()).toBeVisible();
    await expect(node).toHaveAttribute('aria-expanded', 'true');
    const above = (await preview.boundingBox())!;
    const card = (await node.boundingBox())!;
    expect(above.y + above.height).toBeLessThanOrEqual(card.y);
    await page.locator('.code-editor-wrap .signature-code').click();
    await expect(preview).toBeHidden();
    await node.click();
    await expect(preview).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(preview).toBeHidden();

    // With the test expanded the node sits at the top, so the form opens under it, whole.
    await page.getByTestId('expand-result').click();
    await node.click();
    await expect(preview.getByRole('heading')).toBeInViewport();
    const raised = (await node.boundingBox())!;
    const under = (await preview.boundingBox())!;
    expect(under.y).toBeGreaterThanOrEqual(raised.y + raised.height);
    await page.keyboard.press('Escape');
    await expect(preview).toBeHidden();
    await page.getByTestId('expand-result').click();
    await expect(page.getByTestId('pane-code')).toBeVisible();

    // Save and verify backend registration + palette group.
    await page.locator('[data-testid="designer-save"]').click();
    await expect
      .poll(
        async () => {
          const response = await request.get(
            `${API_URL}/user_defined_components/list-custom-nodes`,
            { headers: { Authorization: `Bearer ${authToken}` } },
          );
          if (!response.ok()) return [];
          const nodes = await response.json();
          return nodes
            .filter((node: any) => node.node_name === NODE_NAME)
            .map((node: any) => node.node_category);
        },
        { timeout: 15000 },
      )
      .toContain(NODE_CATEGORY);

    const nodeListResponse = await request.get(`${API_URL}/node_list`, {
      headers: { Authorization: `Bearer ${authToken}` },
    });
    expect(nodeListResponse.ok()).toBeTruthy();
    const templates = await nodeListResponse.json();
    const template = templates.find((t: any) => t.item === 'e2e_upper');
    expect(template).toBeTruthy();
    expect(template.node_group).toBe('e2e_tools');
    expect(template.node_group_label).toBe(NODE_CATEGORY);

    // Palette shows the dynamic category group with the node inside.
    const name = 'Palette ' + Date.now();
    const flowId = await createFlow(request, authToken, name);
    try {
      await openFlow(page, authToken, flowId, name);
      const group = page.getByText(NODE_CATEGORY, { exact: true }).first();
      await expect(group).toBeVisible({ timeout: 15000 });
      const category = page.locator('[data-tutorial-category="e2e_tools"]');
      if (!(await category.locator('.category-content').isVisible())) await group.click();
      await expect(category.locator('[data-tutorial-node="e2e_upper"]')).toBeVisible();
    } finally {
      await closeFlow(request, authToken, flowId);
    }
  });

  test('browse -> edit restores state and dirty changes trigger the leave guard', async ({
    page,
  }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);

    await designerAction(page, 'browse');
    await page.locator(`[data-testid="node-edit-${NODE_FILE}"]`).click();

    await expect(page.locator('#node-name')).toHaveValue(NODE_NAME, { timeout: 15000 });

    await page.locator('#node-name').fill(`${NODE_NAME} edited`);
    await designerAction(page, 'new');
    // ElMessageBox confirm guards the unsaved changes.
    const guard = page.locator('.el-message-box');
    await expect(guard).toBeVisible();
    await expect(guard).toContainText(/unsaved/i);
    await guard.getByRole('button', { name: 'Stay' }).click();
    await expect(page.locator('#node-name')).toHaveValue(`${NODE_NAME} edited`);
  });

  test('the custom node list on the left opens saved nodes and folds away', async ({ page }) => {
    await page.setViewportSize({ width: 1680, height: 900 });
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    const row = page.getByTestId(`library-node-${NODE_FILE}`);
    await expect(row).toBeVisible({ timeout: 15000 });
    const list = await page.locator('.node-library').boundingBox();
    const designer = await page.locator('.node-designer-container').boundingBox();
    expect(list!.x + list!.width).toBeLessThanOrEqual(designer!.x + 1);
    await row.click();
    await expect(page.locator('#node-name')).toHaveValue(NODE_NAME, { timeout: 15000 });
    await expect(row).toHaveAttribute('aria-current', 'page');

    await page.locator('#node-name').fill(`${NODE_NAME} edited`);
    await page.getByTestId('library-new').click();
    const guard = page.locator('.el-message-box');
    await expect(guard).toContainText(/unsaved/i);
    await guard.getByRole('button', { name: 'Stay' }).click();
    await expect(page.locator('#node-name')).toHaveValue(`${NODE_NAME} edited`);

    // Folding it is remembered.
    await page.getByRole('button', { name: 'Hide custom nodes' }).click();
    await expect(row).toBeHidden();
    await expect(page.getByTestId('library-show')).toBeFocused();
    expect(
      await page.evaluate(() => localStorage.getItem('flowfile.nodeDesigner.library.v1')),
    ).toBe('closed');
    await page.getByTestId('library-show').click();
    await expect(row).toBeVisible();
    await expect(page.getByRole('textbox', { name: 'Search custom nodes' })).toBeFocused();

    // A narrow designer keeps the rail and opens the list over the page.
    await page.setViewportSize({ width: 1024, height: 768 });
    await expect(row).toBeHidden();
    // The side menu folds at this width and animates.
    await page.waitForTimeout(400);
    const width = await page.locator('.node-designer-container').evaluate((el) => el.clientWidth);
    await page.getByTestId('library-show').click();
    await expect(row).toBeVisible();
    expect(await page.locator('.node-designer-container').evaluate((el) => el.clientWidth)).toBe(
      width,
    );
    await page.keyboard.press('Escape');
    await expect(row).toBeHidden();
    await expect(page.getByTestId('library-show')).toBeFocused();
    await page.setViewportSize({ width: 1680, height: 900 });
    await expect(row).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
      true,
    );
  });

  // Reordering is only real if it survives codegen -> save -> AST parse -> reload.
  test('groups reorder and the new order survives a save/reopen round trip', async ({ page }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);

    await page.locator('#node-name').fill(REORDER_NODE_NAME);
    await page.locator('[data-testid="node-category-select"]').click();
    await page.locator('[data-testid="node-category-select"] input').fill(NODE_CATEGORY);
    await page.keyboard.press('Enter');

    await page.locator('[data-testid="add-group-trailing"]').click();
    await expect.poll(() => groupOrder(page)).toEqual(['settings', 'section_2']);

    // Move the second group above the seeded one.
    await page.locator('[data-testid="group-up-section_2"]').click();
    await expect.poll(() => groupOrder(page)).toEqual(['section_2', 'settings']);

    await page.locator('[data-testid="designer-save"]').click();

    // Reopen from disk: the order now has to come back out of the generated Python.
    await navigateWithAuth(
      page,
      authToken,
      `${BASE_URL}/#/main/nodeDesigner?openFile=${REORDER_NODE_FILE}`,
    );
    await expect(page.locator('#node-name')).toHaveValue(REORDER_NODE_NAME, { timeout: 15000 });
    await expect
      .poll(() => groupOrder(page), { timeout: 15000 })
      .toEqual(['section_2', 'settings']);
  });

  // The publish modal never unmounts, so switching nodes inside one page session is the
  // only way this shows up — a reload would empty its memory and hide the bug.
  test('publish modal loads the README of the node it was opened for', async ({
    page,
    request,
  }) => {
    // Fresh page per node: "New" would trip the unsaved-changes guard, which is not
    // what this test is about.
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await saveBlankNode(page, PUBLISH_A_NAME);
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/nodeDesigner`);
    await saveBlankNode(page, PUBLISH_B_NAME);

    // Give A a README through the modal and let the debounced autosave land.
    await designerAction(page, 'browse');
    await page.locator(`[data-testid="node-edit-${PUBLISH_A_FILE}"]`).click();
    await expect(page.locator('#node-name')).toHaveValue(PUBLISH_A_NAME, { timeout: 15000 });
    await designerAction(page, 'publish');
    await expect(page.locator('.el-dialog')).toBeVisible({ timeout: 15000 });
    await page.getByPlaceholder(README_PLACEHOLDER).first().fill('# Node A readme');
    await expect
      .poll(() => readPublishReadme(request, authToken, 'e2e_publish_a'), { timeout: 15000 })
      .toContain('# Node A readme');
    await page.keyboard.press('Escape');

    // Switch to B without reloading, then open its publish modal.
    await designerAction(page, 'browse');
    await page.locator(`[data-testid="node-edit-${PUBLISH_B_FILE}"]`).click();
    await expect(page.locator('#node-name')).toHaveValue(PUBLISH_B_NAME, { timeout: 15000 });
    await designerAction(page, 'publish');
    await expect(page.locator('.el-dialog')).toBeVisible({ timeout: 15000 });

    // B's own (empty) README, not A's text.
    await expect(page.getByPlaceholder(README_PLACEHOLDER).first()).toHaveValue('');
    await page.waitForTimeout(2000); // outlast the 800ms autosave debounce
    await page.keyboard.press('Escape');

    expect(await readPublishReadme(request, authToken, 'e2e_publish_b')).toBe('');
    expect(await readPublishReadme(request, authToken, 'e2e_publish_a')).toContain(
      '# Node A readme',
    );

    // And the reset must not have persisted itself as an empty sidecar: that tombstone
    // permanently suppresses the registry README prefill for community installs.
    if (prepDirVisible) {
      expect(existsSync(readmeSidecar('e2e_publish_b'))).toBeFalsy();
    }
  });

  test('catalog Custom Nodes tab lists the node and deep-links into the designer', async ({
    page,
  }) => {
    await navigateWithAuth(page, authToken, `${BASE_URL}/#/main/catalog?tab=customNodes`);

    const row = page.getByText(NODE_NAME, { exact: true }).first();
    await expect(row).toBeVisible({ timeout: 15000 });

    await page
      .getByTestId('catalog-node-' + NODE_FILE)
      .getByRole('button', { name: /Open/ })
      .click();
    await expect(page).toHaveURL(new RegExp(`openFile=${NODE_FILE}`));
    await expect(page.locator('#node-name')).toHaveValue(NODE_NAME, { timeout: 15000 });
  });
});
