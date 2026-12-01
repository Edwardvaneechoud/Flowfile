// @vitest-environment happy-dom
// The Consumers panel with a remote catalog listed: each consumer says where it is kept, a new one goes where Kept in
// says, and a remote consumer's drawer asks for no flows and gives a new key an expiry. Both places are offered
// whatever this install's sharing is, and a tree refresh keeps the place picked.
import { createApp, defineComponent, h, inject, provide, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { element, settle } from "../../__fixtures__/mount";
import type { ApiConsumer } from "../../api/apiConsumers.api";

const { api, catalog, sharing } = await vi.hoisted(async () => {
  const { reactive } = await import("vue");
  return {
    api: {
      listConsumers: vi.fn(),
      createConsumer: vi.fn(),
      listAvailableEndpoints: vi.fn(),
      listGrantedEndpoints: vi.fn(),
      listKeys: vi.fn(),
      createKey: vi.fn(),
    },
    catalog: reactive({ tree: [] as { source: string; place: string }[] }),
    sharing: { enabled: true },
  };
});

vi.mock("../../api/apiConsumers.api", () => ({ ApiConsumersApi: api }));
vi.mock("../../api/deltaSharing.api", () => ({
  DeltaSharingApi: {
    status: vi.fn(async () => ({ enabled: sharing.enabled, endpoint: null })),
    sharesOfConsumer: vi.fn(async () => []),
  },
}));
vi.mock("../../stores/catalog-store", () => ({ useCatalogStore: () => catalog }));
vi.mock("element-plus", () => ({
  ElMessage: { success: vi.fn(), error: vi.fn() },
  ElMessageBox: { prompt: vi.fn(async () => ({ value: "partner" })) },
}));

import ApiConsumersPanel from "./ApiConsumersPanel.vue";

const ROWS = Symbol("rows");
const table = defineComponent({
  props: { data: { type: Array, default: () => [] } },
  setup(props, { slots }) {
    provide(ROWS, () => props.data);
    return () => h("div", slots.default?.());
  },
});
const column = defineComponent({
  setup(_, { slots }) {
    const rows = inject<() => unknown[]>(ROWS, () => []);
    return () =>
      h(
        "div",
        rows().map((row) => slots.default?.({ row })),
      );
  },
});
const picks: Record<string, unknown> = {};
const select: FunctionalComponent = (_, { attrs, slots }) => {
  const id = String(attrs["data-testid"]);
  return h("div", { "data-testid": id, "data-value": JSON.stringify(attrs.modelValue) }, [
    h("button", {
      "data-pick": id,
      onClick: () => (attrs["onUpdate:modelValue"] as (v: unknown) => void)(picks[id]),
    }),
    slots.default?.(),
  ]);
};
select.inheritAttrs = false;
const input: FunctionalComponent = (_, { attrs }) =>
  h("input", {
    placeholder: attrs.placeholder,
    value: attrs.modelValue,
    onInput: (e: Event) =>
      (attrs["onUpdate:modelValue"] as (v: string) => void)((e.target as HTMLInputElement).value),
  });
input.inheritAttrs = false;

const stubs: Record<string, unknown> = {
  "el-table": table,
  "el-table-column": column,
  "el-drawer": element("section"),
  "el-card": element("div"),
  "el-input": input,
  "el-button": element("button"),
  "el-select": select,
  "el-option": element("span"),
  "el-switch": element("span"),
};

let host: HTMLElement;

async function mountPanel() {
  host = document.createElement("div");
  document.body.appendChild(host);
  const app = createApp(ApiConsumersPanel);
  for (const [name, stub] of Object.entries(stubs)) app.component(name, stub as never);
  app.directive("loading", {});
  onTestFinished(() => {
    app.unmount();
    host.remove();
  });
  app.mount(host);
  await settle();
}

async function click(label: string, index = 0) {
  Array.from(host.querySelectorAll("button"))
    .filter((b) => b.textContent?.trim() === label)
    [index].click();
  await settle();
}

const consumer = (id: number) => ({ id, name: `c${id}`, enabled: true }) as ApiConsumer;
const KEPT_IN = "api-consumer-kept-in";
const keptInOptions = () =>
  Array.from(host.querySelectorAll(`[data-testid="${KEPT_IN}"] span[value]`)).map((o) =>
    o.getAttribute("value"),
  );
const keptIn = () =>
  JSON.parse(
    host.querySelector(`[data-testid="${KEPT_IN}"]`)?.getAttribute("data-value") ?? "null",
  );

async function pickKeptIn(value: string) {
  picks[KEPT_IN] = value;
  (host.querySelector(`[data-pick="${KEPT_IN}"]`) as HTMLButtonElement).click();
  await settle();
}

async function createNamed(name: string) {
  const field = host.querySelector('input[placeholder^="Name"]') as HTMLInputElement;
  field.value = name;
  field.dispatchEvent(new Event("input"));
  await settle();
  await click("Create");
}

describe("ApiConsumersPanel", () => {
  beforeEach(() => {
    for (const fn of Object.values(api)) fn.mockReset();
    sharing.enabled = true;
    api.createConsumer.mockResolvedValue(consumer(-22));
    catalog.tree = [
      { source: "local", place: "On this computer" },
      { source: "hub", place: "Acme" },
    ];
    api.listConsumers.mockResolvedValue([consumer(5), consumer(-21)]);
    api.listKeys.mockResolvedValue([]);
    api.createKey.mockResolvedValue({ api_key: "ffk_x" });
  });

  it("asks a remote consumer for its keys only, and gives a new key the remote expiry", async () => {
    await mountPanel();
    const places = host.querySelectorAll('[data-testid="api-consumer-place"]');
    expect(Array.from(places).map((p) => p.textContent?.trim())).toEqual([
      "On this computer",
      "Acme",
    ]);
    await click("Manage", 1);
    expect(api.listAvailableEndpoints).not.toHaveBeenCalled();
    expect(api.listGrantedEndpoints).not.toHaveBeenCalled();
    expect(api.listKeys).toHaveBeenCalledWith(-21);

    expect(host.textContent).not.toContain("Granted flows");
    expect(host.querySelector('[data-testid="api-consumer-key-expiry"]')?.textContent).toContain(
      "expires after 90 days",
    );
    await click("Create key");
    const [id, name, expiresAt] = api.createKey.mock.calls[0];
    expect([id, name]).toEqual([-21, "partner"]);
    const days = (Date.parse(expiresAt) - Date.now()) / (24 * 3600 * 1000);
    expect(Math.round(days)).toBe(90);
  });

  it("asks a consumer of this install for its flows and gives its key no expiry", async () => {
    api.listAvailableEndpoints.mockResolvedValue([]);
    api.listGrantedEndpoints.mockResolvedValue([]);
    await mountPanel();
    await click("Manage", 0);
    expect(host.textContent).toContain("Granted flows");
    expect(host.querySelector('[data-testid="api-consumer-key-expiry"]')).toBeNull();
    await click("Create key");
    expect(api.listAvailableEndpoints).toHaveBeenCalledWith(5);
    expect(api.createKey).toHaveBeenCalledWith(5, "partner", undefined);
  });

  it("offers both places with this install's sharing off, the remote first, and makes one here", async () => {
    sharing.enabled = false;
    await mountPanel();
    expect(keptInOptions()).toEqual(["hub", "local"]);
    expect(keptIn()).toBe("hub");
    await pickKeptIn("local");
    await createNamed("partner");
    expect(api.createConsumer).toHaveBeenCalledWith(
      { name: "partner", description: null },
      "local",
    );
  });

  it("keeps the place picked when the catalog tree is refreshed", async () => {
    await mountPanel();
    await pickKeptIn("hub");
    catalog.tree = catalog.tree.map((n) => ({ ...n }));
    await settle();
    expect(keptIn()).toBe("hub");
    await createNamed("partner");
    expect(api.createConsumer).toHaveBeenCalledWith({ name: "partner", description: null }, "hub");
  });
});
