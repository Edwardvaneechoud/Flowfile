// @vitest-environment happy-dom
// The Delta Sharing panel's drawer: a multi-table add that finishes after the drawer moved to another share, or was
// opened again, leaves that drawer's share and picks alone. With a remote catalog listed, each share says where it is
// kept, a new one goes where Kept in says, and a remote share offers only that catalog's tables and consumers.
// The tree may arrive after mount and be reassigned while the panel is open.
import { createApp, defineComponent, h, inject, provide, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { element, settle } from "../../__fixtures__/mount";
import type { DeltaShare } from "../../api/deltaSharing.api";

const { catalog } = await vi.hoisted(async () => {
  const { reactive } = await import("vue");
  return { catalog: reactive({ tree: [] as { source: string; place: string }[] }) };
});

vi.mock("../../services/axios.config", () => ({ default: {} }));
vi.mock("../../stores/catalog-store", () => ({ useCatalogStore: () => catalog }));
vi.mock("../../api/apiConsumers.api", () => ({
  ApiConsumersApi: { listConsumers: vi.fn(async () => []) },
}));
vi.mock("element-plus", () => ({
  ElMessage: Object.assign(vi.fn(), { success: vi.fn(), error: vi.fn(), warning: vi.fn() }),
  ElMessageBox: { confirm: vi.fn() },
}));

import { ApiConsumersApi, type ApiConsumer } from "../../api/apiConsumers.api";
import { DeltaSharingApi } from "../../api/deltaSharing.api";
import DeltaSharingPanel from "./DeltaSharingPanel.vue";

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
const shown: FunctionalComponent = (_, { attrs, slots }) =>
  attrs.modelValue
    ? h("section", { "data-testid": "drawer", "data-title": attrs.title }, [
        slots.default?.(),
        slots.footer?.(),
      ])
    : null;
shown.inheritAttrs = false;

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
    "data-testid": attrs["data-testid"],
    value: attrs.modelValue,
    onInput: (e: Event) =>
      (attrs["onUpdate:modelValue"] as (v: string) => void)((e.target as HTMLInputElement).value),
  });
input.inheritAttrs = false;

const stubs: Record<string, unknown> = {
  "el-table": table,
  "el-table-column": column,
  "el-drawer": shown,
  "el-dialog": shown,
  "el-select": select,
  "el-button": element("button"),
  "el-option": element("span"),
  "el-alert": element("div"),
  "el-card": element("div"),
  "el-form": element("form"),
  "el-form-item": element("div"),
  "el-input": input,
  "el-input-number": element("input"),
  "el-radio-group": element("div"),
  "el-radio-button": element("span"),
  "el-switch": element("span"),
};

const share = (id: number, name: string, tableIds: number[] = []): DeltaShare => ({
  id,
  name,
  description: null,
  owner_id: 1,
  uuid: `u${id}`,
  created_at: "",
  can_manage: true,
  tables: tableIds.map((table_id) => ({
    id: table_id,
    table_id,
    catalog_name: `c.s.t${table_id}`,
    schema_name: "s",
    table_name: `t${table_id}`,
    share_history: true,
    served: true,
    refusal: null,
  })),
  recipients: [],
});

let host: HTMLElement;

async function mountPanel() {
  host = document.createElement("div");
  document.body.appendChild(host);
  const app = createApp(DeltaSharingPanel);
  for (const [name, stub] of Object.entries(stubs)) app.component(name, stub as never);
  app.directive("loading", {});
  onTestFinished(() => {
    app.unmount();
    host.remove();
  });
  app.mount(host);
  await settle();
}

const buttons = (label: string) =>
  Array.from(host.querySelectorAll("button")).filter((b) => b.textContent?.trim() === label);

async function manage(index: number) {
  buttons("Manage")[index].click();
  await settle();
}

async function pickTables(ids: number[]) {
  picks["delta-share-table-select"] = ids;
  (host.querySelector('[data-pick="delta-share-table-select"]') as HTMLButtonElement).click();
  await settle();
}

async function pick(id: string, value: unknown) {
  picks[id] = value;
  (host.querySelector(`[data-pick="${id}"]`) as HTMLButtonElement).click();
  await settle();
}

const optionValues = (id: string) =>
  Array.from(host.querySelectorAll(`[data-testid="${id}"] span[value]`)).map((o) =>
    o.getAttribute("value"),
  );
const keptIn = () =>
  JSON.parse(
    host.querySelector('[data-testid="delta-share-kept-in"]')?.getAttribute("data-value") ?? "null",
  );
const REMOTE = [
  { source: "local", place: "On this computer" },
  { source: "hub", place: "Acme" },
];

const drawerTitle = () => host.querySelector('[data-testid="drawer"]')?.getAttribute("data-title");
const pickedTables = () =>
  JSON.parse(
    host.querySelector('[data-testid="delta-share-table-select"]')?.getAttribute("data-value") ??
      "null",
  );

describe("DeltaSharingPanel", () => {
  let release: (s: DeltaShare) => void;

  beforeEach(() => {
    vi.restoreAllMocks();
    catalog.tree = [];
    vi.spyOn(DeltaSharingApi, "status").mockResolvedValue({ enabled: true, endpoint: null });
    vi.spyOn(DeltaSharingApi, "listShares").mockResolvedValue([share(1, "a"), share(2, "b")]);
    vi.spyOn(DeltaSharingApi, "eligibleTables").mockResolvedValue(
      [10, 11, 12].map((table_id) => ({
        table_id,
        catalog_name: `c.s.t${table_id}`,
        default_schema_name: "s",
        default_table_name: `t${table_id}`,
        refusal: null,
      })),
    );
    vi.spyOn(DeltaSharingApi, "addTable").mockReturnValue(
      new Promise<DeltaShare>((r) => (release = r)),
    );
  });

  it("keeps the drawer on the share it moved to when an earlier add finishes", async () => {
    await mountPanel();
    await manage(0);
    await pickTables([10]);
    buttons("Add")[0].click();
    await settle();

    await manage(1);
    await pickTables([11]);
    release(share(1, "a", [10]));
    await settle();

    expect(drawerTitle()).toBe("Share: b");
    expect(pickedTables()).toEqual([11]);
  });

  it("keeps the picks of a drawer opened again on the same share", async () => {
    await mountPanel();
    await manage(0);
    await pickTables([10]);
    buttons("Add")[0].click();
    await settle();

    await manage(1);
    await manage(0);
    await pickTables([12]);
    release(share(1, "a", [10]));
    await settle();

    expect(drawerTitle()).toBe("Share: a");
    expect(pickedTables()).toEqual([12]);
  });

  it("tags each share with where it is kept and makes a new one where Kept in says", async () => {
    catalog.tree = REMOTE;
    vi.spyOn(DeltaSharingApi, "listShares").mockResolvedValue([
      share(1, "a"),
      share(-11, "partners"),
    ]);
    const create = vi.spyOn(DeltaSharingApi, "createShare").mockResolvedValue(share(-12, "retail"));
    await mountPanel();
    const places = host.querySelectorAll('[data-testid="delta-share-place"]');
    expect(Array.from(places).map((p) => p.textContent?.trim())).toEqual([
      "On this computer",
      "Acme",
    ]);
    expect(keptIn()).toBe("local");

    await pick("delta-share-kept-in", "hub");
    const name = host.querySelector('[data-testid="delta-share-name"]') as HTMLInputElement;
    name.value = "retail";
    name.dispatchEvent(new Event("input"));
    await settle();
    (host.querySelector('[data-testid="delta-share-create"]') as HTMLButtonElement).click();
    await settle();
    expect(create).toHaveBeenCalledWith("retail", null, "hub");
  });

  it("opens on the remote catalog's shares with this install's sharing off", async () => {
    catalog.tree = REMOTE;
    vi.spyOn(DeltaSharingApi, "status").mockResolvedValue({ enabled: false, endpoint: null });
    vi.spyOn(DeltaSharingApi, "listShares").mockResolvedValue([share(-11, "partners")]);
    await mountPanel();
    expect(buttons("Manage")).toHaveLength(1);
    expect(keptIn()).toBe("hub");
  });

  it("shows the remote catalog's shares once the tree arrives after mount, with this install's sharing off", async () => {
    vi.spyOn(DeltaSharingApi, "status").mockResolvedValue({ enabled: false, endpoint: null });
    vi.spyOn(DeltaSharingApi, "listShares").mockResolvedValue([share(-11, "partners")]);
    await mountPanel();
    expect(buttons("Manage")).toHaveLength(0);
    catalog.tree = REMOTE;
    await settle();
    expect(buttons("Manage")).toHaveLength(1);
  });

  it("keeps the place picked when the catalog tree is refreshed", async () => {
    catalog.tree = REMOTE;
    const create = vi.spyOn(DeltaSharingApi, "createShare").mockResolvedValue(share(-12, "retail"));
    await mountPanel();
    await pick("delta-share-kept-in", "hub");
    catalog.tree = REMOTE.map((n) => ({ ...n }));
    await settle();
    expect(keptIn()).toBe("hub");
    const name = host.querySelector('[data-testid="delta-share-name"]') as HTMLInputElement;
    name.value = "retail";
    name.dispatchEvent(new Event("input"));
    await settle();
    (host.querySelector('[data-testid="delta-share-create"]') as HTMLButtonElement).click();
    await settle();
    expect(create).toHaveBeenCalledWith("retail", null, "hub");
  });

  it("offers a remote share only its catalog's tables and consumers, and a profile without an endpoint", async () => {
    catalog.tree = REMOTE;
    const recipient = { consumer_id: -21, name: "bi", enabled: true };
    vi.spyOn(DeltaSharingApi, "listShares").mockResolvedValue([
      share(1, "a"),
      { ...share(-11, "partners"), recipients: [recipient] },
    ]);
    vi.spyOn(DeltaSharingApi, "eligibleTables").mockResolvedValue(
      [10, -101].map((table_id) => ({
        table_id,
        catalog_name: `c.s.t${table_id}`,
        default_schema_name: "s",
        default_table_name: "t",
        refusal: null,
      })),
    );
    vi.mocked(ApiConsumersApi.listConsumers).mockResolvedValue(
      [5, -21, -22].map((id) => ({ id, name: `c${id}`, enabled: true }) as ApiConsumer),
    );
    const profile = vi
      .spyOn(DeltaSharingApi, "createProfile")
      .mockReturnValue(new Promise(() => undefined));
    await mountPanel();
    await manage(1);
    expect(optionValues("delta-share-table-select")).toEqual(["-101"]);
    expect(optionValues("delta-share-consumer-select")).toEqual(["-22"]);

    (host.querySelector('[data-testid="delta-share-profile--21"]') as HTMLButtonElement).click();
    await settle();
    expect(host.querySelector('[data-testid="delta-share-endpoint"]')).toBeNull();
    (host.querySelector('[data-testid="delta-share-profile-create"]') as HTMLButtonElement).click();
    expect(profile).toHaveBeenCalledWith(-11, {
      consumer_id: -21,
      endpoint: undefined,
      expires_in_days: 90,
    });
  });
});
