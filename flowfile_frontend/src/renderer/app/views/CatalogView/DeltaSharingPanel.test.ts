// @vitest-environment happy-dom
// The Delta Sharing panel's drawer: a multi-table add that finishes after the drawer moved to another share, or was
// opened again, leaves that drawer's share and picks alone.
import { createApp, defineComponent, h, inject, provide, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { element, settle } from "../../__fixtures__/mount";
import type { DeltaShare } from "../../api/deltaSharing.api";

vi.mock("../../services/axios.config", () => ({ default: {} }));
vi.mock("../../api/apiConsumers.api", () => ({
  ApiConsumersApi: { listConsumers: vi.fn(async () => []) },
}));
vi.mock("element-plus", () => ({
  ElMessage: Object.assign(vi.fn(), { success: vi.fn(), error: vi.fn(), warning: vi.fn() }),
  ElMessageBox: { confirm: vi.fn() },
}));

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
    ? h("section", { "data-testid": "drawer", "data-title": attrs.title }, slots.default?.())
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
  "el-input": element("input"),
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
});
