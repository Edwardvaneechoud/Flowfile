// @vitest-environment happy-dom
// The table page's Delta Sharing dialog: a new share whose table core refuses stays picked, one add runs at a time,
// and an added entry that is not served says so. A remote table is shared in its own catalog's shares, whatever this
// install's sharing is.
import { createApp, defineComponent, h, onMounted, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { element, settle } from "../../__fixtures__/mount";
import type { DeltaShare } from "../../api/deltaSharing.api";
import type { CatalogTable } from "../../types";

const { api, message } = vi.hoisted(() => ({
  api: {
    status: vi.fn(),
    listShares: vi.fn(),
    createShare: vi.fn(),
    addTable: vi.fn(),
  },
  message: { success: vi.fn(), error: vi.fn(), warning: vi.fn() },
}));

vi.mock("../../api/deltaSharing.api", () => ({ DeltaSharingApi: api }));
vi.mock("element-plus", () => ({ ElMessage: message }));
vi.mock("vue-router", () => ({ useRouter: () => ({ push: vi.fn() }) }));
vi.mock("../../stores/auth-store", () => ({ useAuthStore: () => ({ currentUser: { id: 1 } }) }));

import DeltaShareTableDialog from "./DeltaShareTableDialog.vue";

const dialog = defineComponent({
  inheritAttrs: false,
  setup(_, { attrs, slots }) {
    onMounted(() => (attrs.onOpen as (() => void) | undefined)?.());
    return () => h("div", [slots.default?.(), slots.footer?.()]);
  },
});
const input: FunctionalComponent = (_, { attrs }) =>
  h("input", {
    "data-testid": attrs["data-testid"],
    value: attrs.modelValue,
    onInput: (e: Event) =>
      (attrs["onUpdate:modelValue"] as (v: string) => void)((e.target as HTMLInputElement).value),
    onKeyup: attrs.onKeyup,
  });
input.inheritAttrs = false;

const stubs: Record<string, unknown> = {
  "el-dialog": dialog,
  "el-input": input,
  "el-button": element("button"),
  "el-alert": element("div"),
  "el-form": element("form"),
  "el-form-item": element("div"),
  "el-select": element("div"),
  "el-option": element("span"),
  "el-checkbox": element("span"),
};

const table = { id: 7, name: "orders" } as CatalogTable;

const share = (id: number, tables: DeltaShare["tables"] = []): DeltaShare => ({
  id,
  name: "retail",
  description: null,
  owner_id: 1,
  uuid: "u",
  created_at: "",
  can_manage: true,
  tables,
  recipients: [],
});

const entry = (served: boolean, refusal: string | null = null) => ({
  id: 1,
  table_id: 7,
  catalog_name: "General.default.orders",
  schema_name: "default",
  table_name: "orders",
  share_history: true,
  served,
  refusal,
});

let host: HTMLElement;

async function mountDialog(shown: CatalogTable = table) {
  host = document.createElement("div");
  document.body.appendChild(host);
  const app = createApp(DeltaShareTableDialog, { modelValue: true, table: shown });
  for (const [name, stub] of Object.entries(stubs)) app.component(name, stub as never);
  app.directive("loading", {});
  onTestFinished(() => {
    host.remove();
  });
  app.mount(host);
  await settle();
}

async function typeName(name: string) {
  const field = host.querySelector('[data-testid="delta-share-new-name"]') as HTMLInputElement;
  field.value = name;
  field.dispatchEvent(new Event("input"));
  await settle();
}

const pressEnter = () =>
  host
    .querySelector('[data-testid="delta-share-new-name"]')
    ?.dispatchEvent(new KeyboardEvent("keyup", { key: "Enter" }));

const optionValues = () =>
  Array.from(host.querySelectorAll("[data-testid=delta-share-target] span")).map((o) =>
    o.getAttribute("value"),
  );

const confirm = () =>
  (host.querySelector('[data-testid="delta-share-table-confirm"]') as HTMLButtonElement).click();

describe("DeltaShareTableDialog", () => {
  beforeEach(() => {
    for (const fn of [...Object.values(api), ...Object.values(message)]) fn.mockReset();
    api.status.mockResolvedValue({ enabled: true, endpoint: null });
    api.listShares.mockResolvedValue([]);
  });

  it("keeps a new share whose table core refused, and retries on it instead of creating it again", async () => {
    await mountDialog();
    api.createShare.mockResolvedValue(share(5));
    api.addTable
      .mockRejectedValueOnce({ response: { data: { detail: "Only Delta tables can be shared." } } })
      .mockResolvedValueOnce(share(5, [entry(true)]));

    await typeName("retail");
    confirm();
    await settle();
    expect(api.createShare).toHaveBeenCalledTimes(1);
    expect(message.error).toHaveBeenCalledWith("Only Delta tables can be shared.");
    expect(host.querySelector('[data-testid="delta-share-new-name"]')).toBeNull();
    expect(optionValues()).toContain("5");

    confirm();
    await settle();
    expect(api.createShare).toHaveBeenCalledTimes(1);
    expect(api.addTable).toHaveBeenCalledTimes(2);
    expect(api.addTable.mock.calls.map((c) => c[0])).toEqual([5, 5]);
    expect(message.success).toHaveBeenCalledTimes(1);
  });

  it("sends one create when Enter is pressed twice in the name field", async () => {
    await mountDialog();
    let release!: (s: DeltaShare) => void;
    api.createShare.mockReturnValue(new Promise<DeltaShare>((r) => (release = r)));
    api.addTable.mockResolvedValue(share(5, [entry(true)]));

    await typeName("retail");
    pressEnter();
    pressEnter();
    release(share(5));
    await settle();
    expect(api.createShare).toHaveBeenCalledTimes(1);
    expect(api.addTable).toHaveBeenCalledTimes(1);
  });

  it("warns, with core's reason, when the added table is not served", async () => {
    api.listShares.mockResolvedValue([share(3)]);
    await mountDialog();
    api.addTable.mockResolvedValue(
      share(3, [entry(false, "The share's owner no longer manages this table.")]),
    );

    confirm();
    await settle();
    expect(api.addTable).toHaveBeenCalledWith(3, { table_id: 7, share_history: true });
    expect(message.success).not.toHaveBeenCalled();
    expect(message.warning).toHaveBeenCalledWith(
      "Added to retail, but it is not served: The share's owner no longer manages this table.",
    );
  });

  it("adds to the caller's own share when an admin also sees another user's", async () => {
    api.listShares.mockResolvedValue([{ ...share(2), name: "a-other", owner_id: 9 }, share(3)]);
    await mountDialog();
    api.addTable.mockResolvedValue(share(3, [entry(true)]));

    confirm();
    await settle();
    expect(api.addTable).toHaveBeenCalledWith(3, { table_id: 7, share_history: true });
  });

  it("offers a remote table its catalog's shares and makes a new one there, with this install's off", async () => {
    const remote = { id: -7, name: "orders", source: "hub" } as CatalogTable;
    api.status.mockResolvedValue({ enabled: false, endpoint: null });
    api.listShares.mockResolvedValue([{ ...share(2), owner_id: 9 }, share(-11)]);
    await mountDialog(remote);
    expect(optionValues()).toEqual(["-11", "-1"]);

    api.listShares.mockResolvedValue([share(2)]);
    await mountDialog(remote);
    api.createShare.mockResolvedValue(share(-12));
    api.addTable.mockResolvedValue(share(-12, [{ ...entry(true), table_id: -7 }]));
    await typeName("retail");
    confirm();
    await settle();
    expect(api.createShare).toHaveBeenCalledWith("retail", undefined, "hub");
    expect(api.addTable).toHaveBeenCalledWith(-12, { table_id: -7, share_history: true });
  });
});
