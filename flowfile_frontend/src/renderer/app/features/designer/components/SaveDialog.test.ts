// @vitest-environment happy-dom
// The Save dialog's Catalog tab: a flow filed in one schema, saved into another, moves there and stays the same
// flow; Save a copy makes a new one, and a name the other schema holds is never moved over.
import { defineComponent, h, onMounted, ref, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { element, fakeStorage, mountIn, settle, text } from "../../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  saveFlow: vi.fn(),
  saveFlowSilent: vi.fn(),
  saveFlowToCatalog: vi.fn(),
  overwriteFlowInCatalog: vi.fn(),
  getFlowSettings: vi.fn(),
  getFlow: vi.fn(),
  updateFlow: vi.fn(),
  success: vi.fn(),
  error: vi.fn(),
}));

// Schemas the picker offers, by id: their dotted path and the flows in them.
const SCHEMAS: Record<
  number,
  { name: string; path: string; flows: { id: number; name: string }[] }
> = {
  11: { name: "reports", path: "Finance.reports", flows: [{ id: 4, name: "daily-orders" }] },
  12: { name: "archive", path: "Finance.archive", flows: [] },
  13: { name: "main", path: "Sales.main", flows: [{ id: 9, name: "daily-orders" }] },
};

vi.mock("../../../composables/useMultiUser", async () => {
  const { ref: r } = await import("vue");
  return { useMultiUser: () => ({ isMultiUser: r(false) }) };
});
vi.mock("../../../composables/useOwnCatalog", async () => {
  const { ref: r } = await import("vue");
  return {
    useOwnCatalog: () => ({ ownCatalogOffered: r(true), refreshOwnCatalog: async () => true }),
  };
});
vi.mock("../../../stores/auth-store", () => ({ useAuthStore: () => ({ isAdmin: false }) }));
vi.mock("../../../stores/tutorial-store", () => ({
  useTutorialStore: () => ({ notify: vi.fn() }),
}));
vi.mock("../../../components/layout/Header/utils", () => ({
  saveFlow: mocks.saveFlow,
  saveFlowSilent: mocks.saveFlowSilent,
  saveFlowToCatalog: mocks.saveFlowToCatalog,
  overwriteFlowInCatalog: mocks.overwriteFlowInCatalog,
  isInternalFlowfilePath: () => true,
}));
vi.mock("../../../components/nodes/nodeLogic", () => ({ getFlowSettings: mocks.getFlowSettings }));
vi.mock("../../../api/file.api", () => ({
  getCatalogFlowsDirectory: async () => "/home/u/.flowfile/flows",
}));
vi.mock("../../../api/catalog.api", () => ({
  CatalogApi: { getFlow: mocks.getFlow, updateFlow: mocks.updateFlow },
}));
vi.mock("element-plus", () => ({ ElMessage: { error: mocks.error, success: mocks.success } }));
vi.mock("../../../components/common/FileBrowser/fileBrowser.vue", () => ({
  default: { render: () => null },
}));
vi.mock("./CatalogRegisterRow.vue", () => ({ default: { render: () => null } }));
// The catalog picker, reduced to one button per schema that selects it as a click in the tree does.
vi.mock("./CatalogFlowPicker.vue", async () => {
  const { h: el } = await import("vue");
  return {
    default: {
      props: { modelValue: { type: Number, default: null } },
      emits: ["select-namespace", "flows-loaded", "select-flow", "update:modelValue"],
      setup(_: unknown, { emit, expose }: any) {
        const select = (id: number) => {
          const schema = SCHEMAS[id];
          emit("select-namespace", {
            namespaceId: id,
            namespaceName: schema.name,
            namespacePath: schema.path,
          });
          emit("flows-loaded", schema.flows);
        };
        expose({
          refresh: async () => undefined,
          selectNamespace: (id: number) => {
            if (!SCHEMAS[id]) return false;
            select(id);
            return true;
          },
        });
        return () =>
          el(
            "div",
            Object.keys(SCHEMAS).map((id) =>
              el("button", { "data-testid": `pick-${id}`, onClick: () => select(Number(id)) }),
            ),
          );
      },
    },
  };
});

import SaveDialog from "./SaveDialog.vue";

const stubs: Record<string, FunctionalComponent> = {
  "el-dialog": (_, { slots }) => h("div", [slots.default?.(), slots.footer?.()]),
  "el-button": element("button"),
  "el-input": element("input"),
};

let completed: unknown[] = [];

const openDialog = async () => {
  completed = [];
  const Host = defineComponent({
    setup() {
      const dialog = ref<{ open: () => Promise<void> } | null>(null);
      onMounted(() => dialog.value?.open());
      return () =>
        h(SaveDialog, {
          ref: dialog,
          flowId: 42,
          onSaveComplete: (id: unknown) => completed.push(id),
        });
    },
  });
  const host = await mountIn(Host, { stubs });
  await settle();
  return host;
};

const byTestId = (host: HTMLElement, id: string) =>
  host.querySelector(`[data-testid="${id}"]`) as HTMLButtonElement | null;

const click = async (host: HTMLElement, id: string) => {
  byTestId(host, id)?.click();
  await settle();
};

const primary = (host: HTMLElement) => byTestId(host, "save-dialog-catalog-save")!;

beforeEach(() => {
  const storage = fakeStorage();
  storage.setItem("openDialog_mode", "catalog");
  vi.stubGlobal("localStorage", storage);
  for (const fn of Object.values(mocks)) fn.mockReset();
  mocks.getFlowSettings.mockResolvedValue({
    source_registration_id: 4,
    path: "/home/u/.flowfile/flows/42_daily-orders.yaml",
    display_name: "daily-orders",
    name: "daily-orders",
  });
  mocks.getFlow.mockResolvedValue({ id: 4, name: "daily-orders", namespace_id: 11 });
  mocks.updateFlow.mockResolvedValue({ id: 4, name: "daily-orders", namespace_id: 12 });
  mocks.saveFlowSilent.mockResolvedValue(42);
  mocks.saveFlowToCatalog.mockResolvedValue(77);
});

describe("SaveDialog's Catalog tab for a flow filed in a schema", () => {
  it("starts on the flow's own schema, where saving keeps it in place", async () => {
    const host = await openDialog();

    expect(mocks.getFlow).toHaveBeenCalledWith(4);
    expect(text(primary(host))).toBe("Save to Catalog");
    expect(byTestId(host, "save-dialog-copy")).toBeNull();
  });

  it("moves the flow to another schema and saves it in place, keeping it the same flow", async () => {
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Move to Finance.archive");
    expect(text(byTestId(host, "save-dialog-copy"))).toBe("Save a copy");
    expect(text(byTestId(host, "save-dialog-move-hint"))).toContain(
      "Moves this flow to Finance.archive. It stays the same flow, with its runs, schedules and file. Save a " +
        "copy makes a new flow there instead.",
    );

    await click(host, "save-dialog-catalog-save");

    expect(mocks.updateFlow).toHaveBeenCalledWith(4, { namespace_id: 12 });
    expect(mocks.saveFlowSilent).toHaveBeenCalledWith(42);
    expect(mocks.saveFlowToCatalog).not.toHaveBeenCalled();
    expect(mocks.success).toHaveBeenCalledWith("Flow moved to Finance.archive");
    expect(completed).toEqual([42]);
  });

  it("saves a copy in the other schema when asked, as a new flow", async () => {
    const host = await openDialog();
    await click(host, "pick-12");
    await click(host, "save-dialog-copy");

    expect(mocks.saveFlowToCatalog).toHaveBeenCalledWith(42, "daily-orders", 12);
    expect(mocks.updateFlow).not.toHaveBeenCalled();
    expect(mocks.saveFlowSilent).not.toHaveBeenCalled();
    expect(completed).toEqual([77]);
  });

  it("offers no move under another name, says a move keeps the name, and saves a new flow", async () => {
    mocks.getFlowSettings.mockResolvedValue({
      source_registration_id: 4,
      path: "/home/u/.flowfile/flows/42_daily-orders.yaml",
      display_name: "orders-renamed",
      name: "orders-renamed",
    });
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Save to Catalog");
    expect(byTestId(host, "save-dialog-copy")).toBeNull();
    expect(byTestId(host, "save-dialog-move-hint")).toBeNull();
    expect(text(byTestId(host, "save-dialog-rename-hint"))).toBe(
      "Saving under another name makes a new flow. To move this flow, keep its name daily-orders.",
    );

    await click(host, "save-dialog-catalog-save");
    expect(mocks.updateFlow).not.toHaveBeenCalled();
    expect(mocks.saveFlowToCatalog).toHaveBeenCalledWith(42, "orders-renamed", 12);
  });

  it("offers no move into a schema that holds a flow of the same name", async () => {
    const host = await openDialog();
    await click(host, "pick-13");

    expect(text(primary(host))).toBe("Save to Catalog");
    expect(primary(host).hasAttribute("disabled")).toBe(true);
    expect(byTestId(host, "save-dialog-copy")).toBeNull();
    expect(text(host)).toContain("A flow named daily-orders already exists here.");

    await click(host, "save-dialog-catalog-save");
    expect(mocks.updateFlow).not.toHaveBeenCalled();
    expect(mocks.saveFlowToCatalog).not.toHaveBeenCalled();
  });

  it("keeps the move's own refusal on screen and saves nothing when the catalog refuses it", async () => {
    mocks.updateFlow.mockRejectedValue({ response: { status: 409, data: { detail: "Taken." } } });
    const host = await openDialog();
    await click(host, "pick-12");
    await click(host, "save-dialog-catalog-save");

    expect(mocks.saveFlowSilent).not.toHaveBeenCalled();
    expect(mocks.error).toHaveBeenCalledWith(expect.objectContaining({ message: "Taken." }));
    expect(completed).toEqual([]);
  });
});

describe("SaveDialog's Catalog tab for a flow the person may only use", () => {
  it("offers no move and saves a new flow, as before", async () => {
    mocks.getFlow.mockResolvedValue({
      id: 4,
      name: "daily-orders",
      namespace_id: 11,
      access: { is_owner: false, access_level: "use" },
    });
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Save to Catalog");
    expect(byTestId(host, "save-dialog-copy")).toBeNull();
    expect(byTestId(host, "save-dialog-move-hint")).toBeNull();
    await click(host, "save-dialog-catalog-save");
    expect(mocks.updateFlow).not.toHaveBeenCalled();
    expect(mocks.saveFlowToCatalog).toHaveBeenCalledWith(42, "daily-orders", 12);
  });

  it("moves a flow shared with the person at manage", async () => {
    mocks.getFlow.mockResolvedValue({
      id: 4,
      name: "daily-orders",
      namespace_id: 11,
      access: { is_owner: false, access_level: "manage" },
    });
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Move to Finance.archive");
  });
});

describe("SaveDialog's move when the save after it fails", () => {
  it("says the flow moved and why the save failed", async () => {
    mocks.saveFlowSilent.mockRejectedValue({
      response: { status: 422, data: { detail: "Disk full." } },
    });
    const host = await openDialog();
    await click(host, "pick-12");
    await click(host, "save-dialog-catalog-save");

    expect(mocks.updateFlow).toHaveBeenCalledWith(4, { namespace_id: 12 });
    expect(mocks.error).toHaveBeenCalledWith(
      expect.objectContaining({
        message: "Flow moved to Finance.archive, but it was not saved. Disk full.",
      }),
    );
    expect(completed).toEqual([]);
  });
});

describe("SaveDialog's Catalog tab for a flow with no schema of its own", () => {
  it("saves into the picked schema as before when the flow has no registration", async () => {
    mocks.getFlowSettings.mockResolvedValue({
      source_registration_id: null,
      path: "/home/u/.flowfile/flows/unnamed_flows/x.yaml",
      name: "daily-orders",
    });
    const host = await openDialog();
    await click(host, "pick-12");

    expect(mocks.getFlow).not.toHaveBeenCalled();
    expect(text(primary(host))).toBe("Save to Catalog");
    await click(host, "save-dialog-catalog-save");
    expect(mocks.saveFlowToCatalog).toHaveBeenCalledWith(42, "daily-orders", 12);
    expect(mocks.updateFlow).not.toHaveBeenCalled();
  });

  it("saves as before when its registration is in a schema the picker does not offer", async () => {
    mocks.getFlow.mockResolvedValue({ id: 4, name: "daily-orders", namespace_id: 99 });
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Save to Catalog");
    await click(host, "save-dialog-catalog-save");
    expect(mocks.saveFlowToCatalog).toHaveBeenCalledWith(42, "daily-orders", 12);
    expect(mocks.updateFlow).not.toHaveBeenCalled();
  });
});
