// @vitest-environment happy-dom
// The Save dialog's Catalog tab: a flow filed in one schema, saved into another, moves there and stays the same
// flow; Save a copy makes a new one, and a name the other schema holds is never moved over.
import { defineComponent, h, onMounted, ref, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { element, fakeStorage, mountIn, settle, text } from "../../../__fixtures__/mount";
import { deferred } from "../../../__fixtures__/promises";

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

// The picker's loads: `ready` settles once the tree and the places are in; until then the tree holds nothing.
const picker = vi.hoisted(() => ({
  ready: Promise.resolve() as Promise<void>,
  places: [] as {
    namespace_id: number;
    note?: string;
    refusal?: string;
    preferred?: boolean;
    label?: string;
  }[],
  project: null as { name: string } | null,
  multiUser: false,
}));

// Schemas the picker offers, by id: their dotted path and the flows in them.
const SCHEMAS: Record<
  number,
  { name: string; path: string; flows: { id: number; name: string }[] }
> = {
  11: { name: "reports", path: "Finance.reports", flows: [{ id: 4, name: "daily-orders" }] },
  12: { name: "archive", path: "Finance.archive", flows: [] },
  13: { name: "main", path: "Sales.main", flows: [{ id: 9, name: "daily-orders" }] },
  14: { name: "default", path: "General.default", flows: [] },
};

vi.mock("../../../composables/useMultiUser", async () => {
  const { ref: r } = await import("vue");
  return { useMultiUser: () => ({ isMultiUser: r(picker.multiUser) }) };
});
vi.mock("../../../composables/useOwnCatalog", async () => {
  const { ref: r } = await import("vue");
  return {
    useOwnCatalog: () => ({ ownCatalogOffered: r(true), refreshOwnCatalog: async () => true }),
  };
});
vi.mock("../../../stores/auth-store", () => ({ useAuthStore: () => ({ isAdmin: false }) }));
vi.mock("../../../stores/project-store", () => ({
  useProjectStore: () => ({
    get activeProject() {
      return picker.project;
    },
  }),
}));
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
// The catalog picker, reduced to one button per schema that selects it as a click in the tree does. Where it starts
// is the real `startSchema` over a tree of those schemas.
vi.mock("./CatalogFlowPicker.vue", async () => {
  const { h: el } = await import("vue");
  const { byNamespace, startSchema } = await import("../savePlaces");
  const groups: Record<string, number[]> = { Finance: [11, 12], Sales: [13], General: [14] };
  const treeOf = () =>
    Object.entries(groups).map(([name, ids], i) => ({
      id: i + 1,
      name,
      level: 0,
      parent_id: null,
      children: ids.map((id) => ({
        id,
        name: SCHEMAS[id].name,
        level: 1,
        parent_id: i + 1,
        children: [],
      })),
    }));
  return {
    default: {
      props: { modelValue: { type: Number, default: null }, savePlaces: Boolean },
      emits: [
        "select-namespace",
        "flows-loaded",
        "select-flow",
        "update:modelValue",
        "places-loaded",
      ],
      setup(_: unknown, { emit, expose }: any) {
        let loaded = false;
        let touched = false;
        let places = byNamespace([]);
        const load = () =>
          picker.ready.then(() => {
            loaded = true;
            places = byNamespace(picker.places as any);
            emit("places-loaded", places);
          });
        let loading = load();
        const select = (id: number | null) => {
          const schema = id === null ? null : SCHEMAS[id];
          emit("select-namespace", {
            namespaceId: id,
            namespaceName: schema?.name ?? null,
            namespacePath: schema?.path ?? null,
            place: id === null ? null : (places.get(id) ?? null),
          });
          emit("flows-loaded", schema?.flows ?? []);
        };
        expose({
          refresh: async () => {
            touched = false;
            loading = load();
          },
          ready: () => loading,
          holds: (id: number) => loaded && Boolean(SCHEMAS[id]),
          selectNamespace: (id: number) => {
            if (!loaded || !SCHEMAS[id]) return false;
            select(id);
            return true;
          },
          startAt: (own: number | null) => {
            if (touched) return null;
            const id = startSchema({ own, places, tree: treeOf() as any, touched: false });
            select(id);
            return id;
          },
        });
        return () =>
          el(
            "div",
            Object.keys(SCHEMAS).map((id) =>
              el("button", {
                "data-testid": `pick-${id}`,
                onClick: () => {
                  touched = true;
                  select(Number(id));
                },
              }),
            ),
          );
      },
    },
  };
});

import SaveDialog from "./SaveDialog.vue";

const elInput: FunctionalComponent = (_, { attrs }) =>
  h("input", {
    class: "flow-name-input",
    value: attrs.modelValue,
    onInput: (event: Event) =>
      (attrs["onUpdate:modelValue"] as (value: string) => void)(
        (event.target as HTMLInputElement).value,
      ),
  });
elInput.inheritAttrs = false;

const stubs: Record<string, FunctionalComponent> = {
  "el-dialog": (_, { slots }) => h("div", [slots.default?.(), slots.footer?.()]),
  "el-button": element("button"),
  "el-input": elInput,
};

let completed: unknown[] = [];
let dialogHandle: { open: () => Promise<void>; close: () => void } | null = null;

const openDialog = async () => {
  completed = [];
  const Host = defineComponent({
    setup() {
      const dialog = ref<{ open: () => Promise<void>; close: () => void } | null>(null);
      onMounted(() => {
        dialogHandle = dialog.value;
        dialog.value?.open();
      });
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

const typeName = async (host: HTMLElement, name: string) => {
  const input = host.querySelector(".flow-name-input") as HTMLInputElement;
  input.value = name;
  input.dispatchEvent(new Event("input"));
  await settle();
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
  picker.ready = Promise.resolve();
  picker.places = [];
  picker.project = null;
  picker.multiUser = false;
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

const NEW_FLOW = {
  source_registration_id: null,
  path: "/home/u/.flowfile/flows/unnamed_flows/x.yaml",
  name: "daily-orders",
};

describe("SaveDialog's start when the places arrive late", () => {
  it("still starts on the flow's own schema, so picking another one moves the flow", async () => {
    const late = deferred<void>();
    picker.ready = late.promise;
    const host = await openDialog();

    late.resolve();
    await settle();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Move to Finance.archive");
    await click(host, "save-dialog-catalog-save");
    expect(mocks.updateFlow).toHaveBeenCalledWith(4, { namespace_id: 12 });
    expect(mocks.saveFlowToCatalog).not.toHaveBeenCalled();
  });

  it("starts a new flow on the preferred schema on every open, not where the last one went", async () => {
    mocks.getFlowSettings.mockResolvedValue(NEW_FLOW);
    picker.places = [{ namespace_id: 12, label: "Project home", preferred: true }];
    const host = await openDialog();
    expect(text(host)).toContain("in Finance.archive");

    await click(host, "pick-13");
    expect(text(host)).not.toContain("in Finance.archive");
    dialogHandle!.close();
    await settle();
    await dialogHandle!.open();
    await settle();

    expect(text(host)).toContain("in Finance.archive");
  });

  it("starts on General's default when nothing is preferred, and on nothing when that is refused", async () => {
    mocks.getFlowSettings.mockResolvedValue(NEW_FLOW);
    const host = await openDialog();
    expect(text(host)).toContain("in General.default");

    picker.places = [{ namespace_id: 14, refusal: "Not in General." }];
    dialogHandle!.close();
    await settle();
    await dialogHandle!.open();
    await settle();
    expect(text(host)).toContain("in the selected schema");
    expect(primary(host).hasAttribute("disabled")).toBe(true);
  });
});

describe("SaveDialog's Catalog tab with what each schema means", () => {
  it("shows the picked schema's note and names it as catalog.schema", async () => {
    picker.places = [
      { namespace_id: 11, note: "A flow saved here goes to ledger.reports on the hub." },
    ];
    const host = await openDialog();

    expect(text(byTestId(host, "save-dialog-place-note"))).toBe(
      "A flow saved here goes to ledger.reports on the hub.",
    );
    expect(text(host)).toContain(
      "File will be saved as /home/u/.flowfile/flows/42_daily-orders.yaml in Finance.reports",
    );
  });

  it("disables Save in a refused schema and says why", async () => {
    mocks.getFlowSettings.mockResolvedValue(NEW_FLOW);
    picker.places = [{ namespace_id: 13, refusal: "A flow saved here is not published." }];
    const host = await openDialog();
    await click(host, "pick-13");

    expect(text(byTestId(host, "save-dialog-place-refusal"))).toBe(
      "A flow saved here is not published.",
    );
    expect(byTestId(host, "save-dialog-place-note")).toBeNull();
    expect(primary(host).hasAttribute("disabled")).toBe(true);
  });

  it("disables both the move and Save a copy into a refused schema", async () => {
    picker.places = [{ namespace_id: 12, refusal: "A flow saved here is not published." }];
    const host = await openDialog();
    await click(host, "pick-12");

    expect(text(primary(host))).toBe("Move to Finance.archive");
    expect(primary(host).hasAttribute("disabled")).toBe(true);
    expect(byTestId(host, "save-dialog-copy")!.hasAttribute("disabled")).toBe(true);
    await click(host, "save-dialog-copy");
    expect(mocks.saveFlowToCatalog).not.toHaveBeenCalled();
  });

  it("saves the open flow in place in its own refused schema, but nothing under another name", async () => {
    picker.places = [{ namespace_id: 11, refusal: "A flow saved here is not published." }];
    const host = await openDialog();

    expect(primary(host).hasAttribute("disabled")).toBe(false);
    await typeName(host, "orders-two");
    expect(primary(host).hasAttribute("disabled")).toBe(true);
  });
});

describe("SaveDialog with a project open on a server", () => {
  it("opens on the Catalog tab and says a file is in none of the project's versions", async () => {
    localStorage.setItem("openDialog_mode", "file");
    picker.project = { name: "Ledger" };
    picker.multiUser = true;
    const host = await openDialog();

    const active = host.querySelector(".sidebar-btn.active");
    expect(text(active)).toBe("Catalog");
    expect(text(byTestId(host, "workspace-file-note"))).toBe(
      "A flow saved here is a file, in no catalog and in none of the versions of Ledger. The Catalog tab saves it into a schema.",
    );
  });

  it("keeps the last tab used when no project is open", async () => {
    localStorage.setItem("openDialog_mode", "file");
    picker.multiUser = true;
    const host = await openDialog();

    expect(text(host.querySelector(".sidebar-btn.active"))).toBe("Workspace");
    expect(text(byTestId(host, "workspace-file-note"))).toBe(
      "A flow saved here is a file, in no catalog. The Catalog tab saves it into a schema.",
    );
  });
});
