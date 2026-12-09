// @vitest-environment happy-dom
// The Create dialog's file tab: a flow made on a server is a file in no catalog, on a desktop it is registered too.
import { h, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { defineComponent, ref } from "vue";
import { element, mountIn, settle, text } from "../../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  createFlow: vi.fn(),
  success: vi.fn(),
  error: vi.fn(),
  multiUser: false,
  ownCatalog: true,
  project: null as { name: string } | null,
  places: new Map<number, { namespace_id: number; note?: string; refusal?: string }>(),
  // Each schema's `can_write`, as the picker's tree holds it.
  canWrite: new Map<number, boolean>(),
  reloads: 0,
}));

vi.mock("../../../stores/project-store", () => ({
  useProjectStore: () => ({
    get activeProject() {
      return mocks.project;
    },
  }),
}));

vi.mock("../../../composables/useMultiUser", async () => {
  const { ref } = await import("vue");
  return { useMultiUser: () => ({ isMultiUser: ref(mocks.multiUser) }) };
});
vi.mock("../../../composables/useOwnCatalog", async () => {
  const { ref } = await import("vue");
  return {
    useOwnCatalog: () => ({
      ownCatalogOffered: ref(mocks.ownCatalog),
      refreshOwnCatalog: async () => mocks.ownCatalog,
    }),
  };
});
vi.mock("../../../components/nodes/nodeLogic", () => ({ createFlow: mocks.createFlow }));
vi.mock("../../../api/file.api", () => ({
  getCatalogFlowsDirectory: async () => "/data/user/flows",
}));
vi.mock("../../../composables/useRecentFlows", () => ({ basenameNoExt: (path: string) => path }));
vi.mock("element-plus", () => ({ ElMessage: { error: mocks.error, success: mocks.success } }));
vi.mock("../../../components/common/FileBrowser/fileBrowser.vue", async () => {
  const { h: el } = await import("vue");
  return {
    default: {
      emits: ["create-file"],
      setup(_: unknown, { emit }: { emit: (event: string, path: string) => void }) {
        return () =>
          el("button", {
            "data-testid": "create-here",
            onClick: () => emit("create-file", "/data/user/workspaces/7/churn.yaml"),
          });
      },
    },
  };
});
vi.mock("./CatalogRegisterRow.vue", async () => {
  const { h: el } = await import("vue");
  return { default: { render: () => el("div", { "data-testid": "register-row" }) } };
});
// The schema picker, reduced to the schema it starts on with a project open (22) and what each schema means.
vi.mock("./CatalogNamespacePicker.vue", async () => {
  const { h: el, onMounted } = await import("vue");
  const { refusalOf } = await import("../savePlaces");
  return {
    default: {
      props: { modelValue: { type: Number, default: null }, savePlaces: Boolean },
      emits: ["update:modelValue"],
      setup(props: { savePlaces: boolean }, { emit, expose }: any) {
        expose({
          placeOf: (id: number | null) => (id === null ? null : (mocks.places.get(id) ?? null)),
          refusalOf: (id: number | null) =>
            id === null
              ? null
              : refusalOf({ can_write: mocks.canWrite.get(id) }, mocks.places.get(id)),
          reload: async () => void (mocks.reloads += 1),
          getNamespacePath: () => "ledger.ledger_flows",
        });
        onMounted(() => mocks.project && emit("update:modelValue", 22));
        return () =>
          el("div", { "data-testid": "ns-picker", "data-places": String(props.savePlaces) });
      },
    },
  };
});

import CreateDialog from "./CreateDialog.vue";
import { lastSchema, rememberSchema } from "../savePlaces";

const stubs: Record<string, FunctionalComponent> = {
  "el-dialog": (_, { slots }) => h("div", [slots.default?.(), slots.footer?.()]),
  "el-button": element("button"),
  "el-input": (_, { attrs }) =>
    h("input", {
      value: attrs.modelValue,
      onInput: (event: Event) =>
        (attrs["onUpdate:modelValue"] as (value: string) => void)(
          (event.target as HTMLInputElement).value,
        ),
    }),
};

const createInTheFileTab = async () => {
  const host = await mountIn(CreateDialog, { props: { visible: true }, stubs });
  (host.querySelector('[data-testid="create-here"]') as HTMLElement).click();
  await settle();
  return host;
};

beforeEach(() => {
  mocks.createFlow.mockReset().mockResolvedValue(12);
  mocks.success.mockReset();
  mocks.error.mockReset();
  mocks.multiUser = false;
  mocks.ownCatalog = true;
  mocks.project = null;
  mocks.places = new Map();
  mocks.canWrite = new Map();
  mocks.reloads = 0;
  rememberSchema(null);
});

describe("CreateDialog's file tab", () => {
  it("on a server makes the flow as a file and registers it nowhere", async () => {
    mocks.multiUser = true;
    const host = await createInTheFileTab();

    expect(host.querySelector('[data-testid="register-row"]')).toBeNull();
    expect(host.querySelector('[data-testid="workspace-file-note"]')).not.toBeNull();
    expect(mocks.createFlow).toHaveBeenCalledWith(
      "/data/user/workspaces/7/churn.yaml",
      null,
      null,
      false,
    );
    expect(mocks.success).toHaveBeenCalledWith("Flow created");
  });

  it("on a desktop offers the catalog and registers the flow there", async () => {
    const host = await createInTheFileTab();

    expect(host.querySelector('[data-testid="register-row"]')).not.toBeNull();
    expect(host.querySelector('[data-testid="workspace-file-note"]')).toBeNull();
    expect(mocks.createFlow).toHaveBeenCalledWith(
      "/data/user/workspaces/7/churn.yaml",
      null,
      null,
      true,
    );
  });
});

const showDialog = async () => {
  const visible = ref(false);
  const Host = defineComponent({
    setup: () => () =>
      h(CreateDialog, {
        visible: visible.value,
        "onUpdate:visible": (value: boolean) => (visible.value = value),
      }),
  });
  const host = await mountIn(Host, { stubs });
  visible.value = true;
  await settle();
  return { host, visible };
};

const byTestId = (host: HTMLElement, id: string) =>
  host.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;

const createButton = (host: HTMLElement) =>
  Array.from(host.querySelectorAll("button")).find((b) => text(b) === "Create in Catalog") ?? null;

const nameIt = async (host: HTMLElement, name: string) => {
  const input = host.querySelector("input") as HTMLInputElement;
  input.value = name;
  input.dispatchEvent(new Event("input"));
  await settle();
};

describe("CreateDialog's Catalog tab with what each schema means", () => {
  it("asks the picker for places, and reads them again on each open", async () => {
    const { host, visible } = await showDialog();
    expect(byTestId(host, "ns-picker")?.getAttribute("data-places")).toBe("true");
    const before = mocks.reloads;
    visible.value = false;
    await settle();
    visible.value = true;
    await settle();
    expect(mocks.reloads).toBe(before + 1);
  });

  it("shows the note of the schema it starts on", async () => {
    mocks.places = new Map([
      [22, { namespace_id: 22, note: "This is the home schema of Ledger." }],
    ]);
    mocks.project = { name: "Ledger" };
    mocks.multiUser = true;
    const { host } = await showDialog();

    expect(text(byTestId(host, "create-dialog-place-note"))).toBe(
      "This is the home schema of Ledger.",
    );
  });

  it("disables Create in a refused schema and says why", async () => {
    mocks.places = new Map([
      [22, { namespace_id: 22, refusal: "A flow saved here is not published." }],
    ]);
    mocks.project = { name: "Ledger" };
    mocks.multiUser = true;
    const { host } = await showDialog();
    await nameIt(host, "churn");

    expect(text(byTestId(host, "create-dialog-place-refusal"))).toBe(
      "A flow saved here is not published.",
    );
    expect(createButton(host)?.hasAttribute("disabled")).toBe(true);
  });

  it("disables Create in a schema the person may not write and says why", async () => {
    mocks.canWrite = new Map([[22, false]]);
    mocks.project = { name: "Ledger" };
    mocks.multiUser = true;
    const { host } = await showDialog();
    await nameIt(host, "churn");

    expect(text(byTestId(host, "create-dialog-place-refusal"))).toBe(
      "You cannot save in this schema. Pick another one.",
    );
    expect(createButton(host)?.hasAttribute("disabled")).toBe(true);
    createButton(host)!.click();
    await settle();
    expect(mocks.createFlow).not.toHaveBeenCalled();
  });

  it("opens on the Catalog tab while a project is open, its File tab naming the project", async () => {
    mocks.project = { name: "Ledger" };
    mocks.multiUser = true;
    const { host } = await showDialog();

    expect(text(host.querySelector(".sidebar-btn.active"))).toBe("Catalog");
    expect(text(byTestId(host, "workspace-file-note"))).toBe(
      "A flow saved here is a file, in no catalog and in none of the versions of Ledger. The Catalog tab saves it into a schema.",
    );
    await nameIt(host, "churn");
    expect(createButton(host)?.hasAttribute("disabled")).toBe(false);
  });

  it("remembers the schema a flow was created in, where the next Save or Create starts", async () => {
    mocks.project = { name: "Ledger" };
    mocks.multiUser = true;
    const { host } = await showDialog();
    await nameIt(host, "churn");
    createButton(host)!.click();
    await settle();

    expect(mocks.createFlow).toHaveBeenCalledWith("/data/user/flows/churn.yaml", null, 22);
    expect(lastSchema()).toBe(22);
  });
});
