// @vitest-environment happy-dom
// A flow of a remote catalog (a hub row) has the page a local registered flow has: its run history, its schedules
// with enable, disable and delete, and Favourite, each through core's own catalog route by the id its row carries.
// It also has Run, Add schedule, a schedule's Run now and Cancel; left out for it: what needs the flow's file here.
import { defineComponent, h, inject, provide, type FunctionalComponent } from "vue";
import { createPinia, setActivePinia } from "pinia";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { flow, ns } from "../../__fixtures__/catalogTree";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";
import type { FlowRegistration, FlowSchedule } from "../../types";

const api = vi.hoisted(() => ({
  manages: true,
  updateSchedule: vi.fn(),
  getSchedules: vi.fn(),
  getSavePlaces: vi.fn(async () => [] as unknown[]),
}));

vi.mock("../../api/catalog.api", () => ({ CatalogApi: api }));
vi.mock("../../services/setup.service", () => ({ default: { computes: () => true } }));
vi.mock("../../composables/useResourceSharing", () => ({
  useResourceSharing: () => ({
    canShare: () => true,
    canManage: () => api.manages,
    canManageGrants: () => true,
  }),
}));
vi.mock("./RunHistoryTable.vue", () => ({
  default: {
    props: ["registrationId"],
    render() {
      return h("div", {
        "data-testid": "run-history",
        "data-registration": (this as any).registrationId,
      });
    },
  },
}));
vi.mock("./components/ScheduleTable.vue", () => ({
  default: {
    props: ["schedules", "disableRunNow"],
    emits: ["toggleSchedule"],
    render() {
      const self = this as any;
      return h(
        "button",
        {
          "data-testid": "schedules",
          "data-run-now-off": String(self.disableRunNow),
          onClick: () => self.$emit("toggleSchedule", self.schedules[0].id, false),
        },
        String(self.schedules.length),
      );
    },
  },
}));
vi.mock("./ApiEndpointPanel.vue", () => ({
  default: { render: () => h("div", { "data-testid": "api-panel" }) },
}));
vi.mock("../../components/flowDescription/CatalogFlowDescription.vue", () => ({
  default: {
    props: ["flow", "editable"],
    render() {
      const self = this as any;
      return h("div", {
        "data-testid": "description",
        "data-flow": self.flow.id,
        "data-editable": String(self.editable),
      });
    },
  },
}));
vi.mock("../../components/sharing/ShareDialog.vue", () => ({ default: { render: () => null } }));
vi.mock("../../components/sharing/SharedBadge.vue", () => ({ default: { render: () => null } }));
vi.mock("../../components/common", () => ({
  CollapsibleSection: {
    props: ["title"],
    render() {
      const self = this as any;
      return h("section", { "data-section": self.title }, [
        self.$slots.actions?.(),
        self.$slots.default?.(),
      ]);
    },
  },
  EmptyState: { render: () => null },
}));

import FlowDetailPanel from "./FlowDetailPanel.vue";
import { useCatalogStore } from "../../stores/catalog-store";

/* eslint-disable vue/one-component-per-file */
// A select whose options are buttons: a click on one that is not disabled changes it.
const elSelect = defineComponent({
  inheritAttrs: false,
  props: { modelValue: { type: Number, default: null } },
  emits: ["change"],
  setup(props, { attrs, slots, emit }) {
    provide("pick", (value: number) => emit("change", value));
    return () =>
      h(
        "div",
        { "data-testid": attrs["data-testid"], "data-value": props.modelValue },
        slots.default?.(),
      );
  },
});
const elOption = defineComponent({
  props: {
    label: { type: String, default: "" },
    value: { type: Number, default: null },
    disabled: Boolean,
  },
  setup(props) {
    const pick = inject<(value: number) => void>("pick");
    return () =>
      h(
        "button",
        {
          class: "schema-option",
          disabled: props.disabled,
          onClick: () => !props.disabled && pick?.(props.value as number),
        },
        props.label,
      );
  },
});

const stubs: Record<string, FunctionalComponent> = {
  "el-select": elSelect as unknown as FunctionalComponent,
  "el-option": elOption as unknown as FunctionalComponent,
  "el-button": element("button"),
  "el-dropdown": (_, { slots }) => h("span", slots.default?.()),
  "el-dropdown-menu": () => null,
  "el-dropdown-item": () => null,
};

const hubFlow = flow({
  id: -201,
  name: "orders-clean",
  source: "hub",
  flow_path: "hub://flows/u-1",
});

const mount = async (row: FlowRegistration) => {
  const pinia = createPinia();
  setActivePinia(pinia);
  const store = useCatalogStore();
  store.flowSchedules = [{ id: -7, registration_id: row.id, enabled: true } as FlowSchedule];
  store.flowSchedulesFlowId = row.id;
  const favourited = vi.fn();
  const host = await mountIn(FlowDetailPanel, {
    props: { flow: row, artifacts: [], onToggleFavorite: favourited },
    pinia,
    stubs,
  });
  return { host, favourited };
};

const buttons = (host: HTMLElement) =>
  Array.from(host.querySelectorAll(".header-actions button")).map((button) => text(button));

describe("FlowDetailPanel", () => {
  it("shows a hub flow its run history, its schedules and Favourite, by the id its row carries", async () => {
    const { host, favourited } = await mount(hubFlow);

    expect(
      host.querySelector("[data-testid='run-history']")?.getAttribute("data-registration"),
    ).toBe("-201");
    expect(text(host.querySelector("[data-testid='schedules']"))).toBe("1");
    expect(buttons(host)).toEqual(["Run Flow", "Favorite", "Share", "Delete"]);
    (host.querySelectorAll(".header-actions button")[1] as HTMLButtonElement).click();
    expect(favourited).toHaveBeenCalledWith(-201);
  });

  it("lets only a person who manages a local flow edit its description", async () => {
    const editable = (host: HTMLElement) =>
      host.querySelector("[data-testid='description']")?.getAttribute("data-editable");

    expect(editable((await mount(flow({ id: 4 }))).host)).toBe("true");
    expect(editable((await mount(hubFlow)).host)).toBe("false");
    api.manages = false;
    onTestFinished(() => {
      api.manages = true;
    });
    expect(editable((await mount(flow({ id: 4 }))).host)).toBe("false");
  });

  it("pauses a hub flow's schedule through the schedule route a local one uses", async () => {
    api.updateSchedule.mockResolvedValue({});
    api.getSchedules.mockResolvedValue([]);
    const { host } = await mount(hubFlow);

    (host.querySelector("[data-testid='schedules']") as HTMLButtonElement).click();
    expect(api.updateSchedule).toHaveBeenCalledWith(-7, { enabled: false });
  });

  it("gives a hub flow Run, Add schedule, Run now and Cancel", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.flowSchedules = [{ id: -7, registration_id: -201, enabled: true } as FlowSchedule];
    store.flowSchedulesFlowId = -201;
    store.activeRuns = [{ id: -9, registration_id: -201 } as any];
    const running = await mountIn(FlowDetailPanel, {
      props: { flow: hubFlow, artifacts: [] },
      pinia,
      stubs,
    });
    expect(buttons(running)).toContain("Cancel Run");

    const { host } = await mount(hubFlow);
    expect(buttons(host)).toContain("Run Flow");
    expect(text(host.querySelector("[data-section='Schedules'] button:not([data-testid])"))).toBe(
      "Add",
    );
    const schedules = host.querySelector("[data-testid='schedules']");
    expect(schedules?.getAttribute("data-run-now-off")).toBe("false");
  });

  it("gives a hub flow Rename and Delete through core's routes by its own id", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const deleted = vi.fn();
    const renamed = vi.fn();
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: hubFlow, artifacts: [], onDeleteFlow: deleted, onRenameFlow: renamed },
      pinia,
      stubs,
    });
    (host.querySelector("[title='Delete flow']") as HTMLButtonElement).click();
    expect(deleted).toHaveBeenCalledWith(-201);
    expect(host.querySelector("[title='Rename']")).not.toBeNull();
  });

  it("gives a hub flow Share and leaves out what needs the file here, the API panel", async () => {
    const { host } = await mount(hubFlow);

    expect(buttons(host)).toContain("Share");
    expect(host.querySelector("[data-testid='api-panel']")).toBeNull();
    expect(host.querySelector(".missing-banner")).toBeNull();
  });

  it("keeps a local flow's page as it was: Run, Open, Copy, Share, Delete and Add schedule", async () => {
    const { host } = await mount(flow());

    expect(buttons(host)).toEqual(
      expect.arrayContaining([
        "Run Flow",
        "Open in Designer",
        "Modify in notebook",
        "Favorite",
        "Share",
        "Delete",
      ]),
    );
    expect(text(host.querySelector("[data-section='Schedules'] button:not([data-testid])"))).toBe(
      "Add",
    );
    expect(host.querySelector("[data-testid='api-panel']")).not.toBeNull();
  });

  it("opens a table of a schema kept elsewhere as that catalog's table, and its own tables as before", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.tree = [
      ns({
        id: 7,
        name: "polaris",
        kept_elsewhere: true,
        children: [ns({ id: 8, name: "sales", parent_id: 7, level: 1, kept_elsewhere: true })],
      }),
      ns({ id: 1, name: "General", children: [ns({ id: 2, name: "default", parent_id: 1 })] }),
    ];
    const outside = vi.fn();
    const own = vi.fn();
    const host = await mountIn(FlowDetailPanel, {
      props: {
        flow: flow({
          tables_read: [{ id: 30, name: "orders", namespace_id: 8 }],
          tables_produced: [{ id: 31, name: "orders_clean", namespace_id: 2 }],
        }),
        artifacts: [],
        onSelectExternalTable: outside,
        onSelectTable: own,
      },
      pinia,
      stubs,
    });

    (host.querySelector(".read-item") as HTMLElement).click();
    expect(outside).toHaveBeenCalledWith({ catalogId: 7, schemaId: 8, name: "orders" });
    expect(own).not.toHaveBeenCalled();
    (host.querySelector(".produced-item") as HTMLElement).click();
    expect(own).toHaveBeenCalledWith(31);
  });

  it("moves a local flow to another schema the person may write, and not to the one it is in", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.tree = [
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 2, name: "default", parent_id: 1, level: 1 })],
      }),
      ns({
        id: 10,
        name: "Finance",
        children: [ns({ id: 11, name: "reports", parent_id: 10, level: 1 })],
      }),
    ];
    const moved = vi.fn();
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: flow({ id: 4, namespace_id: 2 }), artifacts: [], onMoveFlow: moved },
      pinia,
      stubs,
    });

    const select = host.querySelector("[data-testid='flow-schema-select']");
    expect(select?.getAttribute("data-value")).toBe("2");
    const options = Array.from(host.querySelectorAll<HTMLButtonElement>(".schema-option"));
    expect(options.map((o) => text(o))).toEqual(["General / default", "Finance / reports"]);
    options[0].click();
    expect(moved).not.toHaveBeenCalled();
    options[1].click();
    expect(moved).toHaveBeenCalledWith(4, 11);
  });

  it("shows a schema the flow sits in but the person may not write as the current one, not as a target", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.tree = [
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 2, name: "default", parent_id: 1, level: 1 })],
      }),
      ns({
        id: 20,
        name: "Shared",
        can_write: false,
        children: [ns({ id: 21, name: "readonly", parent_id: 20, level: 1, can_write: false })],
      }),
    ];
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: flow({ namespace_id: 21 }), artifacts: [] },
      pinia,
      stubs,
    });

    const options = Array.from(host.querySelectorAll<HTMLButtonElement>(".schema-option"));
    expect(options.map((o) => [text(o), o.disabled])).toEqual([
      ["Shared / readonly", true],
      ["General / default", false],
    ]);
  });

  it("offers no move into a schema the person may not write, whatever its place says", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.tree = [
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 2, name: "default", parent_id: 1, level: 1 })],
      }),
      ns({
        id: 10,
        name: "finance7",
        children: [ns({ id: 11, name: "flows", parent_id: 10, level: 1, can_write: false })],
      }),
    ];
    api.getSavePlaces.mockResolvedValueOnce([
      { namespace_id: 11, label: "Project home", preferred: true },
    ]);
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: flow({ id: 4, namespace_id: 2 }), artifacts: [] },
      pinia,
      stubs,
    });
    await settle();

    const options = Array.from(host.querySelectorAll<HTMLButtonElement>(".schema-option"));
    expect(options.map((o) => text(o))).toEqual(["General / default"]);
  });

  it("offers no move into a schema a new flow would be refused in, and says why", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.tree = [
      ns({
        id: 1,
        name: "General",
        children: [ns({ id: 2, name: "default", parent_id: 1, level: 1 })],
      }),
      ns({
        id: 10,
        name: "ledger",
        children: [ns({ id: 11, name: "scratch", parent_id: 10, level: 1 })],
      }),
    ];
    const refusal =
      "A flow saved here is not published, because ledger.scratch does not exist on the hub.";
    api.getSavePlaces.mockResolvedValueOnce([{ namespace_id: 11, refusal }]);
    const moved = vi.fn();
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: flow({ id: 4, namespace_id: 2 }), artifacts: [], onMoveFlow: moved },
      pinia,
      stubs,
    });
    await settle();

    const options = Array.from(host.querySelectorAll<HTMLButtonElement>(".schema-option"));
    expect(options.map((o) => [text(o), o.disabled, o.getAttribute("title")])).toEqual([
      ["General / default", false, null],
      ["ledger / scratch", true, refusal],
    ]);
    options[1].click();
    expect(moved).not.toHaveBeenCalled();
  });

  it("offers a hub flow no schema to move to", async () => {
    const { host } = await mount(hubFlow);

    expect(host.querySelector("[data-testid='flow-schema']")).toBeNull();
  });

  it("holds the schedules and artifacts sections while they still hold another flow's", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const store = useCatalogStore();
    store.flowSchedules = [{ id: 3, registration_id: 5, enabled: true } as FlowSchedule];
    store.flowSchedulesFlowId = 5;
    store.flowArtifactsFlowId = 5;
    const host = await mountIn(FlowDetailPanel, {
      props: { flow: flow({ id: 6 }), artifacts: [{ id: 1, name: "model" }] },
      pinia,
      stubs,
    });

    expect(host.querySelector("[data-testid='schedules']")).toBeNull();
    expect(host.querySelector("[data-testid='flow-schedules-pending']")).not.toBeNull();
    expect(host.querySelector("[data-testid='flow-artifacts-pending']")).not.toBeNull();
    expect(host.querySelector(".artifact-row")).toBeNull();
  });
});
