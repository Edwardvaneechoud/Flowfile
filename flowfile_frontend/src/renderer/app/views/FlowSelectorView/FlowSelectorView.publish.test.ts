// @vitest-environment happy-dom
// Closing a changed tab where the catalog is a hub's: Yes, then Publish to hub… in the save dialog opens the publish
// dialog for that flow, and the tab closes once a publish is done and the dialog is closed; without a publish it stays.
import { defineComponent, h, ref } from "vue";
import { createPinia } from "pinia";
import { describe, expect, it, vi } from "vitest";
import { element, mountIn, settle } from "../../__fixtures__/mount";

const flowApi = vi.hoisted(() => {
  // A module the tab bar imports reads localStorage as it loads.
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
  return { getAllFlows: vi.fn(), getFlowSettings: vi.fn() };
});

vi.mock("../../api", () => ({ FlowApi: flowApi }));
vi.mock("../../services/axios.config", () => ({ default: {} }));

/* eslint-disable vue/one-component-per-file */
vi.mock("../DesignerView/SaveConfirmationModal.vue", () => ({
  default: defineComponent({
    emits: ["save", "dont-save", "cancelled"],
    setup(_, { emit, expose }) {
      const flowId = ref<number | null>(null);
      expose({ open: (id: number) => (flowId.value = id) });
      return () =>
        flowId.value === null
          ? null
          : h("button", {
              "data-testid": "confirm-yes",
              onClick: () => emit("save", flowId.value),
            });
    },
  }),
}));

// As the real dialog: Publish to hub… emits `publish`, then its close emits `save-cancelled`.
vi.mock("../../features/designer/components/SaveDialog.vue", () => ({
  default: defineComponent({
    props: { visible: Boolean, flowId: { type: Number, default: 0 } },
    emits: ["save-complete", "save-cancelled", "update:visible", "publish"],
    setup(props, { emit, expose }) {
      const open = ref(false);
      expose({ open: () => (open.value = true) });
      const publish = async () => {
        open.value = false;
        emit("publish");
        await Promise.resolve();
        emit("save-cancelled", props.flowId);
      };
      return () =>
        open.value ? h("button", { "data-testid": "save-publish", onClick: publish }) : null;
    },
  }),
}));

vi.mock("../../features/designer/components/HubPublishDialog.vue", () => ({
  default: defineComponent({
    props: {
      visible: Boolean,
      flowId: { type: Number, default: 0 },
      hubOrigin: { type: Object, default: null },
      flowName: { type: String, default: "" },
    },
    emits: ["update:visible", "published", "open-flow", "merged"],
    setup(props, { emit }) {
      return () =>
        props.visible
          ? h(
              "div",
              {
                "data-testid": "publish-dialog",
                "data-flow": props.flowId,
                "data-name": props.flowName,
                "data-version": props.hubOrigin?.version ?? "",
              },
              [
                h("button", {
                  "data-testid": "publish",
                  onClick: () => emit("published", { version: 4, name: props.flowName }),
                }),
                h("button", {
                  "data-testid": "publish-as-new",
                  onClick: () => emit("published", { version: 1, name: "copy", flow_id: 77 }),
                }),
                h("button", {
                  "data-testid": "close",
                  onClick: () => emit("update:visible", false),
                }),
              ],
            )
          : null;
    },
  }),
}));

import FlowSelectorView from "./FlowSelectorView.vue";

const flow = {
  flow_id: 12,
  name: "other-flow",
  display_name: null,
  path: "/flows/other-flow.yaml",
  has_unsaved_changes: true,
  hub_origin: { flow_uuid: "u-1", version: 3 },
};

const stubs = {
  ElTooltip: element("div"),
  ElDropdown: element("div"),
  ElDropdownMenu: element("div"),
  ElDropdownItem: element("div"),
};

const click = async (root: HTMLElement, testid: string) => {
  const el = root.querySelector<HTMLElement>(`[data-testid="${testid}"]`);
  expect(el, testid).not.toBeNull();
  el!.click();
  await settle();
};

const closeAndPublish = async () => {
  flowApi.getAllFlows.mockResolvedValue([flow]);
  flowApi.getFlowSettings.mockResolvedValue(flow);
  const closed = vi.fn();
  const root = await mountIn(FlowSelectorView, {
    props: { onCloseTab: closed },
    pinia: createPinia(),
    stubs,
  });
  root.querySelector<HTMLElement>(".close-icon")!.click();
  await settle();
  await click(root, "confirm-yes");
  await click(root, "save-publish");
  return { root, closed };
};

describe("closing a changed tab with Publish to hub…", () => {
  it("opens the publish dialog for the flow being closed", async () => {
    const { root, closed } = await closeAndPublish();
    const dialog = root.querySelector<HTMLElement>('[data-testid="publish-dialog"]');
    expect(dialog?.dataset).toMatchObject({ flow: "12", name: "other-flow", version: "3" });
    expect(closed).not.toHaveBeenCalled();
  });

  it("closes the tab when the dialog is closed after a publish", async () => {
    const { root, closed } = await closeAndPublish();
    await click(root, "publish");
    expect(closed).not.toHaveBeenCalled();
    await click(root, "close");
    expect(closed).toHaveBeenCalledWith(12);
    expect(root.querySelector('[data-testid="publish-dialog"]')).toBeNull();
  });

  it("closes the flow under its new id after a publish as a new flow", async () => {
    const { root, closed } = await closeAndPublish();
    await click(root, "publish-as-new");
    await click(root, "close");
    expect(closed).toHaveBeenCalledWith(77);
  });

  it("keeps the tab open when the dialog is closed without a publish", async () => {
    const { root, closed } = await closeAndPublish();
    await click(root, "close");
    expect(closed).not.toHaveBeenCalled();
    expect(root.querySelector('[data-testid="publish-dialog"]')).toBeNull();
  });
});
