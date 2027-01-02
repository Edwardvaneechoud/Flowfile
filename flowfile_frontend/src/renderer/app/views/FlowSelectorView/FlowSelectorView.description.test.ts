// @vitest-environment happy-dom
// Closing a saved flow whose description is still being written asks first; Yes applies the text before the save.
import { defineComponent, h, ref } from "vue";
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { httpError } from "../../__fixtures__/promises";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";

const mocks = vi.hoisted(() => {
  // A module the tab bar imports reads localStorage as it loads.
  vi.stubGlobal("localStorage", {
    getItem: () => null,
    setItem: () => undefined,
    removeItem: () => undefined,
  });
  return {
    flowApi: { getAllFlows: vi.fn(), getFlowSettings: vi.fn() },
    get: vi.fn(),
    post: vi.fn(),
    error: vi.fn(),
  };
});

vi.mock("element-plus", async (original) => ({
  ...(await original<typeof import("element-plus")>()),
  ElMessage: { error: mocks.error },
}));
vi.mock("../../api", () => ({ FlowApi: mocks.flowApi }));
vi.mock("../../services/axios.config", () => ({
  default: { get: mocks.get, post: mocks.post },
  mutationGeneration: () => 0,
}));
vi.mock("../../features/designer/components/HubPublishDialog.vue", () => ({
  default: { render: () => null },
}));

/* eslint-disable vue/one-component-per-file */
vi.mock("../DesignerView/SaveConfirmationModal.vue", () => ({
  default: defineComponent({
    emits: ["save", "dont-save", "cancelled"],
    setup(_, { emit, expose }) {
      const asked = ref<{ id: number; note: string | null } | null>(null);
      const answer = (event: "save" | "dont-save") => () => {
        const { id } = asked.value!;
        asked.value = null;
        emit(event, id);
      };
      expose({
        open: (id: number, _name: string | null, note: string | null) => {
          asked.value = { id, note };
        },
      });
      return () =>
        asked.value === null
          ? null
          : h("div", { "data-testid": "confirm" }, [
              asked.value.note,
              h("button", { "data-testid": "yes", onClick: answer("save") }),
              h("button", { "data-testid": "no", onClick: answer("dont-save") }),
            ]);
    },
  }),
}));
vi.mock("../../features/designer/components/SaveDialog.vue", () => ({
  default: defineComponent({
    props: { flowId: { type: Number, default: 0 } },
    emits: ["save-complete", "save-cancelled", "update:visible", "publish"],
    setup(props, { emit, expose }) {
      expose({ open: () => emit("save-complete", props.flowId) });
      return () => null;
    },
  }),
}));

import { flowKey, useFlowDescriptionStore } from "../../stores/flow-description-store";
import FlowSelectorView from "./FlowSelectorView.vue";

const flow = {
  flow_id: 12,
  name: "sales",
  display_name: null,
  path: "/flows/sales.yaml",
  description: null,
  has_unsaved_changes: false,
};
const stubs = {
  ElTooltip: element("div"),
  ElDropdown: element("div"),
  ElDropdownMenu: element("div"),
  ElDropdownItem: element("div"),
};

const closeTab = async (typed: string | null) => {
  const pinia = createPinia();
  setActivePinia(pinia);
  const descriptions = useFlowDescriptionStore();
  if (typed !== null) descriptions.startEdit(flowKey(12), "").text = typed;
  const closed = vi.fn();
  const root = await mountIn(FlowSelectorView, { props: { onCloseTab: closed }, pinia, stubs });
  root.querySelector<HTMLElement>(".close-icon")!.click();
  await settle();
  const answer = async (id: "yes" | "no") => {
    root.querySelector<HTMLElement>(`[data-testid="${id}"]`)!.click();
    await settle();
  };
  return { closed, answer, descriptions, asked: root.querySelector('[data-testid="confirm"]') };
};

beforeEach(() => {
  mocks.flowApi.getAllFlows.mockResolvedValue([flow]);
  mocks.flowApi.getFlowSettings.mockResolvedValue(flow);
  mocks.get.mockReset().mockResolvedValue({ data: null });
  mocks.post.mockReset().mockResolvedValue({ data: { ...flow, description: "Typed" } });
  mocks.error.mockReset();
});

describe("closing a saved flow whose description is being written", () => {
  it("closes at once when nothing was typed", async () => {
    const { closed, asked } = await closeTab("");
    expect(asked).toBeNull();
    expect(closed).toHaveBeenCalledWith(12);
  });

  it("asks, and Yes applies the text before the save", async () => {
    const { closed, answer, asked } = await closeTab("Typed");
    expect(text(asked)).toBe(
      "The description you are writing is not applied yet. Yes applies it too.",
    );
    expect(closed).not.toHaveBeenCalled();
    await answer("yes");
    expect(mocks.post.mock.calls[0].slice(0, 2)).toEqual([
      "/editor/flow_description/",
      { flow_id: 12, description: "Typed" },
    ]);
    expect(closed).toHaveBeenCalledWith(12);
  });

  it("keeps the tab and the text when core refuses it", async () => {
    mocks.post.mockRejectedValue(httpError(422, "Too long."));
    const { closed, answer, descriptions } = await closeTab("Typed");
    await answer("yes");
    expect(mocks.error).toHaveBeenCalledWith(expect.objectContaining({ message: "Too long." }));
    expect(closed).not.toHaveBeenCalled();
    expect(descriptions.edits[flowKey(12)].text).toBe("Typed");
  });

  it("drops the text on No", async () => {
    const { closed, answer, descriptions } = await closeTab("Typed");
    await answer("no");
    expect(mocks.post).not.toHaveBeenCalled();
    expect(closed).toHaveBeenCalledWith(12);
    expect(descriptions.edits[flowKey(12)]).toBeUndefined();
  });
});
