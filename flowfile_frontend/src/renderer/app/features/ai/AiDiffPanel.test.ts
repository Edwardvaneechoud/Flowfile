// @vitest-environment happy-dom
// The Applied line and an error go at the next request and on Clear; a closed flow's change goes too.
import { beforeEach, describe, expect, it, vi } from "vitest";
import { reactive, ref } from "vue";
import { mountIn, settle } from "../../__fixtures__/mount";

const m = vi.hoisted(() => ({ diff: null as any, ai: null as any, work: null as any }));
vi.mock("../../stores/ai-diff-store", () => ({ useAiDiffStore: () => m.diff }));
vi.mock("../../stores/ai-store", () => ({ useAiStore: () => m.ai }));
vi.mock("../assistant/assistantBusy", () => ({ useAssistantWork: () => m.work }));
vi.mock("../assistant/host", () => ({ assistantHost: () => ({ run: vi.fn() }) }));
vi.mock("./AiDiffPreview.vue", () => ({ default: { render: () => null } }));

import AiDiffPanel from "./AiDiffPanel.vue";

const applied = {
  applied_node_ids: [1],
  modified_node_ids: [],
  removed_node_ids: [],
  applied_connection_count: 0,
  removed_connection_count: 0,
};

beforeEach(async () => {
  m.work = ref(null);
  m.diff = reactive({
    currentDiff: null,
    waitingDiffs: [{ flow_id: 1 }, { flow_id: 2 }],
    lastApplyResult: applied,
    staleNotice: null,
    loading: false,
    error: null,
    clearOutcome: vi.fn(() => (m.diff.lastApplyResult = null)),
    dropFlow: vi.fn(),
  });
  m.ai = reactive({
    chatCleared: 0,
    openFlows: {} as Record<number, string>,
    designerFlowId: 1,
    flowNameOf: () => null,
    isFlowOpen: (id: number) => id in m.ai.openFlows,
  });
});

describe("AiDiffPanel", () => {
  it("drops the Applied line when a new request starts, not for the accept itself", async () => {
    const el = await mountIn(AiDiffPanel, {});
    expect(el.textContent).toContain("Applied: 1 step added.");
    m.diff.loading = true;
    m.work.value = "other";
    await settle();
    expect(m.diff.clearOutcome).not.toHaveBeenCalled();

    m.diff.loading = false;
    m.work.value = "reply";
    await settle();
    expect(m.diff.clearOutcome).toHaveBeenCalledTimes(1);
    expect(el.textContent).not.toContain("Applied");
  });

  it("drops it on Clear", async () => {
    await mountIn(AiDiffPanel, {});
    m.ai.chatCleared += 1;
    await settle();
    expect(m.diff.clearOutcome).toHaveBeenCalledTimes(1);
  });

  it("drops the waiting change of a flow that is no longer open", async () => {
    await mountIn(AiDiffPanel, {});
    m.ai.openFlows = { 1: "Sales" };
    await settle();
    expect(m.diff.dropFlow.mock.calls).toEqual([[2]]);
  });
});
