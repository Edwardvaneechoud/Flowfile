// One waiting proposal per flow, and what an undo or redo of an accepted one does to its run.
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";

const mocks = vi.hoisted(() => ({
  accept: vi.fn(),
  reject: vi.fn(),
  noteRunChange: vi.fn<(...args: unknown[]) => boolean>(() => true),
  agent: {
    currentSessionId: null as string | null,
    status: "completed",
    runFlowId: null as number | null,
    lastResult: null as { diff_id: string; diff_payload: unknown } | null,
    clearLastResultDiffPayload: vi.fn(),
    resumeAfterReject: vi.fn(),
  },
  host: null as unknown as ReturnType<
    typeof import("../__fixtures__/assistantHost").fakeAssistantHost
  >,
}));
vi.mock("../services/aiDiffClient", () => ({
  AiDiffHttpError: class extends Error {},
  stageDiff: vi.fn(),
  acceptDiff: mocks.accept,
  rejectDiff: mocks.reject,
}));
vi.mock("../features/assistant/host", () => ({ assistantHost: () => mocks.host.host }));
vi.mock("./ai-agent-store", () => ({ useAiAgentStore: () => mocks.agent }));
vi.mock("./ai-store", () => ({
  useAiStore: () => ({
    noteRunChange: mocks.noteRunChange,
    appendMessages: vi.fn(),
    agentRequest: () => ({ history: [], heldValues: false }),
  }),
}));

import { fakeAssistantHost } from "../__fixtures__/assistantHost";
import { useAiDiffStore } from "./ai-diff-store";

const diffOf = (diff_id: string, flow_id: number, rationale: string | null = null) =>
  ({
    diff_id,
    session_id: `s-${diff_id}`,
    flow_id,
    rationale,
    additions: [],
    modifications: [],
    connections_added: [],
    deletions: [{ delete_node_id: 1, audit_id: null }],
    connections_removed: [],
  }) as GraphDiffPayload;

const accepted = (diff_id: string) => ({
  status: "accepted",
  diff_id,
  applied_node_ids: [],
  applied_connection_count: 0,
  removed_node_ids: [1],
  removed_connection_count: 0,
  audit_ids_updated: [],
  history_action: "batch",
});

const openFlow = (flowId: number | null) => {
  mocks.host.host.context.flowId = flowId;
  mocks.host.host.context.designerFlowId = flowId;
};

beforeEach(() => {
  vi.clearAllMocks();
  mocks.host = fakeAssistantHost();
  Object.assign(mocks.agent, {
    currentSessionId: null,
    status: "completed",
    runFlowId: null,
    lastResult: null,
  });
  mocks.accept.mockImplementation(async (id: string) => accepted(id));
  mocks.reject.mockResolvedValue({ status: "rejected" });
  setActivePinia(createPinia());
  openFlow(1);
});

describe("a waiting proposal per flow", () => {
  it("keeps one flow's proposal while another flow gets its own", async () => {
    const store = useAiDiffStore();
    store.setCurrentDiff(diffOf("a", 1));
    openFlow(2);
    expect(store.currentDiff?.diff_id).toBe("a");
    store.setCurrentDiff(diffOf("b", 2));
    expect(store.currentDiff?.diff_id).toBe("b");

    await store.accept();
    openFlow(1);
    expect(store.currentDiff?.diff_id).toBe("a");
    expect(store.replacedDiffIds).toEqual([]);
    expect(mocks.accept).toHaveBeenCalledTimes(1);
  });

  it("names the one a newer proposal of the same flow replaced", () => {
    const store = useAiDiffStore();
    store.setCurrentDiff(diffOf("a", 1));
    store.setCurrentDiff(diffOf("a2", 1));
    store.setCurrentDiff(diffOf("a2", 1));
    expect(store.waitingDiffs.map((d) => d.diff_id)).toEqual(["a2"]);
    expect(store.replacedDiffIds).toEqual(["a"]);
  });

  it("finishes an accept on its own flow when the person went to another one meanwhile", async () => {
    const store = useAiDiffStore();
    store.setCurrentDiff(diffOf("a", 1));
    let answer!: (value: unknown) => void;
    mocks.accept.mockReturnValue(new Promise((resolve) => (answer = resolve)));
    const accepting = store.accept();
    openFlow(2);
    store.setCurrentDiff(diffOf("b", 2));
    expect((mocks.accept.mock.calls[0]![2] as AbortSignal).aborted).toBe(false);
    answer(accepted("a"));
    await accepting;

    expect(store.waitingDiffs.map((d) => d.diff_id)).toEqual(["b"]);
    expect(store.acceptedDiffIds).toEqual(["a"]);
    expect(store.lastApplyResult).toBeNull();
    expect(mocks.host.commands).toContainEqual({ type: "reloadFlow", flowId: 1 });
  });

  it("shows an error only with the proposal it is about", async () => {
    const store = useAiDiffStore();
    store.setCurrentDiff(diffOf("b", 2));
    store.setCurrentDiff(diffOf("a", 1));
    let fail!: (error: Error) => void;
    mocks.accept.mockReturnValue(new Promise((_, reject) => (fail = reject)));
    const accepting = store.accept();
    openFlow(2);
    fail(new Error("no connection"));
    await accepting;
    expect(store.error).toBeNull();
    expect(store.currentDiff?.diff_id).toBe("b");
  });

  it("clears the shown proposal only, and a closed flow's with its kept copy", () => {
    const store = useAiDiffStore();
    mocks.agent.lastResult = { diff_id: "b", diff_payload: { diff_id: "b" } };
    store.setCurrentDiff(diffOf("b", 2));
    store.setCurrentDiff(diffOf("a", 1));
    store.clear();
    expect(store.waitingDiffs.map((d) => d.diff_id)).toEqual(["b"]);
    store.dropFlow(2);
    expect(store.currentDiff).toBeNull();
    expect(mocks.agent.clearLastResultDiffPayload).toHaveBeenCalledTimes(1);
  });

  it("keeps the last run's stored proposal when another flow's is accepted", async () => {
    const store = useAiDiffStore();
    mocks.agent.lastResult = { diff_id: "b", diff_payload: { diff_id: "b" } };
    store.setCurrentDiff(diffOf("b", 2));
    store.setCurrentDiff(diffOf("a", 1));
    await store.accept();
    expect(mocks.agent.clearLastResultDiffPayload).not.toHaveBeenCalled();
  });

  it("sends a reject reason to the run that made the proposal, not to the newest one", async () => {
    const store = useAiDiffStore();
    mocks.agent.currentSessionId = "s-b";
    mocks.agent.lastResult = { diff_id: "b", diff_payload: { diff_id: "b" } };
    store.setCurrentDiff(diffOf("b", 2));
    store.setCurrentDiff(diffOf("a", 1));
    await store.reject("only paid ones");
    expect(mocks.agent.resumeAfterReject).toHaveBeenCalledWith(
      "s-a",
      "only paid ones",
      "a",
      expect.anything(),
    );
    expect(mocks.agent.runFlowId).toBe(1);
  });

  it("moves every waiting proposal to another window and back", async () => {
    const store = useAiDiffStore();
    store.setCurrentDiff(diffOf("c", 3));
    await store.accept();
    store.noteHistoryStep(3, "undo", "AI diff (1 ops)");
    store.setCurrentDiff(diffOf("b", 2));
    store.setCurrentDiff(diffOf("a0", 1));
    store.setCurrentDiff(diffOf("a", 1));
    const state = store.exportState();

    setActivePinia(createPinia());
    const other = useAiDiffStore();
    expect(other.importState(JSON.parse(JSON.stringify(state)))).toBe(true);
    expect(other.exportState()).toEqual(state);
    openFlow(2);
    expect(other.currentDiff?.diff_id).toBe("b");
    expect(other.replacedDiffIds).toEqual(["a0"]);
    expect(other.undoneDiffIds).toEqual(["c"]);
    expect(other.importState({ ...state, waitingDiffs: [{ diff_id: 1 }] })).toBe(false);
  });
});

describe("the Applied line", () => {
  it("goes on another flow, after an undo and on Clear", async () => {
    const store = useAiDiffStore();
    const apply = async () => {
      openFlow(1);
      store.setCurrentDiff(diffOf("a", 1));
      await store.accept();
      expect(store.lastApplyResult).not.toBeNull();
    };
    await apply();
    openFlow(2);
    expect(store.lastApplyResult).toBeNull();
    await apply();
    store.noteHistoryStep(1, "undo", "Move node");
    expect(store.lastApplyResult).toBeNull();
    await apply();
    store.clearOutcome();
    expect(store.lastApplyResult).toBeNull();
  });
});

describe("undo and redo of an accepted change", () => {
  const accept = async (store: ReturnType<typeof useAiDiffStore>, diff: GraphDiffPayload) => {
    store.setCurrentDiff(diff);
    await store.accept();
  };

  it("marks the run whose change was undone, newest first, and unmarks it on redo", async () => {
    const store = useAiDiffStore();
    await accept(store, diffOf("a", 1, "Adds a filter"));
    await accept(store, diffOf("b", 1));
    await accept(store, diffOf("c", 1));
    mocks.noteRunChange.mockClear();

    store.noteHistoryStep(1, "undo", "Move node");
    store.noteHistoryStep(2, "undo", "AI diff (1 ops)");
    expect(store.undoneDiffIds).toEqual([]);
    store.noteHistoryStep(1, "undo", "AI diff (1 ops)");
    store.noteHistoryStep(1, "undo", "AI diff (1 ops)");
    store.noteHistoryStep(1, "undo", "AI diff: Adds a filter");
    expect(store.undoneDiffIds).toEqual(["c", "b", "a"]);
    expect(mocks.noteRunChange.mock.calls.map((call) => call.slice(0, 2))).toEqual([
      ["c", "undone"],
      ["b", "undone"],
      ["a", "undone"],
    ]);

    store.noteHistoryStep(1, "redo", "AI diff: Adds a filter");
    store.noteHistoryStep(1, "redo", "AI diff (1 ops)");
    expect(store.undoneDiffIds).toEqual(["c"]);
    expect(mocks.noteRunChange).toHaveBeenLastCalledWith("b", "accepted", null);
  });

  it("undoes the open flow's last change as the toolbar does", async () => {
    const store = useAiDiffStore();
    await expect(store.undoLastChange()).resolves.toBe("done");
    await expect(store.undoLastChange(2)).resolves.toBe("failed");
    openFlow(null);
    await expect(store.undoLastChange()).resolves.toBe("failed");
    expect(mocks.host.commands).toEqual([{ type: "undoLastChange", flowId: 1 }]);
  });

  it("asks the app window for it from the assistant's own window, and marks each step told once", async () => {
    vi.stubGlobal("window", { location: { hash: "#/assistant" } });
    const { POPOUT_ROUTES } = await import("../../lib/popoutWindow");
    window.location.hash = `#${POPOUT_ROUTES.ai}`;
    const store = useAiDiffStore();
    await accept(store, diffOf("a", 1));
    const told = (action: "undo" | "redo", seq: number) => {
      const description = "AI diff (1 ops)";
      mocks.host.host.context.historyStep = { flowId: 1, action, description, seq };
    };

    await expect(store.undoLastChange()).resolves.toBe("done");
    expect(store.undoneDiffIds).toEqual([]);
    told("undo", 1);
    expect(mocks.host.commands.at(-1)).toEqual({ type: "undoLastChange", flowId: 1 });
    expect(store.undoneDiffIds).toEqual(["a"]);
    expect(mocks.noteRunChange).toHaveBeenLastCalledWith("a", "undone", null);
    // the toolbar's own steps reach it the same way, and the same step told again does nothing
    told("redo", 2);
    told("redo", 2);
    expect(store.undoneDiffIds).toEqual([]);
    expect(mocks.noteRunChange).toHaveBeenCalledTimes(3);

    mocks.host.host.run = async () => {
      throw new Error("There is nothing to undo in this flow.");
    };
    await expect(store.undoLastChange()).resolves.toBe("nothing");
    mocks.host.host.run = async () => {
      throw new Error("The app window did not answer.");
    };
    await expect(store.undoLastChange()).resolves.toBe("failed");
    vi.unstubAllGlobals();
  });

  it("leaves the steps told to the app window itself, which notes them as they run", async () => {
    const store = useAiDiffStore();
    await accept(store, diffOf("a", 1));
    mocks.host.host.context.historyStep = {
      flowId: 1,
      action: "undo",
      description: "AI diff (1 ops)",
      seq: 1,
    };
    expect(store.undoneDiffIds).toEqual([]);
  });
});
