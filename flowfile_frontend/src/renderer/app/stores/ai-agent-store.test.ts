// Unit tests for the agent store.
//
// The store wraps three pure-fetch / SSE wrappers from
// `services/aiStreamClient` + `api/ai.api`. Both modules are mocked at
// import time so the tests don't reach the network or hit DOM globals.
// AiDiffHttpError, AiStreamHttpError, and AiDisabledError are re-declared
// in the mock so `instanceof` checks in the store still match.

import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick, reactive } from "vue";

import type { PersistedAgentState } from "./ai-agent-store-persistence";

// Hoisted mock factories — must run before store imports.
const mockSymbols = vi.hoisted(() => {
  class AiStreamHttpError extends Error {
    constructor(
      public readonly status: number,
      public readonly detail: string,
    ) {
      super(detail || `HTTP ${status}`);
      this.name = "AiStreamHttpError";
    }
  }
  class AiDisabledError extends Error {
    constructor(message = "AI features are disabled.") {
      super(message);
      this.name = "AiDisabledError";
    }
  }
  const emptyHydrated = (): PersistedAgentState => ({
    events: [],
    currentSessionId: null,
    status: "idle",
    driftDetail: null,
    lastResult: null,
    error: null,
  });
  return {
    AiStreamHttpError,
    AiDisabledError,
    streamAgentSession: vi.fn(),
    resumeAgentSessionStream: vi.fn(),
    streamAgentFollowup: vi.fn(),
    abortAgentSession: vi.fn(),
    discardAgentSession: vi.fn(),
    getAgentSession: vi.fn(),
    diffStoreSetCurrentDiff: vi.fn(),
    editorStoreOpenAiDrawer: vi.fn(),
    // Diff-store `currentDiff` is read by the hydration block to
    // skip clobbering an actively-staged diff. Tests mutate this
    // state directly to control the branch.
    diffStoreState: { currentDiff: null as unknown },
    // `loadPersistedAgentState` is mocked so tests can drive the
    // hydration path without round-tripping a real `sessionStorage`
    // (vitest env is `node`; `window` is undefined). Default returns
    // empty state so the existing tests stay no-op on hydrate.
    loadPersistedAgentState: vi.fn(() => emptyHydrated()),
    persistAgentState: vi.fn(),
    clearPersistedAgentState: vi.fn(),
    emptyHydrated,
    // The one "AI is off" flag, which the store sets on a 503, and the person's data switch.
    aiSettings: { aiDisabled: false, sendsData: true },
    // Where a run's ending goes to outlive its events: the chat trail.
    keepAgentEnding: vi.fn(),
  };
});

vi.mock("../services/aiStreamClient", () => ({
  AiStreamHttpError: mockSymbols.AiStreamHttpError,
  streamAgentSession: mockSymbols.streamAgentSession,
  resumeAgentSessionStream: mockSymbols.resumeAgentSessionStream,
  streamAgentFollowup: mockSymbols.streamAgentFollowup,
}));

vi.mock("../api/ai.api", () => ({
  AiDisabledError: mockSymbols.AiDisabledError,
  abortAgentSession: mockSymbols.abortAgentSession,
  discardAgentSession: mockSymbols.discardAgentSession,
  getAgentSession: mockSymbols.getAgentSession,
}));

vi.mock("./ai-diff-store", () => ({
  useAiDiffStore: () => ({
    get currentDiff() {
      return mockSymbols.diffStoreState.currentDiff;
    },
    setCurrentDiff: mockSymbols.diffStoreSetCurrentDiff,
  }),
}));

vi.mock("./editor-store", () => ({
  useEditorStore: () => ({
    openAiDrawer: mockSymbols.editorStoreOpenAiDrawer,
  }),
}));

// The assistant host's other stores, which these tests do not reach.
vi.mock("./node-store", () => ({ useNodeStore: () => ({}) }));
vi.mock("./flow-sync-store", () => ({ useFlowSyncStore: () => ({ rekeyedTo: null }) }));
vi.mock("./ai-settings-store", () => ({
  useAiSettingsStore: () => mockSymbols.aiSettings,
}));

vi.mock("./ai-store", () => ({
  useAiStore: () => ({ keepAgentEnding: mockSymbols.keepAgentEnding }),
}));

vi.mock("./aiStorageOwner", () => ({ aiStorageOwner: () => undefined }));

vi.mock("./ai-agent-store-persistence", () => ({
  loadPersistedAgentState: mockSymbols.loadPersistedAgentState,
  persistAgentState: mockSymbols.persistAgentState,
  clearPersistedAgentState: mockSymbols.clearPersistedAgentState,
}));

// A canvas with a selection, which `start()` must not read.
type FakeSelectedNodeRef = { id: string; data?: { id?: number | string } };
type FakeVueFlowInstance = {
  getSelectedNodes: { value: FakeSelectedNodeRef[] };
};
const flowStoreState = vi.hoisted(() => ({
  vueFlowInstance: null as FakeVueFlowInstance | null,
  flowId: undefined as number | undefined,
  requestReload: vi.fn(),
  requestLayoutReset: vi.fn(),
}));
const reactiveFlowStore = reactive(flowStoreState);

vi.mock("./flow-store", () => ({
  useFlowStore: () => reactiveFlowStore,
}));

import { useAiAgentStore } from "./ai-agent-store";

beforeEach(() => {
  setActivePinia(createPinia());
  mockSymbols.streamAgentSession.mockReset();
  mockSymbols.resumeAgentSessionStream.mockReset();
  mockSymbols.streamAgentFollowup.mockReset();
  mockSymbols.abortAgentSession.mockReset();
  mockSymbols.discardAgentSession.mockReset();
  mockSymbols.getAgentSession.mockReset();
  mockSymbols.diffStoreSetCurrentDiff.mockReset();
  mockSymbols.editorStoreOpenAiDrawer.mockReset();
  mockSymbols.diffStoreState.currentDiff = null;
  mockSymbols.loadPersistedAgentState.mockReset();
  mockSymbols.loadPersistedAgentState.mockImplementation(() => mockSymbols.emptyHydrated());
  mockSymbols.persistAgentState.mockReset();
  mockSymbols.clearPersistedAgentState.mockReset();
  mockSymbols.aiSettings.aiDisabled = false;
  mockSymbols.aiSettings.sendsData = true;
  // Reset the flow-store mock so a prior test's selection doesn't
  // leak into the next case.
  reactiveFlowStore.vueFlowInstance = null;
  reactiveFlowStore.flowId = undefined;
  reactiveFlowStore.requestReload.mockReset();
  reactiveFlowStore.requestLayoutReset.mockReset();
  mockSymbols.keepAgentEnding.mockReset();
});

afterEach(() => {
  vi.restoreAllMocks();
});

const startBody = () => ({
  flow_id: 1,
  prompt: "filter to EU",
  surface: "agent_complex" as const,
  provider: "anthropic",
});

describe("useAiAgentStore - start", () => {
  it("transitions through running -> completed and pushes diff to ai-diff-store", async () => {
    const fakeDiff = { diff_id: "d-1", flow_id: 1, additions: [] };
    const completePayload = {
      session_id: "s-1",
      diff_id: "d-1",
      op_count: 1,
      rationale: "did the thing",
      diff_payload: fakeDiff,
    };

    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onToolCallProposed?.({ id: "t1", name: "flowfile.graph.add_filter", arguments: {} });
      handlers.onToolCallStaged?.({
        id: "t1",
        name: "flowfile.graph.add_filter",
        node_id: 2,
        predicted_output_schema: null,
        warnings: [],
      });
      handlers.onComplete?.(completePayload);
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(store.status).toBe("completed");
    expect(store.lastResult).toEqual(completePayload);
    expect(store.events.length).toBeGreaterThanOrEqual(3); // proposed + staged + complete
    expect(mockSymbols.diffStoreSetCurrentDiff).toHaveBeenCalledWith(fakeDiff);
    expect(mockSymbols.editorStoreOpenAiDrawer).toHaveBeenCalled();
  });

  it("keeps a run's ending in the trail of the flow it ran on, not the one shown", async () => {
    flowStoreState.flowId = 4;
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onComplete?.({ session_id: "s-1", diff_id: "d-1" });
    });

    await useAiAgentStore().start({ ...startBody(), flow_id: 7 });
    await vi.dynamicImportSettled();

    expect(mockSymbols.keepAgentEnding).toHaveBeenCalledWith(
      7,
      expect.any(Number),
      expect.anything(),
    );
  });

  it("keeps a run's ending in its flow's chat trail, so what it was given outlives its events", async () => {
    flowStoreState.flowId = 4;
    const sent = {
      level: "structure",
      sources: [
        {
          name: "Daily",
          kind: "flow",
          columns: 2,
          rows_sampled: 0,
          columns_kept_back: 0,
          open: true,
        },
      ],
      facts: {},
      calls: ["agent_complex"],
    };
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onComplete?.({ session_id: "s-1", diff_id: "d-1", record_id: "r-1", sent });
    });

    const store = useAiAgentStore();
    await store.start({ ...startBody(), flow_id: 4 });
    await vi.dynamicImportSettled();

    const ended = store.events.find((e) => e.kind === "complete");
    expect(mockSymbols.keepAgentEnding).toHaveBeenCalledTimes(1);
    expect(mockSymbols.keepAgentEnding).toHaveBeenCalledWith(
      4,
      ended?.at,
      expect.objectContaining({ record_id: "r-1", diff_id: "d-1", sent }),
    );
  });

  it("captures drift_detected and freezes status at paused_drift", async () => {
    const drift = {
      missing_node_ids: [1],
      external_added_node_ids: [42],
      // Server-side dict[int, str] serialises with string keys.
      node_types: { "1": "filter", "42": "manual_input" },
    };
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onDriftDetected?.(drift, "s-1");
      handlers.onPaused?.("graph_changed", "s-1");
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(store.status).toBe("paused_drift");
    expect(store.driftDetail).toEqual({
      missingNodeIds: [1],
      externalAddedNodeIds: [42],
      // String keys on the wire → numeric keys on the store.
      nodeTypes: { 1: "filter", 42: "manual_input" },
    });
  });

  it("surfaces AiStreamHttpError as failed status", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async () => {
      throw new mockSymbols.AiStreamHttpError(409, "provider not configured");
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(store.status).toBe("failed");
    expect(store.error).toBe("provider not configured");
  });

  it("surfaces AiDisabledError and sets aiDisabled flag", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async () => {
      throw new mockSymbols.AiDisabledError();
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(mockSymbols.aiSettings.aiDisabled).toBe(true);
    expect(store.status).toBe("failed");
  });

  it("treats AbortError silently (no status flip)", async () => {
    const abortError = new Error("abort");
    abortError.name = "AbortError";
    mockSymbols.streamAgentSession.mockImplementation(async () => {
      throw abortError;
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    // Status reset to "running" remains; the abort path doesn't flip to failed.
    // (The actual abort path uses store.abort() to flip to "aborted".)
    expect(store.status).toBe("running");
    expect(store.error).toBe(null);
  });

  it("sends only the nodes its caller names, never the canvas selection", async () => {
    flowStoreState.vueFlowInstance = {
      getSelectedNodes: {
        value: [
          { id: "vf-2", data: { id: 2 } },
          { id: "vf-3", data: { id: 3 } },
        ],
      },
    };
    let capturedBody: { selected_node_ids?: number[] | null } | undefined;
    mockSymbols.streamAgentSession.mockImplementation(async (body, handlers) => {
      capturedBody = body;
      handlers.onComplete?.({
        session_id: "s-1",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(capturedBody?.selected_node_ids).toBeUndefined();
  });

  it("preserves an explicit selected_node_ids on the body (caller override)", async () => {
    flowStoreState.vueFlowInstance = {
      getSelectedNodes: { value: [{ id: "vf-7", data: { id: 7 } }] },
    };
    let capturedBody: { selected_node_ids?: number[] | null } | undefined;
    mockSymbols.streamAgentSession.mockImplementation(async (body, handlers) => {
      capturedBody = body;
      handlers.onComplete?.({
        session_id: "s-1",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.start({ ...startBody(), selected_node_ids: [42] });

    // The caller's value is sent as given.
    expect(capturedBody?.selected_node_ids).toEqual([42]);
  });
});

describe("useAiAgentStore - resume", () => {
  it("resumeContinue streams via the resume endpoint", async () => {
    mockSymbols.resumeAgentSessionStream.mockImplementation(async (_sid, handlers) => {
      handlers.onComplete?.({
        session_id: "s-9",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.resumeContinue("s-9");

    expect(mockSymbols.resumeAgentSessionStream).toHaveBeenCalledWith(
      "s-9",
      expect.any(Object),
      expect.any(Object),
      undefined,
      true,
    );
    expect(store.status).toBe("completed");
  });

  it("resumeDiscard pops the session and flips to aborted", async () => {
    mockSymbols.discardAgentSession.mockResolvedValue({ status: "discarded", sessionId: "s-9" });
    const store = useAiAgentStore();
    store.currentSessionId = "s-9";
    await store.resumeDiscard("s-9");

    expect(mockSymbols.discardAgentSession).toHaveBeenCalledWith("s-9", expect.anything());
    expect(store.status).toBe("aborted");
    expect(store.currentSessionId).toBe(null);
  });
});

describe("useAiAgentStore - abort + clear", () => {
  it("abort calls abortAgentSession when sessionId is known", async () => {
    mockSymbols.abortAgentSession.mockResolvedValue({
      status: "aborted",
      sessionId: "s-9",
      partialDiffId: null,
    });
    const store = useAiAgentStore();
    store.currentSessionId = "s-9";
    await store.abort();
    expect(mockSymbols.abortAgentSession).toHaveBeenCalledWith("s-9");
    expect(store.status).toBe("aborted");
  });

  it("leaves the stop in the trail, once and only for a run that was going", async () => {
    mockSymbols.abortAgentSession.mockResolvedValue({ status: "aborted" });
    const store = useAiAgentStore();
    store.currentSessionId = "s-9";
    store.status = "running";
    await store.abort();
    await store.abort();
    expect(store.events.map((e) => e.kind)).toEqual(["abort"]);
  });

  it("abort with no sessionId still flips local status without a network call", async () => {
    const store = useAiAgentStore();
    await store.abort();
    expect(mockSymbols.abortAgentSession).not.toHaveBeenCalled();
    expect(store.status).toBe("aborted");
  });

  it("clear resets all state", () => {
    const store = useAiAgentStore();
    store.currentSessionId = "s-9";
    store.status = "running";
    store.events = [{ kind: "thinking", payload: { text: "x" }, at: Date.now() }];
    store.error = "boom";
    store.driftDetail = { missingNodeIds: [], externalAddedNodeIds: [], nodeTypes: {} };

    store.clear();

    expect(store.currentSessionId).toBe(null);
    expect(store.status).toBe("idle");
    expect(store.events).toEqual([]);
    expect(store.error).toBe(null);
    expect(store.driftDetail).toBe(null);
  });
});

// currentSessionId from-wire propagation + resume state machine

describe("useAiAgentStore - currentSessionId from wire", () => {
  it("onPaused populates currentSessionId from the SSE wire", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onPaused?.("graph_changed", "sess-pause");
    });
    const store = useAiAgentStore();
    await store.start(startBody());
    expect(store.currentSessionId).toBe("sess-pause");
  });

  it("onDriftDetected populates currentSessionId from the SSE wire", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onDriftDetected?.(
        { missing_node_ids: [], external_added_node_ids: [], node_types: {} },
        "sess-drift",
      );
    });
    const store = useAiAgentStore();
    await store.start(startBody());
    expect(store.currentSessionId).toBe("sess-drift");
  });

  it("onAbort populates currentSessionId from the SSE wire (Q2 propagation)", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onAbort?.("sess-abort");
    });
    const store = useAiAgentStore();
    await store.start(startBody());
    expect(store.currentSessionId).toBe("sess-abort");
    expect(store.status).toBe("aborted");
  });

  it("onComplete populates currentSessionId from the result payload (Q2 propagation)", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-complete",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });
    const store = useAiAgentStore();
    await store.start(startBody());
    expect(store.currentSessionId).toBe("sess-complete");
    expect(store.status).toBe("completed");
  });

  it("start() body without session_id leaves currentSessionId null until wire populates it", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async () => {
      // No events at all — the wire never gets a chance to populate the id.
    });
    const store = useAiAgentStore();
    expect(store.currentSessionId).toBe(null);
    const body = startBody();
    expect((body as { session_id?: string }).session_id).toBeUndefined();
    await store.start(body);
    expect(store.currentSessionId).toBe(null);
  });
});

describe("useAiAgentStore - resume state machine", () => {
  it("paused → resumeContinue transitions paused_drift → running, next event lands", async () => {
    // First stream: pause.
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onPaused?.("graph_changed", "sess-q4");
    });
    const store = useAiAgentStore();
    await store.start(startBody());
    expect(store.status).toBe("paused_drift");
    expect(store.currentSessionId).toBe("sess-q4");

    // Resume stream: emit info + thinking; without a subsequent state-changing
    // event the store should remain in "running".
    mockSymbols.resumeAgentSessionStream.mockImplementation(async (_sid, handlers) => {
      handlers.onInfo?.({ message: "resumed; re-snapshotted graph" });
      handlers.onThinking?.("planning step 2");
    });
    await store.resumeContinue("sess-q4");
    expect(store.status).toBe("running");
    expect(store.driftDetail).toBeNull();
    expect(store.events.some((e) => e.kind === "thinking")).toBe(true);
    expect(store.events.some((e) => e.kind === "info")).toBe(true);
  });
});

// Diff-store rehydration on agent-store hydrate + onComplete defensive
// logging when the wire reports staged ops without a diff payload.

describe("useAiAgentStore - hydration → diff store sync", () => {
  it("pushes lastResult.diff_payload into the diff store on hydrate", () => {
    const persistedDiff = { diff_id: "d-restored", flow_id: 1, additions: [] };
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-restored",
      status: "completed",
      driftDetail: null,
      lastResult: {
        session_id: "sess-restored",
        diff_id: "d-restored",
        op_count: 1,
        rationale: null,
        diff_payload: persistedDiff,
      },
      error: null,
    });

    useAiAgentStore();

    expect(mockSymbols.diffStoreSetCurrentDiff).toHaveBeenCalledTimes(1);
    expect(mockSymbols.diffStoreSetCurrentDiff).toHaveBeenCalledWith(persistedDiff);
  });

  it("does not push when lastResult.diff_payload is null", () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-null",
      status: "completed",
      driftDetail: null,
      lastResult: {
        session_id: "sess-null",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      },
      error: null,
    });

    const store = useAiAgentStore();

    expect(mockSymbols.diffStoreSetCurrentDiff).not.toHaveBeenCalled();
    expect(store.lastResult).not.toBeNull();
    expect(store.lastResult!.diff_payload).toBeNull();
  });

  it("skips the push if the diff store already has a staged diff", () => {
    const preexisting = { diff_id: "preexisting", flow_id: 1, additions: [] };
    mockSymbols.diffStoreState.currentDiff = preexisting;
    const persistedDiff = { diff_id: "d-restored", flow_id: 1, additions: [] };
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-skip",
      status: "completed",
      driftDetail: null,
      lastResult: {
        session_id: "sess-skip",
        diff_id: "d-restored",
        op_count: 1,
        rationale: null,
        diff_payload: persistedDiff,
      },
      error: null,
    });

    useAiAgentStore();

    expect(mockSymbols.diffStoreSetCurrentDiff).not.toHaveBeenCalled();
  });
});

describe("useAiAgentStore - onComplete defensive logging", () => {
  it("warns when diff_payload is falsy AND a tool_call_staged event exists", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      // Stage one op, then complete without a diff_payload — simulates
      // an SSE-serialisation regression where the agent reported staged
      // work but the bundle path dropped the payload.
      handlers.onToolCallStaged?.({
        id: "t1",
        name: "flowfile.graph.add_filter",
        node_id: 2,
        predicted_output_schema: null,
        warnings: [],
      });
      handlers.onComplete?.({
        session_id: "sess-no-diff",
        diff_id: null,
        op_count: 1,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(mockSymbols.diffStoreSetCurrentDiff).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalled();
    const args = warn.mock.calls[0];
    expect(args[0]).toMatch(/no diff_payload/);
    expect(args[1]).toBe(1); // staged-event count
    warn.mockRestore();
  });

  it("does not warn when diff_payload is falsy but no staged events fired", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-empty",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(warn).not.toHaveBeenCalled();
    expect(store.status).toBe("completed");
    warn.mockRestore();
  });
});

// reattach() across page-reload (cold-start re-attach + Last-Event-ID)

const _baseAgentSession = (overrides: Record<string, unknown> = {}) => ({
  sessionId: "sess-reattach",
  flowId: 1,
  status: "running",
  surface: "agent_complex",
  samplesMode: "off",
  stepCount: 0,
  maxSteps: 12,
  stagedCount: 0,
  diffId: null,
  rationale: null,
  pauseReason: null,
  driftDetail: null,
  createdAt: "2026-05-05T12:00:00Z",
  updatedAt: "2026-05-05T12:00:00Z",
  ...overrides,
});

describe("useAiAgentStore - reattach", () => {
  it.each(["completed", "awaiting_user_input"])(
    "resumes a %s session only for the same flow and execution policy",
    async (status) => {
      const store = useAiAgentStore();
      mockSymbols.getAgentSession.mockResolvedValueOnce(
        _baseAgentSession({ status, surface: "agent_live" }),
      );
      await store.refreshState("sess-reattach");
      expect(store.sessionForFollowup(1, "agent_live")).toBe("sess-reattach");
      expect(store.sessionForFollowup(1, "agent_staged")).toBeNull();
      expect(store.sessionForFollowup(2, "agent_live")).toBeNull();
      store.currentSurface = "agent_staged";
      expect(store.sessionForFollowup(1, "agent_live")).toBeNull();
      store.currentSurface = null;
      expect(store.sessionForFollowup(1, "agent_staged")).toBeNull();
    },
  );

  it("no-ops when currentSessionId is null", async () => {
    const store = useAiAgentStore();
    expect(store.currentSessionId).toBeNull();
    await store.reattach();
    expect(mockSymbols.getAgentSession).not.toHaveBeenCalled();
    expect(mockSymbols.resumeAgentSessionStream).not.toHaveBeenCalled();
  });

  it("paused_user_action: surfaces pause UI without opening SSE", async () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-cold",
      status: "idle", // persisted "running" was normalised; reattach uses sid
      driftDetail: null,
      lastResult: null,
      error: null,
    });
    mockSymbols.getAgentSession.mockResolvedValueOnce(
      _baseAgentSession({
        sessionId: "sess-cold",
        status: "paused_user_action",
        pauseReason: "cold_start",
        stepCount: 3,
      }),
    );

    const store = useAiAgentStore();
    await store.reattach();

    expect(mockSymbols.getAgentSession).toHaveBeenCalledTimes(1);
    expect(mockSymbols.getAgentSession.mock.calls[0][0]).toBe("sess-cold");
    expect(mockSymbols.resumeAgentSessionStream).not.toHaveBeenCalled();
    expect(store.status).toBe("paused_user_action");
  });

  it("paused_drift: surfaces pause UI without opening SSE", async () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-drift",
      status: "paused_drift",
      driftDetail: { missingNodeIds: [1], externalAddedNodeIds: [], nodeTypes: { 1: "filter" } },
      lastResult: null,
      error: null,
    });
    mockSymbols.getAgentSession.mockResolvedValueOnce(
      _baseAgentSession({
        sessionId: "sess-drift",
        status: "paused_drift",
        stepCount: 2,
        driftDetail: { missingNodeIds: [1], externalAddedNodeIds: [], nodeTypes: { 1: "filter" } },
      }),
    );

    const store = useAiAgentStore();
    await store.reattach();

    expect(mockSymbols.resumeAgentSessionStream).not.toHaveBeenCalled();
    expect(store.status).toBe("paused_drift");
    expect(store.driftDetail?.missingNodeIds).toEqual([1]);
  });

  it("running with stepCount > 0: opens SSE with Last-Event-ID at stepCount-1", async () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-live",
      status: "idle",
      driftDetail: null,
      lastResult: null,
      error: null,
    });
    mockSymbols.getAgentSession.mockResolvedValueOnce(
      _baseAgentSession({
        sessionId: "sess-live",
        status: "running",
        stepCount: 5,
      }),
    );
    mockSymbols.resumeAgentSessionStream.mockImplementation(async () => undefined);

    const store = useAiAgentStore();
    await store.reattach();

    expect(mockSymbols.resumeAgentSessionStream).toHaveBeenCalledTimes(1);
    const call = mockSymbols.resumeAgentSessionStream.mock.calls[0];
    expect(call[0]).toBe("sess-live");
    // 4th arg is lastEventId = "{sid}.{stepCount-1}"
    expect(call[3]).toBe("sess-live.4");
  });

  it("running with stepCount=0: opens SSE without Last-Event-ID", async () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-fresh",
      status: "idle",
      driftDetail: null,
      lastResult: null,
      error: null,
    });
    mockSymbols.getAgentSession.mockResolvedValueOnce(
      _baseAgentSession({
        sessionId: "sess-fresh",
        status: "running",
        stepCount: 0,
      }),
    );
    mockSymbols.resumeAgentSessionStream.mockImplementation(async () => undefined);

    const store = useAiAgentStore();
    await store.reattach();

    expect(mockSymbols.resumeAgentSessionStream).toHaveBeenCalledTimes(1);
    expect(mockSymbols.resumeAgentSessionStream.mock.calls[0][3]).toBeUndefined();
  });

  it("terminal status (completed): does not open a stream", async () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-done",
      status: "completed",
      driftDetail: null,
      lastResult: null,
      error: null,
    });
    mockSymbols.getAgentSession.mockResolvedValueOnce(
      _baseAgentSession({
        sessionId: "sess-done",
        status: "completed",
        stepCount: 7,
      }),
    );

    const store = useAiAgentStore();
    await store.reattach();

    expect(mockSymbols.resumeAgentSessionStream).not.toHaveBeenCalled();
    expect(store.status).toBe("completed");
  });
});

describe("useAiAgentStore - followup re-entry", () => {
  it("onAwaitingUserInput flips status to awaiting_user_input + appends event", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onAwaitingUserInput?.({
        session_id: "sess-q",
        question: "Which column do you want me to group by?",
      });
    });

    const store = useAiAgentStore();
    await store.start(startBody());

    expect(store.status).toBe("awaiting_user_input");
    expect(store.currentSessionId).toBe("sess-q");
    expect(store.events.some((e) => e.kind === "awaiting_user_input")).toBe(true);
  });

  it("resumeAfterReject calls streamAgentFollowup with rejected_diff payload", async () => {
    mockSymbols.streamAgentFollowup.mockImplementation(async (_sid, _body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-r",
        diff_id: "diff-new",
        op_count: 1,
        rationale: "restaged with corrected upstream",
        diff_payload: { diff_id: "diff-new", flow_id: 1, additions: [] },
      });
    });

    const store = useAiAgentStore();
    await store.resumeAfterReject("sess-r", "use the read node directly", "diff-old");

    expect(mockSymbols.streamAgentFollowup).toHaveBeenCalledTimes(1);
    const [sid, body] = mockSymbols.streamAgentFollowup.mock.calls[0];
    expect(sid).toBe("sess-r");
    expect(body).toEqual({
      action: "rejected_diff",
      message: "use the read node directly",
      rejected_diff_id: "diff-old",
      send_values: true,
    });
    expect(store.status).toBe("completed");
  });

  it("resumeAfterMessage sends the user_message and the data switch as it is now", async () => {
    mockSymbols.streamAgentFollowup.mockImplementation(async (_sid, _body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-m",
        diff_id: null,
        op_count: 0,
        rationale: "ack",
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    // The run started with the switch on; the person turned it off before this turn.
    mockSymbols.aiSettings.sendsData = false;
    await store.resumeAfterMessage("sess-m", "filter on region", {
      selected_node_ids: [4],
      table_ids: [9],
    });

    const [sid, body] = mockSymbols.streamAgentFollowup.mock.calls[0];
    expect(sid).toBe("sess-m");
    expect(body).toEqual({
      action: "user_message",
      message: "filter on region",
      selected_node_ids: [4],
      table_ids: [9],
      send_values: false,
    });
    expect(store.status).toBe("completed");
  });

  it("marks the ending of a follow-up whose chat held data values, and every ending after it", async () => {
    mockSymbols.streamAgentFollowup.mockImplementation(async (sid, _body, handlers) => {
      handlers.onComplete?.({
        session_id: sid,
        diff_id: null,
        op_count: 0,
        rationale: "Bob earns 90000.",
        diff_payload: null,
      });
    });
    const ending = (store: ReturnType<typeof useAiAgentStore>) =>
      store.events[store.events.length - 1].payload.from_values;
    const store = useAiAgentStore();

    await store.resumeAfterMessage("sess-v", "go on");
    expect(ending(store)).toBeUndefined();
    await store.resumeAfterMessage("sess-v", "go on", {}, { heldValues: true });
    expect(ending(store)).toBe(true);

    // A reload keeps the events and not the store's own mark.
    const events = store.events;
    setActivePinia(createPinia());
    const reloaded = useAiAgentStore();
    reloaded.events = events;
    await reloaded.resumeAfterMessage("sess-v", "go on");
    expect(ending(reloaded)).toBe(true);

    setActivePinia(createPinia());
    const rejecting = useAiAgentStore();
    rejecting.events = events;
    const history = [{ role: "user" as const, content: "Big is 100." }];
    await rejecting.resumeAfterReject("sess-v", "use that", "d-1", { history });
    expect(ending(rejecting)).toBe(true);
    expect(mockSymbols.streamAgentFollowup.mock.lastCall?.[1]).toMatchObject({ history });
  });

  it("does NOT insert a `── new agent run ──` boundary on resumeAfterMessage", async () => {
    mockSymbols.streamAgentFollowup.mockImplementation(async (_sid, _body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-cont",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    // Seed one prior event so the `start()` path WOULD have inserted a
    // boundary; verify the followup-resume path skips that insertion.
    store.events = [{ kind: "complete", payload: { session_id: "sess-cont" }, at: 1 }];
    await store.resumeAfterMessage("sess-cont", "continue please");

    const boundaryEvents = store.events.filter(
      (e) =>
        e.kind === "info" &&
        typeof (e.payload as { message?: unknown }).message === "string" &&
        (e.payload as { message: string }).message.includes("new agent run"),
    );
    expect(boundaryEvents).toHaveLength(0);
  });

  it("DOES insert `── new agent run ──` boundary on a fresh start() with prior events", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onComplete?.({
        session_id: "sess-fresh",
        diff_id: null,
        op_count: 0,
        rationale: null,
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    store.events = [{ kind: "complete", payload: { session_id: "old" }, at: 1 }];
    await store.start(startBody());

    const boundaryEvents = store.events.filter(
      (e) =>
        e.kind === "info" &&
        typeof (e.payload as { message?: unknown }).message === "string" &&
        (e.payload as { message: string }).message.includes("new agent run"),
    );
    expect(boundaryEvents).toHaveLength(1);
  });

  it("resumeAfterReject surfaces AiStreamHttpError as failed status", async () => {
    mockSymbols.streamAgentFollowup.mockRejectedValue(
      new mockSymbols.AiStreamHttpError(409, "session not resumable"),
    );

    const store = useAiAgentStore();
    await store.resumeAfterReject("sess-x", null, null);

    expect(store.status).toBe("failed");
    expect(store.error).toBe("session not resumable");
  });

  it("resumeAfterMessage surfaces AiDisabledError and sets aiDisabled flag", async () => {
    mockSymbols.streamAgentFollowup.mockRejectedValue(new mockSymbols.AiDisabledError());

    const store = useAiAgentStore();
    await store.resumeAfterMessage("sess-x", "hi");

    expect(mockSymbols.aiSettings.aiDisabled).toBe(true);
    expect(store.status).toBe("failed");
  });
});

// clearLastResultDiffPayload — called by the diff store on a successful
// accept/reject (and on a 404 from accept/reject) so the persisted
// ``lastResult.diff_payload`` doesn't survive past its useful lifetime and
// re-hydrate a dead diff on the next page refresh.

describe("useAiAgentStore - clearLastResultDiffPayload", () => {
  it("is a no-op when lastResult is null", () => {
    const store = useAiAgentStore();
    expect(store.lastResult).toBeNull();

    store.clearLastResultDiffPayload();

    expect(store.lastResult).toBeNull();
  });

  it("is a no-op when lastResult.diff_payload is already null", () => {
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-x",
      status: "completed",
      driftDetail: null,
      lastResult: {
        session_id: "sess-x",
        diff_id: null,
        op_count: 0,
        rationale: "no-op result",
        diff_payload: null,
      },
      error: null,
    });
    const store = useAiAgentStore();
    const before = store.lastResult;

    store.clearLastResultDiffPayload();

    // Identity check — the helper should leave the same object reference in
    // place when there's nothing to clear, so the deep watcher doesn't fire
    // a redundant persist.
    expect(store.lastResult).toBe(before);
  });

  it("nulls diff_payload while preserving the other AgentCompleteResult fields", () => {
    const persistedDiff = { diff_id: "d-keep", flow_id: 1, additions: [] };
    mockSymbols.loadPersistedAgentState.mockReturnValueOnce({
      events: [],
      currentSessionId: "sess-y",
      status: "completed",
      driftDetail: null,
      lastResult: {
        session_id: "sess-y",
        diff_id: "d-keep",
        op_count: 3,
        rationale: "rationale stays",
        diff_payload: persistedDiff,
      },
      error: null,
    });
    const store = useAiAgentStore();
    expect(store.lastResult!.diff_payload).toEqual(persistedDiff);

    store.clearLastResultDiffPayload();

    expect(store.lastResult).not.toBeNull();
    expect(store.lastResult!.diff_payload).toBeNull();
    expect(store.lastResult!.session_id).toBe("sess-y");
    expect(store.lastResult!.diff_id).toBe("d-keep");
    expect(store.lastResult!.op_count).toBe(3);
    expect(store.lastResult!.rationale).toBe("rationale stays");
  });
});

describe("useAiAgentStore - runs belong to the conversation, not the active flow tab", () => {
  it("does not swap state or abort an in-flight run when flowStore.flowId changes", async () => {
    reactiveFlowStore.flowId = 1;
    let release!: () => void;
    let seenSignal: AbortSignal | undefined;
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers, signal) => {
      seenSignal = signal;
      handlers.onStarted?.({ session_id: "sess-stay", path: "staged" });
      await new Promise<void>((resolve) => {
        release = resolve;
      });
      handlers.onComplete?.({
        session_id: "sess-stay",
        diff_id: "d-stay",
        op_count: 1,
        rationale: "done on flow 1",
        diff_payload: { diff_id: "d-stay", flow_id: 1, additions: [] },
      });
    });

    const store = useAiAgentStore();
    const pending = store.start({ ...startBody(), flow_id: 1 });
    await Promise.resolve();
    expect(store.status).toBe("running");
    expect(store.runFlowId).toBe(1);

    // User switches to another flow tab (and even closes / leaves the Designer) while the run streams.
    reactiveFlowStore.flowId = 2;
    await nextTick();
    reactiveFlowStore.flowId = -1;
    await nextTick();

    expect(seenSignal?.aborted).toBe(false);
    expect(store.status).toBe("running");
    expect(store.runFlowId).toBe(1);
    expect(store.events.some((e) => e.kind === "started")).toBe(true);

    release();
    await pending;

    expect(store.status).toBe("completed");
    expect(store.runFlowId).toBe(1);
    expect(store.events.some((e) => e.kind === "complete" && e.payload.flow_id === 1)).toBe(true);
    // Ending is recorded with the run's own flow id (1), never the switched-to flow.
    await vi.waitFor(() => {
      expect(mockSymbols.keepAgentEnding).toHaveBeenCalledWith(
        1,
        expect.any(Number),
        expect.objectContaining({ diff_id: "d-stay", flow_id: 1 }),
      );
    });
  });

  it("reloads and resets the canvas only when the run's flow is the one on screen", async () => {
    reactiveFlowStore.flowId = 1;
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onToolCallApplied?.({
        id: "t1",
        name: "flowfile.graph.add_filter",
        node_id: 3,
        node_type: "filter",
      });
      // Switch away to flow 2 before completion.
      reactiveFlowStore.flowId = 2;
      await nextTick();
      handlers.onComplete?.({
        session_id: "sess-live",
        diff_id: null,
        op_count: 0,
        rationale: "applied live",
        diff_payload: null,
      });
    });

    const store = useAiAgentStore();
    await store.start({ ...startBody(), flow_id: 1, surface: "agent_live" });
    await nextTick();

    // Reloaded once while flow 1 was on screen; NOT reloaded on complete after switching to flow 2.
    expect(reactiveFlowStore.requestReload).toHaveBeenCalledTimes(1);

    // Accepting layout reorganize while viewing flow 2 must NOT touch flow 2's canvas.
    store.acceptLayoutReorganize();
    expect(reactiveFlowStore.requestLayoutReset).not.toHaveBeenCalled();

    // Switching back to flow 1 allows layout reorganize on flow 1.
    reactiveFlowStore.flowId = 1;
    store.liveLayoutPromptVisible = true;
    store.acceptLayoutReorganize();
    expect(reactiveFlowStore.requestLayoutReset).toHaveBeenCalledTimes(1);
  });

  it("rekeyFlow moves runFlowId, event flow ids, and lastResult diff flow id", async () => {
    mockSymbols.streamAgentSession.mockImplementation(async (_body, handlers) => {
      handlers.onStarted?.({ session_id: "sess-rk", path: "staged" });
      handlers.onComplete?.({
        session_id: "sess-rk",
        diff_id: "d-rk",
        op_count: 1,
        rationale: "staged",
        diff_payload: { diff_id: "d-rk", flow_id: 10, additions: [] },
      });
    });

    const store = useAiAgentStore();
    await store.start({ ...startBody(), flow_id: 10 });
    expect(store.runFlowId).toBe(10);

    store.rekeyFlow(10, 55);

    expect(store.runFlowId).toBe(55);
    expect(store.events.every((e) => e.payload.flow_id === 55)).toBe(true);
    expect((store.lastResult?.diff_payload as { flow_id?: number })?.flow_id).toBe(55);
  });
});
