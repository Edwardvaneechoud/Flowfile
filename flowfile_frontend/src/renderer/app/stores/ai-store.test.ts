import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick, reactive, ref } from "vue";
import { createMemoryHistory, createRouter } from "vue-router";
import type { AiProvider } from "../views/AiSettingsView/aiProviderTypes";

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
  return {
    AiStreamHttpError,
    AiDisabledError,
    streamChat: vi.fn(),
    streamGenerateDocumentation: vi.fn(),
    streamInlineAction: vi.fn(),
    streamLineageQuestion: vi.fn(),
    streamRunFailureExplanation: vi.fn(),
    routeMessage: vi.fn(),
    fetchAiProviders: vi.fn(async (): Promise<AiProvider[]> => []),
    generateFlow: vi.fn(),
    agentStoreStart: vi.fn(),
    agentStoreAbort: vi.fn(),
    agentStoreRekeyFlow: vi.fn(),
    sessionForFollowup: vi.fn((): string | null => null),
    resumeAfterMessage: vi.fn(async () => undefined),
    agentSession: { id: null as string | null, status: "idle" as string },
    clearDiffPayload: vi.fn(),
    diffStore: {
      currentDiff: null as { diff_id: string; session_id: string; flow_id?: number } | null,
      waitingDiffs: [] as { diff_id: string; session_id: string; flow_id: number }[],
      dropFlow: vi.fn(),
      diffOf: (flowId: number) => {
        const waiting = mockSymbols.diffStore.currentDiff;
        return waiting?.flow_id === flowId ? waiting : null;
      },
      rekeyFlow: vi.fn(),
      reject: vi.fn(async () => undefined),
      undoLastChange: vi.fn(async () => "done"),
    },
    rejectDiff: vi.fn(async () => ({})),
    flowData: vi.fn(async () => ({ node_inputs: [] as { id: number; item: string }[] })),
    allFlows: vi.fn(
      async (): Promise<Array<{ flow_id: number; name?: string; display_name?: string }>> => [],
    ),
    createFlow: vi.fn(async () => 42),
    closeFlow: vi.fn<(id: number) => Promise<void>>().mockResolvedValue(undefined),
    nodeData: vi.fn(async (): Promise<Record<string, unknown> | null> => null),
    flowStoreState: {
      flowId: 1 as number | null,
      vueFlowInstance: null as unknown,
      setFlowId: vi.fn<(id: number) => void>(),
    },
    flowSyncState: {
      rekeyedTo: null as { from: number; to: number } | null,
      closeCount: 0,
      closedFlowId: null as number | null,
    },
    editorStoreState: {
      isAiOpen: false,
      openAiDrawer: vi.fn(),
      closeAiDrawer: vi.fn(),
    },
    loadPersistedAiState: vi.fn(() => ({
      messages: [],
      selectedProvider: null as string | null,
      selectedModel: null as string | null,
      autoPromote: null as boolean | null,
    })),
    persistAiState: vi.fn(),
    clearPersistedAiState: vi.fn(),
    // Device-wide settings bucket. `null` = never written (fresh install),
    // which makes the store fall back to the legacy per-flow fields above.
    loadPersistedAiSettings: vi.fn((): Record<string, unknown> | null => null),
    persistAiSettings: vi.fn(),
    desktop: { on: false },
    signedIn: { user: null as string | null },
    assistantAsk: vi.fn(),
    assistantTask: vi.fn(),
    assistantProfile: vi.fn(),
    assistantOpenFlow: vi.fn(),
  };
});

vi.mock("../services/axios.config", () => {
  const axiosStub = {
    defaults: {},
    interceptors: {
      request: { use: vi.fn() },
      response: { use: vi.fn() },
    },
    get: vi.fn(),
    post: vi.fn(),
    put: vi.fn(),
    delete: vi.fn(),
    patch: vi.fn(),
  };
  return { default: axiosStub };
});

vi.mock("../services/auth.service", () => {
  const stub = {
    getToken: vi.fn(async () => null),
    logout: vi.fn(),
    isInDesktopMode: () => mockSymbols.desktop.on,
    signedInUsername: () => mockSymbols.signedIn.user,
    setModeFromBackend: vi.fn(),
    initialize: vi.fn(async () => false),
    hasValidToken: () => false,
    requiresLogin: () => false,
    isAuthenticated: () => false,
    getCurrentUser: vi.fn(async () => null),
  };
  return { default: stub, authService: stub };
});

vi.mock("../services/aiStreamClient", () => ({
  AiStreamHttpError: mockSymbols.AiStreamHttpError,
  streamChat: mockSymbols.streamChat,
  streamGenerateDocumentation: mockSymbols.streamGenerateDocumentation,
  streamInlineAction: mockSymbols.streamInlineAction,
  streamLineageQuestion: mockSymbols.streamLineageQuestion,
  streamRunFailureExplanation: mockSymbols.streamRunFailureExplanation,
  routeMessage: mockSymbols.routeMessage,
}));

vi.mock("../api/ai.api", () => ({
  AiStreamHttpError: mockSymbols.AiStreamHttpError,
  AiDisabledError: mockSymbols.AiDisabledError,
  fetchAiProviders: mockSymbols.fetchAiProviders,
  routeMessage: mockSymbols.routeMessage,
  streamChat: mockSymbols.streamChat,
  streamGenerateDocumentation: mockSymbols.streamGenerateDocumentation,
  streamInlineAction: mockSymbols.streamInlineAction,
  streamLineageQuestion: mockSymbols.streamLineageQuestion,
  streamRunFailureExplanation: mockSymbols.streamRunFailureExplanation,
}));

const nodeMocks = vi.hoisted(() => ({ startBuild: vi.fn() }));
vi.mock("./ai-node-designer-store", () => ({
  useAiNodeDesignerStore: () => ({ startBuild: nodeMocks.startBuild }),
}));

vi.mock("./ai-agent-store", async () => {
  const { reactive } = await import("vue");
  mockSymbols.agentSession = reactive(mockSymbols.agentSession);
  return {
    useAiAgentStore: () => ({
      start: mockSymbols.agentStoreStart,
      abort: mockSymbols.agentStoreAbort,
      rekeyFlow: mockSymbols.agentStoreRekeyFlow,
      currentSessionId: mockSymbols.agentSession.id,
      status: mockSymbols.agentSession.status,
      clearLastResultDiffPayload: mockSymbols.clearDiffPayload,
      sessionForFollowup: mockSymbols.sessionForFollowup,
      resumeAfterMessage: mockSymbols.resumeAfterMessage,
    }),
  };
});

vi.mock("./ai-diff-store", async () => {
  const { reactive } = await import("vue");
  mockSymbols.diffStore = reactive(mockSymbols.diffStore);
  return { useAiDiffStore: () => mockSymbols.diffStore };
});

vi.mock("../api/flow.api", () => ({
  FlowApi: {
    getFlowData: mockSymbols.flowData,
    getAllFlows: mockSymbols.allFlows,
    createFlow: mockSymbols.createFlow,
    closeFlow: mockSymbols.closeFlow,
  },
}));

vi.mock("../api/node.api", () => ({
  NodeApi: { getNodeData: mockSymbols.nodeData },
}));

vi.mock("./editor-store", () => ({
  useEditorStore: () => mockSymbols.editorStoreState,
}));

vi.mock("./flow-store", async () => {
  const { reactive } = await import("vue");
  mockSymbols.flowStoreState = reactive(mockSymbols.flowStoreState);
  return {
    useFlowStore: () => mockSymbols.flowStoreState,
  };
});

vi.mock("./flow-sync-store", async () => {
  const { reactive } = await import("vue");
  mockSymbols.flowSyncState = reactive(mockSymbols.flowSyncState);
  return {
    useFlowSyncStore: () => mockSymbols.flowSyncState,
  };
});

vi.mock("./ai-store-persistence", () => ({
  highestPersistedMessageId: () => 0,
  loadPersistedAiState: mockSymbols.loadPersistedAiState,
  persistAiState: mockSymbols.persistAiState,
  clearPersistedAiState: mockSymbols.clearPersistedAiState,
  loadPersistedAiSettings: mockSymbols.loadPersistedAiSettings,
  persistAiSettings: mockSymbols.persistAiSettings,
}));

// localModelApi imports config/constants, which reads ``window`` at module
// load — mock it (like every other sibling) so the store imports cleanly in
// the jsdom-free unit env. Default ``fetchLocalModelStatus`` → null so no
// synthetic "local" provider is injected, preserving the BYOK-only
// expectations in the loadProviders specs below.
vi.mock("../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  fetchLocalModelStatus: vi.fn(async () => null),
  generateFlow: mockSymbols.generateFlow,
  // The real guard: pure, and the code-mode failure specs rely on it.
  isGenerateFlowFailure: (detail: unknown) =>
    typeof detail === "object" &&
    detail !== null &&
    (detail as { kind?: unknown }).kind === "code" &&
    typeof (detail as { message?: unknown }).message === "string",
  selectLocalModel: vi.fn(),
  streamLocalModelInstall: vi.fn(),
}));

// Simple-build applies via the diff client (acceptDiff); mock it so the store
// imports cleanly without the fetch layer.
vi.mock("../services/aiDiffClient", () => ({
  acceptDiff: vi.fn(),
  rejectDiff: mockSymbols.rejectDiff,
}));

vi.mock("../api/assistant.api", () => ({
  AssistantApi: {
    ask: mockSymbols.assistantAsk,
    task: mockSymbols.assistantTask,
    profile: mockSymbols.assistantProfile,
    openFlow: mockSymbols.assistantOpenFlow,
  },
}));

import { useAiSettingsStore } from "./ai-settings-store";
import {
  agentEndingLine,
  askTurnText,
  DATA_QUESTION_NOTE,
  HANDED_NOTE,
  NEW_FLOW_NOT_OPENED,
  useAiStore,
  type ChatMessage,
} from "./ai-store";
import { useAssistantAskStore } from "./assistant-ask-store";
import { endSession } from "./sessionScoped";
import { setAssistantHost, setAssistantRouter } from "../features/assistant/host";
import { fakeAssistantHost } from "../__fixtures__/assistantHost";
import { fakeStorage } from "../__fixtures__/mount";
import type { AssistantTask } from "../api/assistant.api";
import { chatTimeline } from "../features/ai/chatTimeline";
import type { AgentEvent } from "./ai-agent-store";

beforeEach(() => {
  setActivePinia(createPinia());
  mockSymbols.streamChat.mockReset();
  mockSymbols.routeMessage.mockReset();
  mockSymbols.routeMessage.mockResolvedValue({
    verdict: "chat",
    kind: "chat",
    confidence: 0.9,
    reason: "a question about Flowfile",
    latencyMs: 5,
    follow: false,
  });
  mockSymbols.desktop.on = false;
  mockSymbols.assistantAsk.mockReset();
  mockSymbols.assistantTask.mockReset();
  mockSymbols.assistantProfile.mockReset();
  mockSymbols.agentStoreStart.mockReset();
  mockSymbols.agentStoreAbort.mockReset();
  mockSymbols.agentSession.id = null;
  mockSymbols.agentSession.status = "idle";
  mockSymbols.clearDiffPayload.mockReset();
  mockSymbols.diffStore.currentDiff = null;
  mockSymbols.diffStore.waitingDiffs = [];
  mockSymbols.diffStore.dropFlow.mockReset();
  mockSymbols.rejectDiff.mockReset();
  mockSymbols.rejectDiff.mockResolvedValue({});
  mockSymbols.flowData.mockReset();
  mockSymbols.flowData.mockResolvedValue({ node_inputs: [] });
  mockSymbols.createFlow.mockReset();
  mockSymbols.createFlow.mockResolvedValue(42);
  mockSymbols.flowStoreState.setFlowId.mockReset().mockImplementation((id) => {
    mockSymbols.flowStoreState.flowId = id;
  });
  mockSymbols.closeFlow.mockClear();
  mockSymbols.persistAiState.mockReset();
  mockSymbols.nodeData.mockReset();
  mockSymbols.nodeData.mockResolvedValue(null);
  mockSymbols.fetchAiProviders.mockReset();
  mockSymbols.fetchAiProviders.mockImplementation(async () => []);
  mockSymbols.flowStoreState.flowId = 1;
  mockSymbols.flowSyncState.rekeyedTo = null;
  mockSymbols.flowSyncState.closeCount = 0;
  mockSymbols.flowSyncState.closedFlowId = null;
  mockSymbols.agentStoreRekeyFlow.mockReset();
  mockSymbols.diffStore.rekeyFlow.mockReset();
  mockSymbols.allFlows.mockReset();
  mockSymbols.allFlows.mockResolvedValue([]);
  mockSymbols.loadPersistedAiState.mockReset();
  mockSymbols.loadPersistedAiState.mockImplementation(() => ({
    messages: [],
    selectedProvider: null,
    selectedModel: null,
    autoPromote: null,
  }));
  mockSymbols.loadPersistedAiSettings.mockReset();
  mockSymbols.loadPersistedAiSettings.mockImplementation(() => null);
  mockSymbols.persistAiSettings.mockReset();
});

afterEach(() => {
  vi.restoreAllMocks();
  setAssistantRouter(null);
});

// The Designer's flow 1, as the dock sets it from the page.
const FLOW_CONTEXT = [{ kind: "flow" as const, key: "flow:1", label: "This flow", flowId: 1 }];

const _withProvider = (): ReturnType<typeof useAiStore> => {
  const store = useAiStore();
  const settings = useAiSettingsStore();
  settings.selectedProvider = "anthropic";
  settings.selectedModel = "claude-sonnet-4-6";
  store.setPageContext(FLOW_CONTEXT);
  return store;
};

describe("assistant send context and cancellation", () => {
  const agent = { verdict: "agent", reason: "a change", follow: false };
  const table = { key: "picked:table:7", id: 7, label: "customers" };
  const file = { name: "test.csv", path: "/uploads/test.csv" };

  beforeEach(() => {
    mockSymbols.desktop.on = true;
  });

  it("counts files without naming them to the router and pins sources in an existing flow", async () => {
    const store = _withProvider();
    const sources = useAssistantAskStore();
    sources.addTable(table);
    sources.files = [file];
    mockSymbols.routeMessage.mockResolvedValue(agent);
    await store.sendMessage("Join the attached sources");
    const route = mockSymbols.routeMessage.mock.calls[0][0];
    expect(route).toMatchObject({ sources_in_context: 2, files_in_context: 1 });
    expect(JSON.stringify(route)).not.toContain(file.name);
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({
      flow_id: 1,
      table_ids: [7],
      prompt: expect.stringContaining(file.path),
      asked: "Join the attached sources",
    });
  });

  it("uses the read-only ask for an explicit source when classification times out", async () => {
    const store = _withProvider();
    useAssistantAskStore().files = [file];
    mockSymbols.routeMessage.mockResolvedValue({ kind: "chat", verdict: "chat", confidence: 0 });
    mockSymbols.assistantAsk.mockRejectedValue(new Error("offline"));
    await store.sendMessage("How many customers?");
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      files: [file.path],
      find_tables: false,
    });
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.streamingState).toBe("error");
  });

  it.each(["flow", "selection", "table", "file"])(
    "stops a routed build after a change of %s",
    async (change) => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(agent);
      const send = store.sendMessage("Change this step");
      if (change === "flow") store.setPageContext([{ ...FLOW_CONTEXT[0], flowId: 2 }]);
      if (change === "selection")
        store.setPageContext([
          ...FLOW_CONTEXT,
          { kind: "nodes", key: "nodes:1:4", label: "Filter", flowId: 1, nodeIds: [4] },
        ]);
      if (change === "table") useAssistantAskStore().addTable(table);
      if (change === "file") useAssistantAskStore().files = [file];
      await send;
      expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
      expect(store.messages).toEqual([]);
      expect(store.streamError).toContain("send again");
    },
  );

  it("keeps a written reply and its table tied to the original flow", async () => {
    const store = _withProvider();
    const sources = useAssistantAskStore();
    sources.addTable(table);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("Add a join");
      handlers.onDone("stop");
    });
    await store.sendMessage("How would I join these?");
    const reply = store.messages[1];
    sources.removeTable(table.key);
    sources.files = [file];
    expect(store.matchesReply(reply)).toBe(false);
    sources.files = [];
    sources.addTable({ key: "picked:table:8", id: 8, label: "orders" });
    expect(store.matchesReply(reply)).toBe(false);
    sources.removeTable("picked:table:8");
    store.setPageContext([{ ...FLOW_CONTEXT[0], flowId: 2 }]);
    await store.handToAgent(reply.id);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    store.setPageContext(FLOW_CONTEXT);
    await store.handToAgent(reply.id);
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({
      flow_id: 1,
      table_ids: [7],
    });
  });

  it("closes a cancelled draft before navigation or agent startup", async () => {
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValue(agent);
    let resolve!: (id: number) => void;
    mockSymbols.createFlow.mockReturnValue(
      new Promise<number>((done) => {
        resolve = done;
      }),
    );
    const send = store.sendMessage("Build a flow");
    await vi.waitFor(() => expect(mockSymbols.createFlow).toHaveBeenCalledOnce());
    store.abortStream();
    resolve(77);
    await send;
    expect(mockSymbols.closeFlow).toHaveBeenCalledWith(77);
    expect(mockSymbols.flowStoreState.setFlowId).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.isStreaming).toBe(false);
  });

  it("aborts Simple build and ignores a late result while the next send is running", async () => {
    const store = _withProvider();
    mockSymbols.generateFlow.mockResolvedValue({
      diffId: "late",
      warnings: [],
      opCount: 2,
      answer: null,
    });
    const first = store.generateFlowFromComposer("build a flow");
    const signal = mockSymbols.generateFlow.mock.lastCall?.at(-1);
    store.abortStream();
    expect(signal.aborted).toBe(true);
    let finish!: () => void;
    mockSymbols.streamChat.mockImplementation(
      () =>
        new Promise<void>((done) => {
          finish = done;
        }),
    );
    const next = store.sendMessage("Explain this");
    await first;
    expect(store.messages[1].content).toBe("[cancelled]");
    expect(store.messages[1].buildDiffId).toBeUndefined();
    await vi.waitFor(() => expect(mockSymbols.streamChat).toHaveBeenCalledOnce());
    expect(store.isStreaming).toBe(true);
    finish();
    await next;
  });

  it("checks each destination's limit before creating a draft or sending a request", async () => {
    const store = _withProvider();
    store.setPageContext([]);
    await store.sendMessage("a".repeat(10001));
    expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    expect(store.streamError).toContain("10000");
    mockSymbols.routeMessage.mockResolvedValueOnce(agent);
    await store.sendMessage("b".repeat(5001));
    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(store.streamError).toContain("5000");
    mockSymbols.routeMessage.mockResolvedValueOnce({ verdict: "ask", profile: false });
    await store.sendMessage("q".repeat(2001));
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(store.streamError).toContain("2000");
    expect(store.messages).toEqual([]);
  });

  it("checks build prerequisites and counts attached paths in the Agent limit", () => {
    const store = _withProvider();
    store.setMode("agent");
    store.setPageContext([]);
    expect(store.validateComposer("Add a sort")).toBe(false);
    expect(store.streamError).toContain("Designer");
    store.setPageContext(FLOW_CONTEXT);
    expect(store.validateComposer("a".repeat(5000))).toBe(true);
    useAssistantAskStore().files = [file];
    expect(store.validateComposer("a".repeat(5000))).toBe(false);
    store.setMode("simple");
    useAssistantAskStore().addTable(table);
    expect(store.validateComposer("Add a join")).toBe(false);
    expect(store.streamError).toContain("Switch to Auto to build");
  });
});

describe("useAiStore - sendMessage with mode", () => {
  it("promotes to agent when verdict='agent'", async () => {
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.85,
      reason: "user wants to add a group_by",
      latencyMs: 320,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    expect(store.mode).toBe("auto");
    await store.sendMessage("add a group_by node grouping by status");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.routeMessage).toHaveBeenCalledWith(
      {
        message: "add a group_by node grouping by status",
        provider: "anthropic",
        model: "claude-sonnet-4-6",
        send_values: true,
        // First send of the session — no prior turns, so `history` is omitted.
        history: undefined,
        has_flow: true,
        sources_in_context: 0,
        page: { name: null, refs: [] },
        selected_nodes: 0,
        steps_addable: true,
      },
      expect.any(AbortSignal),
    );
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledWith(
      expect.objectContaining({
        flow_id: 1,
        prompt: "add a group_by node grouping by status",
        // Auto-promotion runs the staged agent.
        surface: "agent_staged",
        provider: "anthropic",
      }),
    );
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    // Banner is set so AiAssistant.vue renders the "switch back to chat" affordance.
    expect(store.promotionBanner).toEqual({
      reason: "user wants to add a group_by",
      message: "add a group_by node grouping by status",
      variant: "Staged",
      since: expect.any(Number),
    });
    // The user message lands in the chat trail without an `[Agent]` prefix —
    // the banner conveys the mode change.
    expect(store.messages).toHaveLength(1);
    expect(store.messages[0]).toMatchObject({
      role: "user",
      content: "add a group_by node grouping by status",
    });
  });

  it("forwards recent chat history to /ai/route", async () => {
    // Short follow-ups like "can you implement?" only classify
    // correctly when the LLM sees the prior assistant suggestion.
    // The store passes the settled messages to /ai/route; core cuts them.
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.82,
      reason: "follow-up to a suggestion",
      latencyMs: 410,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    // Seed the chat trail with a prior question + response.
    store.messages = [
      {
        id: 1,
        createdAt: 1,
        role: "user",
        content: "how do I count customers per city?",
      },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "Add a group_by node grouping on city ...",
      },
    ];

    await store.sendMessage("can you implement?");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    const callBody = mockSymbols.routeMessage.mock.calls[0][0];
    expect(callBody.message).toBe("can you implement?");
    expect(callBody.history).toEqual([
      { role: "user", content: "how do I count customers per city?" },
      { role: "assistant", content: "Add a group_by node grouping on city ..." },
    ]);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);

    // Without the chat the agent receives only "can you implement?" and asks what is meant.
    const agentArgs = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(agentArgs.prompt).toBe("can you implement?");
    expect(agentArgs.history).toEqual(callBody.history);
  });

  it("dispatches the bare message when there's no prior chat history", async () => {
    // First message of a session has no transcript to include; the
    // enriched-prompt logic falls back to the verbatim text.
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "clear build phrase",
      latencyMs: 200,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    expect(store.messages).toHaveLength(0);
    await store.sendMessage("add a sort node");

    const agentArgs = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(agentArgs.prompt).toBe("add a sort node");
  });

  it("pushes the user message before awaiting /ai/route (optimistic UX)", async () => {
    // Without optimistic push the user's input clears, then they see
    // *nothing* in the chat trail for the classifier latency (~800 ms
    // p50 / ~1500 ms p95). Mirror the agent-mode dispatch's existing
    // posture: push the message first, then route, then dispatch.
    let captureSnapshot: {
      messageCount: number;
      userContent: string | undefined;
      waiting: boolean | undefined;
    } | null = null;
    mockSymbols.routeMessage.mockImplementation(async () => {
      // Inspect the store at the moment the classifier round-trip is in
      // flight — the user's message must already be visible, under a waiting bubble.
      const snapshot = useAiStore();
      captureSnapshot = {
        messageCount: snapshot.messages.length,
        userContent: snapshot.messages[0]?.content,
        waiting: snapshot.messages[snapshot.messages.length - 1]?.pending,
      };
      return {
        verdict: "agent",
        kind: "build",
        confidence: 0.85,
        reason: "...",
        latencyMs: 700,
      };
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    expect(store.messages).toHaveLength(0);
    await store.sendMessage("add a sort node");

    expect(captureSnapshot).not.toBeNull();
    expect(captureSnapshot!.messageCount).toBe(2);
    expect(captureSnapshot!.userContent).toBe("add a sort node");
    expect(captureSnapshot!.waiting).toBe(true);
    // Promoted-agent dispatch must NOT push a duplicate user message, and the waiting bubble is gone.
    expect(store.messages).toHaveLength(1);
    const userMessages = store.messages.filter((m) => m.role === "user");
    expect(userMessages).toHaveLength(1);
    expect(userMessages[0].content).toBe("add a sort node");
  });

  it("falls through to chat when verdict='chat'", async () => {
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "chat",
      kind: "chat",
      confidence: 0.9,
      reason: "message opens with a question word",
      latencyMs: 14,
    });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk?.("answer ");
      handlers.onDone?.("stop");
    });

    const store = _withProvider();
    await store.sendMessage("what columns does node 2 have");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.promotionBanner).toBeNull();
    // user + assistant placeholder pushed.
    expect(store.messages).toHaveLength(2);
  });

  it("asks /ai/route in Chat mode and never promotes to the agent there", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "build signal",
      latencyMs: 5,
      follow: false,
    });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    await store.sendMessage("add a sort node");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });

  it("asks /ai/route on a desktop with no flow in context and says so", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setPageContext([]);
    await store.sendMessage("add a sort node");

    expect(mockSymbols.routeMessage).toHaveBeenCalledWith(
      expect.objectContaining({ has_flow: false, sources_in_context: 0 }),
      expect.any(AbortSignal),
    );
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
  });

  it("sends no @-mentions when no flow is in context", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setPageContext([]);
    store.setMode("chat");
    await store.sendMessage("@node:3 sort this");

    const body = mockSymbols.streamChat.mock.calls[0][0];
    expect(body.flow_id).toBeNull();
    expect(body.mentions).toBeNull();
  });

  it("falls back to chat when /ai/route throws", async () => {
    mockSymbols.routeMessage.mockRejectedValue(
      new mockSymbols.AiStreamHttpError(503, "AI features are disabled."),
    );
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    await store.sendMessage("add a sort node");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.promotionBanner).toBeNull();
  });

  it("shows it is working while the router is asked, takes no second send, and Stop ends the wait", async () => {
    let routed: AbortSignal | undefined;
    mockSymbols.routeMessage.mockImplementation(
      (_body: unknown, signal: AbortSignal) =>
        new Promise((_resolve, reject) => {
          routed = signal;
          signal.addEventListener("abort", () =>
            reject(new DOMException("The router was stopped.", "AbortError")),
          );
        }),
    );
    const store = _withProvider();

    const first = store.sendMessage("how many orders?");
    expect(store.isStreaming).toBe(true);
    expect(store.messages[store.messages.length - 1]).toMatchObject({
      role: "assistant",
      pending: true,
    });

    await store.sendMessage("how many orders?");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(store.messages.filter((m) => m.role === "user")).toHaveLength(1);

    store.abortStream();
    await first;
    expect(routed?.aborted).toBe(true);
    expect(store.isStreaming).toBe(false);
    expect(store.messages.map((m) => m.content)).toEqual(["how many orders?"]);
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });

  it("does not call /ai/route or dispatch when no provider is selected", async () => {
    const store = useAiStore();
    // selectedProvider stays null
    await store.sendMessage("add a sort node");

    expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.streamingState).toBe("error");
  });

  it("low-confidence build gets verdict='chat' from the backend and stays as chat", async () => {
    // The verdict-mapping is server-side; the store doesn't apply the
    // threshold. This test exercises that contract.
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "chat",
      kind: "build",
      confidence: 0.3,
      reason: "weak signal",
      latencyMs: 200,
    });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    await store.sendMessage("maybe drop trailing whitespace");

    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });
});

describe("useAiStore - a data question asks the data", () => {
  const TABLE_CHIP = {
    kind: "ref" as const,
    key: "ref:table:7",
    label: "orders",
    refKind: "table" as const,
    id: "7",
  };
  const route = (verdict: "ask" | "chat" | "agent", follow = false) => ({
    verdict,
    kind: verdict === "ask" ? "data" : "chat",
    confidence: 0.9,
    reason: "asks for a number",
    latencyMs: 5,
    follow,
    dataQuestion: verdict === "ask",
  });
  const answered = (id: string): AssistantTask =>
    ({
      id,
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "q",
      sentence: `Total sales were SENTCANARY-${id} 5,817.25.`,
      tables: [{ table_id: 7, name: "shop.sales.orders" }],
    }) as unknown as AssistantTask;

  it("asks with the table in context, follows the card and finds a table with none", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    let started = 0;
    mockSymbols.assistantAsk.mockImplementation(async () => ({
      id: `t${++started}`,
      status: "queued",
    }));
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([TABLE_CHIP]);

    // The table in context: the ask reads it, on the ask's own model, and the card holds its id only.
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("How much did we sell last year?");
    expect(mockSymbols.routeMessage.mock.calls[0][0]).toMatchObject({
      has_flow: false,
      sources_in_context: 1,
    });
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      question: "How much did we sell last year?",
      files: [],
      table_ids: [7],
      follows: null,
      find_tables: false,
      provider: "anthropic",
    });
    expect(store.messages[1]).toMatchObject({
      role: "assistant",
      content: "",
      pending: false,
      askTaskId: "t1",
    });
    expect(store.streamingState).toBe("idle");
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();

    // A follow changes that answer over its own tables; the router hears no table and no value.
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("and by region?");
    expect(JSON.stringify(mockSymbols.routeMessage.mock.calls[1][0])).not.toMatch(
      /shop\.sales\.orders|SENTCANARY/,
    );
    // A follow-up names no source of its own: core takes the followed answer's.
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      follows: "t1",
      files: [],
      table_ids: [],
      find_tables: false,
    });

    // No table in context: the assistant finds one.
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Which customers ordered the most?");
    expect(mockSymbols.assistantAsk.mock.calls[2][0]).toMatchObject({
      files: [],
      table_ids: [],
      follows: null,
      find_tables: true,
    });

    // With the switch off a later cloud chat gets the tables an answer read, never its sentence.
    useAiSettingsStore().setShareData(false);
    await store.sendMessage("thanks, what next?");
    const sent = JSON.stringify(mockSymbols.streamChat.mock.calls[0][0].messages);
    expect(sent).toContain("I answered that from shop.sales.orders.");
    expect(sent).not.toContain("SENTCANARY");

    // A 404 from the ask shows its sentence on the card; the chat does not answer in its place.
    mockSymbols.assistantAsk.mockRejectedValueOnce({
      response: { status: 404, data: { detail: "Catalog table not found" } },
    });
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("How much did we sell?");
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    const cards = store.messages.filter((m) => m.askTaskId !== undefined);
    expect(cards).toHaveLength(4);
    expect(cards[3].error).toBe("Catalog table not found");
  });

  // Every ask ends without an answer, its task holding the question and the tables as it was asked;
  // one that had to find its tables found none.
  const askNeverAnswered = (): void => {
    const asked: Record<string, { question: string; table_ids: number[] }> = {};
    let started = 0;
    mockSymbols.assistantAsk.mockImplementation(
      async (body: { question: string; table_ids: number[] }) => {
        const id = `t${++started}`;
        asked[id] = body;
        return { id, status: "queued" };
      },
    );
    mockSymbols.assistantTask.mockImplementation(
      async (id: string) =>
        ({
          ...answered(id),
          outcome: "abstain",
          sentence: null,
          question: asked[id].question,
          tables: asked[id].table_ids.map((table_id) => ({ table_id, name: `shop.t${table_id}` })),
        }) as AssistantTask,
    );
  };

  it("asks the earlier question again when the router says a message follows a card that ended without an answer", async () => {
    mockSymbols.desktop.on = true;
    askNeverAnswered();
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("What region has done the most sales?");

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("Can you try again?");
    expect(JSON.stringify(mockSymbols.routeMessage.mock.calls[1][0].history)).toContain(
      "I could not answer that from the data.",
    );
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "What region has done the most sales?\nCan you try again?",
      files: [],
      table_ids: [],
      follows: null,
      find_tables: true,
    });
    expect(store.messages.filter((m) => m.role === "user").map((m) => m.content)).toEqual([
      "What region has done the most sales?",
      "Can you try again?",
    ]);

    // the retried card ends without an answer too: the next retry asks that card's question again
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("Can you try again?");
    expect(mockSymbols.assistantAsk.mock.calls[2][0].question).toBe(
      "What region has done the most sales?\nCan you try again?\nCan you try again?",
    );
  });

  it("gives a card answered from the names a line of its own and never asks its question again", async () => {
    mockSymbols.desktop.on = true;
    const named = (id: string): AssistantTask =>
      ({
        ...answered(id),
        outcome: "explanation",
        sentence: null,
        question: "What columns do I have?",
        model_said: { text: "MODELCANARY order_id", model_written: true },
        tables: [
          { table_id: 7, name: "shop.sales" },
          { table_id: 8, name: "shop.sales_by_region" },
        ],
      }) as unknown as AssistantTask;
    expect(askTurnText(named("t1"), true, false)).toBe(
      "I answered that from the names and types of shop.sales, shop.sales_by_region.",
    );
    expect(askTurnText(named("t1"), false, false, true)).toBe(
      "I answered that from the names and types of shop.sales, shop.sales_by_region.",
    );
    expect(askTurnText(named("t1"), true, true)).toBe("I answered that from the names and types.");

    let started = 0;
    mockSymbols.assistantAsk.mockImplementation(async () => ({
      id: `t${++started}`,
      status: "queued",
    }));
    mockSymbols.assistantTask.mockImplementation(async (id: string) =>
      id === "t1" ? named(id) : answered(id),
    );
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("What columns do I have?");

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("Which region sold the most?");
    const history = JSON.stringify(mockSymbols.routeMessage.mock.calls[1][0].history);
    expect(history).toContain("I answered that from the names and types.");
    expect(history).not.toMatch(/could not answer|MODELCANARY/);
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "Which region sold the most?",
      follows: null,
    });
  });

  it("asks a card's own question again after a card that shows its question ended without an answer", async () => {
    mockSymbols.desktop.on = true;
    askNeverAnswered();
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "What region has done the most sales?" },
    ];
    // asked again with a picked table: the person's message above is not this card's question
    await store.askFromCard({
      question: "Which region sold the most?",
      files: [],
      table_ids: [8],
      send_values: false,
      provider: "openai",
      model: null,
    } as never);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("try again");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "Which region sold the most?\ntry again",
      table_ids: [8],
      follows: null,
      find_tables: false,
    });
  });

  it("asks a follow-up over the tables a card that ended without an answer was asked over, shown as chips", async () => {
    mockSymbols.desktop.on = true;
    askNeverAnswered();
    const store = _withProvider();
    store.setPageContext([TABLE_CHIP, { ...TABLE_CHIP, key: "ref:table:9", id: "9" }]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Who is our best customer?");
    store.setPageContext([]);
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:7", "follow:table:9"]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("by revenue");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "Who is our best customer?\nby revenue",
      files: [],
      table_ids: [7, 9],
      follows: null,
      find_tables: false,
    });
  });

  it("finds the tables again for a follow-up of a card its own tables could not answer", async () => {
    mockSymbols.desktop.on = true;
    askNeverAnswered();
    const never = mockSymbols.assistantTask.getMockImplementation()!;
    mockSymbols.assistantTask.mockImplementation(async (id: string) => ({
      ...(await never(id)),
      reason: "model_cannot",
    }));
    const store = _withProvider();
    store.setPageContext([TABLE_CHIP]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Who is our best customer?");
    store.setPageContext([]);
    expect(store.followChips).toEqual([]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("use the customers table for the names");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "Who is our best customer?\nuse the customers table for the names",
      table_ids: [],
      find_tables: true,
    });
  });

  it("sends a message the router does not mark follow on its own after a card that ended without an answer", async () => {
    mockSymbols.desktop.on = true;
    askNeverAnswered();
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("What region has done the most sales?");

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Can you try again?");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      question: "Can you try again?",
      follows: null,
      find_tables: true,
    });
  });

  it("shows what a question with no source reads as chips, and a removed chip sends none of it", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    mockSymbols.assistantAsk.mockImplementation(async () => ({ id: "t1", status: "queued" }));
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([TABLE_CHIP]);
    expect([store.followChips, store.findsTables]).toEqual([[], false]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("How much did we sell?");
    store.setPageContext([]);
    // The card's table, read again by a follow-up, and the finder are both chips now.
    expect(store.followChips).toEqual([
      { key: "follow:table:7", label: "orders", title: "shop.sales.orders", kind: "table" },
    ]);
    expect(store.findsTables).toBe(true);

    store.stopFollowing();
    store.stopFinding();
    expect([store.followChips, store.findsTables]).toEqual([[], false]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("and by region?");
    expect(mockSymbols.assistantAsk).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
  });

  it("holds a card's sentence back when a source kept a column back, and from the on-device model when the server's switch is off", async () => {
    const source = {
      name: "shop.sales.orders",
      columns: [],
      rows_sampled: 0,
      columns_kept_back: 0,
      facts: 0,
    };
    const shown = { ...answered("t1"), sent: { sources: [source] } } as AssistantTask;
    const keptSent = { sources: [{ ...source, columns_kept_back: 1 }] };
    expect(askTurnText(shown, true, false)).toContain("SENTCANARY");
    expect(askTurnText({ ...shown, sent: keptSent }, true, false)).toBe(
      "I answered that from shop.sales.orders.",
    );
    // A profile: the value-free line always, its summary under the same rule, nothing named to the router.
    const profile = {
      ...shown,
      kind: "profile",
      summary: { text: "SUMCANARY", model_written: true },
    } as AssistantTask;
    expect(askTurnText(profile, true, false)).toBe(
      "I showed what shop.sales.orders holds. SUMCANARY",
    );
    expect(askTurnText({ ...profile, sent: keptSent }, true, false)).toBe(
      "I showed what shop.sales.orders holds.",
    );
    expect(askTurnText(profile, true, true)).toBe("I showed what the data holds.");

    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    const settings = useAiSettingsStore();
    settings.selectedProvider = "local";
    settings.selectedModel = "qwen-4b";
    useAssistantAskStore().putTask(shown);
    const trail = (): ChatMessage[] => [
      { id: 1, createdAt: 1, role: "user", content: "How much did we sell?" },
      { id: 2, createdAt: 2, role: "assistant", content: "", askTaskId: "t1" },
    ];
    store.messages = trail();
    await store.sendMessage("why?");
    expect(JSON.stringify(mockSymbols.streamChat.mock.calls[0][0].messages)).toContain(
      "SENTCANARY",
    );

    settings.sendDataAllowed = false;
    store.messages = trail();
    await store.sendMessage("why?");
    const sent = JSON.stringify(mockSymbols.streamChat.mock.calls[1][0].messages);
    expect(sent).toContain("I answered that from shop.sales.orders.");
    expect(sent).not.toContain("SENTCANARY");
  });

  it("asks over the files and picked tables too, and profiles the one source without the router", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantProfile.mockResolvedValue({ id: "p1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([TABLE_CHIP]);
    const asks = useAssistantAskStore();
    asks.addTable({ key: "picked:table:9", id: 9, label: "shop.sales.PICKEDCANARY" });
    asks.files = [{ name: "FILECANARY.csv", path: "/data/FILECANARY.csv" }];

    // The router hears how many sources there are, and none of their names or paths.
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("How much was sent back?");
    const routed = mockSymbols.routeMessage.mock.calls[0][0];
    expect(routed.sources_in_context).toBe(3);
    expect(JSON.stringify(routed)).not.toMatch(/FILECANARY|PICKEDCANARY|orders/);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      files: ["/data/FILECANARY.csv"],
      table_ids: [7, 9],
      find_tables: false,
    });

    // The answer read only the page's table, so a follow over more sources is a new question.
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("and by region?");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      follows: null,
      files: ["/data/FILECANARY.csv"],
      table_ids: [7, 9],
      find_tables: false,
    });

    // "What's in this file?": a card of its own that shows its question; no router, no chat turn.
    const before = store.messages.length;
    await store.profileFromChat({ file: "/data/FILECANARY.csv", table_id: null });
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(2);
    expect(mockSymbols.assistantProfile.mock.calls[0][0]).toMatchObject({
      file: "/data/FILECANARY.csv",
      table_id: null,
      provider: "anthropic",
    });
    expect(store.messages).toHaveLength(before + 1);
    expect(store.messages[before]).toMatchObject({
      role: "assistant",
      content: "",
      askTaskId: "p1",
      askShowsQuestion: true,
    });
  });

  it("sends the page by kind and id, profiles the one source when the router asks, and looks near the page's schema", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantProfile.mockResolvedValue({ id: "p1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const chip = (refKind: "namespace" | "dashboard" | "table", id: string, label: string) => ({
      kind: "ref" as const,
      key: `ref:${refKind}:${id}`,
      label,
      refKind,
      id,
    });
    const store = _withProvider();
    const asks = useAssistantAskStore();
    // The dock hands over the chips still shown, so a removed schema chip is not among them.
    store.setPageContext([
      chip("table", "7", "shop.sales.TABLECANARY"),
      chip("table", "x7", "not an id"),
      chip("dashboard", "4", "DASHCANARY"),
    ]);
    const shown = {
      name: null,
      refs: [
        { kind: "table", id: 7 },
        { kind: "dashboard", id: 4 },
      ],
    };

    mockSymbols.routeMessage.mockResolvedValueOnce(route("chat"));
    await store.sendMessage("what is this?");
    expect(mockSymbols.routeMessage.mock.calls[0][0].page).toEqual(shown);
    expect(mockSymbols.streamChat.mock.calls[0][0].page).toEqual(shown);
    expect(JSON.stringify(mockSymbols.routeMessage.mock.calls[0][0])).not.toMatch(/CANARY/);

    // The router says it asks what the one table holds: its profile, under the person's own bubble.
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("ask"), profile: true });
    await store.sendMessage("whats in this table");
    expect(mockSymbols.assistantProfile.mock.calls[0][0]).toMatchObject({
      file: null,
      table_id: 7,
      provider: "anthropic",
    });
    expect(store.messages[store.messages.length - 1]).toMatchObject({ askTaskId: "p1" });
    expect(store.messages[store.messages.length - 1].askShowsQuestion).toBeUndefined();

    // Two sources: an ordinary ask over both, with nothing to look near.
    asks.files = [{ name: "a.csv", path: "/data/a.csv" }];
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("ask"), profile: true });
    await store.sendMessage("whats in these");
    expect(mockSymbols.assistantProfile).toHaveBeenCalledTimes(1);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      files: ["/data/a.csv"],
      table_ids: [7],
      find_tables: false,
    });
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).not.toHaveProperty("near");

    // No table and no file: the assistant finds a table, first near the page's schema and dashboard.
    asks.files = [];
    store.setPageContext([chip("namespace", "3", "SCHEMACANARY"), chip("dashboard", "4", "x")]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Which customers ordered the most?");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      table_ids: [],
      find_tables: true,
      near: { namespace_id: 3, dashboard_id: 4 },
    });
  });

  it("asks from a remote catalog's page as from its own: the table by its id, the schema to look near", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const chip = (refKind: "namespace" | "flow" | "table", id: string) => ({
      kind: "ref" as const,
      key: `ref:${refKind}:${id}`,
      label: `This ${refKind}`,
      refKind,
      id,
    });
    const store = _withProvider();
    store.setPageContext([chip("namespace", "-9"), chip("flow", "-3")]);
    expect(store.findsTables).toBe(true);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("What was total revenue last month?");
    expect(mockSymbols.routeMessage.mock.calls[0][0].page.refs).toEqual([
      { kind: "namespace", id: -9 },
    ]);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      table_ids: [],
      find_tables: true,
      near: { namespace_id: -9, dashboard_id: null },
    });

    store.setPageContext([chip("table", "-12")]);
    expect(store.contextTables).toEqual([{ key: "ref:table:-12", id: -12, label: "This table" }]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("chat"));
    await store.sendMessage("what is this?");
    expect(mockSymbols.streamChat.mock.calls[0][0].page.refs).toEqual([{ kind: "table", id: -12 }]);
  });

  it("sends a picked table of a remote catalog with its name to a profile and to a written reply", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    mockSymbols.assistantProfile.mockResolvedValue({ id: "p1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    useAssistantAskStore().addTable({
      key: "picked:table:-3",
      id: -3,
      label: "lake.trade.invoices",
    });

    mockSymbols.routeMessage.mockResolvedValueOnce(route("chat"));
    await store.sendMessage("what is an invoice?");
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("ask"), profile: true });
    await store.sendMessage("whats in this table");

    expect(mockSymbols.streamChat.mock.calls[0][0].page.refs).toEqual([
      { kind: "table", id: -3, name: "lake.trade.invoices" },
    ]);
    expect(mockSymbols.routeMessage.mock.calls[0][0].page.refs).toEqual([]);
    expect(mockSymbols.assistantProfile.mock.calls[0][0]).toMatchObject({
      file: null,
      table_id: -3,
      table_name: "lake.trade.invoices",
    });
  });

  it("names the tables added by hand to a written reply, after the page's own and within eight, and not to the router", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    const asks = useAssistantAskStore();
    store.setPageContext([
      { kind: "ref", key: "ref:table:7", label: "sales", refKind: "table", id: "7" },
      { kind: "ref", key: "ref:dashboard:4", label: "Sales", refKind: "dashboard", id: "4" },
    ]);
    for (const id of [7, -5, 9, 11, 12, 13, 14, 15, 16]) {
      asks.addTable({ key: `picked:table:${id}`, id, label: `TABLECANARY${id}` });
    }

    mockSymbols.routeMessage.mockResolvedValueOnce(route("chat"));
    await store.sendMessage("what columns does each table have?");

    const own = [
      { kind: "table", id: 7 },
      { kind: "dashboard", id: 4 },
    ];
    expect(mockSymbols.routeMessage.mock.calls[0][0].page).toEqual({ name: null, refs: own });
    expect(mockSymbols.streamChat.mock.calls[0][0].page).toEqual({
      name: null,
      // a remote catalog's table (a negative id) is read as this install's own is, and says its name
      refs: [
        ...own,
        { kind: "table", id: -5, name: "TABLECANARY-5" },
        ...[9, 11, 12, 13, 14].map((id) => ({ kind: "table", id })),
      ],
    });
  });

  it("in Chat mode tells the router how many nodes are selected and asks the user to narrow a multiple selection", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setMode("chat");
    const nodes = {
      kind: "nodes" as const,
      key: "nodes:1:4101,5202",
      label: "NODECANARY",
      flowId: 1,
      nodeIds: [4101, 5202],
    };
    store.setPageContext([...FLOW_CONTEXT, nodes]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("top 10 customers");
    const routed = mockSymbols.routeMessage.mock.calls[0][0];
    expect(routed.selected_nodes).toBe(2);
    expect(JSON.stringify(routed)).not.toMatch(/NODECANARY|4101|5202/);
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(store.streamError).toContain("Select one step");

    // Both chips removed: no nodes counted and nothing to look near.
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("top 10 customers");
    expect(mockSymbols.routeMessage.mock.calls[1][0].selected_nodes).toBe(0);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({ find_tables: true });
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).not.toHaveProperty("near");
  });

  // A written reply about the page's tables 7 and 9, which also looked through a menu holding 11.
  const replyAboutTables = (): ChatMessage[] => {
    const table = (id: number, name: string) => ({
      name,
      kind: "table" as const,
      columns: 3,
      rows_sampled: 0,
      columns_kept_back: 0,
      id,
    });
    return [
      { id: 1, createdAt: 1, role: "user", content: "How do I join sales to the regions?" },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "Join shop.sales to shop.regions on region_id.",
        sent: {
          level: "structure",
          sources: [
            table(7, "shop.sales"),
            table(9, "shop.regions"),
            { ...table(11, "shop.menu"), offered: true },
          ],
          facts: {},
          calls: [],
        },
      },
    ];
  };

  it("sends the chat so far with an ask as its turns, never the message it asks", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("How many records join?");
    const body = mockSymbols.assistantAsk.mock.calls[0][0];
    expect(body.question).toBe("How many records join?");
    expect(body.turns).toEqual([
      { role: "user", content: "How do I join sales to the regions?" },
      {
        role: "assistant",
        content: "Join shop.sales to shop.regions on region_id.",
        values: false,
      },
    ]);
  });

  it("asks a follow-up over a virtual table of the reply above too, so the card can say it reads none", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([]);
    const trail = replyAboutTables();
    trail[1].sent!.sources[1] = { ...trail[1].sent!.sources[1], virtual: true };
    store.messages = trail;
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:7", "follow:table:9"]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("How many records join?");
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      table_ids: [7, 9],
      find_tables: false,
    });
  });

  it("reads the tables of the reply above for a follow-up, and finds tables for a new question", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:7", "follow:table:9"]);

    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask", true));
    await store.sendMessage("How many records join?");
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      files: [],
      table_ids: [7, 9],
      follows: null,
      find_tables: false,
    });

    store.messages = replyAboutTables();
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("Which customers ordered the most?");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      table_ids: [],
      follows: null,
      find_tables: true,
    });
  });

  it("opens a new draft flow and starts the staged agent over the reply's tables in the same conversation", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();
    mockSymbols.persistAiState.mockClear();

    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });
    await store.sendMessage("Implement it in a flow");

    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.createFlow).toHaveBeenCalledWith(null, null, null, false, false);
    expect(mockSymbols.flowStoreState.setFlowId).toHaveBeenCalledWith(42);
    expect(push).toHaveBeenCalledWith({ name: "designer" });
    // Same conversation, no copy written under a per-flow bucket and no NEW_FLOW_LINE added.
    expect(store.messages.map((m) => m.content)).toEqual([
      "How do I join sales to the regions?",
      "Join shop.sales to shop.regions on region_id.",
      "Implement it in a flow",
    ]);
    expect(mockSymbols.persistAiState).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledWith(
      expect.objectContaining({
        flow_id: 42,
        asked: "Implement it in a flow",
        surface: "agent_staged",
        skip_plan: false,
        table_ids: [7, 9],
      }),
    );
    expect(mockSymbols.agentStoreStart.mock.calls[0][0].history).toEqual([
      { role: "user", content: "How do I join sales to the regions?" },
      {
        role: "assistant",
        content: "Join shop.sales to shop.regions on region_id.",
        values: false,
      },
    ]);
    // When the run finishes, its ending lands in the same conversation with its flow id.
    store.keepAgentEnding(42, 999, { diff_id: "d-42", op_count: 2, rationale: "Joined them." });
    expect(store.messages.find((m) => m.agentRunAt === 999)).toMatchObject({
      agentFlowId: 42,
    });
  });

  it("gives a new flow's run the chat for a request that stands on its own too", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "An active customer has two orders or more." },
    ];

    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", false), kind: "build" });
    await store.sendMessage("Build a flow that counts the active customers per region");

    expect(mockSymbols.agentStoreStart.mock.calls[0][0].history).toEqual([
      { role: "user", content: "An active customer has two orders or more." },
    ]);
  });

  it("keeps the tables a draft was built from for the next request on that flow, and for no other flow", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();

    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });
    await store.sendMessage("Implement it in a flow");
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({
      flow_id: 42,
      table_ids: [7, 9],
    });

    // The draft is open now, so the next request goes to the agent on it: no chat to follow, no chip.
    store.setPageContext([{ ...FLOW_CONTEXT[0], flowId: 42 }]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent"), kind: "build" });
    await store.sendMessage("That failed, try again");
    expect(mockSymbols.agentStoreStart.mock.calls[1][0]).toMatchObject({
      flow_id: 42,
      asked: "That failed, try again",
      table_ids: [7, 9],
    });
    expect(store.agentTables(42)).toEqual([7, 9]);
    // A table attached to a request comes first; the run's own stay with it.
    expect(store.agentTables(42, { explicit: [12, 7] })).toEqual([12, 7, 9]);

    // Another flow starts from nothing of this one, and a cleared chat keeps none.
    expect(store.agentTables(43)).toEqual([]);
    store.rekeyFlow(42, 77);
    expect(store.agentTables(77)).toEqual([7, 9]);
    store.clearMessages();
    expect(store.agentTables(77)).toEqual([]);
  });

  it("opens a new draft flow without prior tables or chat turns for a standalone build request", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();

    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", false), kind: "build" });
    await store.sendMessage(
      "Build a flow that counts customers per country from the customers table",
    );

    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.createFlow).toHaveBeenCalledWith(null, null, null, false, false);
    expect(mockSymbols.flowStoreState.setFlowId).toHaveBeenCalledWith(42);
    expect(push).toHaveBeenCalledWith({ name: "designer" });
    const startArg = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(startArg).toMatchObject({
      flow_id: 42,
      prompt: "Build a flow that counts customers per country from the customers table",
      asked: "Build a flow that counts customers per country from the customers table",
      surface: "agent_staged",
      skip_plan: false,
    });
    expect(startArg).not.toHaveProperty("table_ids");
  });

  const onPage = (name: string) => {
    const location = reactive({ fullPath: `/main/${name}`, name });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    return push;
  };

  it("answers a build in writing on the Node Designer: no draft flow, no navigation", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const push = onPage("nodeDesigner");
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", false), kind: "build" });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk?.("Add a Formula step per text column.");
      handlers.onDone?.("stop");
    });

    await store.sendMessage("Can you create a step that uppercases all string values");

    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(push).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).toHaveBeenCalledOnce();
  });

  it("answers a build that follows the chat in writing on the Node Designer when no new flow was offered", async () => {
    mockSymbols.desktop.on = true;
    const push = onPage("nodeDesigner");
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = replyAboutTables();
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });

    await store.sendMessage("Implement it");

    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(push).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).toHaveBeenCalledOnce();
  });

  it("opens the new flow from the Node Designer for a typed yes right after the offer to build one", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const push = onPage("nodeDesigner");
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "How do I uppercase the text columns?" },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: 'Use a Formula step. Say "do it" and I\'ll build this as a new flow.',
        typedReply: true,
      },
    ];
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });

    await store.sendMessage("do it");

    expect(mockSymbols.createFlow).toHaveBeenCalledWith(null, null, null, false, false);
    expect(push).toHaveBeenCalledWith({ name: "designer" });
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({ flow_id: 42 });
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
  });

  it("opens a new draft flow carrying a preceding virtual-table card's table id on a follow-up build", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    const askStore = useAssistantAskStore();
    store.setPageContext([]);
    askStore.tasks["vt-1"] = {
      id: "vt-1",
      kind: "ask",
      status: "done",
      outcome: "abstain",
      reason: "virtual_table",
      question: "How many rows does this table have?",
      tables: [{ table_id: 9, name: "Samples.liquor-sales.biggest-sales-city" }],
    } as never;
    store.messages = [
      { id: 1, role: "user", content: "How many rows does this table have?", createdAt: 1 },
      { id: 2, role: "assistant", content: "", createdAt: 2, askTaskId: "vt-1" },
    ];

    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });
    await store.sendMessage("Can you add it to a flow?");

    expect(mockSymbols.createFlow).toHaveBeenCalledWith(null, null, null, false, false);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledWith(
      expect.objectContaining({
        flow_id: 42,
        table_ids: [9],
      }),
    );
  });

  it("never swaps an open Designer flow for a new draft when its flow chip was removed: the build is a card", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const push = vi.fn(async () => undefined);
    const pinia = createPinia();
    setAssistantRouter({
      push,
      currentRoute: ref({ fullPath: "/main/designer", name: "designer" }),
    } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    // Flow 1 is open in the Designer, but its context chip was removed.
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });

    await store.sendMessage("Clean the data");

    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0].question).toBe("Clean the data");
  });

  it("keeps an explicit build request read-only in Ask with no open flow", async () => {
    mockSymbols.desktop.on = true;
    const store = _withProvider();
    store.setPageContext([]);
    store.setMode("chat");
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", false), kind: "build" });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk?.("First, add a filter.");
      handlers.onDone?.("stop");
    });
    await store.sendMessage("Build a flow that filters customers");
    expect(store.handsToNewFlow).toBe(false);
    expect(mockSymbols.streamChat.mock.calls[0][0].chat_mode).toBe("chat");
    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
  });

  it("answers a build with no flow as a card on the on-device model, where no agent runs", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    useAiSettingsStore().selectedProvider = "local";
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", false), kind: "build" });

    await store.sendMessage("Build a flow that counts customers per country");

    expect(mockSymbols.createFlow).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0].question).toBe(
      "Build a flow that counts customers per country",
    );
  });

  it("starts no run when the Designer could not be opened, and says so", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(42);
    // what vue-router answers when a leave guard refuses the navigation
    const guarded = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: "/designer", name: "designer", component: {} }],
    });
    guarded.beforeEach(() => false);
    const refused = await guarded.push({ name: "designer" });
    expect(refused).toBeInstanceOf(Error);
    const push = vi.fn(async () => refused);
    const pinia = createPinia();
    setAssistantRouter({
      push,
      currentRoute: ref({ fullPath: "/main/catalog", name: "catalog" }),
    } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });

    await store.sendMessage("do it");

    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(store.streamingState).toBe("error");
    expect(store.streamError).toBe(NEW_FLOW_NOT_OPENED);
    expect(store.messages.map((m) => m.content)).toEqual(["do it"]);
  });

  it("opens one draft flow when Build in a new flow is pressed twice", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(77);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "Can you clean this?" },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: 'Use a Formula step. Say "do it" and I\'ll build this as a new flow.',
        typedReply: true,
      },
    ];

    await Promise.all([store.handToNewFlow(2), store.handToNewFlow(2)]);

    expect(mockSymbols.createFlow).toHaveBeenCalledTimes(1);
    expect(mockSymbols.flowStoreState.setFlowId).toHaveBeenCalledWith(77);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    // One conversation: no extra copy or NEW_FLOW_LINE is appended, and the banner knows the reply is written.
    expect(store.messages).toHaveLength(2);
    expect(store.promotionBanner?.handed).toBe(true);
  });

  it("surfaces an error without starting the agent when creating the draft flow fails", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockRejectedValue(new Error("disk full"));
    const push = vi.fn(async () => undefined);
    const pinia = createPinia();
    setAssistantRouter({
      push,
      currentRoute: ref({ fullPath: "/main/catalog", name: "catalog" }),
    } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce({ ...route("agent", true), kind: "build" });

    await store.sendMessage("Built in flow");

    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.flowStoreState.setFlowId).not.toHaveBeenCalled();
    expect(push).not.toHaveBeenCalled();
    expect(store.streamingState).toBe("error");
    expect(store.streamError).toBeTruthy();
  });

  it("handToNewFlow opens a draft flow and starts the staged agent with the reply's tables in the same conversation", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.createFlow.mockResolvedValue(77);
    const location = reactive({ fullPath: "/main/catalog", name: "catalog" });
    const push = vi.fn(async () => {
      location.name = "designer";
    });
    const pinia = createPinia();
    setAssistantRouter({ push, currentRoute: ref(location) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      {
        id: 1,
        createdAt: 1,
        role: "user",
        content: "Can you fix these issues (date is not a date)?",
      },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content:
          'Use Read from Catalog and Formula. Say "do it" and I\'ll build this as a new flow.',
        typedReply: true,
        sent: {
          level: "structure",
          sources: [
            {
              name: "Demo.sales_analytics.liquor-sales",
              kind: "table",
              columns: 24,
              rows_sampled: 0,
              columns_kept_back: 0,
              id: 12,
              followed: true,
              named: true,
            },
          ],
          facts: {},
          calls: ["chat"],
        },
      },
    ];
    mockSymbols.persistAiState.mockClear();

    expect(store.handsToNewFlow).toBe(true);
    await store.handToNewFlow(2);

    expect(mockSymbols.createFlow).toHaveBeenCalledWith(null, null, null, false, false);
    expect(mockSymbols.flowStoreState.setFlowId).toHaveBeenCalledWith(77);
    expect(push).toHaveBeenCalledWith({ name: "designer" });
    expect(mockSymbols.persistAiState).not.toHaveBeenCalled();
    expect(store.messages).toHaveLength(2);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledWith(
      expect.objectContaining({
        flow_id: 77,
        asked: "Can you fix these issues (date is not a date)?",
        table_ids: [12],
        skip_plan: false,
      }),
    );
  });
});

describe("useAiStore - added sources belong to the chat", () => {
  it("keeps the files and tables added by hand when the page changes, and stores them", async () => {
    const where = reactive({ fullPath: "/main/catalog?tableId=7", name: "catalog" });
    const pinia = createPinia();
    setAssistantRouter({ currentRoute: ref(where) } as never);
    setActivePinia(pinia);
    useAiStore();
    const asks = useAssistantAskStore();
    asks.addTable({ key: "picked:table:9", id: 9, label: "shop.sales.customers" });
    asks.files = [{ name: "a.csv", path: "/data/a.csv" }];

    where.fullPath = "/main/catalog?tableId=8";
    await nextTick();
    expect(asks.pickedTables).toHaveLength(1);
    expect(asks.files).toHaveLength(1);

    await new Promise((resolve) => setTimeout(resolve, 0));
    const [state] = mockSymbols.persistAiState.mock.calls.at(-1) as [Record<string, unknown>];
    expect(state.attachments).toEqual({
      files: [{ name: "a.csv", path: "/data/a.csv" }],
      tables: [{ key: "picked:table:9", id: 9, label: "shop.sales.customers" }],
    });
  });

  it("puts them back after a reload, and a new chat empties them", () => {
    mockSymbols.loadPersistedAiState.mockReturnValue({
      messages: [],
      attachments: {
        files: [{ name: "a.csv", path: "/data/a.csv" }],
        tables: [{ key: "picked:table:9", id: 9, label: "customers" }],
      },
    } as never);
    const store = useAiStore();
    const asks = useAssistantAskStore();
    expect(store.chatSources).toEqual({ files: ["/data/a.csv"], table_ids: [9] });

    store.clearMessages();
    expect(asks.files).toEqual([]);
    expect(asks.pickedTables).toEqual([]);
  });
});

describe("useAiStore - a node action asks its own model", () => {
  it("sends the task's own model and the data switch, and keeps the answer's record", async () => {
    mockSymbols.streamInlineAction.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("Filters the rows to EU customers.");
      handlers.onDone("stop", { recordId: "rec-7", sent: null });
    });
    const store = _withProvider();
    const settings = useAiSettingsStore();
    settings.setSurfaceModel("explain", { provider: "openai", model: "gpt-6-luna" });
    settings.setShareData(false);

    await store.runInlineAction(1, 3, "explain", "Filter EU");

    expect(mockSymbols.streamInlineAction).toHaveBeenCalledWith(
      expect.objectContaining({
        flow_id: 1,
        node_id: 3,
        action: "explain",
        provider: "openai",
        model: "gpt-6-luna",
        send_values: false,
      }),
      expect.anything(),
      expect.anything(),
    );
    const reply = store.messages[store.messages.length - 1];
    expect(reply.recordId).toBe("rec-7");
    expect(reply.answeredBy).toEqual({ provider: "openai", model: "gpt-6-luna" });
  });
});

describe("useAiStore - an earlier reply goes only if written with no values", () => {
  const valuesSent = { level: "values" as const, sources: [], facts: {}, calls: [] };
  // On the on-device model: Explain before the switch went off was shown values, the next reply was not.
  const trail = (): ChatMessage[] => [
    { id: 1, createdAt: 1, role: "user", content: "Explain node 2." },
    {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "It holds ROWCANARY-71 and 42.",
      answeredBy: { provider: "local", model: "qwen-4b" },
      sent: valuesSent,
    },
    {
      id: 3,
      createdAt: 3,
      role: "assistant",
      content: "Add a sort next.",
      answeredBy: { provider: "local", model: "qwen-4b" },
      sent: { ...valuesSent, level: "structure" },
    },
  ];
  const sentTexts = (call: number): string[] =>
    mockSymbols.streamChat.mock.calls[call][0].messages.map((m: { content: string }) => m.content);

  it("with the switch off keeps an on-device reply written with no values and leaves out one written with them", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    const settings = useAiSettingsStore();

    settings.setShareData(false);
    store.messages = trail();
    await store.sendMessage("what next?");
    expect(sentTexts(0)).toEqual(["Explain node 2.", "Add a sort next.", "what next?"]);

    settings.setShareData(true);
    store.messages = trail();
    await store.sendMessage("what next?");
    expect(sentTexts(1)).toEqual([
      "Explain node 2.",
      "It holds ROWCANARY-71 and 42.",
      "Add a sort next.",
      "what next?",
    ]);
  });

  it("with the switch off an on-device chat keeps its own earlier replies and a later cloud request leaves out the one written with values", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    const settings = useAiSettingsStore();
    settings.setShareData(false);

    settings.selectedProvider = "local";
    settings.selectedModel = "qwen-4b";
    store.messages = trail();
    await store.sendMessage("what next?");
    expect(sentTexts(0)).toEqual([
      "Explain node 2.",
      "It holds ROWCANARY-71 and 42.",
      "Add a sort next.",
      "what next?",
    ]);

    settings.selectedProvider = "anthropic";
    settings.selectedModel = "claude-sonnet-4-6";
    store.messages = trail();
    await store.sendMessage("what next?");
    expect(sentTexts(1)).toEqual(["Explain node 2.", "Add a sort next.", "what next?"]);
  });

  it("with the switch off leaves out a reply with no record of what was sent and one whose record says values went", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    useAiSettingsStore().setShareData(false);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "Explain node 2." },
      // Saved before replies named who answered.
      { id: 2, createdAt: 2, role: "assistant", content: "It holds OLDCANARY-71." },
      // Saved before replies carried what was sent.
      {
        id: 3,
        createdAt: 3,
        role: "assistant",
        content: "It holds NAMEDCANARY-5.",
        answeredBy: { provider: "anthropic", model: "claude-sonnet-4-6" },
      },
      {
        id: 4,
        createdAt: 4,
        role: "assistant",
        content: "The top city is VALCANARY-9.",
        answeredBy: { provider: "openai", model: "gpt-6-luna" },
        sent: valuesSent,
      },
      {
        id: 5,
        createdAt: 5,
        role: "assistant",
        content: "Add a sort next.",
        answeredBy: { provider: "anthropic", model: "claude-sonnet-4-6" },
        sent: { ...valuesSent, level: "structure" },
      },
    ];

    await store.sendMessage("what next?");

    expect(sentTexts(0)).toEqual(["Explain node 2.", "Add a sort next.", "what next?"]);
  });
});

describe("useAiStore - Fix with AI shows the error and sends a sentence", () => {
  it("keeps the whole error on screen and sends only the short turn with the next request", async () => {
    mockSymbols.streamRunFailureExplanation.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("The filter compares text with a number.");
      handlers.onDone("stop", {
        recordId: null,
        sent: { level: "structure", sources: [], facts: {}, calls: ["explain"] },
      });
    });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setMode("chat");
    useAiSettingsStore().setShareData(false);
    const error =
      "conversion from `str` to `i64` failed in column 'amount' for 1 out of 2 values: [\"ERRCANARY-x1\"]";

    await store.explainRunFailure(1, 2, error, "filter");
    await store.sendMessage("how do I fix it?");

    expect(store.messages[0].content).toContain("ERRCANARY-x1");
    const sent = mockSymbols.streamChat.mock.calls[0][0].messages.map(
      (m: { content: string }) => m.content,
    );
    expect(sent).toEqual([
      'Help me fix this error in node "filter".',
      "The filter compares text with a number.",
      "how do I fix it?",
    ]);
    expect(JSON.stringify(sent)).not.toContain("ERRCANARY");
  });

  it("marks the Fix with AI reply as a chat turn so a following 'Fix it' passes skip_plan: true", async () => {
    mockSymbols.streamRunFailureExplanation.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("Replace `Sale Dollars` with `Sale (Dollars)`.");
      handlers.onDone("stop", {
        recordId: null,
        sent: { level: "values", sources: [], facts: {}, calls: ["explain"] },
      });
    });
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "fix request",
      latencyMs: 100,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    await store.explainRunFailure(1, 2, "ColumnNotFoundError: Sale Dollars", "polars_code");
    expect(store.lastInteractionKind).toBe("chat");

    await store.sendMessage("Fix it");

    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({
      flow_id: 1,
      skip_plan: true,
    });
  });
});

describe("useAiStore - undoPromotion", () => {
  it("aborts the agent, answers that one message as chat, and keeps the mode on Auto-agent", async () => {
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.85,
      reason: "build signal",
      latencyMs: 300,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });

    const store = _withProvider();
    await store.sendMessage("add a sort node");
    expect(store.promotionBanner).not.toBeNull();
    expect(store.mode).toBe("auto");
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    // Pre-undo: chat stream should not have been opened.
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();

    await store.undoPromotion();

    expect(mockSymbols.agentStoreAbort).toHaveBeenCalledTimes(1);
    expect(store.mode).toBe("auto");
    expect(store.promotionBanner).toBeNull();
    // After undo: a chat stream is opened; the saved user message stays
    // exactly once in `messages` (no second push).
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    const userMessages = store.messages.filter((m) => m.role === "user");
    expect(userMessages).toHaveLength(1);
    expect(userMessages[0].content).toBe("add a sort node");
  });

  it("is a no-op when no banner is showing", async () => {
    const store = _withProvider();
    await store.undoPromotion();
    expect(mockSymbols.agentStoreAbort).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
  });

  it("also clears agentModeAccepted (mutually exclusive with continue-as-agent)", async () => {
    // Undo means "back to chat". If a prior accept set
    // agentModeAccepted=true, leaving it on would force the next send
    // back to agent and silently erase the undo.
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.85,
      reason: "build signal",
      latencyMs: 200,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });

    const store = _withProvider();
    await store.sendMessage("add a sort node");
    store.acceptPromotion();
    expect(store.agentModeAccepted).toBe(true);

    // Re-arm the banner (acceptPromotion clears it) so undo has something
    // to act on.
    store.promotionBanner = { reason: "...", message: "add a sort node", variant: "Staged" };
    await store.undoPromotion();

    expect(store.agentModeAccepted).toBe(false);
    expect(store.mode).toBe("auto");
  });
});

describe("useAiStore - acceptPromotion (round 7)", () => {
  it("flips agentModeAccepted=true and clears the banner", async () => {
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.85,
      reason: "build signal",
      latencyMs: 200,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    await store.sendMessage("add a sort node");
    expect(store.promotionBanner).not.toBeNull();
    expect(store.agentModeAccepted).toBe(false);

    store.acceptPromotion();

    expect(store.agentModeAccepted).toBe(true);
    expect(store.promotionBanner).toBeNull();
    // Accept does NOT abort the in-flight run — "continue", not "restart".
    expect(mockSymbols.agentStoreAbort).not.toHaveBeenCalled();
  });

  it("later messages are still sorted: a question is answered in writing, a change goes to the agent without the banner", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });

    const store = _withProvider();
    useAiSettingsStore().setSelectedAgentSurface("agent_live");
    // Simulate post-accept state: banner cleared, flag flipped.
    store.agentModeAccepted = true;

    mockSymbols.routeMessage.mockResolvedValueOnce({
      verdict: "chat",
      kind: "chat",
      confidence: 0.9,
      reason: "asks for code to copy",
      latencyMs: 5,
    });
    await store.sendMessage("Can you write the python code here that I can copy paste?");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();

    mockSymbols.routeMessage.mockResolvedValueOnce({
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "build signal",
      latencyMs: 5,
    });
    await store.sendMessage("now add a sort downstream");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(2);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    const agentArgs = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(agentArgs.flow_id).toBe(1);
    // Auto-promotion stages even when Live is the picked surface.
    expect(agentArgs.surface).toBe("agent_staged");
    // The banner does not ask again in this chat.
    expect(store.promotionBanner).toBeNull();
  });

  it("acceptPromotion is a no-op when no banner is showing", () => {
    const store = _withProvider();
    expect(store.promotionBanner).toBeNull();
    store.acceptPromotion();
    expect(store.agentModeAccepted).toBe(false);
  });

  it("clearMessages resets agentModeAccepted", async () => {
    const store = _withProvider();
    store.agentModeAccepted = true;
    store.messages = [{ id: 1, createdAt: 1, role: "user", content: "hi" }];

    store.clearMessages();
    expect(store.agentModeAccepted).toBe(false);
    expect(store.messages).toHaveLength(0);
  });
});

describe("useAiStore - mode default + autoPromote migration shim", () => {
  // `mode` lives in sessionStorage now; the test environment has no
  // `window`, so `_readPersistedMode` returns null and the migration
  // shim ALWAYS drives the seed in these tests. Asserts that:
  //   - legacy `autoPromote: false` from localStorage seeds mode="chat"
  //   - legacy `autoPromote: true` / null / missing seeds mode="auto"
  it("seeds mode='chat' when legacy autoPromote=false is in localStorage", () => {
    mockSymbols.loadPersistedAiState.mockImplementation(() => ({
      messages: [],
      selectedProvider: null,
      selectedModel: null,
      autoPromote: false,
    }));
    const store = useAiStore();
    expect(store.mode).toBe("chat");
  });

  it("seeds mode='auto' when no legacy autoPromote field is present", () => {
    mockSymbols.loadPersistedAiState.mockImplementation(() => ({
      messages: [],
      selectedProvider: null,
      selectedModel: null,
      autoPromote: null,
    }));
    const store = useAiStore();
    expect(store.mode).toBe("auto");
  });

  it("seeds mode='auto' when legacy autoPromote=true is in localStorage", () => {
    mockSymbols.loadPersistedAiState.mockImplementation(() => ({
      messages: [],
      selectedProvider: null,
      selectedModel: null,
      autoPromote: true,
    }));
    const store = useAiStore();
    expect(store.mode).toBe("auto");
  });
});

describe("useAiStore - the conversation keeps no settings", () => {
  it("writes agent settings to the settings bucket, not the flow blob", async () => {
    useAiStore();
    const settings = useAiSettingsStore();
    settings.setSelectedAgentSurface("agent_staged");
    settings.setVerifyPlanCompletion(true);
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(mockSymbols.persistAiSettings).toHaveBeenCalledWith(
      expect.objectContaining({ selectedAgentSurface: "agent_staged", verifyPlanCompletion: true }),
    );
    // Throttled flow-blob writes from earlier specs may still land during the
    // wait; what matters is that no flow-blob write ever carries a setting.
    for (const [state] of mockSymbols.persistAiState.mock.calls as [Record<string, unknown>][]) {
      expect(Object.keys(state).sort()).toEqual([
        "agentModeAccepted",
        "attachments",
        "heardStep",
        "messages",
      ]);
    }
  });
});

describe("useAiStore - Simple build answers instead of failing on a question", () => {
  const _seed = (): ReturnType<typeof useAiStore> => {
    const store = useAiStore();
    const settings = useAiSettingsStore();
    settings.providers = [
      {
        provider: "local",
        supportsTools: false,
        supportsStreaming: true,
        defaultModel: "qwen3.5-4b",
        surfaces: {},
        status: "configured",
        credential: null,
      },
    ];
    settings.setSelectedProvider("local");
    store.setPageContext(FLOW_CONTEXT);
    return store;
  };

  it("shows the model's reply as the assistant message and stages nothing", async () => {
    mockSymbols.generateFlow.mockResolvedValue({
      diffId: null,
      opCount: 0,
      created: [],
      warnings: [],
      rationale: "Answered without building",
      diffPayload: null,
      answer: "I build flows from a description; ask about this one in Chat mode.",
    });
    const store = _seed();
    await store.generateFlowFromComposer("What is this flow?");
    const reply = store.messages[store.messages.length - 1];
    expect(reply.role).toBe("assistant");
    expect(reply.content).toBe(
      "I build flows from a description; ask about this one in Chat mode.",
    );
    expect(reply.buildDiffId).toBeUndefined();
    expect(reply.error).toBeUndefined();
    expect(store.streamingState).toBe("idle");
  });

  it("still renders the Add-to-canvas result for a real build", async () => {
    mockSymbols.generateFlow.mockResolvedValue({
      diffId: "diff-1",
      opCount: 3,
      created: [],
      warnings: [],
      rationale: "Generated flow (simple mode)",
      diffPayload: {},
      answer: null,
      code: null,
    });
    const store = _seed();
    await store.generateFlowFromComposer("read orders.csv and keep paid orders");
    const reply = store.messages[store.messages.length - 1];
    expect(reply.buildDiffId).toBe("diff-1");
    expect(reply.buildOpCount).toBe(3);
    expect(reply.content).toContain("Built a flow with 3 node(s)");
  });
});

describe("useAiStore - Simple build in code mode", () => {
  const SCRIPT = 'import flowfile as ff\norders = ff.read_csv("orders.csv")';
  const _seed = (): ReturnType<typeof useAiStore> => {
    const store = useAiStore();
    const settings = useAiSettingsStore();
    settings.providers = [
      {
        provider: "local",
        supportsTools: false,
        supportsStreaming: true,
        defaultModel: "qwen3.5-4b",
        surfaces: {},
        status: "configured",
        credential: null,
      },
    ];
    settings.setSelectedProvider("local");
    store.setPageContext(FLOW_CONTEXT);
    return store;
  };

  it("asks for code by default and keeps the script on the bubble", async () => {
    mockSymbols.generateFlow.mockResolvedValue({
      diffId: "diff-2",
      opCount: 1,
      created: [],
      warnings: [],
      rationale: "Generated flow (code mode)",
      diffPayload: {},
      answer: null,
      code: SCRIPT,
    });
    const store = _seed();
    expect(useAiSettingsStore().simpleBuildOutput).toBe("code");
    await store.generateFlowFromComposer("read orders.csv");
    expect(mockSymbols.generateFlow).toHaveBeenCalledWith(
      1,
      "read orders.csv",
      "local",
      "qwen3.5-4b",
      "code",
      true,
      undefined,
      expect.any(AbortSignal),
    );
    const reply = store.messages[store.messages.length - 1];
    expect(reply.buildDiffId).toBe("diff-2");
    expect(reply.buildCode).toBe(SCRIPT);
    expect(reply.buildCodeLine).toBeUndefined();
  });

  it("sends the JSON mode when the setting says so", async () => {
    mockSymbols.generateFlow.mockResolvedValue({
      diffId: "diff-3",
      opCount: 1,
      created: [],
      warnings: [],
      rationale: "Generated flow (simple mode)",
      diffPayload: {},
      answer: null,
      code: null,
    });
    const store = _seed();
    useAiSettingsStore().setSimpleBuildOutput("json");
    await store.generateFlowFromComposer("read orders.csv");
    expect(mockSymbols.generateFlow).toHaveBeenLastCalledWith(
      1,
      "read orders.csv",
      "local",
      "qwen3.5-4b",
      "simple",
      true,
      undefined,
      expect.any(AbortSignal),
    );
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(mockSymbols.persistAiSettings).toHaveBeenCalledWith(
      expect.objectContaining({ simpleBuildOutput: "json" }),
    );
  });

  it("shows the failing script and its line when the repair round also failed", async () => {
    mockSymbols.generateFlow.mockRejectedValue({
      response: {
        status: 422,
        data: {
          detail: {
            message: "`ff.read_json` is not a flowfile name",
            line: 2,
            kind: "code",
            code: 'import flowfile as ff\norders = ff.read_json("orders.json")',
          },
        },
      },
    });
    const store = _seed();
    await store.generateFlowFromComposer("read orders.json");
    const reply = store.messages[store.messages.length - 1];
    expect(reply.error).toBe("line 2: `ff.read_json` is not a flowfile name");
    expect(reply.content).toContain("Generation failed: line 2");
    expect(reply.buildCode).toContain("ff.read_json");
    expect(reply.buildCodeLine).toBe(2);
    expect(reply.buildDiffId).toBeUndefined();
    expect(store.streamingState).toBe("error");
  });

  it("keeps a plain string detail as the failure message", async () => {
    mockSymbols.generateFlow.mockRejectedValue({
      response: { status: 422, data: { detail: "Could not generate a flow: nothing parsed" } },
    });
    const store = _seed();
    await store.generateFlowFromComposer("read orders.csv");
    const reply = store.messages[store.messages.length - 1];
    expect(reply.error).toBe("Could not generate a flow: nothing parsed");
    expect(reply.buildCode).toBeUndefined();
  });
});

describe("useAiStore - an agent run's ending outlives its events", () => {
  it("keeps the ending in the flow's trail and draws the run from it once its events are gone", () => {
    const where = reactive({ fullPath: "/main/designer", name: "designer" });
    const pinia = createPinia();
    setAssistantRouter({ currentRoute: ref(where) } as never);
    setActivePinia(pinia);
    const store = useAiStore();
    const sent = {
      level: "structure" as const,
      sources: [
        {
          name: "Daily",
          kind: "flow" as const,
          columns: 2,
          rows_sampled: 0,
          columns_kept_back: 0,
          open: true,
        },
      ],
      facts: {},
      calls: ["agent_complex"],
    };
    const ending = {
      record_id: "r-1",
      diff_id: "d-1",
      sent,
      answered_by: { provider: "openai", model: "m" },
    };
    const events: AgentEvent[] = [
      { kind: "started", payload: {}, at: 100 },
      { kind: "complete", payload: ending, at: 200 },
    ];

    store.keepAgentEnding(1, 200, ending);
    store.keepAgentEnding(1, 200, ending);

    // kept once, in the conversation, with its flow id and tab name; later requests carry what it did
    const kept = store.messages.filter((m) => m.agentRunAt === 200);
    expect(kept).toHaveLength(1);
    expect(kept[0]).toMatchObject({
      content: "",
      recordId: "r-1",
      agentDiffId: "d-1",
      agentFlowId: 1,
      agentFlowName: "Daily",
      sent,
    });
    expect(kept[0].wireContent).toBe(
      'I staged a change to the flow "Daily" for you to accept or reject.',
    );
    // while the run's events are here, the run is drawn from them alone
    const live = chatTimeline(store.messages, events);
    expect(live.map((i) => [i.kind, i.kind === "agent_run" ? (i.ending ?? null) : null])).toEqual([
      ["agent_run", null],
    ]);
    // once they are gone (a restart, another tab), the kept ending stands in for the run
    const later = chatTimeline(store.messages, []);
    expect(later).toHaveLength(1);
    expect(later[0]).toMatchObject({ kind: "agent_run", events: [], ending: kept[0] });
  });
});

describe("useAiStore - one conversation across pages, flow tabs, Save As and closed flows", () => {
  const withRouter = (initialName = "catalog", initialPath = "/main/catalog") => {
    const where = reactive({ fullPath: initialPath, name: initialName });
    const pinia = createPinia();
    setAssistantRouter({ currentRoute: ref(where) } as never);
    setActivePinia(pinia);
    const store = _withProvider();
    store.setPageContext([]);
    return { store, where };
  };

  it("keeps the same conversation across page changes, flow tab switches, Save As rekeys and closed flows", async () => {
    const { store, where } = withRouter("catalog", "/main/catalog");
    store.appendMessages(
      { role: "user", content: "Which tables hold sales?" },
      { role: "assistant", content: "shop.sales.orders holds them." },
    );
    store.keepAgentEnding(
      1,
      500,
      {
        diff_id: "d-1",
        op_count: 1,
        rationale: "Added filter.",
        sent: { level: "structure", sources: [], facts: {}, calls: ["agent_staged"] },
      },
      "Draft 1",
    );
    const snapshotIds = () => store.messages.map((m) => m.id);
    const before = snapshotIds();

    // Navigate to Designer with flow 1 open.
    mockSymbols.flowStoreState.flowId = 1;
    where.name = "designer";
    where.fullPath = "/main/designer";
    await nextTick();
    expect(store.designerFlowId).toBe(1);
    expect(snapshotIds()).toEqual(before);

    // Switch flow tab from 1 to 2.
    mockSymbols.flowStoreState.flowId = 2;
    await nextTick();
    expect(store.designerFlowId).toBe(2);
    expect(snapshotIds()).toEqual(before);

    // Save As gives flow 1 a new id (99) via flowSync.rekeyedTo.
    mockSymbols.allFlows.mockResolvedValue([
      { flow_id: 99, name: "Sales cleaned", display_name: "Sales cleaned" },
    ]);
    mockSymbols.flowSyncState.rekeyedTo = { from: 1, to: 99 };
    await nextTick();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(snapshotIds()).toEqual(before);
    const ending = store.messages.find((m) => m.agentRunAt === 500);
    expect(ending?.agentFlowId).toBe(99);
    expect(ending?.agentFlowName).toBe("Sales cleaned");
    expect(mockSymbols.diffStore.rekeyFlow).toHaveBeenCalledWith(1, 99);
    expect(mockSymbols.agentStoreRekeyFlow).toHaveBeenCalledWith(1, 99);

    // Close the open flow (flowId = -1) and leave the Designer for Home.
    mockSymbols.flowStoreState.flowId = -1;
    where.name = "home";
    where.fullPath = "/main/home";
    await nextTick();
    expect(store.designerFlowId).toBeNull();
    expect(snapshotIds()).toEqual(before);
  });

  it("names the flow in agentEndingLine while later requests still read only the flow chip", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const { store, where } = withRouter("designer", "/main/designer");
    mockSymbols.flowStoreState.flowId = 2;
    where.name = "designer";
    store.setPageContext([{ kind: "flow", key: "flow:2", label: "Inventory", flowId: 2 }]);
    store.keepAgentEnding(
      1,
      200,
      {
        diff_id: "d-sales",
        op_count: 1,
        rationale: "Filtered to EU.",
        sent: { level: "structure", sources: [], facts: {}, calls: ["agent_staged"] },
      },
      "Sales",
    );

    await store.sendMessage("What does this flow do?");

    const req = mockSymbols.streamChat.mock.calls[0][0];
    expect(req.flow_id).toBe(2);
    expect(req.messages).toEqual([
      {
        role: "assistant",
        elsewhere: "Sales",
        change: "d-sales",
        content:
          'I staged a change to the flow "Sales" for you to accept or reject. Filtered to EU.',
      },
      { role: "user", content: "What does this flow do?" },
    ]);
  });
});

describe("useAiStore - asking about flow data", () => {
  const dataRoute = (opts: { verdict?: "ask" | "chat"; follow?: boolean } = {}) => ({
    verdict: opts.verdict ?? "ask",
    kind: "data",
    confidence: 0.85,
    reason: "asks for a count",
    latencyMs: 5,
    follow: opts.follow ?? false,
    profile: false,
    dataQuestion: true,
  });
  const answered = (id: string): AssistantTask =>
    ({
      id,
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "q",
      sentence: "There are 3 currencies.",
      tables: [{ table_id: 29, name: "Samples.market.fx_rates" }],
    }) as unknown as AssistantTask;

  it("starts the staged agent with the note, on a desktop and on a server, and asks nothing", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    const store = _withProvider();
    useAiSettingsStore().setSelectedAgentSurface("agent_live");
    // a selected step does not turn the question into a card over its output
    store.setPageContext([
      ...FLOW_CONTEXT,
      { kind: "nodes", key: "nodes", label: "Filter", flowId: 1, nodeIds: [7] },
    ]);

    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");

    expect(mockSymbols.routeMessage.mock.calls[0][0]).not.toHaveProperty("flow_output_available");
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    const started = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(started).toMatchObject({
      flow_id: 1,
      surface: "agent_staged",
      adds_only: true,
      selected_node_ids: [7],
    });
    expect(started.prompt).toBe(`How many currencies are there?\n\n${DATA_QUESTION_NOTE}`);
    expect(store.messages.find((m) => m.role === "user")?.dataQuestion).toBe(true);
    expect(store.promotionBanner).toMatchObject({ message: "How many currencies are there?" });
    expect(store.promotionBanner?.reason).toContain("question about the data");

    // When the route says chat, the kind still sends it to the agent.
    mockSymbols.desktop.on = false;
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ verdict: "chat" }));
    await store.sendMessage("But I mean in the input?");
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(2);
    expect(mockSymbols.agentStoreStart.mock.calls[1][0].prompt).toContain(DATA_QUESTION_NOTE);
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
  });

  it("in Ask mode asks the selected output directly and follows it until the selection changes", async () => {
    mockSymbols.desktop.on = true;
    const store = _withProvider();
    store.setMode("chat");
    mockSymbols.assistantAsk.mockResolvedValue({ id: "step", status: "queued" });
    mockSymbols.assistantTask.mockResolvedValue({
      ...answered("step"),
      tables: [{ flow_id: 1, node_id: 7, name: "Filter #7" }],
    });
    const select = (id: number) =>
      store.setPageContext([
        ...FLOW_CONTEXT,
        { kind: "nodes", key: "nodes", label: "Filter", flowId: 1, nodeIds: [id] },
      ]);
    select(7);
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.routeMessage.mock.calls[0][0].flow_output_available).toBe(true);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      flow_output: { flow_id: 1, node_id: 7 },
      find_tables: false,
      table_ids: [],
    });
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ follow: true }));
    await store.sendMessage("And per year?");
    expect(mockSymbols.assistantAsk.mock.calls[1][0].follows).toBe("step");
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).not.toHaveProperty("flow_output");
    select(8);
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ follow: true }));
    await store.sendMessage("And here?");
    expect(mockSymbols.assistantAsk.mock.calls[2][0]).toMatchObject({
      follows: null,
      flow_output: { flow_id: 1, node_id: 8 },
    });
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(store.promotionBanner).toBeNull();
  });

  it("answers in writing after Keep this as chat, on a desktop and on a server, and asks nothing", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk?.("Count distinct currencies.");
      handlers.onDone?.("stop");
    });
    const store = _withProvider();

    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    await store.undoPromotion();

    expect(mockSymbols.agentStoreAbort).toHaveBeenCalledTimes(1);
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
    expect(store.messages.filter((m) => m.role === "user")).toHaveLength(1);
    expect(store.messages[store.messages.length - 1].content).toBe("Count distinct currencies.");
    expect(store.mode).toBe("auto");

    // With a route that says chat the same, and the reply can be handed back.
    mockSymbols.desktop.on = false;
    store.messages = [];
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ verdict: "chat" }));
    await store.sendMessage("But I mean in the input?");
    await store.undoPromotion();
    expect(mockSymbols.assistantAsk).not.toHaveBeenCalled();
    expect(mockSymbols.streamChat.mock.calls[1][0]).toMatchObject({ chat_mode: "auto_agent" });
    const reply = store.messages[store.messages.length - 1];
    expect(reply.content).toBe("Count distinct currencies.");
    await store.handToAgent(reply.id);
    expect(mockSymbols.agentStoreStart.mock.calls[2][0]).toMatchObject({
      flow_id: 1,
      surface: "agent_staged",
      adds_only: true,
      asked: "But I mean in the input?",
      prompt: expect.stringContaining(DATA_QUESTION_NOTE),
    });
  });

  it("gives the agent the person's own words apart from the hand-off note", async () => {
    mockSymbols.desktop.on = false;
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    const store = _withProvider();
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "[Agent] Keep the USD rows" },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "A Filter on currency.",
        typedReply: true,
      },
    ];
    await store.handToAgent(2);
    const handed = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(handed.prompt).toContain(HANDED_NOTE);
    expect(handed.asked).toBe("Keep the USD rows");
  });

  it("answers a question its run found no steps for from the tables, the flow's first, without the router", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t9", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.messages = [
      {
        id: 1,
        createdAt: 1,
        role: "user",
        content: "How much revenue is in the sales data?",
        dataQuestion: true,
      },
    ];
    const before = store.messages.length;

    await store.answerFromTables(1, 1);

    expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      question: "How much revenue is in the sales data?",
      files: [],
      table_ids: [],
      find_tables: true,
      near: { flow_id: 1 },
    });
    expect(store.messages).toHaveLength(before + 1);
    expect(store.messages.at(-1)).toMatchObject({ askTaskId: "t9", askShowsQuestion: true });
  });

  it("asks a follow-up from the tables after the person's message before it", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t9", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "How many currencies are there?" },
      { id: 2, createdAt: 2, role: "user", content: "[Accepted] 1 step added." },
      {
        id: 3,
        createdAt: 3,
        role: "user",
        content: "But I mean in the input?",
        dataQuestion: true,
      },
    ];

    await store.answerFromTables(3, 1);

    expect(mockSymbols.assistantAsk.mock.calls[0][0].question).toBe(
      "How many currencies are there?\nBut I mean in the input?",
    );
  });

  it("follows the answer card just above, and asks over a file added to the row", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t2", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    const asks = useAssistantAskStore();
    asks.putTask(answered("t1"));
    store.messages = [{ id: 1, createdAt: 1, role: "assistant", content: "", askTaskId: "t1" }];

    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ follow: true }));
    await store.sendMessage("and per year?");
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({ follows: "t1" });

    // A question with a file in the row is about that file.
    asks.files = [{ name: "rates.csv", path: "/data/rates.csv" }];
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({
      files: ["/data/rates.csv"],
      find_tables: false,
    });
  });

  it("asks a follow-up of a card that ended without an answer over the tables its chips show", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t2", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    useAssistantAskStore().putTask({
      ...answered("t1"),
      status: "failed",
      outcome: null,
      sentence: null,
      reason: "worker_unreachable",
    } as unknown as AssistantTask);
    store.messages = [{ id: 1, createdAt: 1, role: "assistant", content: "", askTaskId: "t1" }];
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:29"]);

    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute({ follow: true }));
    await store.sendMessage("try again for 2024");
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      table_ids: [29],
      follows: null,
      find_tables: false,
    });
  });

  it("asks as before in Chat mode, on the on-device model and with the flow chip removed", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();

    store.setMode("chat");
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      find_tables: false,
      flow_output: { flow_id: 1 },
    });

    store.setMode("auto");
    const settings = useAiSettingsStore();
    settings.selectedProvider = "local";
    settings.selectedModel = "qwen-4b";
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.assistantAsk).toHaveBeenCalledTimes(2);

    settings.selectedProvider = "anthropic";
    settings.selectedModel = "claude-sonnet-4-6";
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(dataRoute());
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.assistantAsk.mock.calls[2][0]).toMatchObject({ find_tables: true });
    expect(mockSymbols.assistantAsk.mock.calls[2][0]).not.toHaveProperty("near");
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });

  it("tells the router whether steps can be added to the flow where the question is asked", async () => {
    mockSymbols.desktop.on = true;
    const store = _withProvider();
    const settings = useAiSettingsStore();
    const asks = useAssistantAskStore();
    const told = () => mockSymbols.routeMessage.mock.calls.at(-1)?.[0];
    const question = "how many rows come out of this filter";

    await store.sendMessage(question);
    expect(told().steps_addable).toBe(true);

    store.setMode("chat");
    await store.sendMessage(question);
    expect(told().steps_addable).toBe(false);

    store.setMode("auto");
    settings.selectedProvider = "local";
    settings.selectedModel = "qwen-4b";
    await store.sendMessage(question);
    expect(told().steps_addable).toBe(false);

    settings.selectedProvider = "anthropic";
    settings.selectedModel = "claude-sonnet-4-6";
    asks.files = [{ name: "rates.csv", path: "/data/rates.csv" }];
    await store.sendMessage(question);
    expect(told().steps_addable).toBe(false);

    // without the flow there is nothing to add steps to, so nothing is said
    asks.files = [];
    store.setPageContext([]);
    await store.sendMessage(question);
    expect(told()).not.toHaveProperty("steps_addable");
  });
});

describe("useAiStore - the flow chip stands for the current output", () => {
  it("hides the finder chip while the flow chip is in the row, reads the output whatever its removed state, and brings it back without the flow chip", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockResolvedValue({ id: "t1", kind: "ask", status: "done" });
    const store = _withProvider();
    store.setMode("chat");
    expect(store.findsTables).toBe(false);

    store.stopFinding();
    mockSymbols.routeMessage.mockResolvedValueOnce({
      verdict: "ask",
      kind: "data",
      confidence: 0.9,
      reason: "asks for a count",
      latencyMs: 5,
      follow: false,
      dataQuestion: true,
    });
    await store.sendMessage("How many currencies are there?");
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      find_tables: false,
      flow_output: { flow_id: 1 },
    });

    store.setPageContext([]);
    expect(store.findsTables).toBe(true);
  });
});

describe("useAiStore - Continue as agent and Keep this as chat act on one message", () => {
  it("keeps Auto-agent after Keep this as chat, so the next change goes to the agent again", async () => {
    const build = {
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "build signal",
      latencyMs: 5,
    };
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();

    mockSymbols.routeMessage.mockResolvedValueOnce(build);
    await store.sendMessage("Can you write the python code here?");
    await store.undoPromotion();
    expect(mockSymbols.streamChat.mock.calls[0][0]).toMatchObject({ chat_mode: "auto_agent" });

    mockSymbols.routeMessage.mockResolvedValueOnce(build);
    await store.sendMessage("I want to do it with python");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(2);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(2);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
  });
});

describe("useAiStore - an agent run gets the whole chat before its message", () => {
  it("sends every settled turn, however many there are, apart from the message and the note", () => {
    const store = _withProvider();
    store.messages = Array.from({ length: 30 }, (_, i) => ({
      id: i + 1,
      createdAt: i + 1,
      role: i % 2 ? ("assistant" as const) : ("user" as const),
      content: `turn ${i} ${"x".repeat(1_990)}`,
    }));
    const asked = "Which city sold the most?";

    const sent = store.agentRequest(asked, DATA_QUESTION_NOTE);

    expect(sent.prompt).toBe(`${asked}\n\n${DATA_QUESTION_NOTE}`);
    expect(sent.history).toEqual(store.messages.map(({ role, content }) => ({ role, content })));
    expect(store.agentRequest(asked, undefined, false)).toEqual({
      prompt: asked,
      history: [],
      heldValues: false,
    });
  });

  it("leaves out the message itself when it is already in the trail", () => {
    const store = _withProvider();
    store.messages = [
      { id: 1, createdAt: 1, role: "assistant", content: "Add a Group by step." },
      { id: 2, createdAt: 2, role: "user", content: "do it" },
    ];

    expect(store.agentRequest("do it").history).toEqual([
      { role: "assistant", content: "Add a Group by step." },
    ]);

    // Sent again after a failed agent run, whose message stayed in the trail with its mark.
    store.messages[1].content = "[Agent] do it";
    expect(store.agentRequest("do it").history).toHaveLength(1);
  });
});

describe("useAiStore - a written reply can be handed to the agent", () => {
  const trail = (): ChatMessage[] => [
    { id: 1, createdAt: 1, role: "user", content: "How many currencies are there?" },
    {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "A Drop duplicates step on currency after node 1 would work it out.",
      typedReply: true,
    },
  ];

  it("hands the message the reply answered to the staged agent, and Keep this as chat only stops it", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    const store = _withProvider();
    useAiSettingsStore().setSelectedAgentSurface("agent_live");
    store.messages = trail();
    expect(store.handsToAgent).toBe(true);

    await store.handToAgent(2);

    expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    const started = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(started).toMatchObject({ flow_id: 1, surface: "agent_staged", skip_plan: false });
    expect(started.prompt).toBe(`How many currencies are there?\n\n${HANDED_NOTE}`);
    expect(started.history[1].content).toContain("A Drop duplicates step on currency");
    expect(started.asked).toBe("How many currencies are there?");
    expect(store.promotionBanner).toMatchObject({
      message: "How many currencies are there?",
      handed: true,
    });
    // the trail is unchanged: no second question, no second reply
    expect(store.messages).toHaveLength(2);

    await store.undoPromotion();
    expect(mockSymbols.agentStoreAbort).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(store.mode).toBe("auto");
  });

  it("hands only a reply the chat wrote for a typed message, never one Generate documentation wrote", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.streamGenerateDocumentation.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("This flow reads fx_rates and keeps the USD rows.");
      handlers.onDone("stop", {});
    });
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk("A Group by step on currency after node 1 would count them.");
      handlers.onDone("stop", {});
    });
    const store = _withProvider();

    await store.generateDocumentation(1, "fx");
    const documented = store.messages[store.messages.length - 1];
    await store.handToAgent(documented.id);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();

    await store.sendMessage("How many rows per currency?");
    const written = store.messages[store.messages.length - 1];
    expect(written.content).toContain("Group by");
    await store.handToAgent(written.id);
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart.mock.calls[0][0].prompt).toContain(
      "How many rows per currency?",
    );
  });

  it("does nothing in Chat mode, on the on-device model or without the flow chip", async () => {
    const store = _withProvider();
    store.messages = trail();

    store.setMode("chat");
    expect(store.handsToAgent).toBe(false);
    await store.handToAgent(2);

    store.setMode("auto");
    store.setPageContext([]);
    expect(store.handsToAgent).toBe(false);
    await store.handToAgent(2);

    store.setPageContext(FLOW_CONTEXT);
    useAiSettingsStore().selectedProvider = "local";
    expect(store.handsToAgent).toBe(false);
    await store.handToAgent(2);

    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });
});

describe("useAiStore - what the walk in the maintainer's flow found", () => {
  // the Designer's flow 1, whose trail keeps the run's ending
  const onDesigner = (): ReturnType<typeof useAiStore> => {
    const where = reactive({ fullPath: "/main/designer", name: "designer" });
    const pinia = createPinia();
    setAssistantRouter({ currentRoute: ref(where) } as never);
    setActivePinia(pinia);
    return _withProvider();
  };
  const build = {
    verdict: "agent",
    kind: "build",
    confidence: 0.9,
    reason: "build signal",
    latencyMs: 5,
  };
  // a run that sent names and types only, so its words go with any later request
  const staged = {
    op_count: 2,
    diff_id: "d-1",
    rationale: "Added a Unique step on date and rate.",
    applied: [],
    sent: { level: "structure", sources: [], facts: {}, calls: ["agent_one_call"] },
  };

  it("carries what an agent run did into later requests, so the next message is read as a new one", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = onDesigner();
    mockSymbols.routeMessage.mockResolvedValueOnce(build);
    await store.sendMessage("Add the distinct values");
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).not.toHaveProperty("adds_only");

    store.keepAgentEnding(1, Date.now(), staged);
    store.appendMessages({ role: "user", content: "[Rejected]" });
    await store.sendMessage("we don't need the amount column");

    const line =
      "I staged a change to the flow for you to accept or reject. Added a Unique step on date and rate.";
    expect(agentEndingLine(staged)).toBe(line);
    expect(mockSymbols.routeMessage.mock.calls[1][0].history).toEqual([
      { role: "user", content: "Add the distinct values" },
      { role: "assistant", content: line, values: false, change: "d-1" },
      { role: "user", content: "[Rejected]" },
    ]);
    expect(mockSymbols.streamChat.mock.calls[0][0].messages).toEqual([
      { role: "user", content: "Add the distinct values" },
      { role: "assistant", content: line, change: "d-1" },
      { role: "user", content: "[Rejected]" },
      { role: "user", content: "we don't need the amount column" },
    ]);
    // the ending still shows no text of its own
    expect(store.messages.find((m) => m.agentRunAt !== undefined)?.content).toBe("");
    expect(
      agentEndingLine({ op_count: 0, note: "The model wrote the flow back as it stands." }),
    ).toBe("I staged no change to the flow. The model wrote the flow back as it stands.");
  });

  it("takes back the change the run staged and its line after Keep this as chat, and no other run's change", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    mockSymbols.agentStoreAbort.mockResolvedValue(undefined);
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = onDesigner();
    mockSymbols.agentSession.id = "s-1";

    mockSymbols.routeMessage.mockResolvedValueOnce(build);
    const before = Date.now();
    await store.sendMessage("add a column with the rate times 100");
    const ranAt = Date.now();
    store.keepAgentEnding(1, ranAt, staged);
    // the person is on another flow by now, whose own proposal shows first
    const other = { diff_id: "d-9", session_id: "s-other", flow_id: 2 };
    mockSymbols.diffStore.currentDiff = other;
    mockSymbols.diffStore.waitingDiffs = [{ diff_id: "d-1", session_id: "s-1", flow_id: 1 }, other];
    await store.undoPromotion();

    // its run reads as taken back; what ran before it and what runs after do not
    expect(store.wasWithdrawn(ranAt)).toBe(true);
    expect(store.wasWithdrawn(before - 1)).toBe(false);
    expect(store.wasWithdrawn(Date.now() + 1000)).toBe(false);
    // and its ending, which the chat stores, says so after a reload or a restart
    expect(store.messages.find((m) => m.agentRunAt === ranAt)?.agentWithdrawn).toBe(true);
    expect(mockSymbols.rejectDiff).toHaveBeenCalledWith("d-1");
    expect(mockSymbols.diffStore.dropFlow.mock.calls).toEqual([[1]]);
    expect(mockSymbols.streamChat.mock.calls[0][0].messages).toEqual([
      { role: "user", content: "add a column with the rate times 100" },
    ]);
    expect(store.mode).toBe("auto");

    // a change staged by another run stays
    mockSymbols.routeMessage.mockResolvedValueOnce(build);
    await store.sendMessage("now sort it");
    mockSymbols.diffStore.waitingDiffs = [other];
    await store.undoPromotion();
    expect(mockSymbols.rejectDiff).toHaveBeenCalledTimes(1);
    expect(mockSymbols.diffStore.dropFlow).toHaveBeenCalledTimes(1);
  });

  it("marks what became of a run's change on its ending in the conversation", async () => {
    const store = onDesigner();
    store.keepAgentEnding(1, 300, staged);
    store.keepAgentEnding(2, 400, { ...staged, diff_id: "d-7" });

    store.noteRunChange("d-1", "accepted", 12);
    store.noteRunChange("d-7", "rejected", null);
    store.noteRunChange("d-unknown", "accepted", 5);

    const first = store.messages.find((m) => m.agentRunAt === 300);
    const second = store.messages.find((m) => m.agentRunAt === 400);
    expect(first).toMatchObject({ agentChange: "accepted", agentAnswerStep: 12 });
    expect(second).toMatchObject({ agentChange: "rejected" });
    expect(second).not.toHaveProperty("agentAnswerStep");
    expect(store.messages.filter((m) => m.agentChange !== undefined)).toHaveLength(2);
  });

  it("never substitutes an input table for a filtered output", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockResolvedValue({ id: "t1", kind: "ask", status: "done" });
    mockSymbols.flowData.mockResolvedValue({
      node_inputs: [
        { id: 1, item: "catalog_reader" },
        { id: 2, item: "filter" },
      ],
    });
    mockSymbols.nodeData.mockResolvedValue({
      setting_input: { catalog_table_id: 7, source: "local" },
    });
    const store = _withProvider();
    store.setMode("chat");
    const dataQuestion = {
      verdict: "ask",
      kind: "data",
      confidence: 0.85,
      reason: "asks for a count",
      latencyMs: 5,
      follow: false,
      dataQuestion: true,
    };

    mockSymbols.routeMessage.mockResolvedValueOnce(dataQuestion);
    await store.sendMessage("How many currencies are there?");
    const asked = mockSymbols.assistantAsk.mock.calls[0][0];
    expect(asked).toMatchObject({
      table_ids: [],
      files: [],
      flow_output: { flow_id: 1 },
      find_tables: false,
    });
    expect(asked).not.toHaveProperty("near");
    expect(mockSymbols.nodeData).not.toHaveBeenCalled();
    expect(mockSymbols.flowData).not.toHaveBeenCalled();
  });
});

describe("useAiStore - the banner over a run the chat started", () => {
  const promote = async (store: ReturnType<typeof useAiStore>): Promise<void> => {
    mockSymbols.routeMessage.mockResolvedValueOnce({
      verdict: "agent",
      kind: "build",
      confidence: 0.85,
      reason: "a change to the open flow.",
      latencyMs: 5,
    });
    await store.sendMessage("sort by date");
  };
  const ended = (store: ReturnType<typeof useAiStore>, session: string, diff: string | null) =>
    store.keepAgentEnding(1, Date.now() + 1, {
      session_id: session,
      diff_id: diff,
      op_count: diff ? 1 : 0,
    });

  it("goes once its run's change is accepted or rejected, or another run starts, and not before", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    const store = _withProvider();
    useAiSettingsStore().setSelectedAgentSurface("agent_complex");

    // a change another run staged before it is settled without taking the banner away
    mockSymbols.diffStore.currentDiff = { diff_id: "d-old", session_id: "s-old" };
    await promote(store);
    expect(store.promotionBanner?.variant).toBe("Single-shot full");
    mockSymbols.diffStore.currentDiff = null;
    expect(store.promotionBanner).not.toBeNull();

    // its own change, accepted
    mockSymbols.agentSession.id = "s-1";
    mockSymbols.diffStore.currentDiff = { diff_id: "d-1", session_id: "s-1" };
    ended(store, "s-1", "d-1");
    expect(store.promotionBanner).not.toBeNull();
    mockSymbols.diffStore.currentDiff = null;
    expect(store.promotionBanner).toBeNull();

    // its own change, rejected
    await promote(store);
    mockSymbols.agentSession.id = "s-2";
    mockSymbols.diffStore.currentDiff = { diff_id: "d-2", session_id: "s-2" };
    ended(store, "s-2", "d-2");
    mockSymbols.diffStore.currentDiff = null;
    expect(store.promotionBanner).toBeNull();

    // its change still staged, another run starts
    await promote(store);
    mockSymbols.agentSession.id = "s-3";
    mockSymbols.diffStore.currentDiff = { diff_id: "d-3", session_id: "s-3" };
    ended(store, "s-3", "d-3");
    expect(store.promotionBanner).not.toBeNull();
    mockSymbols.agentSession.id = "s-4";
    expect(store.promotionBanner).toBeNull();
  });

  it("goes as soon as its run ends having staged nothing, or is stopped", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    const store = _withProvider();

    // a run that staged nothing leaves nothing to keep as chat
    await promote(store);
    mockSymbols.agentSession.id = "s-1";
    ended(store, "s-1", null);
    expect(store.promotionBanner).toBeNull();

    // a run stopped while it goes
    await promote(store);
    mockSymbols.agentSession.status = "running";
    expect(store.promotionBanner).not.toBeNull();
    mockSymbols.agentSession.status = "aborted";
    expect(store.promotionBanner).toBeNull();

    // a run that was stopped before this one started takes no new banner away
    await promote(store);
    expect(store.promotionBanner).not.toBeNull();
  });
});

describe("useAiStore - which data there is, and a dashboard, are answered in the chat", () => {
  const routed = (over: Record<string, unknown> = {}) => ({
    verdict: "chat",
    kind: "chat",
    confidence: 0.85,
    reason: "r",
    latencyMs: 5,
    follow: false,
    profile: false,
    dataQuestion: false,
    catalog: false,
    dashboard: false,
    node: false,
    ...over,
  });
  const catalogSent = () =>
    mockSymbols.streamChat.mock.calls.map((call) =>
      "catalog" in call[0] ? call[0].catalog : "left out",
    );

  it("tells the chat to read the catalog as the router said, and leaves it to core where nothing is in view or nothing was asked", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();

    mockSymbols.routeMessage.mockResolvedValue(routed({ kind: "catalog", catalog: true }));
    await store.sendMessage("which data sources can I use?");
    // a plain question in a flow reads no catalog
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("what does this flow do?");
    // no flow and nothing on the page: core reads the catalog by default
    store.setPageContext([]);
    await store.sendMessage("what can I do here?");
    // a table in view is something on the page
    store.setPageContext([
      { kind: "ref", key: "ref:table:7", label: "orders", refKind: "table", id: "7" },
    ]);
    await store.sendMessage("what is this table for?");

    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(4);
    expect(catalogSent()).toEqual([true, false, "left out", false]);
  });

  it("keeps the chat to the tables the reply above chose, until their chips are removed", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const table = (id: number, name: string, chosen: boolean) => ({
      name,
      kind: "table" as const,
      columns: 3,
      rows_sampled: 0,
      columns_kept_back: 0,
      id,
      offered: true,
      chosen,
    });
    const trail = (): ChatMessage[] => [
      { id: 1, createdAt: 1, role: "user", content: "What data is there about sales?" },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "Samples.sales_analytics.sales and Samples.sales_analytics.sales_by_region.",
        sent: {
          level: "structure",
          sources: [
            table(4, "Samples.sales_analytics.sales", true),
            table(5, "Samples.sales_analytics.sales_by_region", true),
            table(6, "Samples.fx.rates", false),
          ],
          facts: {},
          calls: [],
        },
      },
    ];
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = trail();
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("How do those sources align?");
    expect(mockSymbols.streamChat.mock.calls[0][0]).toMatchObject({
      follow_tables: [4, 5],
      catalog: false,
    });

    store.messages = trail();
    store.stopFollowing();
    await store.sendMessage("How do those sources align?");
    expect(mockSymbols.streamChat.mock.calls[1][0]).not.toHaveProperty("follow_tables");
  });

  const source = (id: number, marks: Record<string, boolean>) => ({
    name: `Samples.tpch.t${id}`,
    kind: "table" as const,
    columns: 3,
    rows_sampled: 0,
    columns_kept_back: 0,
    id,
    ...marks,
  });
  const reply = (id: number, sources: ReturnType<typeof source>[]): ChatMessage => ({
    id,
    createdAt: id,
    role: "assistant",
    content: "A reply.",
    sent: { level: "structure", sources, facts: {}, calls: [] },
  });

  it("keeps of the tables a reply was given only those it named, beside the catalog tables it chose", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "What parts are available?" },
      reply(2, [
        source(4, { followed: true, named: true }),
        source(5, { followed: true }),
        source(8, { offered: true, chosen: true }),
        source(9, { offered: true }),
      ]),
    ];
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("How many parts are there?");
    expect(mockSymbols.streamChat.mock.calls[0][0].follow_tables).toEqual([4, 8]);
  });

  it("reads the tables of the reply before one that named none of the tables it was given", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "What data is there about sales?" },
      reply(2, [
        source(4, { offered: true, chosen: true }),
        source(5, { offered: true, chosen: true }),
      ]),
      { id: 3, createdAt: 3, role: "user", content: "Thanks, what else can you do?" },
      reply(4, [source(6, { followed: true }), source(7, { followed: true })]),
    ];
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("How do those sources align?");
    expect(mockSymbols.streamChat.mock.calls[0][0].follow_tables).toEqual([4, 5]);
  });

  it("keeps the chat to the card's tables when no reply names any, but not those the page names, nor in a flow", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    useAssistantAskStore().putTask({
      id: "t1",
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "Who is our best customer?",
      sentence: "Customer 12 is.",
      tables: [
        { table_id: 7, name: "shop.sales" },
        { table_id: 9, name: "shop.customers" },
      ],
    } as unknown as AssistantTask);
    const trail = (): ChatMessage[] => [
      { id: 1, createdAt: 1, role: "assistant", content: "", askTaskId: "t1" },
      { id: 2, createdAt: 2, role: "user", content: "What does that mean?" },
      { id: 3, createdAt: 3, role: "assistant", content: "It ranks customers by revenue." },
    ];
    store.setPageContext([
      { kind: "ref", key: "ref:table:9", label: "customers", refKind: "table", id: "9" },
    ]);
    store.messages = trail();
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("How do those tables align?");
    expect(mockSymbols.streamChat.mock.calls[0][0].follow_tables).toEqual([7]);

    // with the flow chip the chat is about the flow
    store.setPageContext(FLOW_CONTEXT);
    store.messages = trail();
    await store.sendMessage("What does the group_by step do?");
    expect(mockSymbols.streamChat.mock.calls[1][0]).not.toHaveProperty("follow_tables");
  });

  it("holds a card's tables under a reply that named none of them, as chips a follow-up reads and a removal ends", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const card = {
      id: "t1",
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "Who is our best customer?",
      sentence: "Customer 12 is.",
      tables: [
        { table_id: 7, name: "shop.sales" },
        { table_id: 9, name: "shop.customers" },
      ],
    } as unknown as AssistantTask;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t2", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => ({ ...card, id }));
    const store = _withProvider();
    useAssistantAskStore().putTask(card);
    store.setPageContext([]);
    const trail = (): ChatMessage[] => [
      { id: 1, createdAt: 1, role: "assistant", content: "", askTaskId: "t1" },
      { id: 2, createdAt: 2, role: "user", content: "What does that mean?" },
      reply(3, [source(7, { followed: true }), source(9, { followed: true })]),
    ];
    store.messages = trail();
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:7", "follow:table:9"]);

    mockSymbols.routeMessage.mockResolvedValueOnce(
      routed({ verdict: "ask", kind: "data", follow: true, dataQuestion: true }),
    );
    await store.sendMessage("and how much last year?");
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      table_ids: [7, 9],
      follows: null,
      find_tables: false,
    });

    store.messages = trail();
    store.stopFollowing();
    expect(store.followChips).toEqual([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(routed());
    await store.sendMessage("What does that mean for sales?");
    expect(mockSymbols.streamChat.mock.calls[0][0]).not.toHaveProperty("follow_tables");
  });

  it("shows the tables the chat is about as chips wherever they are sent, also beside a table in the row", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    store.setPageContext([
      { kind: "ref", key: "ref:table:9", label: "customers", refKind: "table", id: "9" },
    ]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "What data is there about sales?" },
      reply(2, [
        source(4, { offered: true, chosen: true }),
        source(5, { offered: true, chosen: true }),
      ]),
    ];
    expect(store.followChips.map((c) => c.key)).toEqual(["follow:table:4", "follow:table:5"]);

    store.stopFollowing();
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("How do those sources align?");
    expect(mockSymbols.streamChat.mock.calls[0][0]).not.toHaveProperty("follow_tables");
  });

  it("marks the reply to a message asking for a dashboard, and no other, and knows the words it answered", async () => {
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onChunk?.("Yes, Flowfile builds dashboards with AI.");
      handlers.onDone?.("stop");
    });
    const store = _withProvider();
    mockSymbols.routeMessage.mockResolvedValue(routed({ kind: "dashboard", dashboard: true }));
    await store.sendMessage("Can I build a dashboard with AI?");
    mockSymbols.routeMessage.mockResolvedValue(routed());
    await store.sendMessage("thanks");

    const replies = store.messages.filter((m) => m.role === "assistant");
    expect(replies.map((m) => m.dashboardReply === true)).toEqual([true, false]);
    expect(store.questionOf(replies[0].id)).toBe("Can I build a dashboard with AI?");
  });

  describe("a request for a custom node", () => {
    beforeEach(() => {
      nodeMocks.startBuild.mockReset();
      nodeMocks.startBuild.mockResolvedValue(true);
      mockSymbols.streamChat.mockReset();
      mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
        handlers.onChunk?.("You can build one in the Node Designer.");
        handlers.onDone?.("stop");
      });
    });

    it("gives node turns a proposal's marked line, not the summary its bubble shows", () => {
      const store = _withProvider();
      store.messages = [
        { id: 1, createdAt: 1, role: "user", content: "Fix the TypeError" },
        {
          id: 2,
          createdAt: 2,
          role: "assistant",
          content: "Fixes the TypeError.",
          wireContent: "I proposed, and the person discarded it: Fixes the TypeError.",
          nodeDesign: true,
          sent: { level: "structure", sources: [], facts: {}, calls: ["node_designer"] },
        },
      ];

      expect(store.nodeTurns()).toEqual([
        { role: "user", content: "Fix the TypeError" },
        {
          role: "assistant",
          values: false,
          content: "I proposed, and the person discarded it: Fixes the TypeError.",
        },
      ]);
    });

    it("is asked about instead of answered, and goes to later requests as the app's fixed line", async () => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
      await store.sendMessage("create a custom node that trims text");

      expect(mockSymbols.streamChat).not.toHaveBeenCalled();
      const offer = store.messages.at(-1)!;
      expect(offer.content).toBe("This sounds like a new custom node. Do you want to build it?");
      expect(offer.nodeOffer).toBe("create a custom node that trims text");
      expect(offer.nodeOfferDone).toBeUndefined();

      // values may not go, yet the offer's line still does
      useAiSettingsStore().setShareData(false);
      mockSymbols.routeMessage.mockResolvedValue(routed());
      await store.sendMessage("what else can I do?");
      const wire = mockSymbols.streamChat.mock.calls[0][0].messages;
      expect(wire).toContainEqual({
        role: "assistant",
        content: "I asked whether to build this as a custom node.",
      });
      expect(nodeMocks.startBuild).not.toHaveBeenCalled();
    });

    it("builds from the offer in a window that holds no Node Designer too", async () => {
      setAssistantHost(fakeAssistantHost().host);
      try {
        const store = _withProvider();
        store.messages = [
          { id: 1, createdAt: 1, role: "user", content: "a node that trims text" },
          {
            id: 2,
            createdAt: 2,
            role: "assistant",
            content: "This sounds like a new custom node. Do you want to build it?",
            nodeOffer: "a node that trims text",
          },
        ];
        mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
        await store.sendMessage("yes");

        expect(store.messages.filter((m) => m.nodeOffer !== undefined)).toHaveLength(1);
        expect(mockSymbols.streamChat).not.toHaveBeenCalled();
        expect(nodeMocks.startBuild).toHaveBeenCalledWith("a node that trims text", 2);
      } finally {
        setAssistantHost(null);
      }
    });

    it("builds on a typed yes right after the offer, with the offer's request", async () => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
      await store.sendMessage("create a custom node that trims text");
      const offer = store.messages.at(-1)!;

      await store.sendMessage("yes");

      expect(nodeMocks.startBuild).toHaveBeenCalledWith(
        "create a custom node that trims text",
        offer.id,
      );
      expect(store.messages.filter((m) => m.nodeOffer !== undefined)).toHaveLength(1);
      expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    });

    it("asks again about a request of its own right after the offer, and builds that one", async () => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
      await store.sendMessage("create a custom node that trims text");
      const first = store.messages.at(-1)!;

      await store.sendMessage("actually, make it a custom node that uppercases text");

      expect(nodeMocks.startBuild).not.toHaveBeenCalled();
      const second = store.messages.at(-1)!;
      expect(second.nodeOffer).toBe("actually, make it a custom node that uppercases text");
      expect(store.messages.find((m) => m.id === first.id)?.nodeOfferDone).toBe(true);

      // a longer yes the router marks as one builds the offer above it
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true, confirmsNode: true }));
      await store.sendMessage("yes please, go ahead and build that one");
      expect(nodeMocks.startBuild).toHaveBeenCalledWith(
        "actually, make it a custom node that uppercases text",
        second.id,
      );
      expect(store.messages.filter((m) => m.nodeOffer !== undefined)).toHaveLength(2);
    });

    it("answers in writing only the offer that ends the trail", async () => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
      await store.sendMessage("can I make my own node?");
      const offer = store.messages.at(-1)!;
      mockSymbols.routeMessage.mockResolvedValue(routed());
      await store.sendMessage("what is a schedule?");
      const sent = mockSymbols.streamChat.mock.calls.length;

      await store.answerNodeOfferInChat(offer.id);

      expect(mockSymbols.streamChat).toHaveBeenCalledTimes(sent);
      expect(store.messages.find((m) => m.id === offer.id)?.nodeOfferDone).toBeUndefined();
    });

    it("is answered in writing on Answer in chat instead, without the offer's line", async () => {
      const store = _withProvider();
      mockSymbols.routeMessage.mockResolvedValue(routed({ node: true }));
      await store.sendMessage("can I make my own node?");
      const offer = store.messages.at(-1)!;

      await store.answerNodeOfferInChat(offer.id);

      expect(store.messages.find((m) => m.id === offer.id)?.nodeOfferDone).toBe(true);
      const wire = mockSymbols.streamChat.mock.calls[0][0].messages;
      expect(wire.at(-1)).toEqual({ role: "user", content: "can I make my own node?" });
      expect(store.messages.at(-1)?.content).toBe("You can build one in the Node Designer.");

      // an answered offer builds nothing on a later yes
      await store.buildNodeFromOffer(offer.id);
      expect(nodeMocks.startBuild).not.toHaveBeenCalled();
    });

    it("is not asked in Agent mode", async () => {
      const store = _withProvider();
      store.setPageContext([]);
      store.setMode("agent");
      await store.sendMessage("create a custom node that trims text");

      expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    });
  });

  describe("tablesOf", () => {
    const card = (id: string, extra: Record<string, unknown> = {}): AssistantTask =>
      ({
        id,
        kind: "ask",
        status: "done",
        outcome: "answer",
        question: "What were sales per customer?",
        sentence: "Customer 12 bought most.",
        tables: [
          { table_id: 7, name: "shop.sales" },
          { table_id: 9, name: "shop.customers" },
          { table_id: -3, name: "hub.shop.orders" },
        ],
        ...extra,
      }) as unknown as AssistantTask;
    const dashboardTrail = (): ChatMessage[] => [
      { id: 1, createdAt: 1, role: "assistant", content: "", askTaskId: "t1" },
      { id: 2, createdAt: 2, role: "user", content: "Make a dashboard of this" },
      {
        id: 3,
        createdAt: 3,
        role: "assistant",
        content: "Use Build a dashboard with AI.",
        dashboardReply: true,
      },
    ];

    it("gives the card before a reply its tables, also while the flow chip is in the row", () => {
      const store = _withProvider();
      useAssistantAskStore().putTask(card("t1"));
      store.setPageContext([]);
      store.messages = dashboardTrail();
      expect(store.tablesOf(3)).toEqual([7, 9]);

      store.setPageContext(FLOW_CONTEXT);
      store.messages = dashboardTrail();
      expect(store.tablesOf(3)).toEqual([7, 9]);
    });

    it("gives an earlier reply's own tables when no card comes between", () => {
      const store = _withProvider();
      store.messages = [
        { id: 1, createdAt: 1, role: "user", content: "Which tables hold sales?" },
        reply(2, [
          source(4, { offered: true, chosen: true }),
          source(5, { offered: true }),
          source(6, { followed: true }),
          source(8, { followed: true, named: true }),
        ]),
        { id: 3, createdAt: 3, role: "user", content: "Build a dashboard" },
        { id: 4, createdAt: 4, role: "assistant", content: "Sure.", dashboardReply: true },
      ];
      expect(store.tablesOf(4)).toEqual([4, 8]);
    });

    it("gives none after a card whose own sources could not answer, nor with no tables in reach", () => {
      const store = _withProvider();
      useAssistantAskStore().putTask(
        card("t1", { status: "done", outcome: "abstained", reason: "model_cannot" }),
      );
      store.messages = dashboardTrail();
      expect(store.tablesOf(3)).toEqual([]);

      store.messages = [
        { id: 1, createdAt: 1, role: "user", content: "Build a dashboard" },
        { id: 2, createdAt: 2, role: "assistant", content: "Sure.", dashboardReply: true },
      ];
      expect(store.tablesOf(2)).toEqual([]);
      expect(store.tablesOf(99)).toEqual([]);
    });
  });
});

describe("useAiStore - a reply written from a trail with values holds them too", () => {
  it("marks the on-device reply and leaves it out of a later cloud request with the switch off", async () => {
    const store = _withProvider();
    store.setMode("chat");
    const settings = useAiSettingsStore();
    settings.setShareData(false);
    settings.selectedProvider = "local";
    settings.selectedModel = "qwen-4b";
    store.setPageContext([]);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "Explain node 2." },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "It holds ROWCANARY-71 and 42.",
        answeredBy: { provider: "local", model: "qwen-4b" },
        sent: { level: "values", sources: [], facts: {}, calls: [] },
      },
    ];
    mockSymbols.streamChat.mockImplementationOnce(async (_body, handlers) => {
      handlers.onChunk("As I said, it holds ROWCANARY-71 and 42.");
      handlers.onDone("stop", {
        recordId: null,
        sent: { level: "structure", sources: [], facts: {}, calls: ["chat"], turns: 2 },
      });
    });
    await store.sendMessage("say that again");
    expect(store.messages.at(-1)?.fromValues).toBe(true);

    settings.selectedProvider = "anthropic";
    settings.selectedModel = "claude-sonnet-4-6";
    mockSymbols.streamChat.mockImplementationOnce(async (_body, handlers) => {
      handlers.onDone?.("stop", {});
    });
    await store.sendMessage("what next?");
    const texts = mockSymbols.streamChat.mock.calls[1][0].messages.map(
      (m: { content: string }) => m.content,
    );
    expect(texts.some((t: string) => t.includes("ROWCANARY"))).toBe(false);
  });

  it("marks an agent run whose prompt carried such a reply, and its ending", async () => {
    const store = _withProvider();
    const settings = useAiSettingsStore();
    settings.setShareData(true);
    store.messages = [
      { id: 1, createdAt: 1, role: "user", content: "Explain node 2." },
      {
        id: 2,
        createdAt: 2,
        role: "assistant",
        content: "It holds 42.",
        sent: { level: "values", sources: [], facts: {}, calls: [] },
      },
    ];
    mockSymbols.routeMessage.mockResolvedValue({
      verdict: "agent",
      kind: "build",
      confidence: 0.9,
      reason: "a change",
      latencyMs: 5,
      follow: false,
    });
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);
    await store.sendMessage("add a filter on amount > 5");
    expect(mockSymbols.agentStoreStart.mock.calls[0][1]).toEqual({ heldValues: true });

    store.keepAgentEnding(1, 10, { from_values: true });
    expect(store.messages.at(-1)?.fromValues).toBe(true);
  });
});

describe("useAiStore - a restored trail reads its cards a few at a time", () => {
  it("reads at most four tasks at once and every one in the end", async () => {
    const cards: ChatMessage[] = Array.from({ length: 10 }, (_, i) => ({
      id: i + 1,
      createdAt: i + 1,
      role: "assistant" as const,
      content: "",
      askTaskId: `task-${i}`,
    }));
    mockSymbols.loadPersistedAiState.mockImplementation(
      () => ({ messages: cards, autoPromote: null }) as never,
    );
    const pending: Array<() => void> = [];
    mockSymbols.assistantTask.mockImplementation(
      (id: string) =>
        new Promise((resolve) => {
          pending.push(() => resolve({ id, status: "done" }));
        }),
    );
    useAiStore();
    expect(mockSymbols.assistantTask).toHaveBeenCalledTimes(4);
    while (pending.length > 0) {
      pending.shift()?.();
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    expect(mockSymbols.assistantTask).toHaveBeenCalledTimes(10);
  });
});

describe("useAiStore - a new user starts with an empty chat", () => {
  it("drops the chat, the agent banner and the asks in memory when the session ends", async () => {
    const store = _withProvider();
    const asks = useAssistantAskStore();
    store.appendMessages({ role: "user", content: "alice: why is ACME-SECRET low?" });
    asks.putTask({ id: "alice-task", status: "done" } as AssistantTask);
    asks.addTable({ key: "picked:table:3", id: 3, label: "orders" });

    endSession();

    expect(store.messages).toEqual([]);
    expect(asks.tasks).toEqual({});
    expect(asks.pickedTables).toEqual([]);
    mockSymbols.streamChat.mockImplementationOnce(async (_body, handlers) => {
      handlers.onDone?.("stop", {});
    });
    store.setMode("chat");
    await store.sendMessage("bob: hello");
    const sent = mockSymbols.streamChat.mock.calls[0][0].messages.map(
      (m: { content: string }) => m.content,
    );
    expect(sent).toEqual(["bob: hello"]);
  });
});

describe("useAiStore - what became of a run goes with its turn", () => {
  const staged = { diff_id: "d-1", op_count: 1, rationale: "Joined the customers." };

  it("marks a run on another flow, and one taken back, with its accept line, in every request", async () => {
    const store = _withProvider();
    store.setPageContext([{ ...FLOW_CONTEXT[0], flowId: 2 }]);
    store.keepAgentEnding(1, 100, staged, "Sales report");
    store.keepAgentEnding(2, 200, { ...staged, diff_id: "d-2" }, "Customers");
    // the older run is decided last, so its line must not go to the newest run
    store.noteRunChange("d-2", "accepted", null);
    store.appendMessages({ role: "user", content: "[Accepted] 1 step added.", decisionOf: "d-2" });
    store.noteRunChange("d-1", "accepted", null);
    store.appendMessages({ role: "user", content: "[Accepted] 2 steps added.", decisionOf: "d-1" });
    store.noteRunChange("d-2", "undone", null);

    const { history } = store.agentRequest("customers per country");
    const content = expect.any(String);
    const marks = [
      { role: "assistant", content, elsewhere: "Sales report", change: "d-1" },
      { role: "assistant", content, undone: true, change: "d-2" },
      { role: "user", content, undone: true, change: "d-2" },
      { role: "user", content, elsewhere: "Sales report", change: "d-1" },
    ];
    expect(history).toEqual(marks);
    expect(store.fixContext(1).history[0]).not.toHaveProperty("elsewhere");
    expect(store.fixContext(1).history[1]).toMatchObject({ elsewhere: "Customers", undone: true });

    await store.sendMessage("and per segment?");
    expect(mockSymbols.routeMessage.mock.calls[0][0].history[0]).toMatchObject({
      elsewhere: "Sales report",
    });
    // the chat stream and the node task get the same marks, which core words
    expect(mockSymbols.streamChat.mock.calls[0][0].messages.slice(0, 4)).toEqual(marks);
    expect(store.nodeTurns().slice(0, 4)).toEqual(marks);
  });

  it("says a run's line holds no values to every place that reads the chat, with the switch off", async () => {
    const store = _withProvider();
    useAiSettingsStore().shareData = false;
    const sent = { level: "structure" as const, sources: [], facts: {}, calls: [] };
    store.keepAgentEnding(7, 100, { ...staged, sent }, "Sales report");
    const turn = expect.objectContaining({ values: false, elsewhere: "Sales report" });
    expect(store.nodeTurns()).toEqual([turn]);
    expect(store.fixContext(1).history).toEqual([turn]);
    await store.sendMessage("and per segment?");
    expect(mockSymbols.routeMessage.mock.calls[0][0].history).toEqual([turn]);
  });

  it("finds the run an undo or redo is about, the last accepted and the last undone", () => {
    const store = _withProvider();
    for (const [at, diff_id] of ["d-1", "d-2", "d-3"].entries()) {
      store.keepAgentEnding(at === 2 ? 2 : 1, 100 + at, { ...staged, diff_id });
    }
    const label = "AI diff: Adds a filter";
    store.noteRunChange("d-2", "accepted", 4, label);
    store.noteRunChange("d-1", "accepted", null, label);
    store.noteRunChange("d-3", "accepted", null, label);
    expect(store.runOfHistoryStep(1, "undo", label)?.diffId).toBe("d-1");
    expect(store.runOfHistoryStep(1, "undo", "Move node")).toBeNull();
    expect(store.runOfHistoryStep(1, "undo", null)).toBeNull();
    expect(store.runOfHistoryStep(1, "redo", label)).toBeNull();

    store.noteRunChange("d-1", "undone");
    store.noteRunChange("d-2", "undone");
    expect(store.runOfHistoryStep(1, "undo", label)).toBeNull();
    expect(store.runOfHistoryStep(1, "redo", label)).toEqual({
      diffId: "d-2",
      label,
      answerStep: 4,
    });
  });

  it("marks a new-flow build's whole history as elsewhere, and names a flow no name was kept for", () => {
    const store = _withProvider();
    store.keepAgentEnding(7, 100, staged);
    expect(store.agentRequest("x", undefined, true, null).history[0]).toMatchObject({
      elsewhere: "Flow 7",
    });
    expect(store.agentRequest("x", undefined, true, 7).history[0]).not.toHaveProperty("elsewhere");
  });
});

describe("useAiStore - undo that", () => {
  const undo = { verdict: "chat", kind: "undo", confidence: 0.9, reason: "", undo: true };

  beforeEach(() => {
    mockSymbols.diffStore.reject.mockReset();
    mockSymbols.diffStore.undoLastChange.mockReset();
    mockSymbols.routeMessage.mockResolvedValue(undo);
  });

  it("rejects only the proposal it was made for, never the one that replaced it", async () => {
    const store = _withProvider();
    mockSymbols.diffStore.currentDiff = { diff_id: "x", session_id: "s", flow_id: 1 };
    await store.sendMessage("undo that");
    const { id } = store.messages[1];
    expect(store.messages[1].undoDiffId).toBe("x");

    mockSymbols.diffStore.currentDiff = { diff_id: "y", session_id: "s2", flow_id: 1 };
    await store.takeBack(id);
    expect(mockSymbols.diffStore.reject).not.toHaveBeenCalled();
    expect(store.messages[1].undoOfferDone).toBeUndefined();
  });

  it("offers the flow's Undo with no model call, once", async () => {
    const store = _withProvider();
    mockSymbols.diffStore.undoLastChange.mockResolvedValue("done");
    await store.sendMessage("ok then undo that");

    const offer = store.messages[1];
    expect(offer).toMatchObject({
      undoOffer: "undo",
      undoFlowId: 1,
      content: "This takes back the last change in this flow, also when you made it by hand.",
    });
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    expect(mockSymbols.createFlow).not.toHaveBeenCalled();

    await store.takeBack(offer.id);
    await store.takeBack(offer.id);
    expect(mockSymbols.diffStore.undoLastChange.mock.calls).toEqual([[1]]);
    expect(store.messages[1]).toMatchObject({ content: "Undone.", undoOfferDone: true });
  });

  it("keeps the button when the undo failed, and says so when there is nothing to undo", async () => {
    const store = _withProvider();
    mockSymbols.diffStore.undoLastChange.mockResolvedValue("failed");
    await store.sendMessage("undo that");
    await store.takeBack(store.messages[1].id);
    expect(store.streamError).toContain("could not be undone");
    expect(store.messages[1].undoOfferDone).toBeUndefined();

    mockSymbols.diffStore.undoLastChange.mockResolvedValue("nothing");
    await store.takeBack(store.messages[1].id);
    expect(store.streamError).toBeNull();
    expect(store.messages[1].content).toBe("There is nothing to undo in this flow.");
  });

  it("offers to reject while a proposal waits in this flow, and keeps the button when that fails", async () => {
    const store = _withProvider();
    mockSymbols.diffStore.currentDiff = { diff_id: "d", session_id: "s", flow_id: 1 };
    await store.sendMessage("undo that");
    const { id } = store.messages[1];
    expect(store.messages[1].content).toBe("This change is not applied yet. Reject it?");

    await store.takeBack(id);
    expect(store.messages[1].undoOfferDone).toBeUndefined();

    mockSymbols.diffStore.reject.mockImplementation(async () => {
      mockSymbols.diffStore.currentDiff = null;
      return undefined;
    });
    await store.takeBack(id);
    expect(store.messages[1]).toMatchObject({ content: "Rejected.", undoOfferDone: true });
    expect(mockSymbols.diffStore.undoLastChange).not.toHaveBeenCalled();
  });
});

describe("useAiStore - build this instead", () => {
  const cannot = {
    id: "t9",
    kind: "ask",
    status: "done",
    outcome: "abstain",
    reason: "model_cannot",
    question: "count the products per category",
    tables: [],
  } as unknown as AssistantTask;

  it("sends the person's same words as a build in the open flow", async () => {
    const store = _withProvider();
    useAssistantAskStore().putTask(cannot);
    store.appendMessages({ role: "user", content: "count the products per category" });
    store.showAnswer("t9");
    await store.buildInstead(store.messages[1].id);

    const [body] = mockSymbols.agentStoreStart.mock.calls[0];
    expect(body).toMatchObject({ flow_id: 1, asked: "count the products per category" });
    expect(body.prompt).toBe("count the products per category");
  });

  it("builds nothing once the page shows another flow, or for a card kept from before a reload", async () => {
    const store = _withProvider();
    useAssistantAskStore().putTask(cannot);
    store.showAnswer("t9");
    const [card] = store.messages;
    expect(store.canBuildFrom(card)).toBe(true);

    store.setPageContext([{ ...FLOW_CONTEXT[0], flowId: 2 }]);
    expect(store.canBuildFrom(card)).toBe(false);
    await store.buildInstead(card.id);

    store.setPageContext(FLOW_CONTEXT);
    delete card.replyTarget;
    expect(store.canBuildFrom(card)).toBe(false);
    await store.buildInstead(card.id);
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
  });

  it("opens a new draft with no flow open", async () => {
    mockSymbols.flowStoreState.flowId = null;
    const store = _withProvider();
    store.setPageContext([]);
    useAssistantAskStore().putTask(cannot);
    store.showAnswer("t9");
    await store.buildInstead(store.messages[0].id);
    expect(mockSymbols.createFlow).toHaveBeenCalledTimes(1);
    expect(mockSymbols.agentStoreStart.mock.calls[0][0]).toMatchObject({ flow_id: 42 });
  });

  it("marks only a reply the router was unsure about", async () => {
    const store = _withProvider();
    mockSymbols.streamChat.mockImplementation(async (_body, handlers) => {
      handlers.onDone("stop", {});
    });
    await store.sendMessage("what is a join?");
    expect(store.messages[1].mayBuild).toBeUndefined();
    mockSymbols.routeMessage.mockResolvedValue({ verdict: "chat", kind: "build", confidence: 0.5 });
    await store.sendMessage("products per category");
    expect(store.messages[3].mayBuild).toBe(true);
  });
});

describe("useAiStore - a follow-up while a proposal waits", () => {
  const agent = { verdict: "agent", kind: "build", confidence: 0.9, reason: "a change" };

  beforeEach(() => {
    mockSymbols.sessionForFollowup.mockReset().mockReturnValue(null);
    mockSymbols.resumeAfterMessage.mockReset();
    mockSymbols.routeMessage.mockResolvedValue(agent);
    mockSymbols.diffStore.currentDiff = { diff_id: "d", session_id: "s", flow_id: 1 };
  });

  it("goes on in the Single-shot run that made it, told the change still waits", async () => {
    const store = _withProvider();
    useAiSettingsStore().selectedAgentSurface = "agent_complex";
    mockSymbols.sessionForFollowup.mockReturnValue("s");
    await store.sendMessage("yes please, connect it to the totals");

    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();
    const [session, prompt, context] = mockSymbols.resumeAfterMessage.mock.calls[0] as unknown as [
      string,
      string,
      { asked: string },
    ];
    expect(session).toBe("s");
    expect(prompt).toContain("still waiting for review");
    expect(context.asked).toBe("yes please, connect it to the totals");
  });

  it("leaves that change waiting when the follow-up's run is taken back", async () => {
    const store = _withProvider();
    useAiSettingsStore().selectedAgentSurface = "agent_complex";
    mockSymbols.sessionForFollowup.mockReturnValue("s");
    await store.sendMessage("yes please, connect it to the totals");
    expect(store.promotionBanner?.waitingDiffId).toBe("d");

    mockSymbols.agentSession.id = "s";
    mockSymbols.diffStore.waitingDiffs = [{ diff_id: "d", session_id: "s", flow_id: 1 }];
    mockSymbols.rejectDiff.mockClear();
    await store.undoPromotion();
    expect(mockSymbols.rejectDiff).not.toHaveBeenCalled();
  });

  it("starts anew on the default surface, or when another run made the proposal", async () => {
    const store = _withProvider();
    await store.sendMessage("round it");
    useAiSettingsStore().selectedAgentSurface = "agent_complex";
    mockSymbols.sessionForFollowup.mockReturnValue("other");
    await store.sendMessage("round it again");
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(2);
    expect(mockSymbols.agentStoreStart.mock.calls[1][0].prompt).toBe("round it again");
    expect(mockSymbols.resumeAfterMessage).not.toHaveBeenCalled();
  });
});

describe("useAiStore - run the flow", () => {
  const routed = (flowRun: { run: boolean; mode: "Development" | "Performance" | null }) => ({
    verdict: "chat",
    kind: flowRun.run ? "run" : "mode",
    confidence: 0.9,
    reason: "",
    flowRun,
  });
  let fake: ReturnType<typeof fakeAssistantHost>;

  beforeEach(() => {
    vi.stubGlobal("sessionStorage", fakeStorage());
    mockSymbols.signedIn.user = "ann";
    fake = fakeAssistantHost({ routeName: "designer", flowId: 1, designerFlowId: 1 });
    setAssistantHost(fake.host);
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: null }));
  });

  afterEach(() => {
    setAssistantHost(null);
    mockSymbols.signedIn.user = null;
    vi.unstubAllGlobals();
  });

  it("changes no mode in Ask mode, and there asks before a run that changes it", async () => {
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: false, mode: "Performance" }));
    const store = _withProvider();
    store.setMode("chat");
    await store.sendMessage("should I switch this to performance mode?");
    expect(fake.commands).toEqual([]);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);

    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: null }));
    await store.sendMessage("run the flow");
    await store.answerRunOffer(store.messages.at(-1)!.id, "flow");
    expect(fake.commands).toEqual([{ type: "runFlow", flowId: 1 }]);
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: "Performance" }));
    await store.sendMessage("run it in performance mode");
    expect(store.messages.at(-1)).toMatchObject({ runOffer: true, runMode: "Performance" });
    expect(store.messages.at(-1)!.runOfferDone).toBeUndefined();
    expect(fake.commands).toHaveLength(1);
  });

  it("takes a typed yes or no as the button, and routes anything else", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    await store.sendMessage("Yes, please!");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(fake.commands).toEqual([{ type: "runFlow", flowId: 1 }]);
    expect(store.messages.map((m) => m.content)).toEqual([
      "run the flow",
      "Run this flow?",
      "Yes, please!",
      "The flow is running.",
    ]);
    expect(store.messages[1].runOfferDone).toBe(true);

    await store.sendMessage("run it again");
    await store.sendMessage("no");
    expect(store.messages.at(-1)!.content).toBe("The flow was not run.");
    expect(fake.commands).toHaveLength(1);

    await store.sendMessage("yes");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(3);
  });

  it("sends its own run and mode lines to later requests as holding no values", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: false, mode: "Performance" }));
    await store.sendMessage("switch to performance mode");
    await store.sendMessage("and again");
    expect(mockSymbols.routeMessage.mock.calls[2][0].history).toEqual([
      expect.objectContaining({ role: "user", content: "run the flow" }),
      expect.objectContaining({ role: "assistant", content: "Run this flow?", values: false }),
      expect.objectContaining({ role: "user", content: "switch to performance mode" }),
      expect.objectContaining({
        role: "assistant",
        content: "This flow now runs in Performance mode: no data is kept per step.",
        values: false,
      }),
    ]);
  });

  it("asks before it runs the flow, with no model call, and runs nothing when denied", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");

    const offer = store.messages[1];
    expect(offer).toMatchObject({ runOffer: true, runFlowId: 1, content: "Run this flow?" });
    expect(offer.runMode).toBeUndefined();
    expect(fake.commands).toEqual([]);
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).not.toHaveBeenCalled();

    await store.answerRunOffer(offer.id, "deny");
    await store.answerRunOffer(offer.id, "once");
    expect(fake.commands).toEqual([]);
    expect(store.messages[1]).toMatchObject({
      content: "The flow was not run.",
      runOfferDone: true,
    });
  });

  it("runs once when allowed once, and asks again for the next run", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    await store.answerRunOffer(store.messages[1].id, "once");
    await store.answerRunOffer(store.messages[1].id, "once");
    expect(fake.commands).toEqual([{ type: "runFlow", flowId: 1 }]);
    expect(store.messages[1]).toMatchObject({
      content: "The flow is running.",
      runOfferDone: true,
    });

    await store.sendMessage("run it again");
    expect(store.messages[3].runOfferDone).toBeUndefined();
    expect(fake.commands).toHaveLength(1);
  });

  it("stops asking for a flow allowed for the session, and still asks for another flow", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    await store.answerRunOffer(store.messages[1].id, "flow");
    expect(fake.commands).toEqual([{ type: "runFlow", flowId: 1 }]);

    await store.sendMessage("run it again");
    expect(store.messages[3]).toMatchObject({
      content: "The flow is running.",
      runOfferDone: true,
    });
    expect(fake.commands).toHaveLength(2);

    store.setPageContext([{ kind: "flow", key: "flow:2", label: "This flow", flowId: 2 }]);
    await store.sendMessage("run the flow");
    expect(store.messages[5]).toMatchObject({ runFlowId: 2, content: "Run this flow?" });
    expect(store.messages[5].runOfferDone).toBeUndefined();
    expect(fake.commands).toHaveLength(2);
  });

  it("sets the mode the request named before the run it allows", async () => {
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: "Development" }));
    const store = _withProvider();
    await store.sendMessage("run it in debug mode");
    expect(store.messages[1]).toMatchObject({
      runMode: "Development",
      content: "Run this flow in Development mode? Then each step's data is kept to look at.",
    });
    expect(fake.commands).toEqual([]);

    await store.answerRunOffer(store.messages[1].id, "once");
    expect(fake.commands).toEqual([
      { type: "setExecutionMode", flowId: 1, mode: "Development" },
      { type: "runFlow", flowId: 1 },
    ]);
    expect(store.messages[1].content).toBe("The flow is running in Development mode.");
  });

  it("sets only the mode without asking and runs nothing", async () => {
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: false, mode: "Performance" }));
    const store = _withProvider();
    await store.sendMessage("switch to performance mode");
    expect(fake.commands).toEqual([{ type: "setExecutionMode", flowId: 1, mode: "Performance" }]);
    expect(store.messages[1].content).toBe(
      "This flow now runs in Performance mode: no data is kept per step.",
    );
    expect(store.messages[1].runOffer).toBeUndefined();
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
  });

  it("keeps the buttons and says why when the run did not start", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    fake.host.run = async () => {
      throw new Error("The flow is running already.");
    };
    await store.answerRunOffer(store.messages[1].id, "once");
    expect(store.streamError).toBe("The flow is running already.");
    expect(store.messages[1]).toMatchObject({ content: "Run this flow?" });
    expect(store.messages[1].runOfferDone).toBeUndefined();

    mockSymbols.routeMessage.mockResolvedValue(routed({ run: false, mode: "Development" }));
    await store.sendMessage("debug mode please");
    expect(store.streamError).toBe("The flow is running already.");
    expect(store.messages).toHaveLength(3);
  });

  it("says the mode it saved stays when the run then does not start, also once denied", async () => {
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: "Development" }));
    const store = _withProvider();
    await store.sendMessage("run it in debug mode");
    const run = fake.host.run;
    fake.host.run = async (command) => {
      if (command.type === "runFlow") throw new Error("The run did not start.");
      return run(command);
    };
    const kept = "This flow now runs in Development mode: each step's data is kept to look at.";
    await store.answerRunOffer(store.messages[1].id, "once");
    expect(fake.commands).toEqual([{ type: "setExecutionMode", flowId: 1, mode: "Development" }]);
    expect(store.streamError).toBe(
      `The run did not start. Try again, or use Run in the toolbar. ${kept}`,
    );
    expect(store.messages[1].runOfferDone).toBeUndefined();

    // a typed no is the Deny button of the same question
    await store.sendMessage("no");
    expect(store.messages.at(-1)).toMatchObject({
      content: `The flow was not run. ${kept}`,
      runOfferDone: true,
    });
  });

  it("names no mode in a refusal when the mode itself was not saved", async () => {
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: "Development" }));
    const store = _withProvider();
    await store.sendMessage("run it in debug mode");
    fake.host.run = async () => {
      throw new Error("The flow is running already.");
    };
    await store.answerRunOffer(store.messages[1].id, "once");
    expect(store.streamError).toBe("The flow is running already.");
    await store.answerRunOffer(store.messages[1].id, "deny");
    expect(store.messages[1].content).toBe("The flow was not run.");
  });

  it("in Auto, starts an allowed run that names a mode without asking, and sets the mode", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    await store.answerRunOffer(store.messages[1].id, "flow");
    mockSymbols.routeMessage.mockResolvedValue(routed({ run: true, mode: "Performance" }));
    await store.sendMessage("run it in performance mode");
    expect(fake.commands.slice(1)).toEqual([
      { type: "setExecutionMode", flowId: 1, mode: "Performance" },
      { type: "runFlow", flowId: 1 },
    ]);
    expect(store.messages[3]).toMatchObject({
      content: "The flow is running in Performance mode.",
      runOfferDone: true,
    });
  });

  it("offers no run and sets no mode while the on-device model is selected", async () => {
    const store = _withProvider();
    useAiSettingsStore().selectedProvider = "local";
    await store.sendMessage("run the flow");
    expect(store.messages.some((m) => m.runOffer)).toBe(false);
    expect(fake.commands).toEqual([]);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(1);
  });

  it("follows a flow to its new id after a Save As, with what was allowed", async () => {
    const store = _withProvider();
    await store.sendMessage("run the flow");
    await store.answerRunOffer(store.messages[1].id, "flow");
    await store.sendMessage("run the flow");
    store.rekeyFlow(1, 9);
    expect(store.messages.map((m) => m.runFlowId)).toEqual([undefined, 9, undefined, 9]);

    store.setPageContext([{ kind: "flow", key: "flow:9", label: "This flow", flowId: 9 }]);
    await store.sendMessage("run it again");
    expect(fake.commands.at(-1)).toEqual({ type: "runFlow", flowId: 9 });
    expect(store.messages[5].runOfferDone).toBe(true);
  });
});
