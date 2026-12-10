import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createApp, nextTick, reactive } from "vue";
import { routeLocationKey, type RouteLocationNormalizedLoaded } from "vue-router";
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
    flowStoreState: { flowId: 1 as number | null, vueFlowInstance: null as unknown },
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
    assistantAsk: vi.fn(),
    assistantTask: vi.fn(),
    assistantProfile: vi.fn(),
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

vi.mock("./ai-agent-store", () => ({
  useAiAgentStore: () => ({
    start: mockSymbols.agentStoreStart,
    abort: mockSymbols.agentStoreAbort,
  }),
}));

vi.mock("./editor-store", () => ({
  useEditorStore: () => mockSymbols.editorStoreState,
}));

vi.mock("./flow-store", () => ({
  useFlowStore: () => mockSymbols.flowStoreState,
}));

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
}));

vi.mock("../api/assistant.api", () => ({
  AssistantApi: {
    ask: mockSymbols.assistantAsk,
    task: mockSymbols.assistantTask,
    profile: mockSymbols.assistantProfile,
  },
}));

import { useAiSettingsStore } from "./ai-settings-store";
import { askTurnText, useAiStore, type ChatMessage } from "./ai-store";
import { useAssistantAskStore } from "./assistant-ask-store";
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
  mockSymbols.fetchAiProviders.mockReset();
  mockSymbols.fetchAiProviders.mockImplementation(async () => []);
  mockSymbols.flowStoreState.flowId = 1;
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
    // The store passes the last few non-pending messages to /ai/route.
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

    // The agent's prompt is enriched with the chat transcript so the
    // planner knows what to build. Without this, the agent receives
    // only "can you implement?" and asks the user to clarify what
    // they want — defeating the auto-promotion.
    const agentArgs = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(agentArgs.prompt).toContain("how do I count customers per city?");
    expect(agentArgs.prompt).toContain("Add a group_by node grouping on city");
    expect(agentArgs.prompt).toContain("can you implement?");
    expect(agentArgs.prompt).toContain("User:");
    expect(agentArgs.prompt).toContain("Assistant:");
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

  it("asks /ai/route in Chat mode on a desktop, never promotes to the agent there, and asks nothing in Chat mode on a server", async () => {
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

    mockSymbols.desktop.on = false;
    await store.sendMessage("what does a sort do?");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(2);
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
  const route = (verdict: "ask" | "chat", follow = false) => ({
    verdict,
    kind: verdict === "ask" ? "data" : "chat",
    confidence: 0.9,
    reason: "asks for a number",
    latencyMs: 5,
    follow,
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

  it("asks with the table in context, follows the card, finds a table with none, and leaves it to the chat on a server", async () => {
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

    // Off a desktop with no flow the router is not asked and the chat answers.
    mockSymbols.desktop.on = false;
    await store.sendMessage("How much did we sell?");
    expect(mockSymbols.routeMessage).toHaveBeenCalledTimes(5);
    expect(mockSymbols.assistantAsk).toHaveBeenCalledTimes(4);
    expect(mockSymbols.streamChat).toHaveBeenCalledTimes(2);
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

  it("tells the router how many nodes are selected and the finder which flow is open, never from a removed chip", async () => {
    mockSymbols.desktop.on = true;
    mockSymbols.assistantAsk.mockResolvedValue({ id: "t1", status: "queued" });
    mockSymbols.assistantTask.mockImplementation(async (id: string) => answered(id));
    const store = _withProvider();
    const nodes = {
      kind: "nodes" as const,
      key: "nodes:1:4101,5202",
      label: "NODECANARY",
      flowId: 1,
      nodeIds: [4101, 5202],
    };
    store.setPageContext([...FLOW_CONTEXT, nodes]);

    // In the Designer with no table and no file: the finder looks at this flow's tables first.
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("top 10 customers");
    const routed = mockSymbols.routeMessage.mock.calls[0][0];
    expect(routed.selected_nodes).toBe(2);
    expect(JSON.stringify(routed)).not.toMatch(/NODECANARY|4101|5202/);
    expect(mockSymbols.assistantAsk.mock.calls[0][0]).toMatchObject({
      table_ids: [],
      find_tables: true,
      near: { namespace_id: null, dashboard_id: null, flow_id: 1 },
    });

    // Both chips removed: no nodes counted and nothing to look near.
    store.setPageContext([]);
    mockSymbols.routeMessage.mockResolvedValueOnce(route("ask"));
    await store.sendMessage("top 10 customers");
    expect(mockSymbols.routeMessage.mock.calls[1][0].selected_nodes).toBe(0);
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).toMatchObject({ find_tables: true });
    expect(mockSymbols.assistantAsk.mock.calls[1][0]).not.toHaveProperty("near");
  });
});

describe("useAiStore - added sources belong to the page", () => {
  it("clears the files and tables added by hand when the page changes", async () => {
    const where = reactive({ fullPath: "/main/catalog?tableId=7", name: "catalog" });
    const app = createApp({});
    app.provide(routeLocationKey, where as unknown as RouteLocationNormalizedLoaded);
    const pinia = createPinia();
    app.use(pinia);
    setActivePinia(pinia);
    useAiStore();
    const asks = useAssistantAskStore();
    asks.addTable({ key: "picked:table:9", id: 9, label: "shop.sales.customers" });
    asks.files = [{ name: "a.csv", path: "/data/a.csv" }];

    where.fullPath = "/main/catalog?tableId=8";
    await nextTick();
    expect(asks.pickedTables).toEqual([]);
    expect(asks.files).toEqual([]);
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
});

describe("useAiStore - undoPromotion", () => {
  it("aborts the agent, flips mode to chat, and re-dispatches as chat", async () => {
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
    expect(store.mode).toBe("chat");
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
    store.promotionBanner = { reason: "...", message: "add a sort node" };
    await store.undoPromotion();

    expect(store.agentModeAccepted).toBe(false);
    expect(store.mode).toBe("chat");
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

  it("subsequent sendMessage skips /ai/route and dispatches agent directly", async () => {
    mockSymbols.agentStoreStart.mockResolvedValue(undefined);

    const store = _withProvider();
    useAiSettingsStore().setSelectedAgentSurface("agent_live");
    // Simulate post-accept state: banner cleared, flag flipped.
    store.agentModeAccepted = true;
    expect(store.messages).toHaveLength(0);

    await store.sendMessage("now add a sort downstream");

    expect(mockSymbols.routeMessage).not.toHaveBeenCalled();
    expect(mockSymbols.agentStoreStart).toHaveBeenCalledTimes(1);
    expect(mockSymbols.streamChat).not.toHaveBeenCalled();
    const agentArgs = mockSymbols.agentStoreStart.mock.calls[0][0];
    expect(agentArgs.flow_id).toBe(1);
    // Auto-promotion stages even when Live is the picked surface.
    expect(agentArgs.surface).toBe("agent_staged");
    // The user message lands in the chat trail exactly once (round 6
    // optimistic-push contract preserved).
    expect(store.messages.filter((m) => m.role === "user")).toHaveLength(1);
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
      expect(Object.keys(state).sort()).toEqual(["agentModeAccepted", "messages"]);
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
    const app = createApp({});
    app.provide(routeLocationKey, where as unknown as RouteLocationNormalizedLoaded);
    const pinia = createPinia();
    app.use(pinia);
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

    // kept once, in the shown trail, never sent as a turn
    const kept = store.messages.filter((m) => m.agentRunAt === 200);
    expect(kept).toHaveLength(1);
    expect(kept[0]).toMatchObject({ content: "", recordId: "r-1", agentDiffId: "d-1", sent });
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
