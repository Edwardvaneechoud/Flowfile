// Unit tests for the chat-history + AI-settings persistence helpers.
//
// The helpers are intentionally pure (no Vue, no Pinia, no real DOM)
// so a hand-rolled `Storage` mock is enough — no jsdom / happy-dom
// needed.

import { describe, expect, it } from "vitest";

import {
  DEFAULT_CONVERSATION_ID,
  LEGACY_V1_PERSISTENCE_KEY,
  MAX_PERSISTED_MESSAGES,
  PERSISTENCE_KEY,
  SETTINGS_PERSISTENCE_KEY,
  chatPersistenceKey,
  clearPersistedAiState,
  highestPersistedMessageId,
  loadPersistedAiSettings,
  loadPersistedAiState,
  parseChat,
  persistAiSettings,
  persistAiState,
  serializeChat,
} from "./ai-store-persistence";
import type { PersistedAiSettings } from "./ai-store-persistence";
import type { ChatMessage } from "./ai-store";
import { sentPills, type Sent } from "../features/ai/frame/sentLine";

const DEFAULT_KEY = chatPersistenceKey();

interface MockStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
  readonly length: number;
  key(index: number): string | null;
  _data: Map<string, string>;
}

const makeStorage = (): MockStorage => {
  const data = new Map<string, string>();
  return {
    _data: data,
    get length() {
      return data.size;
    },
    key: (index) => Array.from(data.keys())[index] ?? null,
    getItem: (key) => (data.has(key) ? data.get(key)! : null),
    setItem: (key, value) => {
      data.set(key, value);
    },
    removeItem: (key) => {
      data.delete(key);
    },
  };
};

const sampleMessages = (): ChatMessage[] => [
  { id: 1, createdAt: 1_700_000_000_000, role: "user", content: "Hello" },
  {
    id: 2,
    createdAt: 1_700_000_000_001,
    role: "assistant",
    content: "Hi there!",
    pending: false,
  },
];

const sampleSettings = (): PersistedAiSettings => ({
  selectedProvider: "anthropic",
  selectedModel: "claude-opus-4-7",
  splitModels: true,
  simpleProvider: "local",
  simpleModel: "qwen2.5-coder-3b",
  selectedAgentSurface: "agent_staged",
  verifyPlanCompletion: true,
  simpleBuildOutput: "json",
  surfaceModels: { chart: { provider: "openai", model: null } },
  shareData: false,
});

describe("loadPersistedAiState", () => {
  it("returns empty state when storage is empty", () => {
    const storage = makeStorage();
    const state = loadPersistedAiState(storage);
    expect(state.messages).toEqual([]);
    expect(state.agentModeAccepted).toBeNull();
  });

  it("round-trips persisted messages and the conversation-scoped accept flag", () => {
    const storage = makeStorage();
    persistAiState({ messages: sampleMessages(), agentModeAccepted: true }, storage);

    const state = loadPersistedAiState(storage);
    expect(state.messages).toHaveLength(2);
    expect(state.messages[0]).toMatchObject({ id: 1, role: "user", content: "Hello" });
    expect(state.messages[1]).toMatchObject({ id: 2, role: "assistant", content: "Hi there!" });
    expect(state.agentModeAccepted).toBe(true);
  });

  it("keeps the text a turn sends when the chat shows more, so a reload does not send the rest", () => {
    const storage = makeStorage();
    const turn: ChatMessage = {
      id: 1,
      createdAt: 1,
      role: "user",
      content: 'Help me fix this error in node "filter":\n\nfailed on ERRCANARY-x1',
      wireContent: 'Help me fix this error in node "filter".',
    };
    persistAiState({ messages: [turn], agentModeAccepted: null }, storage);

    const [restored] = loadPersistedAiState(storage).messages;
    expect(restored.wireContent).toBe('Help me fix this error in node "filter".');
  });

  it("does not save a reply's handoff context or local paths", () => {
    const storage = makeStorage();
    const reply: ChatMessage = {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "Try a filter.",
      typedReply: true,
      replyTarget: { flowId: 1, nodes: [2], tables: [], sourceKey: "/uploads/private.csv" },
    };
    persistAiState({ messages: [reply] }, storage);
    expect(storage._data.get(DEFAULT_KEY)).not.toMatch(/typedReply|replyTarget|private.csv/);
  });

  it("keeps an answer card as its task id only, never the answer", () => {
    const storage = makeStorage();
    const card = {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "Total sales were SENTCANARY-5,817.25.",
      askTaskId: "task-1",
      recordId: "task-1",
      sent: { level: "structure", sources: [], facts: {}, calls: ["ask"] },
      task: { sentence: "SENTCANARY", table: { rows: [["ROWCANARY"]] } },
    } as unknown as ChatMessage;
    persistAiState({ messages: [card], agentModeAccepted: null }, storage);

    const stored = storage._data.get(DEFAULT_KEY)!;
    expect(stored).toContain("task-1");
    expect(stored).not.toMatch(/SENTCANARY|ROWCANARY|structure/);
    const [restored] = loadPersistedAiState(storage).messages;
    expect(restored).toEqual({
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "",
      pending: false,
      error: null,
      askTaskId: "task-1",
    });
  });

  it("keeps a reply's pills and an agent run's ending, so they read the same after a reload", () => {
    const storage = makeStorage();
    const sent: Sent = {
      level: "values",
      sources: [
        {
          name: "Daily sync",
          kind: "flow",
          columns: 3,
          rows_sampled: 0,
          columns_kept_back: 0,
          open: true,
        },
        { name: "Filter data", kind: "node", columns: 2, rows_sampled: 0, columns_kept_back: 0 },
      ],
      facts: {},
      calls: ["chat"],
      turns: 2,
    };
    const reply: ChatMessage = { id: 1, createdAt: 1, role: "assistant", content: "Hi", sent };
    const ending: ChatMessage = {
      id: 2,
      createdAt: 5,
      role: "assistant",
      content: "",
      agentRunAt: 5,
      agentDiffId: "d1",
      recordId: "r1",
      sent: { ...sent, calls: ["agent_staged"], turns: 0 },
    };
    persistAiState({ messages: [reply, ending], agentModeAccepted: null }, storage);

    const [again, endedAgain] = loadPersistedAiState(storage).messages;
    expect(sentPills(again.sent!)).toEqual(sentPills(sent));
    expect(sentPills(again.sent!).pills.map((p) => p.label)).toEqual(["This flow", "Filter data"]);
    expect(endedAgain).toMatchObject({ agentRunAt: 5, agentDiffId: "d1", recordId: "r1" });
    expect(sentPills(endedAgain.sent!)).toEqual(sentPills(ending.sent!));
  });

  it("keeps the mark of a question about the data, so its run still says where the answer shows", () => {
    const storage = makeStorage();
    const asked: ChatMessage = {
      id: 1,
      createdAt: 1,
      role: "user",
      content: "How many currencies are there?",
      dataQuestion: true,
    };
    persistAiState({ messages: [asked], agentModeAccepted: null }, storage);

    expect(loadPersistedAiState(storage).messages[0].dataQuestion).toBe(true);
  });

  it("keeps the mark of a reply to a message asking for a dashboard, so its button is still there", () => {
    const storage = makeStorage();
    const reply: ChatMessage = {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "Yes: Catalog, Dashboards, Build with AI.",
      dashboardReply: true,
    };
    persistAiState({ messages: [reply], agentModeAccepted: null }, storage);

    expect(loadPersistedAiState(storage).messages[0].dashboardReply).toBe(true);
  });

  it("keeps the offer to build a custom node and its answer, and no node reply's card mark", () => {
    const storage = makeStorage();
    const offer: ChatMessage = {
      id: 3,
      createdAt: 3,
      role: "assistant",
      content: "This sounds like a new custom node. Do you want to build it?",
      nodeOffer: "create a custom node that trims text",
      nodeOfferDone: true,
    };
    const reply: ChatMessage = {
      id: 4,
      createdAt: 4,
      role: "assistant",
      content: "Adds a column picker.",
      nodeDesign: true,
    };
    persistAiState({ messages: [offer, reply], agentModeAccepted: null }, storage);

    const [keptOffer, keptReply] = loadPersistedAiState(storage).messages;
    expect(keptOffer.nodeOffer).toBe("create a custom node that trims text");
    expect(keptOffer.nodeOfferDone).toBe(true);
    expect(keptReply.content).toBe("Adds a column picker.");
    expect(keptReply.nodeDesign).toBeUndefined();
  });

  it("keeps what became of a run's change, its answer's step and whether it was taken back", () => {
    const storage = makeStorage();
    const ending = (id: number, marks: Partial<ChatMessage>): ChatMessage => ({
      id,
      createdAt: id,
      role: "assistant",
      content: "",
      agentRunAt: id,
      agentDiffId: `d-${id}`,
      ...marks,
    });
    persistAiState(
      {
        messages: [
          ending(1, {
            agentChange: "accepted",
            agentAnswerStep: 12,
            agentFlowId: 42,
            agentFlowName: "Sales",
          }),
          ending(2, { agentChange: "rejected", agentWithdrawn: true, agentFlowId: 7 }),
          ending(3, {}),
        ],
        agentModeAccepted: null,
      },
      storage,
    );

    const [accepted, takenBack, older] = loadPersistedAiState(storage).messages;
    expect(accepted).toMatchObject({
      agentChange: "accepted",
      agentAnswerStep: 12,
      agentFlowId: 42,
      agentFlowName: "Sales",
    });
    expect(takenBack).toMatchObject({
      agentChange: "rejected",
      agentWithdrawn: true,
      agentFlowId: 7,
    });
    // an ending stored before these marks reads as it did
    expect(older).not.toHaveProperty("agentChange");
    expect(older).not.toHaveProperty("agentAnswerStep");
    expect(older).not.toHaveProperty("agentWithdrawn");
    expect(older).not.toHaveProperty("agentFlowId");
    expect(older).not.toHaveProperty("agentFlowName");
  });

  it("still reads the legacy settings fields older builds wrote into the chat blob", () => {
    const storage = makeStorage();
    storage.setItem(
      DEFAULT_KEY,
      JSON.stringify({
        messages: sampleMessages(),
        selectedProvider: "anthropic",
        selectedModel: "x",
        splitModels: true,
        simpleProvider: "local",
        simpleModel: "qwen",
        selectedAgentSurface: "agent_complex",
        verifyPlanCompletion: true,
      }),
    );
    const state = loadPersistedAiState(storage);
    expect(state.selectedProvider).toBe("anthropic");
    expect(state.selectedModel).toBe("x");
    expect(state.splitModels).toBe(true);
    expect(state.simpleProvider).toBe("local");
    expect(state.simpleModel).toBe("qwen");
    expect(state.selectedAgentSurface).toBe("agent_complex");
    expect(state.verifyPlanCompletion).toBe(true);
  });

  it("defaults the legacy settings fields to null when absent", () => {
    const storage = makeStorage();
    storage.setItem(DEFAULT_KEY, JSON.stringify({ messages: sampleMessages() }));
    const state = loadPersistedAiState(storage);
    expect(state.selectedProvider).toBeNull();
    expect(state.selectedModel).toBeNull();
    expect(state.splitModels).toBeNull();
    expect(state.simpleProvider).toBeNull();
    expect(state.simpleModel).toBeNull();
    expect(state.selectedAgentSurface).toBeNull();
    expect(state.verifyPlanCompletion).toBeNull();
  });

  it("treats corrupt JSON as empty (no crash) and clears the bad entry", () => {
    const storage = makeStorage();
    storage.setItem(DEFAULT_KEY, "{ this is not valid json");

    const state = loadPersistedAiState(storage);
    expect(state.messages).toEqual([]);
    // Bad entry was removed so subsequent reads aren't repeatedly corrupt.
    expect(storage.getItem(DEFAULT_KEY)).toBeNull();
  });

  it("treats non-object payload as empty", () => {
    const storage = makeStorage();
    storage.setItem(DEFAULT_KEY, JSON.stringify("a string, not the expected shape"));

    const state = loadPersistedAiState(storage);
    expect(state.messages).toEqual([]);
  });

  it("filters out malformed messages (missing id / role / content)", () => {
    const storage = makeStorage();
    storage.setItem(
      DEFAULT_KEY,
      JSON.stringify({
        messages: [
          { id: 1, role: "user", content: "ok" },
          { id: "not-a-number", role: "user", content: "bad id" },
          { id: 3, role: "system", content: "bad role" },
          { id: 4, role: "assistant", content: 42 },
          { id: 5, role: "assistant", content: "fine" },
        ],
      }),
    );

    const state = loadPersistedAiState(storage);
    expect(state.messages.map((m) => m.id)).toEqual([1, 5]);
  });

  it("strips `pending: true` so a hydrated placeholder doesn't render as a stuck spinner", () => {
    const storage = makeStorage();
    persistAiState(
      {
        messages: [
          { id: 1, createdAt: 1_700_000_000_000, role: "user", content: "Hi" },
          {
            id: 2,
            createdAt: 1_700_000_000_001,
            role: "assistant",
            content: "partial...",
            pending: true,
          },
        ],
      },
      storage,
    );

    const state = loadPersistedAiState(storage);
    expect(state.messages[1].pending).toBe(false);
    // partial content is preserved — useful UX even if the stream was killed
    expect(state.messages[1].content).toBe("partial...");
  });

  it("returns empty when storage is null (e.g., SSR / no window)", () => {
    const state = loadPersistedAiState(null);
    expect(state.messages).toEqual([]);
  });
});

describe("persistAiState", () => {
  it("writes JSON under the versioned conversation key", () => {
    const storage = makeStorage();
    persistAiState({ messages: sampleMessages(), agentModeAccepted: false }, storage);

    expect(storage.getItem(DEFAULT_KEY)).not.toBeNull();
    const raw = storage.getItem(DEFAULT_KEY)!;
    const parsed = JSON.parse(raw);
    expect(parsed.messages).toHaveLength(2);
    expect(parsed.agentModeAccepted).toBe(false);
  });

  it("never writes the settings fields into the conversation blob (they live in the settings bucket)", () => {
    const storage = makeStorage();
    // A legacy entry still carrying the old fields on disk …
    storage.setItem(
      DEFAULT_KEY,
      JSON.stringify({
        messages: [],
        selectedProvider: "groq",
        selectedAgentSurface: "agent_live",
      }),
    );
    // … drops them on the next save.
    persistAiState({ messages: sampleMessages() }, storage);
    const parsed = JSON.parse(storage.getItem(DEFAULT_KEY)!);
    expect(parsed).not.toHaveProperty("selectedProvider");
    expect(parsed).not.toHaveProperty("selectedAgentSurface");
    expect(Object.keys(parsed).sort()).toEqual(["agentModeAccepted", "messages"]);
  });

  it("caps at MAX_PERSISTED_MESSAGES (keeps the most recent)", () => {
    const storage = makeStorage();
    const many: ChatMessage[] = [];
    for (let i = 1; i <= MAX_PERSISTED_MESSAGES + 50; i += 1) {
      many.push({
        id: i,
        createdAt: 1_700_000_000_000 + i,
        role: i % 2 === 0 ? "assistant" : "user",
        content: `m${i}`,
      });
    }
    persistAiState({ messages: many }, storage);

    const state = loadPersistedAiState(storage);
    expect(state.messages).toHaveLength(MAX_PERSISTED_MESSAGES);
    // Tail-preserving slice: the newest message survived.
    expect(state.messages[state.messages.length - 1].id).toBe(MAX_PERSISTED_MESSAGES + 50);
    // The 51st-from-newest didn't.
    expect(state.messages[0].id).toBe(51);
  });

  it("swallows quota errors so a full localStorage doesn't crash the app", () => {
    const storage = makeStorage();
    // Make setItem always throw (mimicking QuotaExceededError).
    storage.setItem = () => {
      throw new Error("QuotaExceededError");
    };

    expect(() => persistAiState({ messages: sampleMessages() }, storage)).not.toThrow();
  });

  it("is a no-op when storage is null", () => {
    expect(() => persistAiState({ messages: sampleMessages() }, null)).not.toThrow();
  });
});

describe("clearPersistedAiState", () => {
  it("removes the persisted entry", () => {
    const storage = makeStorage();
    persistAiState({ messages: sampleMessages() }, storage);
    expect(storage.getItem(DEFAULT_KEY)).not.toBeNull();

    clearPersistedAiState(storage);
    expect(storage.getItem(DEFAULT_KEY)).toBeNull();
  });

  it("is a no-op when storage is null", () => {
    expect(() => clearPersistedAiState(null)).not.toThrow();
  });

  it("clears only the targeted conversation key", () => {
    const storage = makeStorage();
    persistAiState({ messages: sampleMessages() }, storage, "conv-a");
    persistAiState({ messages: sampleMessages() }, storage, "conv-b");

    clearPersistedAiState(storage, "conv-a");
    expect(storage.getItem(chatPersistenceKey("conv-a"))).toBeNull();
    expect(storage.getItem(chatPersistenceKey("conv-b"))).not.toBeNull();
  });
});

describe("highestPersistedMessageId", () => {
  it("returns 0 for an empty array", () => {
    expect(highestPersistedMessageId([])).toBe(0);
  });

  it("returns the maximum id", () => {
    expect(
      highestPersistedMessageId([
        { id: 3, createdAt: 1_700_000_000_003, role: "user", content: "" },
        { id: 7, createdAt: 1_700_000_000_007, role: "assistant", content: "" },
        { id: 5, createdAt: 1_700_000_000_005, role: "user", content: "" },
      ]),
    ).toBe(7);
  });
});

describe("acceptance criteria — full round-trip", () => {
  // Push messages, re-load, assert messages restored. Negative case:
  // corrupt JSON in storage → hydrates as empty (no crash).
  it("push messages then re-load → messages restored", () => {
    const storage = makeStorage();

    // Tab 1: fresh start.
    let snapshot = loadPersistedAiState(storage);
    expect(snapshot.messages).toEqual([]);

    // Tab 1: push messages and persist.
    const pushed: ChatMessage[] = [
      { id: 1, createdAt: 1_700_000_000_001, role: "user", content: "What's up?" },
      { id: 2, createdAt: 1_700_000_000_002, role: "assistant", content: "Not much." },
    ];
    persistAiState({ messages: pushed }, storage);

    // Tab 1, after refresh: re-load.
    snapshot = loadPersistedAiState(storage);
    expect(snapshot.messages.map((m) => m.content)).toEqual(["What's up?", "Not much."]);
  });

  it("corrupt JSON → empty hydrate, no crash", () => {
    const storage = makeStorage();
    storage.setItem(DEFAULT_KEY, "<<<not json>>>");
    const snapshot = loadPersistedAiState(storage);
    expect(snapshot.messages).toEqual([]);
  });
});

describe("chatPersistenceKey", () => {
  it("uses the v2 prefix with the default conversation id", () => {
    expect(PERSISTENCE_KEY).toContain("flowfile.ai.chat.v2");
    expect(chatPersistenceKey()).toBe(`${PERSISTENCE_KEY}.${DEFAULT_CONVERSATION_ID}`);
  });

  it("accepts a distinct conversation id without colliding", () => {
    expect(chatPersistenceKey("thread-2")).toBe(`${PERSISTENCE_KEY}.thread-2`);
    expect(chatPersistenceKey("thread-2")).not.toBe(chatPersistenceKey());
  });

  it("never collides with the device-wide settings bucket or legacy v1 keys", () => {
    expect(chatPersistenceKey()).not.toBe(SETTINGS_PERSISTENCE_KEY);
    expect(SETTINGS_PERSISTENCE_KEY.startsWith(PERSISTENCE_KEY)).toBe(false);
    expect(chatPersistenceKey().startsWith(`${LEGACY_V1_PERSISTENCE_KEY}.`)).toBe(false);
  });
});

describe("a conversation per signed-in user", () => {
  const turn = (content: string): ChatMessage[] => [{ id: 1, createdAt: 1, role: "user", content }];

  it("keeps each user's chat under their own key, removes the user-less buckets and keeps nothing signed out", () => {
    const storage = makeStorage();
    storage.setItem(
      `${LEGACY_V1_PERSISTENCE_KEY}.5`,
      JSON.stringify({ messages: turn("from flow 5") }),
    );
    persistAiState({ messages: turn("before chats were per user") }, storage);

    expect(loadPersistedAiState(storage, DEFAULT_CONVERSATION_ID, "alice").messages).toEqual([]);
    expect(Array.from(storage._data.keys())).toEqual([]);

    persistAiState({ messages: turn("alice's") }, storage, DEFAULT_CONVERSATION_ID, "alice");
    persistAiState({ messages: turn("bob's") }, storage, DEFAULT_CONVERSATION_ID, "bob");
    expect(chatPersistenceKey(DEFAULT_CONVERSATION_ID, "alice")).not.toBe(DEFAULT_KEY);
    const read = (owner?: string | null) =>
      loadPersistedAiState(storage, DEFAULT_CONVERSATION_ID, owner).messages.map((m) => m.content);
    expect(read("alice")).toEqual(["alice's"]);
    expect(read("bob")).toEqual(["bob's"]);
    expect(read(null)).toEqual([]);

    persistAiState({ messages: turn("nobody's") }, storage, DEFAULT_CONVERSATION_ID, null);
    expect(storage._data.size).toBe(2);
  });

  it("keeps a reply marked as written from values across a reload", () => {
    const storage = makeStorage();
    const reply: ChatMessage = {
      id: 2,
      createdAt: 2,
      role: "assistant",
      content: "It holds 42.",
      fromValues: true,
    };
    persistAiState({ messages: [reply] }, storage);
    expect(loadPersistedAiState(storage).messages[0].fromValues).toBe(true);
  });
});

describe("migration from legacy v1 per-flow buckets", () => {
  const v1 = (suffix: string) => `${LEGACY_V1_PERSISTENCE_KEY}.${suffix}`;

  it("merges every v1 bucket in createdAt order, drops carry copies, backfills flow ids, assigns fresh ids, and removes v1 keys", () => {
    const storage = makeStorage();
    // Home-page chat + card, carried into a dead draft flow (like the 14 Dec scenario), plus another flow.
    storage.setItem(
      v1("unscoped"),
      JSON.stringify({
        messages: [
          { id: 1, createdAt: 100, role: "user", content: "What sales data do we have?" },
          {
            id: 2,
            createdAt: 110,
            role: "assistant",
            content: "orders holds sales.",
            recordId: "rec-orig",
            verdict: "right",
          },
          { id: 3, createdAt: 120, role: "assistant", content: "", askTaskId: "t-card" },
        ],
        agentModeAccepted: false,
      }),
    );
    storage.setItem(
      v1("1109889794"),
      JSON.stringify({
        messages: [
          // Carry copies stripped recordId/verdict; card got carried at a later createdAt.
          { id: 10, createdAt: 100, role: "user", content: "What sales data do we have?" },
          { id: 11, createdAt: 110, role: "assistant", content: "orders holds sales." },
          {
            id: 12,
            createdAt: 150,
            role: "assistant",
            content: "",
            askTaskId: "t-card",
            askShowsQuestion: true,
          },
          { id: 13, createdAt: 200, role: "user", content: "Build it as a flow" },
          {
            id: 14,
            createdAt: 250,
            role: "assistant",
            content: "",
            agentRunAt: 250,
            agentDiffId: "d-dead",
            agentChange: "accepted",
          },
        ],
        agentModeAccepted: true,
      }),
    );
    storage.setItem(
      v1("42"),
      JSON.stringify({
        messages: [
          // Duplicate ending copy without agentChange + an earlier message in flow 42.
          { id: 1, createdAt: 180, role: "user", content: "Filter flow 42" },
          {
            id: 2,
            createdAt: 250,
            role: "assistant",
            content: "",
            agentRunAt: 250,
            agentDiffId: "d-dead",
            recordId: "rec-run",
          },
        ],
      }),
    );
    // Unrelated key must stay untouched.
    storage.setItem(SETTINGS_PERSISTENCE_KEY, JSON.stringify({ selectedProvider: "openai" }));

    const state = loadPersistedAiState(storage);

    expect(state.agentModeAccepted).toBe(true);
    expect(state.messages.map((m) => m.id)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(
      state.messages.map((m) => [m.createdAt, m.role, m.content || m.askTaskId || m.agentDiffId]),
    ).toEqual([
      [100, "user", "What sales data do we have?"],
      [110, "assistant", "orders holds sales."],
      [120, "assistant", "t-card"],
      [180, "user", "Filter flow 42"],
      [200, "user", "Build it as a flow"],
      [250, "assistant", "d-dead"],
    ]);
    // Richer metadata survived the dedup merge.
    expect(state.messages[1]).toMatchObject({ recordId: "rec-orig", verdict: "right" });
    expect(state.messages[2]).not.toHaveProperty("askShowsQuestion");
    expect(state.messages[5]).toMatchObject({
      agentRunAt: 250,
      agentDiffId: "d-dead",
      agentChange: "accepted",
      recordId: "rec-run",
      agentFlowId: 42,
    });
    // v2 written and v1 buckets removed; settings untouched.
    expect(storage.getItem(DEFAULT_KEY)).not.toBeNull();
    expect(storage.getItem(v1("unscoped"))).toBeNull();
    expect(storage.getItem(v1("1109889794"))).toBeNull();
    expect(storage.getItem(v1("42"))).toBeNull();
    expect(storage.getItem(SETTINGS_PERSISTENCE_KEY)).not.toBeNull();
  });

  it("caps merged v1 messages at MAX_PERSISTED_MESSAGES (newest kept) with fresh ids", () => {
    const storage = makeStorage();
    const firstBatch = Array.from({ length: 130 }, (_, i) => ({
      id: i + 1,
      createdAt: 1_000 + i * 2,
      role: "user",
      content: `a-${i}`,
    }));
    const secondBatch = Array.from({ length: 120 }, (_, i) => ({
      id: i + 1,
      createdAt: 1_001 + i * 2,
      role: "assistant",
      content: `b-${i}`,
    }));
    storage.setItem(v1("unscoped"), JSON.stringify({ messages: firstBatch }));
    storage.setItem(v1("9"), JSON.stringify({ messages: secondBatch }));

    const state = loadPersistedAiState(storage);
    expect(state.messages).toHaveLength(MAX_PERSISTED_MESSAGES);
    expect(state.messages[0].id).toBe(1);
    expect(state.messages[MAX_PERSISTED_MESSAGES - 1].id).toBe(MAX_PERSISTED_MESSAGES);
    expect(state.messages[0].createdAt).toBe(1_050);
    expect(state.messages[MAX_PERSISTED_MESSAGES - 1].createdAt).toBe(1_258);
  });

  it("skips a corrupt v1 bucket without losing healthy ones", () => {
    const storage = makeStorage();
    storage.setItem(v1("bad"), "{broken json");
    storage.setItem(v1("array"), JSON.stringify(["not", "an", "object"]));
    storage.setItem(
      v1("7"),
      JSON.stringify({
        messages: [{ id: 5, createdAt: 500, role: "user", content: "survived" }],
      }),
    );

    const state = loadPersistedAiState(storage);
    expect(state.messages).toHaveLength(1);
    expect(state.messages[0]).toMatchObject({ id: 1, content: "survived" });
    expect(storage.getItem(DEFAULT_KEY)).not.toBeNull();
    expect(storage.getItem(v1("bad"))).toBeNull();
    expect(storage.getItem(v1("7"))).toBeNull();
  });

  it("keeps v1 keys intact if writing the v2 key throws (e.g. quota exceeded)", () => {
    const storage = makeStorage();
    storage.setItem(
      v1("unscoped"),
      JSON.stringify({
        messages: [{ id: 1, createdAt: 100, role: "user", content: "do not lose me" }],
      }),
    );
    const originalSet = storage.setItem.bind(storage);
    storage.setItem = (key: string, value: string) => {
      if (key === DEFAULT_KEY) throw new Error("QuotaExceededError");
      originalSet(key, value);
    };

    const state = loadPersistedAiState(storage);
    expect(state.messages.map((m) => m.content)).toEqual(["do not lose me"]);
    expect(storage.getItem(DEFAULT_KEY)).toBeNull();
    expect(storage.getItem(v1("unscoped"))).not.toBeNull();
  });
});

describe("quota + corruption", () => {
  it("swallows quota errors when persisting under a conversation key", () => {
    const storage = makeStorage();
    storage.setItem = () => {
      throw new Error("QuotaExceededError");
    };

    expect(() => persistAiState({ messages: sampleMessages() }, storage, "conv-a")).not.toThrow();
  });

  it("clears only the corrupt conversation key on bad JSON, leaving siblings alone", () => {
    const storage = makeStorage();
    persistAiState(
      { messages: [{ id: 1, createdAt: 1, role: "user", content: "intact" }] },
      storage,
      "conv-b",
    );
    storage.setItem(chatPersistenceKey("conv-a"), "{broken");

    const loadedA = loadPersistedAiState(storage, "conv-a");
    expect(loadedA.messages).toEqual([]);
    expect(storage.getItem(chatPersistenceKey("conv-a"))).toBeNull();
    expect(storage.getItem(chatPersistenceKey("conv-b"))).not.toBeNull();
    const loadedB = loadPersistedAiState(storage, "conv-b");
    expect(loadedB.messages.map((m) => m.content)).toEqual(["intact"]);
  });
});

// Device-wide settings bucket: provider/model, the simple tier and the agent
// toggles. One key regardless of which flow is open — this is what
// Settings → AI edits.

describe("AI settings bucket", () => {
  it("returns null when nothing has been written (fresh install)", () => {
    expect(loadPersistedAiSettings(makeStorage())).toBeNull();
  });

  it("returns null when storage is unavailable", () => {
    expect(loadPersistedAiSettings(null)).toBeNull();
  });

  it("round-trips every field under its own key", () => {
    const storage = makeStorage();
    persistAiSettings(sampleSettings(), storage);

    expect(storage.getItem(SETTINGS_PERSISTENCE_KEY)).not.toBeNull();
    expect(loadPersistedAiSettings(storage)).toEqual(sampleSettings());
  });

  it("round-trips nulls so an unset field stays unset", () => {
    const storage = makeStorage();
    persistAiSettings(
      {
        selectedProvider: "openai",
        selectedModel: null,
        splitModels: null,
        simpleProvider: null,
        simpleModel: null,
        selectedAgentSurface: null,
        verifyPlanCompletion: null,
        simpleBuildOutput: null,
      },
      storage,
    );
    const loaded = loadPersistedAiSettings(storage);
    expect(loaded?.selectedProvider).toBe("openai");
    expect(loaded?.selectedModel).toBeNull();
    expect(loaded?.selectedAgentSurface).toBeNull();
    expect(loaded?.simpleBuildOutput).toBeNull();
  });

  it.each(["code", "json"] as const)("round-trips the Simple build output %s", (output) => {
    const storage = makeStorage();
    persistAiSettings({ ...sampleSettings(), simpleBuildOutput: output }, storage);
    expect(loadPersistedAiSettings(storage)?.simpleBuildOutput).toBe(output);
  });

  it("drops an unknown Simple build output instead of trusting it", () => {
    const storage = makeStorage();
    storage.setItem(
      SETTINGS_PERSISTENCE_KEY,
      JSON.stringify({ ...sampleSettings(), simpleBuildOutput: "yaml" }),
    );
    expect(loadPersistedAiSettings(storage)?.simpleBuildOutput).toBeNull();
  });

  it.each(["agent_complex", "agent_staged", "agent_live"] as const)(
    "round-trips agent surface %s",
    (surface) => {
      const storage = makeStorage();
      persistAiSettings({ ...sampleSettings(), selectedAgentSurface: surface }, storage);
      expect(loadPersistedAiSettings(storage)?.selectedAgentSurface).toBe(surface);
    },
  );

  it("rejects an unknown surface value as null (defensive — bad data on disk)", () => {
    const storage = makeStorage();
    storage.setItem(
      SETTINGS_PERSISTENCE_KEY,
      JSON.stringify({ selectedProvider: "x", selectedAgentSurface: "agent_unknown_variant" }),
    );
    const loaded = loadPersistedAiSettings(storage);
    expect(loaded?.selectedProvider).toBe("x");
    expect(loaded?.selectedAgentSurface).toBeNull();
  });

  it("treats corrupt JSON as never-written and scrubs the entry", () => {
    const storage = makeStorage();
    storage.setItem(SETTINGS_PERSISTENCE_KEY, "{nope");
    expect(loadPersistedAiSettings(storage)).toBeNull();
    expect(storage.getItem(SETTINGS_PERSISTENCE_KEY)).toBeNull();
  });

  it("does not touch the conversation chat bucket", () => {
    const storage = makeStorage();
    persistAiState({ messages: sampleMessages() }, storage);
    persistAiSettings(sampleSettings(), storage);
    expect(loadPersistedAiState(storage).messages).toHaveLength(2);
    expect(JSON.parse(storage.getItem(DEFAULT_KEY)!)).not.toHaveProperty("selectedProvider");
  });

  it("swallows quota errors", () => {
    const storage = makeStorage();
    storage.setItem = () => {
      throw new Error("QuotaExceededError");
    };
    expect(() => persistAiSettings(sampleSettings(), storage)).not.toThrow();
  });
});

describe("one serializer for storage and the handoff", () => {
  const rich = (): ChatMessage[] => [
    { id: 1, createdAt: 10, role: "user", content: "Build it" },
    {
      id: 2,
      createdAt: 11,
      role: "assistant",
      content: "Done",
      pending: true,
      error: null,
      buildDiffId: "d1",
      buildOpCount: 2,
      buildAdded: false,
      buildCode: "x = 1",
      buildCodeLine: null,
      buildFlowId: 4,
      typedReply: true,
      replyTarget: { sourceKey: "k", flowId: 4, nodes: [1], tables: [2] },
      nodeDesign: true,
      recordId: "r1",
    },
    { id: 3, createdAt: 12, role: "assistant", content: "", askTaskId: "t1", recordId: "r2" },
  ];

  it("writes exactly the stored format of earlier builds", () => {
    const storage = makeStorage();
    persistAiState({ messages: rich(), agentModeAccepted: true }, storage);
    expect(storage.getItem(DEFAULT_KEY)).toBe(
      '{"messages":[' +
        '{"id":1,"createdAt":10,"role":"user","content":"Build it"},' +
        '{"id":2,"createdAt":11,"role":"assistant","content":"Done","pending":true,"error":null,' +
        '"buildDiffId":"d1","buildOpCount":2,"buildAdded":false,"buildCode":"x = 1",' +
        '"buildCodeLine":null,"buildFlowId":4,"recordId":"r1"},' +
        '{"id":3,"createdAt":12,"role":"assistant","content":"","pending":false,"error":null,' +
        '"askTaskId":"t1"}' +
        '],"agentModeAccepted":true}',
    );
    expect(JSON.stringify(serializeChat({ messages: rich(), agentModeAccepted: true }))).toBe(
      storage.getItem(DEFAULT_KEY),
    );
  });

  it("reads a blob an earlier build wrote as it always did", () => {
    const storage = makeStorage();
    persistAiState({ messages: rich(), agentModeAccepted: true }, storage);
    const loaded = loadPersistedAiState(storage);
    expect(loaded.agentModeAccepted).toBe(true);
    expect(loaded.messages).toEqual([
      { id: 1, createdAt: 10, role: "user", content: "Build it", pending: false, error: null },
      {
        id: 2,
        createdAt: 11,
        role: "assistant",
        content: "Done",
        pending: false,
        error: null,
        recordId: "r1",
      },
      {
        id: 3,
        createdAt: 12,
        role: "assistant",
        content: "",
        pending: false,
        error: null,
        askTaskId: "t1",
      },
    ]);
  });

  it("carries a reply's session fields and the live state in the live variant", () => {
    const state = {
      messages: rich(),
      agentModeAccepted: false,
      mode: "chat" as const,
      agentSources: { flowId: 4, tables: [7] },
      lastInteractionKind: "agent" as const,
      promotionBanner: {
        reason: "r",
        message: "m",
        variant: "Staged",
        since: 5,
        sessionId: "s",
        waitingDiffId: "d",
      },
      withdrawals: [{ from: 1, to: 2 }],
    };
    const wire = JSON.parse(JSON.stringify(serializeChat(state, "live")));
    const read = parseChat(wire, { variant: "live", strict: true });
    expect(read?.messages[1]).toEqual({ ...rich()[1], pending: false });
    expect(read).toMatchObject({
      mode: "chat",
      agentSources: { flowId: 4, tables: [7] },
      lastInteractionKind: "agent",
      promotionBanner: state.promotionBanner,
      withdrawals: [{ from: 1, to: 2 }],
    });
    expect(parseChat(wire)?.messages[1]).not.toHaveProperty("typedReply");
    expect(parseChat(wire)?.messages[1]).not.toHaveProperty("nodeDesign");
  });

  it("refuses a malformed value whole when strict, and drops only the bad part when not", () => {
    const good = JSON.parse(
      JSON.stringify(serializeChat({ messages: rich(), agentModeAccepted: null }, "live")),
    );
    const bad = [
      null,
      [],
      {},
      { ...good, messages: "x" },
      { ...good, messages: [...good.messages, { id: 9, role: "robot", content: "" }] },
      { ...good, messages: [...good.messages, { ...good.messages[0] }] },
      { ...good, mode: "shout" },
      { ...good, agentSources: { flowId: -1, tables: [] } },
      { ...good, promotionBanner: { reason: "r" } },
      { ...good, withdrawals: [{ from: "a" }] },
      { ...good, agentModeAccepted: "yes" },
    ];
    for (const value of bad) expect(parseChat(value, { variant: "live", strict: true })).toBeNull();
    expect(parseChat(good, { variant: "live", strict: true })).not.toBeNull();
    const lenient = parseChat({ messages: [...good.messages, { id: 9, role: "robot" }] });
    expect(lenient?.messages).toHaveLength(3);
  });

  it("stores what was added to the chat, by name, path and id, and never sends it to a window", () => {
    const attachments = {
      files: [{ name: "a.csv", path: "/up/a.csv", rows: [1, 2] }, { name: 3 }],
      tables: [{ key: "picked:table:7", id: 7, label: "sales" }],
    } as never;
    const state = { messages: [], agentModeAccepted: null, attachments };
    const kept = {
      files: [{ name: "a.csv", path: "/up/a.csv" }],
      tables: [{ key: "picked:table:7", id: 7, label: "sales" }],
    };
    expect(serializeChat(state).attachments).toEqual(kept);
    expect(parseChat({ messages: [], attachments })?.attachments).toEqual(kept);
    expect(serializeChat(state, "live")).not.toHaveProperty("attachments");
    expect(parseChat({ messages: [], attachments: "x" })).not.toHaveProperty("attachments");
  });

  it("keeps an undone run, its decision line and a used undo offer", () => {
    const message = { createdAt: 1, content: "x", pending: false, error: null };
    const messages: ChatMessage[] = [
      { ...message, id: 1, role: "assistant", agentRunAt: 5, agentChange: "undone" },
      { ...message, id: 2, role: "user", decisionOf: "d-1" },
      {
        ...message,
        id: 3,
        role: "assistant",
        undoOffer: "undo",
        undoFlowId: 4,
        undoOfferDone: true,
      },
      { ...message, id: 4, role: "assistant", runOffer: true, runFlowId: 4 },
      {
        ...message,
        id: 5,
        role: "assistant",
        runOffer: true,
        runFlowId: 4,
        runMode: "Development",
        runModeSet: true,
        runOfferDone: true,
      },
    ];
    const wire = JSON.parse(JSON.stringify(serializeChat({ messages, agentModeAccepted: null })));
    expect(parseChat(wire)?.messages).toEqual(messages);
  });
});
