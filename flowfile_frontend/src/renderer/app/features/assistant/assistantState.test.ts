// @vitest-environment happy-dom
// The assistant's stores hand their state to another window and take it back: a lossless round
// trip, a malformed or foreign blob changing nothing, a parked window writing nothing, and a
// rehydrate reading what the other window kept.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createPinia, setActivePinia } from "pinia";
import { nextTick } from "vue";
import { fakeAssistantHost } from "../../__fixtures__/assistantHost";
import type { AssistantTask } from "../../api/assistant.api";

const kept = vi.hoisted(() => {
  const storage = (map: Map<string, string>) => ({
    getItem: (key: string) => map.get(key) ?? null,
    setItem: (key: string, value: string) => void map.set(key, value),
    removeItem: (key: string) => void map.delete(key),
    clear: () => map.clear(),
    get length() {
      return map.size;
    },
    key: (i: number) => [...map.keys()][i] ?? null,
  });
  const local = new Map<string, string>();
  const session = new Map<string, string>();
  Object.defineProperty(globalThis, "localStorage", { value: storage(local), configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", {
    value: storage(session),
    configurable: true,
  });
  return { local, session };
});

const api = vi.hoisted(() => ({ task: vi.fn(), getAllFlows: vi.fn(async () => []) }));

vi.mock("../../api/flow.api", () => ({ FlowApi: { getAllFlows: api.getAllFlows } }));
vi.mock("../../api/assistant.api", async (original) => ({
  ...(await original<typeof import("../../api/assistant.api")>()),
  AssistantApi: { task: api.task },
}));
vi.mock("../../services/aiDiffClient", async (original) => ({
  ...(await original<typeof import("../../services/aiDiffClient")>()),
  rejectDiff: vi.fn(async (id: string) => ({ status: "rejected", diff_id: id })),
}));
vi.mock("../../services/auth.service", () => {
  const stub = { isInDesktopMode: () => true, getToken: vi.fn(async () => null) };
  return { default: stub, authService: stub };
});

import { useAiStore, type ChatMessage } from "../../stores/ai-store";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAssistantAskStore } from "../../stores/assistant-ask-store";
import {
  chatPersistenceKey,
  persistAiSettings,
  persistAiState,
} from "../../stores/ai-store-persistence";
import { agentPersistenceKey, persistAgentState } from "../../stores/ai-agent-store-persistence";
import { MODE_STORAGE_KEY } from "../../stores/ai-mode-persistence";
import type { GraphDiffPayload } from "../ai/aiDiffTypes";
import { setAssistantHost } from "./host";
import { setAssistantParked } from "./assistantParking";
import {
  ASSISTANT_STATE_VERSION,
  exportAssistantState,
  importAssistantState,
} from "./assistantState";

const task = (id: string): AssistantTask =>
  ({
    id,
    kind: "ask",
    status: "done",
    question: "Which city?",
    tables: [],
  }) as unknown as AssistantTask;

const diff = (id = "d1"): GraphDiffPayload => ({
  diff_id: id,
  session_id: "s1",
  flow_id: 3,
  rationale: null,
  additions: [],
  modifications: [],
  connections_added: [],
  deletions: [],
  connections_removed: [],
});

const trail = (base: number): ChatMessage[] => [
  { id: base + 1, createdAt: 10, role: "user", content: "Build it", pending: false, error: null },
  {
    id: base + 2,
    createdAt: 11,
    role: "assistant",
    content: "Built two steps.",
    pending: false,
    error: null,
    answeredBy: { provider: "openai", model: "m" },
    recordId: "r1",
    buildDiffId: "d9",
    buildOpCount: 2,
    buildAdded: false,
    buildFlowId: 3,
    typedReply: true,
    replyTarget: { sourceKey: "k", flowId: 3, nodes: [1], tables: [] },
  },
  {
    id: base + 3,
    createdAt: 12,
    role: "assistant",
    content: "",
    pending: false,
    error: null,
    askTaskId: "t1",
  },
];

/** A window: a Pinia of its own over the shared storage. */
const newWindow = () => {
  const pinia = createPinia();
  setActivePinia(pinia);
  return {
    pinia,
    chat: useAiStore(),
    agent: useAiAgentStore(),
    diff: useAiDiffStore(),
    ask: useAssistantAskStore(),
    settings: useAiSettingsStore(),
  };
};

/** A window holding a conversation with a run, a staged change and an answer. */
const busyWindow = () => {
  const w = newWindow();
  w.ask.putTask(task("t1"));
  w.ask.addTable({ key: "picked:table:7", id: 7, label: "sales" });
  w.diff.setCurrentDiff(diff());
  w.diff.acceptedDiffIds = ["d0"];
  w.diff.appliedNodeIds = { d0: [5, 6] };
  w.agent.importState({
    events: [{ kind: "started", payload: { flow_id: 3 }, at: 1 }],
    currentSessionId: "s1",
    status: "completed",
    driftDetail: null,
    lastResult: {
      session_id: "s1",
      diff_id: "d1",
      op_count: 1,
      rationale: null,
      diff_payload: null,
    },
    error: null,
    runFlowId: 3,
    stage: "fill_settings",
    pickedOpKind: "add",
    pickedNodeType: "filter",
    currentSurface: "agent_staged",
    liveAppliedCount: 0,
    liveLayoutPromptVisible: false,
  });
  w.chat.messages = trail(100);
  w.chat.setMode("chat");
  w.chat.agentModeAccepted = true;
  w.chat.noteAgentSources(3, [7]);
  w.chat.lastInteractionKind = "agent";
  w.chat.promotionBanner = { reason: "r", message: "Build it", variant: "Staged", sessionId: "s1" };
  return w;
};

beforeEach(() => {
  vi.useFakeTimers();
  kept.local.clear();
  kept.session.clear();
  api.task.mockReset();
  api.task.mockImplementation(async (id: string) => task(id));
  setAssistantHost(fakeAssistantHost().host);
});

afterEach(() => {
  setAssistantParked(false);
  setAssistantHost(null);
  vi.useRealTimers();
});

describe("each store's export and import", () => {
  it("round-trips the chat losslessly, live and stored", () => {
    const a = busyWindow();
    const live = a.chat.exportState("live");
    const stored = a.chat.exportState("stored");

    const b = newWindow();
    // the banner belongs to its run, so the run comes first, as the aggregate does
    expect(b.agent.importState(a.agent.exportState())).toBe(true);
    expect(b.chat.importState(live)).toBe(true);
    expect(b.chat.exportState("live")).toEqual(live);
    expect(b.chat.messages).toEqual(a.chat.messages);
    expect(b.chat.mode).toBe("chat");
    expect(b.chat.promotionBanner).toEqual(a.chat.promotionBanner);

    // stored keeps what storage keeps, as a reload does: no session field of a reply
    const c = newWindow();
    expect(c.chat.importState(stored, "stored")).toBe(true);
    expect(c.chat.messages[1]).not.toHaveProperty("buildDiffId");
    expect(c.chat.messages[1].recordId).toBe("r1");
    const kept = c.chat.exportState("stored");
    const d = newWindow();
    expect(d.chat.importState(kept, "stored")).toBe(true);
    expect(d.chat.exportState("stored")).toEqual(kept);
    expect(d.chat.agentModeAccepted).toBe(true);
  });

  it("writes in the stored variant exactly what the storage path writes", () => {
    const a = busyWindow();
    vi.runAllTimers();
    expect(JSON.parse(kept.local.get(chatPersistenceKey())!)).toEqual(a.chat.exportState("stored"));
    expect(JSON.parse(kept.session.get(agentPersistenceKey())!)).toEqual(
      a.agent.exportState("stored"),
    );
  });

  it("round-trips the agent, never arriving running, and gives its staged diff back", () => {
    const a = busyWindow();
    a.agent.status = "running";
    const live = a.agent.exportState("live");
    expect(live.status).toBe("running");

    const b = newWindow();
    expect(b.agent.importState(live)).toBe(true);
    expect(b.agent.exportState("live")).toEqual({ ...live, status: "idle" });
    expect(b.agent.sessionForFollowup(3, "agent_staged")).toBeNull();
    b.agent.status = "completed";
    expect(b.agent.sessionForFollowup(3, "agent_staged")).toBe("s1");

    const c = newWindow();
    expect(c.agent.importState(a.agent.exportState("stored"), "stored")).toBe(true);
    expect(c.agent.exportState("stored")).toEqual({
      ...a.agent.exportState("stored"),
      status: "idle",
    });

    // a state stored before the waiting changes were kept has only its last run's
    const withDiff = {
      ...a.agent.exportState("stored"),
      waitingDiffs: undefined,
      lastResult: { ...live.lastResult!, diff_payload: diff("d2") },
    };
    const d = newWindow();
    expect(d.agent.importState(withDiff, "stored")).toBe(true);
    expect(d.diff.currentDiff?.diff_id).toBe("d2");
  });

  it("round-trips the staged diff and the asks", () => {
    const a = busyWindow();
    const b = newWindow();
    expect(b.diff.importState(a.diff.exportState())).toBe(true);
    expect(b.diff.exportState()).toEqual(a.diff.exportState());
    expect(b.diff.currentDiff?.diff_id).toBe("d1");
    expect(b.ask.importState(a.ask.exportState())).toBe(true);
    expect(b.ask.exportState()).toEqual(a.ask.exportState());
    expect(b.ask.pickedTables).toEqual([{ key: "picked:table:7", id: 7, label: "sales" }]);
  });

  it("keeps message ids unique after an import", () => {
    const b = newWindow();
    expect(b.chat.importState({ ...b.chat.exportState(), messages: trail(50_000) })).toBe(true);
    b.chat.appendMessages({ role: "user", content: "And now?" });
    const ids = b.chat.messages.map((m) => m.id);
    expect(new Set(ids).size).toBe(ids.length);
    expect(ids.at(-1)).toBeGreaterThan(50_003);
    const twice = { ...b.chat.exportState(), messages: [...trail(1), ...trail(1)] };
    expect(b.chat.importState(twice)).toBe(false);
  });

  it("leaves every store as it was when the value is malformed", () => {
    const a = busyWindow();
    const before = JSON.stringify(exportAssistantState());
    for (const bad of [null, 3, "x", [], {}]) {
      expect(a.chat.importState(bad)).toBe(false);
      expect(a.agent.importState(bad)).toBe(false);
      expect(a.diff.importState(bad)).toBe(false);
      expect(a.ask.importState(bad)).toBe(false);
    }
    expect(a.chat.importState({ ...a.chat.exportState(), mode: "shout" })).toBe(false);
    expect(a.agent.importState({ ...a.agent.exportState(), status: "sleeping" })).toBe(false);
    expect(a.diff.importState({ ...a.diff.exportState(), currentDiff: { diff_id: 1 } })).toBe(
      false,
    );
    expect(a.ask.importState({ ...a.ask.exportState(), files: [{ name: "a.csv" }] })).toBe(false);
    expect(JSON.stringify(exportAssistantState())).toBe(before);
  });
});

describe("the whole assistant as one blob", () => {
  it("moves a conversation to another window and back without a duplicate", () => {
    const a = busyWindow();
    const blob = exportAssistantState();
    expect(blob.version).toBe(ASSISTANT_STATE_VERSION);
    expect(JSON.parse(JSON.stringify(blob))).toEqual(blob);

    const b = newWindow();
    expect(importAssistantState(blob)).toBe(true);
    expect(exportAssistantState()).toEqual(blob);
    expect(b.diff.currentDiff?.diff_id).toBe("d1");
    expect(b.chat.promotionBanner?.sessionId).toBe("s1");

    b.chat.appendMessages({ role: "user", content: "One more" });
    const back = exportAssistantState();
    setActivePinia(a.pinia);
    expect(importAssistantState(back)).toBe(true);
    expect(a.chat.messages.map((m) => m.content)).toEqual([
      "Build it",
      "Built two steps.",
      "",
      "One more",
    ]);
  });

  it("does not bring back a run's change that another one replaced", async () => {
    const a = busyWindow();
    a.agent.lastResult = { ...a.agent.lastResult!, diff_payload: { ...diff("d1") } };
    a.diff.setCurrentDiff({ ...diff("pasted"), session_id: "paste" });
    await a.diff.reject();
    expect(a.diff.waitingDiffs).toEqual([]);

    const blob = exportAssistantState();
    const b = newWindow();
    expect(importAssistantState(blob)).toBe(true);
    expect(b.diff.waitingDiffs).toEqual([]);
    expect(b.diff.replacedDiffIds).toEqual(["d1"]);

    const back = exportAssistantState();
    setActivePinia(a.pinia);
    expect(importAssistantState(back)).toBe(true);
    expect(a.diff.waitingDiffs).toEqual([]);
  });

  it("refuses another version or any malformed part as a whole", () => {
    const a = busyWindow();
    const blob = exportAssistantState();
    const b = newWindow();
    const empty = JSON.stringify(exportAssistantState());
    const bad = [
      null,
      { ...blob, version: 2 },
      { ...blob, chat: { ...blob.chat, messages: "x" } },
      { ...blob, agent: { ...blob.agent, events: [{ kind: "nope" }] } },
      { ...blob, diff: { ...blob.diff, acceptedDiffIds: [1] } },
      { ...blob, ask: { ...blob.ask, tasks: { t1: { id: "t2" } } } },
    ];
    for (const value of bad) expect(importAssistantState(value)).toBe(false);
    expect(JSON.stringify(exportAssistantState())).toBe(empty);
    expect(b.chat.messages).toEqual([]);
    expect(a.chat.messages).toHaveLength(3);
  });
});

describe("a parked window", () => {
  it("writes nothing while parked, nor after unparking until a new change", async () => {
    const a = busyWindow();
    await nextTick();
    vi.runAllTimers();
    const local = JSON.stringify([...kept.local]);
    const session = JSON.stringify([...kept.session]);

    setAssistantParked(true);
    a.chat.streamingState = "streaming";
    for (let i = 0; i < 20; i++) {
      a.chat.appendMessages({ role: "assistant", content: `chunk ${i}` });
      vi.advanceTimersByTime(60);
    }
    a.chat.streamingState = "idle";
    a.chat.setMode("agent");
    a.agent.status = "running";
    a.agent.events = [...a.agent.events, { kind: "thinking", payload: {}, at: 2 }];
    a.agent.clear();
    a.chat.clearMessages();
    await nextTick();
    vi.runAllTimers();
    expect(JSON.stringify([...kept.local])).toBe(local);
    expect(JSON.stringify([...kept.session])).toBe(session);

    a.chat.appendMessages({ role: "user", content: "queued while parked" });
    setAssistantParked(false);
    vi.runAllTimers();
    expect(JSON.stringify([...kept.local])).toBe(local);
    expect(JSON.stringify([...kept.session])).toBe(session);

    a.chat.appendMessages({ role: "user", content: "after" });
    vi.runAllTimers();
    expect(kept.local.get(chatPersistenceKey())).toContain("after");
  });

  it("still writes what was queued before parking", () => {
    const a = busyWindow();
    vi.runAllTimers();
    a.chat.appendMessages({ role: "user", content: "sent just before" });
    setAssistantParked(true);
    vi.runAllTimers();
    expect(kept.local.get(chatPersistenceKey())).toContain("sent just before");
  });
});

describe("rehydrate", () => {
  it("reads what another window kept, and writes nothing back", async () => {
    const a = busyWindow();
    await nextTick();
    vi.runAllTimers();
    setAssistantParked(true);
    a.chat.appendMessages({ role: "user", content: "only in this window" });

    // back from parking, what the other window kept is in storage; the storage functions write it
    const other = trail(300);
    other.push({ id: 304, createdAt: 13, role: "user", content: "from the other window" });
    setAssistantParked(false);
    persistAiState({ messages: other, agentModeAccepted: false });
    persistAiSettings({
      selectedProvider: "anthropic",
      selectedModel: "picked-elsewhere",
      selectedAgentSurface: null,
      verifyPlanCompletion: null,
      simpleBuildOutput: null,
    });
    persistAgentState({
      events: [{ kind: "info", payload: { message: "elsewhere" }, at: 9 }],
      currentSessionId: "s9",
      status: "completed",
      driftDetail: null,
      lastResult: null,
      error: null,
    });
    const written = JSON.stringify([...kept.local, ...kept.session]);

    a.chat.rehydrate();
    a.settings.rehydrate();
    a.agent.rehydrate();
    await nextTick();
    vi.runAllTimers();

    expect(a.chat.messages.map((m) => m.content)).toEqual([
      "Build it",
      "Built two steps.",
      "",
      "from the other window",
    ]);
    expect(a.chat.agentModeAccepted).toBe(false);
    expect(a.settings.selectedModel).toBe("picked-elsewhere");
    expect(a.agent.currentSessionId).toBe("s9");
    expect(a.agent.events.map((e) => e.at)).toEqual([9]);
    expect(JSON.stringify([...kept.local, ...kept.session])).toBe(written);
    expect(kept.session.get(MODE_STORAGE_KEY)).toBe("chat");
  });
});

describe("a reload", () => {
  const proposal = (diff_id: string, flow_id: number) =>
    ({
      diff_id,
      session_id: `s-${diff_id}`,
      flow_id,
      rationale: "Adds a filter",
      additions: [],
      modifications: [],
      connections_added: [],
      deletions: [],
      connections_removed: [],
    }) as GraphDiffPayload;
  const reload = () => {
    vi.runAllTimers();
    return newWindow();
  };

  it("keeps every flow's waiting proposal, also after a new chat, until it is dropped or reset", () => {
    const a = newWindow();
    a.diff.setCurrentDiff(proposal("a", 1));
    a.diff.setCurrentDiff(proposal("b", 2));
    const b = reload();
    expect(b.diff.waitingDiffs.map((d) => d.diff_id)).toEqual(["a", "b"]);

    b.agent.clear();
    const c = reload();
    expect(c.diff.waitingDiffs.map((d) => d.diff_id)).toEqual(["a", "b"]);
    c.diff.dropFlow(1);
    const d = reload();
    expect(d.diff.waitingDiffs.map((diff) => diff.diff_id)).toEqual(["b"]);

    d.diff.reset();
    expect(d.diff.waitingDiffs).toEqual([]);
  });

  it("still tells which run an undo and a redo are about", () => {
    const a = newWindow();
    a.chat.keepAgentEnding(1, 100, { diff_id: "a", op_count: 1 }, "Sales");
    a.chat.noteRunChange("a", "accepted", 4, "AI diff: Adds a filter");

    const b = reload();
    b.diff.noteHistoryStep(1, "undo", "AI diff: Adds a filter");
    const ending = () => reload().chat.messages.find((m) => m.agentDiffId === "a");
    expect(ending()?.agentChange).toBe("undone");

    const c = reload();
    c.diff.noteHistoryStep(1, "redo", "AI diff: Adds a filter");
    expect(ending()).toMatchObject({ agentChange: "accepted", agentAnswerStep: 4 });
  });
});
