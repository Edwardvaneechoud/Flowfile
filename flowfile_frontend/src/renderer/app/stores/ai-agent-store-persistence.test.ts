// Unit tests for the agent-store persistence helpers.
//
// Pure helpers, no Vue/Pinia deps — same harness as
// `ai-store-persistence.test.ts`. Hand-rolls a `MockStorage` so we
// don't need jsdom.

import { describe, expect, it } from "vitest";
import {
  MAX_PERSISTED_AGENT_EVENTS,
  agentPersistenceKey,
  clearPersistedAgentState,
  loadPersistedAgentState,
  parseAgentState,
  persistAgentState,
  serializeAgentState,
  type PersistedAgentState,
} from "./ai-agent-store-persistence";

class MockStorage {
  private map = new Map<string, string>();
  private quotaExceeded = false;
  setQuotaExceeded(v: boolean) {
    this.quotaExceeded = v;
  }
  getItem(key: string): string | null {
    return this.map.has(key) ? this.map.get(key)! : null;
  }
  setItem(key: string, value: string): void {
    if (this.quotaExceeded) {
      const err = new Error("QuotaExceededError");
      err.name = "QuotaExceededError";
      throw err;
    }
    this.map.set(key, value);
  }
  removeItem(key: string): void {
    this.map.delete(key);
  }
}

const minimalState = (overrides: Partial<PersistedAgentState> = {}): PersistedAgentState => ({
  events: [],
  currentSessionId: null,
  status: "idle",
  driftDetail: null,
  lastResult: null,
  error: null,
  ...overrides,
});

describe("ai-agent-store-persistence", () => {
  it("returns empty state when storage has no entry", () => {
    const storage = new MockStorage();
    const state = loadPersistedAgentState(storage);
    expect(state.events).toEqual([]);
    expect(state.currentSessionId).toBeNull();
    expect(state.status).toBe("idle");
  });

  it("round-trips a populated state cleanly", () => {
    const storage = new MockStorage();
    const original = minimalState({
      events: [{ kind: "thinking", payload: { text: "hi" }, at: 1234 }],
      currentSessionId: "sess-1",
      status: "paused_drift",
      runFlowId: 42,
      driftDetail: {
        missingNodeIds: [3],
        externalAddedNodeIds: [],
        nodeTypes: { 3: "filter" },
      },
    });
    persistAgentState(original, storage);
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.events).toEqual(original.events);
    expect(loaded.currentSessionId).toBe("sess-1");
    expect(loaded.status).toBe("paused_drift");
    expect(loaded.runFlowId).toBe(42);
    expect(loaded.driftDetail).toEqual(original.driftDetail);
  });

  it("normalises status='running' to 'idle' on hydrate (SSE stream is dead)", () => {
    const storage = new MockStorage();
    persistAgentState(
      minimalState({ status: "running", currentSessionId: "sess-running" }),
      storage,
    );
    const loaded = loadPersistedAgentState(storage);
    // currentSessionId is preserved (the user might still want to query the
    // server about it), but the local status flips to idle so the UI doesn't
    // show a forever-spinning state.
    expect(loaded.status).toBe("idle");
    expect(loaded.currentSessionId).toBe("sess-running");
  });

  it("preserves status='paused_drift' so the resume buttons can fire", () => {
    const storage = new MockStorage();
    persistAgentState(
      minimalState({
        status: "paused_drift",
        currentSessionId: "sess-paused",
        driftDetail: { missingNodeIds: [1], externalAddedNodeIds: [], nodeTypes: {} },
      }),
      storage,
    );
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.status).toBe("paused_drift");
    expect(loaded.currentSessionId).toBe("sess-paused");
  });

  it("drops malformed events without crashing", () => {
    const storage = new MockStorage();
    storage.setItem(
      agentPersistenceKey(),
      JSON.stringify({
        events: [
          { kind: "thinking", payload: { text: "ok" }, at: 1 },
          { kind: "garbage_kind", payload: {}, at: 2 },
          { kind: "info", payload: null, at: 3 },
          { kind: "info", payload: { x: 1 }, at: "not-a-number" },
          "string-not-object",
        ],
      }),
    );
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.events).toEqual([{ kind: "thinking", payload: { text: "ok" }, at: 1 }]);
  });

  it("recovers from corrupt JSON by removing the bad entry", () => {
    const storage = new MockStorage();
    storage.setItem(agentPersistenceKey(), "{not json");
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.events).toEqual([]);
    expect(storage.getItem(agentPersistenceKey())).toBeNull();
  });

  it("caps events at MAX_PERSISTED_AGENT_EVENTS (tail-preserving)", () => {
    const storage = new MockStorage();
    const events = Array.from({ length: MAX_PERSISTED_AGENT_EVENTS + 50 }, (_, i) => ({
      kind: "thinking" as const,
      payload: { idx: i },
      at: i,
    }));
    persistAgentState(minimalState({ events }), storage);
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.events.length).toBe(MAX_PERSISTED_AGENT_EVENTS);
    expect(loaded.events[0].payload.idx).toBe(50);
    expect(loaded.events[loaded.events.length - 1].payload.idx).toBe(
      MAX_PERSISTED_AGENT_EVENTS + 50 - 1,
    );
  });

  it("swallows quota-exceeded errors", () => {
    const storage = new MockStorage();
    storage.setQuotaExceeded(true);
    expect(() => persistAgentState(minimalState({ currentSessionId: "x" }), storage)).not.toThrow();
  });

  it("sanitises driftDetail nodeTypes (string keys → numeric)", () => {
    const storage = new MockStorage();
    storage.setItem(
      agentPersistenceKey(),
      JSON.stringify({
        driftDetail: {
          missingNodeIds: [3],
          externalAddedNodeIds: [42],
          nodeTypes: { "3": "filter", "42": "manual_input", garbage: "x" },
        },
      }),
    );
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.driftDetail).not.toBeNull();
    expect(loaded.driftDetail!.nodeTypes[3]).toBe("filter");
    expect(loaded.driftDetail!.nodeTypes[42]).toBe("manual_input");
    expect(Object.keys(loaded.driftDetail!.nodeTypes)).toHaveLength(2);
  });

  it("clearPersistedAgentState wipes the entry", () => {
    const storage = new MockStorage();
    persistAgentState(minimalState({ currentSessionId: "x" }), storage);
    expect(storage.getItem(agentPersistenceKey())).not.toBeNull();
    clearPersistedAgentState(storage);
    expect(storage.getItem(agentPersistenceKey())).toBeNull();
  });

  it("preserves awaiting_user_input across reload", () => {
    const storage = new MockStorage();
    persistAgentState(
      minimalState({ status: "awaiting_user_input", currentSessionId: "s-q", runFlowId: 9 }),
      storage,
    );
    const loaded = loadPersistedAgentState(storage);
    expect(loaded.status).toBe("awaiting_user_input");
    expect(loaded.runFlowId).toBe(9);
  });
});

describe("agent events per signed-in user", () => {
  it("keeps each user's events under their own key and drops the user-less one", () => {
    const storage = new MockStorage();
    const ran = (at: number) => minimalState({ events: [{ kind: "started", payload: {}, at }] });
    persistAgentState(ran(1), storage);
    persistAgentState(ran(2), storage, undefined, "alice");
    expect(agentPersistenceKey(undefined, "alice")).not.toBe(agentPersistenceKey());

    expect(loadPersistedAgentState(storage, undefined, "bob").events).toEqual([]);
    expect(storage.getItem(agentPersistenceKey())).toBeNull();
    expect(loadPersistedAgentState(storage, undefined, "alice").events[0].at).toBe(2);
    expect(loadPersistedAgentState(storage, undefined, null).events).toEqual([]);
  });
});

describe("one serializer for sessionStorage and the handoff", () => {
  const populated = (): PersistedAgentState => ({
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
  });
  const live = {
    stage: "fill_settings" as const,
    pickedOpKind: "add" as const,
    pickedNodeType: "filter",
    currentSurface: "agent_staged" as const,
    liveAppliedCount: 2,
    liveLayoutPromptVisible: true,
  };

  it("writes exactly the stored format of earlier builds, never the live state", () => {
    const storage = new MockStorage();
    persistAgentState({ ...populated(), ...live } as PersistedAgentState, storage);
    expect(storage.getItem(agentPersistenceKey())).toBe(
      '{"events":[{"kind":"started","payload":{"flow_id":3},"at":1}],"currentSessionId":"s1",' +
        '"status":"completed","driftDetail":null,"lastResult":{"session_id":"s1","diff_id":"d1",' +
        '"op_count":1,"rationale":null,"diff_payload":null},"error":null,"runFlowId":3}',
    );
    expect(JSON.stringify(serializeAgentState(populated()))).toBe(
      storage.getItem(agentPersistenceKey()),
    );
  });

  it("carries the staged state machine in the live variant and never arrives running", () => {
    const wire = JSON.parse(
      JSON.stringify(serializeAgentState({ ...populated(), ...live, status: "running" }, "live")),
    );
    const read = parseAgentState(wire, { variant: "live", strict: true });
    expect(read).toEqual({ ...populated(), ...live, status: "idle" });
    expect(parseAgentState(wire)).not.toHaveProperty("stage");
  });

  it("refuses a malformed value whole when strict", () => {
    const good = JSON.parse(
      JSON.stringify(serializeAgentState({ ...populated(), ...live }, "live")),
    );
    const bad = [
      null,
      [],
      { ...good, events: "x" },
      { ...good, events: [{ kind: "nope", payload: {}, at: 1 }] },
      { ...good, status: "sleeping" },
      { ...good, currentSessionId: 4 },
      { ...good, lastResult: { diff_id: "d" } },
      { ...good, runFlowId: -2 },
      { ...good, stage: "dream" },
      { ...good, currentSurface: "agent_x" },
      { ...good, liveAppliedCount: "2" },
    ];
    for (const value of bad) {
      expect(parseAgentState(value, { variant: "live", strict: true })).toBeNull();
    }
    expect(parseAgentState(good, { variant: "live", strict: true })).not.toBeNull();
  });
});
