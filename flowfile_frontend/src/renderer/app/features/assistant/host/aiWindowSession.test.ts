// The AI window's session over stand-in stores: it starts only once it knows whether a handoff comes,
// keeps the main window's mirror at turn granularity, and docks back with a last state, acked or not.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick, ref, type Ref } from "vue";

vi.mock("../assistantDelivery", () => ({ runAssistantEntry: vi.fn() }));
vi.mock("../assistantBusy", () => ({ setAssistantMoving: vi.fn(), useAssistantWork: vi.fn() }));
vi.mock("../../../stores/ai-store", () => ({ useAiStore: vi.fn() }));
vi.mock("../../../stores/ai-agent-store", () => ({ useAiAgentStore: vi.fn() }));
vi.mock("../../../stores/ai-diff-store", () => ({ useAiDiffStore: vi.fn() }));
vi.mock("../../../stores/assistant-ask-store", () => ({ useAssistantAskStore: vi.fn() }));
vi.mock("../../../stores/ai-settings-store", () => ({ useAiSettingsStore: vi.fn() }));
vi.mock("../assistantState", () => ({
  exportAssistantState: vi.fn(),
  importAssistantState: vi.fn(),
}));

import type { PopoutCommand } from "../../../../lib/popoutWindow";
import type { AssistantEntry } from "../assistantEntries";
import { aiWindowMessage, type ToAiWindow } from "./bridge";
import { emptyAssistantContext } from "./emptyContext";
import {
  DOCK_BACK_ACK_MS,
  HANDOFF_WAIT_MS,
  STATE_DEBOUNCE_MS,
  startAssistantWindow,
} from "./aiWindowSession";
import { createRemoteAssistantHost } from "./remoteHost";

let posts: PopoutCommand[];
let acks: boolean;
let busy: Ref<boolean>;
let work: Ref<"reply" | "agent" | "other" | null>;
let moving: boolean[];
let changes: Ref<number>;
let imported: unknown[];
let ran: AssistantEntry[];
let rehydrated: number;
let saved: (() => void) | null;
let remote: ReturnType<typeof createRemoteAssistantHost>;
let session: ReturnType<typeof startAssistantWindow>;
let version: number;

const receive = (message: ToAiWindow) => remote.receive(aiWindowMessage(message));
const full = (handoff: boolean) =>
  receive({ kind: "context", full: true, patch: emptyAssistantContext(), handoff });
const states = () => posts.filter((p) => p.type === "assistant.state");
const settle = async () => {
  for (let i = 0; i < 5; i++) await Promise.resolve();
  await nextTick();
};

beforeEach(() => {
  vi.useFakeTimers();
  posts = [];
  acks = true;
  busy = ref(false);
  work = ref(null);
  moving = [];
  changes = ref(0);
  imported = [];
  ran = [];
  rehydrated = 0;
  saved = null;
  version = 0;
  let ids = 0;
  remote = createRemoteAssistantHost({
    newId: () => `s${++ids}`,
    post: async (message) => {
      posts.push(message);
      if (acks && message.type === "assistant.state") {
        queueMicrotask(() => receive({ kind: "ack", id: message.id as string, ok: true }));
      }
    },
  });
  session = startAssistantWindow({
    remote,
    busy,
    busyKind: () => work.value,
    setMoving: (on) => void moving.push(on),
    exportState: () => ({ version: 1, n: ++version }),
    importState: (state) => {
      imported.push(state);
      return true;
    },
    changes: () => changes.value,
    rehydrateSettings: () => void rehydrated++,
    onSettingsSaved: (listener) => {
      saved = listener;
      return () => (saved = null);
    },
    runEntry: async (entry) => void ran.push(entry),
  });
});

afterEach(() => {
  session.stop();
  remote.dispose();
  vi.useRealTimers();
});

describe("the AI window's session", () => {
  it("starts on a full context that announces no handoff, and syncs its own state", async () => {
    expect(session.started.value).toBe(false);
    full(false);
    await settle();
    expect(session.started.value).toBe(true);
    expect(imported).toEqual([]);
    expect(states()).toHaveLength(1);
    expect(posts[0]).toEqual({ type: "assistant.busy", busy: null });
  });

  it("waits for the announced handoff, in whichever order the two arrive", async () => {
    full(true);
    await settle();
    expect(session.started.value).toBe(false);
    expect(states()).toHaveLength(0);
    receive({ kind: "handoff", state: { version: 1, from: "main" } });
    await settle();
    expect(session.started.value).toBe(true);
    expect(imported).toEqual([{ version: 1, from: "main" }]);

    session.stop();
    imported = [];
    session = startAssistantWindow({
      remote,
      busy,
      busyKind: () => null,
      setMoving: () => undefined,
      exportState: () => ({ version: 1 }),
      importState: (state) => {
        imported.push(state);
        return true;
      },
      changes: () => null,
      rehydrateSettings: () => undefined,
      onSettingsSaved: () => () => undefined,
      runEntry: async () => undefined,
    });
    receive({ kind: "handoff", state: { version: 1, early: true } });
    expect(session.started.value).toBe(false);
    full(true);
    expect(session.started.value).toBe(true);
    expect(imported).toEqual([{ version: 1, early: true }]);
  });

  it("takes no second handoff, and keeps its own state on later full contexts", async () => {
    full(false);
    receive({ kind: "handoff", state: { version: 1 } });
    full(true);
    await settle();
    expect(imported).toEqual([]);
    expect(states()).toHaveLength(2);
  });

  it("runs the main window's entries once started, holding those that came before", async () => {
    const entry: AssistantEntry = { kind: "showAnswer", taskId: "t1" };
    receive({ kind: "entry", entry });
    await settle();
    expect(ran).toEqual([]);
    full(false);
    await settle();
    expect(ran).toEqual([entry]);
  });

  it("syncs when a response settles and after changes, never while busy", async () => {
    full(false);
    await settle();
    posts = [];
    work.value = "reply";
    busy.value = true;
    await settle();
    expect(posts).toEqual([{ type: "assistant.busy", busy: "reply" }]);
    changes.value++;
    await settle();
    vi.advanceTimersByTime(STATE_DEBOUNCE_MS * 2);
    expect(states()).toHaveLength(0);
    full(false);
    await settle();
    expect(states()).toHaveLength(0);
    work.value = null;
    busy.value = false;
    await settle();
    // one sync when the response settles, none more for the changes it made meanwhile
    vi.advanceTimersByTime(STATE_DEBOUNCE_MS * 2);
    expect(states()).toHaveLength(1);
    changes.value++;
    await settle();
    vi.advanceTimersByTime(STATE_DEBOUNCE_MS - 1);
    expect(states()).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(states()).toHaveLength(2);
    expect(states()[1]).toMatchObject({ final: false, state: { version: 1 } });
  });

  it("docks back with a final state, after its ack", async () => {
    full(false);
    await settle();
    const returnWindow = vi.fn(async () => undefined);
    expect(await session.dockBack(returnWindow)).toBe(true);
    expect(states()[states().length - 1]).toMatchObject({ final: true });
    expect(returnWindow).toHaveBeenCalledOnce();
  });

  it("docks back anyway when the main window does not ack in time, and not while busy", async () => {
    full(false);
    await settle();
    acks = false;
    const returnWindow = vi.fn(async () => undefined);
    busy.value = true;
    expect(await session.dockBack(returnWindow)).toBe(false);
    busy.value = false;
    await settle();
    const docking = session.dockBack(returnWindow);
    await settle();
    expect(returnWindow).not.toHaveBeenCalled();
    vi.advanceTimersByTime(DOCK_BACK_ACK_MS);
    expect(await docking).toBe(true);
    expect(returnWindow).toHaveBeenCalledOnce();
  });

  it("holds off new work for the whole dock back, and gives up when an entry started meanwhile", async () => {
    full(false);
    await settle();
    acks = false;
    const returnWindow = vi.fn(async () => undefined);
    const docking = session.dockBack(returnWindow);
    expect(moving).toEqual([true]);
    work.value = "reply";
    vi.advanceTimersByTime(DOCK_BACK_ACK_MS);
    expect(await docking).toBe(false);
    expect(returnWindow).not.toHaveBeenCalled();
    expect(moving).toEqual([true, false]);
    const [marked, unmarked] = states().slice(-2);
    expect(marked).toMatchObject({ final: true });
    expect(unmarked).toMatchObject({ final: false, state: marked.state });
  });

  it("starts from its own storage when an announced handoff does not come", async () => {
    full(true);
    await settle();
    expect(session.started.value).toBe(false);
    vi.advanceTimersByTime(HANDOFF_WAIT_MS);
    await settle();
    expect(session.started.value).toBe(true);
    expect(imported).toEqual([]);
    receive({ kind: "handoff", state: { version: 1, late: true } });
    await settle();
    expect(imported).toEqual([]);
  });

  it("tells the main window of settings changed here, and reads them again when told", () => {
    saved?.();
    expect(posts).toEqual([{ type: "assistant.settings" }]);
    receive({ kind: "settings" });
    expect(rehydrated).toBe(1);
    expect(posts).toHaveLength(1);
  });
});
