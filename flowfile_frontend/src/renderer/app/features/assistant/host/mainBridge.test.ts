// The main window tells the AI window what it shows (a snapshot on ready, patches only while popped
// out) and carries out its commands through the host's own run, acking each.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { computed, reactive, ref } from "vue";
import type { PopoutCommandEvent, PopoutRef } from "../../../../lib/desktop";
import type { AssistantMessage } from "../../../../lib/popoutWindow";
import { fakeNodeDraftPort } from "../../../__fixtures__/assistantHost";
import { emptyAssistantContext } from "./emptyContext";

vi.mock("../../../stores/editor-store", () => ({ useEditorStore: vi.fn() }));
vi.mock("../../../services/auth.service", () => ({ default: {} }));
vi.mock("./index", () => ({ assistantHost: vi.fn() }));
vi.mock("./mainAssistant", () => ({ mainAssistant: vi.fn() }));

import { commandMessage, draftCallMessage, mainWindowMessage, type ToMainWindow } from "./bridge";
import {
  holdAssistantHandoff,
  PATCH_DEBOUNCE_MS,
  sendEntryToAiWindow,
  sendRekeyToAiWindow,
  startAssistantBridge,
} from "./mainBridge";
import type { MainAssistant, TakeBack } from "./mainAssistant";
import type { HistoryStep } from "../../../views/DesignerView/historyStep";
import type { AssistantEntry } from "../assistantEntries";
import type {
  AssistantCommand,
  AssistantContext,
  AssistantHost,
  FlowRekey,
  NodeDraftPort,
} from "./types";

const AI: PopoutRef = { kind: "ai", flowId: 0 };

const settle = async () => {
  for (let i = 0; i < 5; i++) await Promise.resolve();
};

let sent: Record<string, unknown>[];
let ready: ((popout: PopoutRef) => void) | null;
let command: ((event: PopoutCommandEvent) => void) | null;
let rekey: ((move: FlowRekey) => void) | null;
let poppedOut: ReturnType<typeof ref<boolean>>;
let state: AssistantContext;
let canvas: { id: number; label: string; position: { x: number; y: number } }[];
let run: ReturnType<typeof vi.fn<(command: AssistantCommand) => Promise<void>>>;
let nodeDraft: NodeDraftPort;
let stop: () => void;
let log: string[];
let mirrorOk: boolean;
let postFails: boolean;
let holdPost: ((body: Record<string, unknown>) => Promise<void> | undefined) | null;
let takenBack: TakeBack[];
let settingsSaved: (() => void) | null;
let signedOut: (() => void) | null;
let assistant: MainAssistant;
let ranHere: AssistantEntry[];
let markedHere: HistoryStep[];
let remoteBusy: boolean[];

const kinds = () => sent.map((body) => body.kind).filter((kind) => kind !== "hello");
const last = () => sent[sent.length - 1];

beforeEach(async () => {
  vi.useFakeTimers();
  sent = [];
  ready = null;
  command = null;
  rekey = null;
  poppedOut = ref(false);
  canvas = reactive([
    { id: 4, label: "Orders", position: { x: 0, y: 0 } },
    { id: 5, label: "Totals", position: { x: 0, y: 100 } },
  ]);
  state = reactive({ ...emptyAssistantContext(), routeName: "designer", flowId: 3 });
  // Like the local host's, the nodes read only what the assistant needs, never the position.
  const nodes = computed(() =>
    canvas.map((node) => ({
      id: node.id,
      label: node.label,
      type: null,
      typeName: null,
      image: null,
      description: null,
    })),
  );
  run = vi.fn(async () => undefined);
  nodeDraft = fakeNodeDraftPort();
  const host: AssistantHost = {
    context: new Proxy(state, {
      get: (target, key) => (key === "nodes" ? nodes.value : Reflect.get(target, key)),
    }) as AssistantContext,
    run,
    onFlowRekeyed: (callback) => {
      rekey = callback;
      return () => (rekey = null);
    },
    nodeDraft,
  };
  log = [];
  mirrorOk = true;
  postFails = false;
  holdPost = null;
  takenBack = [];
  settingsSaved = null;
  signedOut = null;
  ranHere = [];
  markedHere = [];
  remoteBusy = [];
  assistant = {
    setParked: (on) => void log.push(on ? "park" : "unpark"),
    exportState: () => ({ version: 1, held: "main" }),
    mirror: (value) => {
      log.push(`mirror:${JSON.stringify(value)}`);
      return mirrorOk;
    },
    takeBack: (back) => {
      log.push("takeBack");
      takenBack.push(back);
    },
    noteHistoryStep: (step) => {
      log.push("step");
      markedHere.push(step);
    },
    rehydrateSettings: () => void log.push("settings"),
    onSettingsSaved: (listener) => {
      settingsSaved = listener;
      return () => (settingsSaved = null);
    },
    setRemoteBusy: (busy) => void remoteBusy.push(busy),
    runEntry: async (entry) => void ranHere.push(entry),
  };
  stop = startAssistantBridge({
    host,
    poppedOut: () => poppedOut.value === true,
    assistant,
    endPopOut: () => {
      log.push("end");
      poppedOut.value = false;
    },
    onSignedOut: (handler) => {
      signedOut = handler;
      return () => (signedOut = null);
    },
    transport: {
      post: async (message: AssistantMessage) => {
        if (postFails) throw new Error("no window");
        if (holdPost) await holdPost(message.body);
        sent.push(message.body);
      },
      onReady: async (handler) => {
        ready = handler;
        return () => (ready = null);
      },
      onCommand: async (handler) => {
        command = handler;
        return () => (command = null);
      },
    },
  });
  await settle();
});

afterEach(() => {
  stop();
  vi.useRealTimers();
});

/** The assistant pops out and its window reports ready; the `hello` asking for it is left out. */
const popOutReady = async () => {
  poppedOut.value = true;
  await settle();
  sent = [];
  ready?.(AI);
  await settle();
};

describe("the main window's bridge", () => {
  it("sends a full snapshot each time the AI window reports ready, and to no other window", async () => {
    ready?.({ kind: "table", flowId: 3 });
    expect(sent).toEqual([]);
    ready?.(AI);
    await settle();
    expect(sent).toHaveLength(1);
    expect(last()).toMatchObject({ kind: "context", full: true });
    expect((last().patch as AssistantContext).nodes.map((n) => n.id)).toEqual([4, 5]);
    expect(Object.keys(last().patch as object)).toHaveLength(
      Object.keys(emptyAssistantContext()).length,
    );
    ready?.(AI);
    await settle();
    expect(sent).toHaveLength(2);
  });

  it("answers two readies close together one after the other, sending each entry once", async () => {
    poppedOut.value = true;
    await settle();
    await sendEntryToAiWindow({ kind: "showAnswer", taskId: "t1" });
    ready?.(AI);
    ready?.(AI);
    ready?.(AI);
    await settle();
    expect(kinds()).toEqual(["context", "entry", "context"]);
  });

  it("asks a window it lost track of to report ready, on popping out", async () => {
    poppedOut.value = true;
    await settle();
    expect(sent).toEqual([{ kind: "hello" }]);
  });

  it("watches nothing and sends nothing while the assistant is docked", () => {
    state.routeName = "catalog";
    state.flowRunning = true;
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS * 5);
    expect(sent).toEqual([]);
  });

  it("sends nothing on popping out until the window reports ready", async () => {
    poppedOut.value = true;
    await settle();
    state.routeName = "catalog";
    settingsSaved?.();
    rekey?.({ from: 3, to: 8 });
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS * 3);
    expect(kinds()).toEqual([]);
    ready?.(AI);
    await settle();
    expect(kinds()).toEqual(["context"]);
    expect(last()).toMatchObject({ full: true, patch: { routeName: "catalog" } });
  });

  it("tells a window that opens nothing of an undo from before, and each one after", async () => {
    const step = (seq: number) => ({
      flowId: 3,
      action: "undo" as const,
      description: "AI diff: Adds 1 step.",
      seq,
    });
    state.historyStep = step(5);
    await popOutReady();
    expect((last().patch as AssistantContext).historyStep).toBeNull();
    state.historyStep = step(6);
    await settle();
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    await settle();
    expect(last()).toMatchObject({ full: false, patch: { historyStep: { seq: 6 } } });
  });

  it("tells the window of each of two undos made close together", async () => {
    const step = (seq: number, description: string) => ({
      flowId: 3,
      action: "undo" as const,
      description,
      seq,
    });
    await popOutReady();
    state.flowRunning = true;
    state.historyStep = step(1, "AI diff: Adds 1 step.");
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS / 2);
    state.historyStep = step(2, "Move node");
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    await settle();

    expect(sent.slice(1).map((body) => body.patch)).toEqual([
      { historyStep: step(1, "AI diff: Adds 1 step.") },
      { historyStep: step(2, "Move node") },
      { flowRunning: true },
    ]);
  });

  it("sends a snapshot on ready, then debounced patches of the fields that moved", async () => {
    await popOutReady();
    expect(kinds()).toEqual(["context"]);
    expect(last().full).toBe(true);

    state.routeName = "catalog";
    state.query = { tab: "catalog" };
    state.flowRunning = false;
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS - 1);
    expect(sent).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(last()).toEqual({
      kind: "context",
      full: false,
      patch: { routeName: "catalog", query: { tab: "catalog" } },
    });

    state.query = { tab: "catalog" };
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    expect(sent).toHaveLength(2);

    poppedOut.value = false;
    await settle();
    state.routeName = "designer";
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    expect(sent).toHaveLength(2);
  });

  it("sends nothing when a node is dragged on the canvas", async () => {
    await popOutReady();
    const before = sent.length;
    canvas[0].position.x = 400;
    canvas[1].position = { x: 50, y: 50 };
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS * 3);
    expect(sent).toHaveLength(before);
    canvas[1].label = "Sums";
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    expect(last()).toMatchObject({ kind: "context", full: false });
    expect(Object.keys(last().patch as object)).toEqual(["nodes"]);
  });

  it("runs the AI window's command, sends what it changed, then acks it", async () => {
    await popOutReady();
    run.mockImplementation(async () => {
      state.routeName = "catalog";
    });
    command?.({
      ref: AI,
      message: commandMessage("c-1", { type: "openCatalogTable", tableId: 5 }),
    });
    await settle();
    expect(run).toHaveBeenCalledExactlyOnceWith({ type: "openCatalogTable", tableId: 5 });
    expect(sent.slice(-2)).toEqual([
      { kind: "context", full: false, patch: { routeName: "catalog" } },
      { kind: "ack", id: "c-1", ok: true },
    ]);
  });

  it("acks a refused command with a short error, and one it does not know as refused", async () => {
    run.mockRejectedValueOnce(new Error("That step is no longer in the flow."));
    command?.({ ref: AI, message: commandMessage("c-2", { type: "reloadFlow", flowId: 3 }) });
    await settle();
    expect(last()).toEqual({
      kind: "ack",
      id: "c-2",
      ok: false,
      error: "That step is no longer in the flow.",
    });
    command?.({
      ref: AI,
      message: { type: "assistant.command", id: "c-3", command: { type: "x" } },
    });
    await settle();
    expect(last()).toMatchObject({ kind: "ack", id: "c-3", ok: false });
    expect(run).toHaveBeenCalledOnce();
  });

  it("answers a call on the Node Designer's draft, the draft's context sent first", async () => {
    await popOutReady();
    sent = [];
    nodeDraft.apply = vi.fn(async () => {
      state.nodeDraft = {
        draftId: 4,
        name: "Trim",
        sourceFile: null,
        dirty: true,
        controls: 1,
        undoable: true,
      };
      return true;
    });
    const change = { entryId: 7, draftId: 4, candidate: {}, sentJson: "{}", review: null };
    command?.({
      ref: AI,
      message: draftCallMessage("d-1", { op: "apply", change: change as never }),
    });
    await settle();
    expect(nodeDraft.apply).toHaveBeenCalledWith(change);
    expect(sent).toEqual([
      { kind: "context", full: false, patch: { nodeDraft: state.nodeDraft } },
      { kind: "draft", id: "d-1", result: true },
    ]);
  });

  it("answers null for a draft call that answers nothing, and acks a failed or unknown one", async () => {
    await popOutReady();
    command?.({ ref: AI, message: draftCallMessage("d-2", { op: "forget" }) });
    await settle();
    expect(last()).toEqual({ kind: "draft", id: "d-2", result: null });
    nodeDraft.copy = async () => {
      throw new Error("That node is gone.");
    };
    command?.({
      ref: AI,
      message: draftCallMessage("d-3", { op: "copy", fileName: "a.py", name: "A copy" }),
    });
    await settle();
    expect(last()).toEqual({ kind: "ack", id: "d-3", ok: false, error: "That node is gone." });
    command?.({ ref: AI, message: { type: "assistant.draft", id: "d-4", call: { op: "x" } } });
    await settle();
    expect(last()).toMatchObject({ kind: "ack", id: "d-4", ok: false });
  });

  it("ignores a command from any window but the AI window, and a malformed one", async () => {
    const message = commandMessage("c-4", { type: "openFlow", flowId: 3 });
    command?.({ ref: { kind: "notebook", flowId: 3 }, message });
    command?.({ ref: AI, message: { type: "assistant.command", command: { type: "openFlow" } } });
    command?.({ ref: AI, message: { type: "selection" } });
    await settle();
    expect(run).not.toHaveBeenCalled();
    expect(sent).toEqual([]);
  });

  it("passes a Save As on while the assistant is popped out", async () => {
    rekey?.({ from: 3, to: 8 });
    expect(sent).toEqual([]);
    await popOutReady();
    rekey?.({ from: 3, to: 8 });
    expect(last()).toEqual({ kind: "rekeyed", from: 3, to: 8 });
  });

  it("passes on a Save As made in this window, once, whichever way it is heard of first", async () => {
    sendRekeyToAiWindow({ from: 3, to: 8 });
    expect(sent).toEqual([]);
    await popOutReady();
    sent = [];
    sendRekeyToAiWindow({ from: 3, to: 8 });
    rekey?.({ from: 3, to: 8 });
    await settle();
    expect(sent).toEqual([{ kind: "rekeyed", from: 3, to: 8 }]);
    rekey?.({ from: 8, to: 9 });
    sendRekeyToAiWindow({ from: 8, to: 9 });
    await settle();
    expect(sent.slice(1)).toEqual([{ kind: "rekeyed", from: 8, to: 9 }]);
  });

  it("hands over the conversation as a Save As left it when the window is not ready yet", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    assistant.exportState = () => ({ version: 1, held: "moved" });
    sendRekeyToAiWindow({ from: 3, to: 8 });
    await settle();
    expect(kinds()).toEqual([]);
    ready?.(AI);
    await settle();
    expect(sent.filter((body) => body.kind === "handoff")).toEqual([
      { kind: "handoff", state: { version: 1, held: "moved" } },
    ]);
    expect(kinds()).not.toContain("rekeyed");
  });

  it("parks the stores exactly while popped out, however it came out, and takes them back", () => {
    expect(log).toEqual([]);
    poppedOut.value = true;
    expect(log).toEqual(["park"]);
    poppedOut.value = false;
    expect(log).toEqual(["park", "unpark", "takeBack"]);
    expect(takenBack).toEqual([
      { state: null, final: false, busy: null, discard: false, delivered: [] },
    ]);
  });

  it("hands the window the conversation once, after the full context its ready gets", async () => {
    holdAssistantHandoff();
    expect(sent).toEqual([]);
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    ready?.(AI);
    await settle();
    const handoffs = sent.filter((body) => body.kind === "handoff");
    expect(handoffs).toEqual([{ kind: "handoff", state: { version: 1, held: "main" } }]);
    const full = sent.filter((body) => body.kind === "context" && body.full);
    expect(full[full.length - 1].handoff).toBe(true);
    expect(sent.indexOf(full[full.length - 1])).toBeLessThan(sent.indexOf(handoffs[0]));
    ready?.(AI);
    await settle();
    expect(sent.filter((body) => body.kind === "handoff")).toHaveLength(1);
    expect(last()).toMatchObject({ kind: "context", full: true, handoff: false });
  });

  it("keeps the conversation for the next ready when it could not be handed over", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    let fail = true;
    stop();
    stop = startAssistantBridge({
      host: { context: state, run, onFlowRekeyed: () => () => undefined, nodeDraft },
      poppedOut: () => poppedOut.value === true,
      assistant,
      endPopOut: () => undefined,
      onSignedOut: () => () => undefined,
      transport: {
        post: async (message: AssistantMessage) => {
          if (fail && message.body.kind === "handoff") throw new Error("no window");
          sent.push(message.body);
        },
        onReady: async (handler) => {
          ready = handler;
          return () => (ready = null);
        },
        onCommand: async () => () => undefined,
      },
    });
    holdAssistantHandoff();
    await settle();
    ready?.(AI);
    await settle();
    expect(sent.filter((body) => body.kind === "handoff")).toHaveLength(0);
    fail = false;
    ready?.(AI);
    await settle();
    expect(sent.filter((body) => body.kind === "handoff")).toHaveLength(1);
  });

  const fromAi = (message: ToMainWindow) =>
    command?.({ ref: AI, message: mainWindowMessage(message) });

  it("mirrors the AI window's state while out and acks it; refuses it while docked or malformed", async () => {
    fromAi({ kind: "assistant.state", id: "s-0", state: { version: 1 }, final: false });
    await settle();
    expect(last()).toMatchObject({ kind: "ack", id: "s-0", ok: false });
    poppedOut.value = true;
    await settle();
    fromAi({ kind: "assistant.state", id: "s-1", state: { version: 1, n: 1 }, final: false });
    await settle();
    expect(log).toContain('mirror:{"version":1,"n":1}');
    expect(sent).toContainEqual({ kind: "ack", id: "s-1", ok: true });
    mirrorOk = false;
    fromAi({ kind: "assistant.state", id: "s-2", state: { version: 9 }, final: true });
    await settle();
    expect(last()).toMatchObject({ kind: "ack", id: "s-2", ok: false });
    poppedOut.value = false;
    expect(takenBack).toEqual([
      { state: { version: 1, n: 1 }, final: false, busy: null, discard: false, delivered: [] },
    ]);
  });

  it("takes back the last state as docked back when it came as the final one", async () => {
    poppedOut.value = true;
    fromAi({ kind: "assistant.busy", busy: "reply" });
    fromAi({ kind: "assistant.busy", busy: null });
    fromAi({ kind: "assistant.state", id: "s-3", state: { version: 1 }, final: true });
    await settle();
    poppedOut.value = false;
    expect(takenBack).toEqual([
      { state: { version: 1 }, final: true, busy: null, discard: false, delivered: [] },
    ]);
  });

  it("knows a response was in flight when the window went, and says so to this window meanwhile", () => {
    poppedOut.value = true;
    fromAi({ kind: "assistant.busy", busy: "agent" });
    expect(remoteBusy[remoteBusy.length - 1]).toBe(true);
    poppedOut.value = false;
    expect(remoteBusy[remoteBusy.length - 1]).toBe(false);
    expect(takenBack[0]).toMatchObject({ state: null, final: false, busy: "agent" });
    poppedOut.value = true;
    poppedOut.value = false;
    expect(takenBack[1].busy).toBeNull();
  });

  it("ignores the AI window's state, busy and settings from any other window", async () => {
    poppedOut.value = true;
    const message = mainWindowMessage({ kind: "assistant.settings" });
    command?.({ ref: { kind: "notebook", flowId: 3 }, message });
    command?.({
      ref: { kind: "table", flowId: 3 },
      message: mainWindowMessage({ kind: "assistant.state", id: "x", state: {}, final: true }),
    });
    await settle();
    expect(log).toEqual(["park"]);
  });

  it("tells the other window when AI settings change, and reads them again when it says so", async () => {
    settingsSaved?.();
    expect(sent).toEqual([]);
    await popOutReady();
    settingsSaved?.();
    await settle();
    expect(last()).toEqual({ kind: "settings" });
    fromAi({ kind: "assistant.settings" });
    expect(log).toContain("settings");
  });

  it("closes the window and unparks before the session's stores reset, taking nothing back", () => {
    signedOut?.();
    expect(log).toEqual([]);
    poppedOut.value = true;
    signedOut?.();
    expect(log).toEqual(["park", "end", "unpark", "takeBack"]);
    expect(takenBack).toEqual([
      { state: null, final: false, busy: null, discard: true, delivered: [] },
    ]);
  });

  const entry = (taskId: string): AssistantEntry => ({ kind: "showAnswer", taskId });
  const sentEntries = () => sent.filter((body) => body.kind === "entry").map((body) => body.entry);

  it("holds a page's entries until the window is ready, then sends them after the handoff, in order", async () => {
    await expect(sendEntryToAiWindow(entry("t0"))).rejects.toThrow("not in its own window");
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    await sendEntryToAiWindow(entry("t1"));
    await sendEntryToAiWindow(entry("t2"));
    expect(kinds()).toEqual([]);
    ready?.(AI);
    await settle();
    expect(kinds()).toEqual(["context", "handoff", "entry", "entry"]);
    expect(sentEntries()).toEqual([entry("t1"), entry("t2")]);
    await sendEntryToAiWindow(entry("t3"));
    await settle();
    expect(last()).toEqual({ kind: "entry", entry: entry("t3") });
    ready?.(AI);
    await settle();
    expect(sentEntries()).toHaveLength(3);
  });

  it("keeps held entries for the next ready when the handoff could not go", async () => {
    stop();
    let fail = true;
    stop = startAssistantBridge({
      host: { context: state, run, onFlowRekeyed: () => () => undefined, nodeDraft },
      poppedOut: () => poppedOut.value === true,
      assistant,
      endPopOut: () => undefined,
      onSignedOut: () => () => undefined,
      transport: {
        post: async (message: AssistantMessage) => {
          if (fail && message.body.kind === "handoff") throw new Error("not yet");
          sent.push(message.body);
        },
        onReady: async (handler) => {
          ready = handler;
          return () => (ready = null);
        },
        onCommand: async () => () => undefined,
      },
    });
    await settle();
    poppedOut.value = true;
    holdAssistantHandoff();
    await sendEntryToAiWindow(entry("t1"));
    ready?.(AI);
    await settle();
    expect(sentEntries()).toEqual([]);
    fail = false;
    ready?.(AI);
    await settle();
    expect(kinds().slice(-2)).toEqual(["handoff", "entry"]);
  });

  it("runs here the entries a window that never got ready did not take, after taking back", async () => {
    poppedOut.value = true;
    await settle();
    await sendEntryToAiWindow(entry("t1"));
    poppedOut.value = false;
    await settle();
    expect(kinds()).toEqual([]);
    expect(takenBack).toHaveLength(1);
    expect(ranHere).toEqual([entry("t1")]);
  });

  it("clears a held handoff once the window sends a state, so held entries go", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    await sendEntryToAiWindow(entry("t1"));
    fromAi({ kind: "assistant.state", id: "s-9", state: { version: 1 }, final: false });
    await settle();
    expect(kinds()).toEqual(["ack", "context", "entry"]);
    expect(last()).toMatchObject({ kind: "entry" });
  });

  it("drops held entries when the session ends", async () => {
    poppedOut.value = true;
    await settle();
    await sendEntryToAiWindow(entry("t1"));
    signedOut?.();
    await settle();
    expect(ranHere).toEqual([]);
  });

  const undo = (seq: number, flowId = 3): HistoryStep => ({
    flowId,
    action: "undo",
    description: `AI diff: ${seq}`,
    seq,
  });
  const sentSteps = () =>
    sent
      .map((body) =>
        body.kind === "context" ? (body.patch as AssistantContext).historyStep : null,
      )
      .filter((step) => step != null);

  it("holds undos until the window has its conversation, then sends each once, in order, before entries", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    await sendEntryToAiWindow(entry("t1"));
    state.historyStep = undo(1);
    state.historyStep = undo(2);
    await settle();
    expect(kinds()).toEqual([]);
    ready?.(AI);
    // Pressed while the handoff is on its way: it would be overwritten if it went ahead of it.
    state.historyStep = undo(3);
    await settle();
    await settle();
    expect(kinds()).toEqual(["context", "handoff", "context", "context", "context", "entry"]);
    expect(sentSteps()).toEqual([undo(1), undo(2), undo(3)]);
    ready?.(AI);
    await settle();
    expect(sentSteps()).toHaveLength(3);
  });

  it("names the flow of a held undo as a Save As left it", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    state.historyStep = undo(1);
    state.historyStep = undo(2, 5);
    sendRekeyToAiWindow({ from: 3, to: 8 });
    ready?.(AI);
    await settle();
    expect(sentSteps()).toEqual([undo(1, 8), undo(2, 5)]);
  });

  it("marks here, after taking back, an undo a window that never got ready did not take", async () => {
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    state.historyStep = undo(1);
    poppedOut.value = false;
    // This window has the conversation again and marks its own undos.
    state.historyStep = undo(2);
    await settle();
    expect(markedHere).toEqual([undo(1)]);
    expect(log.slice(-3)).toEqual(["unpark", "takeBack", "step"]);

    // The next window gets the conversation with that undo in it, so nothing is told again.
    await popOutReady();
    expect(sentSteps()).toEqual([]);
    poppedOut.value = false;
    expect(markedHere).toHaveLength(1);
  });

  it("takes back every undo sent to the window as delivered, which the window's chat is checked for", async () => {
    await popOutReady();
    state.historyStep = undo(1);
    await settle();
    fromAi({ kind: "assistant.state", id: "s-1", state: { version: 1 }, final: true });
    state.historyStep = undo(2);
    await settle();
    poppedOut.value = false;
    expect(takenBack[0].delivered).toEqual([undo(1), undo(2)]);
    expect(markedHere).toEqual([]);
  });

  it("sends undos whose post failed again on the next ready, before later ones", async () => {
    await popOutReady();
    postFails = true;
    state.historyStep = undo(1);
    state.historyStep = undo(2);
    await settle();
    postFails = false;
    expect(sentSteps()).toEqual([]);
    ready?.(AI);
    state.historyStep = undo(3);
    await settle();
    expect(sentSteps()).toEqual([undo(1), undo(2), undo(3)]);
  });

  it("sends an undo whose post failed again once the window sends a state", async () => {
    await popOutReady();
    postFails = true;
    state.historyStep = undo(1);
    await settle();
    postFails = false;
    fromAi({ kind: "assistant.state", id: "s-1", state: { version: 1 }, final: false });
    await settle();
    expect(sentSteps()).toEqual([undo(1)]);
  });

  it("keeps the order pressed when two posts fail the other way round", async () => {
    await popOutReady();
    const fail: Array<() => void> = [];
    holdPost = () => new Promise((_, reject) => fail.push(() => reject(new Error("no window"))));
    state.historyStep = undo(1);
    state.historyStep = undo(2);
    await settle();
    fail[1]();
    await settle();
    fail[0]();
    await settle();
    holdPost = null;
    ready?.(AI);
    await settle();
    expect(sentSteps()).toEqual([undo(1), undo(2)]);
  });

  it("holds an undo pressed while the handoff is still going out", async () => {
    let arrive = (): void => undefined;
    const tried: unknown[] = [];
    holdPost = (body) => {
      tried.push(body.kind);
      if (body.kind !== "handoff") return undefined;
      return new Promise<void>((resolve) => (arrive = resolve));
    };
    poppedOut.value = true;
    holdAssistantHandoff();
    await settle();
    ready?.(AI);
    await settle();
    state.historyStep = undo(1);
    await settle();
    expect(tried.at(-1)).toBe("handoff");
    arrive();
    await settle();
    expect(kinds().slice(-2)).toEqual(["handoff", "context"]);
    expect(sentSteps()).toEqual([undo(1)]);
  });

  it("drops held undos when the session ends", async () => {
    poppedOut.value = true;
    await settle();
    state.historyStep = undo(1);
    signedOut?.();
    expect(markedHere).toEqual([]);
    await popOutReady();
    expect(sentSteps()).toEqual([]);
  });

  it("needs a new ready after the window went", async () => {
    await popOutReady();
    poppedOut.value = false;
    await settle();
    const count = sent.length;
    poppedOut.value = true;
    await settle();
    state.routeName = "catalog";
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS * 2);
    await sendEntryToAiWindow(entry("t9"));
    expect(sent.slice(count)).toEqual([{ kind: "hello" }]);
  });

  it("stops listening when stopped", async () => {
    poppedOut.value = true;
    await settle();
    stop();
    expect(sendEntryToAiWindow(entry("t1"))).toBeNull();
    expect(ready).toBeNull();
    expect(command).toBeNull();
    expect(rekey).toBeNull();
    const count = sent.length;
    state.routeName = "home";
    vi.advanceTimersByTime(PATCH_DEBOUNCE_MS);
    expect(sent).toHaveLength(count);
  });
});
