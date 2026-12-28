/**
 * The main window's side of the AI window bridge: context and queued page entries go once it
 * reports ready, its commands run here, and this window's assistant stores stay parked meanwhile.
 */
import { effectScope, watch, type EffectScope } from "vue";
import { desktop, type PopoutCommandEvent, type PopoutRef } from "../../../../lib/desktop";
import { FLOWLESS_FLOW_ID, type AssistantMessage } from "../../../../lib/popoutWindow";
import authService from "../../../services/auth.service";
import { useEditorStore } from "../../../stores/editor-store";
import type { HistoryStep } from "../../../views/DesignerView/historyStep";
import type { BusyKind } from "../assistantBusy";
import type { AssistantEntry } from "../assistantEntries";
import {
  aiWindowMessage,
  CONTEXT_KEYS,
  fieldJson,
  readToMainWindow,
  shortError,
  type ContextPatch,
  type ToAiWindow,
  type ToMainWindow,
  type ToMainWindowKind,
} from "./bridge";
import { assistantHost } from "./index";
import { mainAssistant, type MainAssistant } from "./mainAssistant";
import { runNodeDraftCall } from "./nodeDraftWire";
import type { AssistantContext, AssistantHost, FlowRekey } from "./types";

export const PATCH_DEBOUNCE_MS = 120;

export interface MainBridgeTransport {
  /** Sends to the AI window; rejects when there is none. */
  post(message: AssistantMessage): Promise<void>;
  onReady(handler: (popout: PopoutRef) => void): Promise<() => void>;
  onCommand(handler: (event: PopoutCommandEvent) => void): Promise<() => void>;
}

export interface MainBridgeOptions {
  host: AssistantHost;
  transport: MainBridgeTransport;
  /** Whether the assistant is in its own window now. */
  poppedOut: () => boolean;
  assistant: MainAssistant;
  /** Closes the AI window from here and clears its mark at once. */
  endPopOut(): void;
  /** Calls back when this window's session ends (a sign-out); returns the stop. */
  onSignedOut(handler: () => void): () => void;
  debounceMs?: number;
}

let holdHandoff: (() => void) | null = null;
let entryRoute: ((entry: AssistantEntry) => Promise<void>) | null = null;
let rekeyRoute: ((move: FlowRekey) => void) | null = null;

/** The pop out from this window, once the AI window opened: the conversation it is handed on ready. */
export const holdAssistantHandoff = (): void => holdHandoff?.();

/** Sends a page's entry to the AI window once it is ready; null when no bridge runs here. */
export const sendEntryToAiWindow = (entry: AssistantEntry): Promise<void> | null =>
  entryRoute ? entryRoute(entry) : null;

/** Tells the AI window of a Save As made in this window, once this window's stores moved their ids. */
export const sendRekeyToAiWindow = (move: FlowRekey): void => rekeyRoute?.(move);

type Key = keyof AssistantContext;

/** Starts the bridge; the returned function stops it. */
export function startAssistantBridge(options: MainBridgeOptions): () => void {
  const { host, transport, assistant } = options;
  const debounceMs = options.debounceMs ?? PATCH_DEBOUNCE_MS;
  const sent = new Map<Key, string>();
  const pending = new Set<Key>();
  let timer: ReturnType<typeof setTimeout> | null = null;
  let watching: EffectScope | null = null;
  let stopped = false;
  const offs: Array<() => void> = [];

  // The conversation the AI window is handed on its ready, set by this window's pop out only.
  let handoff: Record<string, unknown> | null = null;
  let parked = false;
  let mirrored: { state: Record<string, unknown>; final: boolean } | null = null;
  let remoteBusy: BusyKind | null = null;
  let sessionEnded = false;
  // Whether the AI window listens; it reported ready since it was last popped out.
  let ready = false;
  // Entries waiting for the window to be ready and handed its conversation.
  let entries: AssistantEntry[] = [];
  // Undos and redos waiting for the same, and those sent to it since it was popped out.
  let steps: HistoryStep[] = [];
  let delivered: HistoryStep[] = [];
  let pumping = false;
  let wantReady = false;
  let wantWaiting = false;
  // The last Save As the window was told of, which the change feed may report again.
  let toldRekey: string | null = null;

  const post = (message: ToAiWindow): Promise<void> => transport.post(aiWindowMessage(message));
  const send = (message: ToAiWindow): void => {
    void post(message).catch((error) =>
      console.warn("[assistant] not delivered to the AI window:", error),
    );
  };

  const setRemoteBusy = (busy: BusyKind | null): void => {
    remoteBusy = busy;
    assistant.setRemoteBusy(busy !== null);
  };

  const clearTimer = (): void => {
    if (timer) clearTimeout(timer);
    timer = null;
  };

  const snapshot = (): ToAiWindow => {
    clearTimer();
    pending.clear();
    const patch: Record<string, unknown> = {};
    for (const key of CONTEXT_KEYS) {
      const json = fieldJson(host.context[key]);
      sent.set(key, json);
      patch[key] = JSON.parse(json);
    }
    // A step from before the window opened is no news to it, and would be marked as if it just ran.
    patch.historyStep = null;
    return { kind: "context", full: true, patch: patch as ContextPatch, handoff: handoff !== null };
  };
  const sendSnapshot = (): void => send(snapshot());

  /**
   * Posts one undo or redo; false when it failed, and then it waits again, in the order pressed. It
   * counts as sent before the post settles, since the window may take it, and go, before that.
   */
  const postStep = async (step: HistoryStep): Promise<boolean> => {
    const waiting = steps;
    delivered.push(step);
    try {
      await post({ kind: "context", full: false, patch: { historyStep: { ...step } } });
      return true;
    } catch (error) {
      console.warn("[assistant] not delivered to the AI window:", error);
    }
    // Another list means the assistant came back meanwhile, and this window marked the step.
    if (steps === waiting) {
      delivered = delivered.filter((other) => other !== step);
      steps.push(step);
      steps.sort((a, b) => a.seq - b.seq);
    }
    return false;
  };

  /**
   * Posts what waits, in order; one that fails stays first for the next ready. The undos and redos go
   * first: they were made on the conversation as it is before an entry adds to it.
   */
  const sendWaiting = async (): Promise<void> => {
    while ((steps.length > 0 || entries.length > 0) && ready && handoff === null) {
      const step = steps.shift();
      if (step) {
        if (!(await postStep(step))) return;
        continue;
      }
      const entry = entries[0];
      try {
        await post({ kind: "entry", entry });
      } catch (error) {
        console.warn("[assistant] not delivered to the AI window:", error);
        return;
      }
      if (entries[0] === entry) entries.shift();
    }
  };

  /** The window listens: every field, then the conversation it was promised, once, then what waited. */
  const answerReady = async (): Promise<void> => {
    ready = true;
    try {
      await post(snapshot());
    } catch (error) {
      console.warn("[assistant] not delivered to the AI window:", error);
      return;
    }
    const state = handoff;
    if (state !== null) {
      handoff = null;
      try {
        await post({ kind: "handoff", state });
      } catch (error) {
        handoff ??= state;
        console.warn("[assistant] the conversation was not handed to the AI window:", error);
        return;
      }
    }
    await sendWaiting();
  };

  /** Answers readies and sends what waits one run at a time; a request made meanwhile runs after it. */
  const pump = async (): Promise<void> => {
    if (pumping) return;
    pumping = true;
    try {
      while (!stopped && (wantReady || wantWaiting)) {
        if (wantReady) {
          wantReady = false;
          wantWaiting = false;
          await answerReady();
        } else {
          wantWaiting = false;
          await sendWaiting();
        }
      }
    } finally {
      pumping = false;
    }
  };

  const requestReady = (): void => {
    wantReady = true;
    void pump();
  };

  /** A page's entry: queued, and sent at once when the window is ready and holds its conversation. */
  const routeEntry = async (entry: AssistantEntry): Promise<void> => {
    if (!options.poppedOut()) throw new Error("The assistant is not in its own window.");
    entries.push(entry);
    wantWaiting = true;
    void pump();
  };

  /** Parked exactly while popped out; coming back takes the AI window's last state. */
  const followPoppedOut = (out: boolean): void => {
    if (out === parked) return;
    parked = out;
    if (out) {
      mirrored = null;
      setRemoteBusy(null);
      sessionEnded = false;
      assistant.setParked(true);
      return;
    }
    handoff = null;
    ready = false;
    wantReady = false;
    wantWaiting = false;
    toldRekey = null;
    const back = {
      state: mirrored?.state ?? null,
      final: mirrored?.final ?? false,
      busy: remoteBusy,
      discard: sessionEnded,
      delivered,
    };
    const undelivered = sessionEnded ? [] : entries;
    entries = [];
    // Never sent, so no state or stored chat has them: marked here once the conversation is back.
    const unsent = sessionEnded ? [] : steps;
    steps = [];
    delivered = [];
    mirrored = null;
    setRemoteBusy(null);
    sessionEnded = false;
    assistant.setParked(false);
    assistant.takeBack(back);
    for (const step of unsent) assistant.noteHistoryStep(step);
    for (const entry of undelivered) {
      void assistant
        .runEntry(entry)
        .catch((error) => console.error("[assistant] the page's request failed:", error));
    }
  };

  const flush = (): void => {
    clearTimer();
    if (!ready) pending.clear();
    if (pending.size === 0) return;
    const patch: Record<string, unknown> = {};
    for (const key of pending) {
      const json = fieldJson(host.context[key]);
      if (sent.get(key) === json) continue;
      sent.set(key, json);
      patch[key] = JSON.parse(json);
    }
    pending.clear();
    if (Object.keys(patch).length > 0) send({ kind: "context", full: false, patch });
  };

  /**
   * An undo or redo goes at once and alone, so the next one never takes its place in a patch. Until
   * the window is ready and holds its conversation it waits: a handoff would overwrite its mark.
   */
  const sendHistoryStep = (): void => {
    const step = host.context.historyStep;
    if (!parked || step === null) return;
    const plain = JSON.parse(fieldJson(step)) as HistoryStep;
    if (ready && handoff === null && !pumping && steps.length === 0) {
      void postStep(plain);
      return;
    }
    steps.push(plain);
    wantWaiting = true;
    void pump();
  };

  const schedule = (key: Key): void => {
    if (key === "historyStep") {
      sendHistoryStep();
      return;
    }
    pending.add(key);
    if (!timer) timer = setTimeout(flush, debounceMs);
  };

  const startWatching = (): void => {
    if (watching) return;
    if (ready) sendSnapshot();
    else void post({ kind: "hello" }).catch(() => undefined);
    watching = effectScope(true);
    watching.run(() => {
      for (const key of CONTEXT_KEYS) {
        watch(
          () => host.context[key],
          () => schedule(key),
          { flush: "sync" },
        );
      }
    });
  };

  const stopWatching = (): void => {
    watching?.stop();
    watching = null;
    clearTimer();
    pending.clear();
  };

  const ack = (id: string, error: unknown | null): void => {
    send(
      error === null
        ? { kind: "ack", id, ok: true }
        : { kind: "ack", id, ok: false, error: shortError(error) },
    );
  };

  const HANDLERS: {
    [K in ToMainWindowKind]: (message: Extract<ToMainWindow, { kind: K }>) => void;
  } = {
    "assistant.state": ({ id, state, final }) => {
      if (!options.poppedOut()) {
        ack(id, "The assistant is not in its own window.");
        return;
      }
      if (!assistant.mirror(state)) {
        ack(id, "The assistant's state could not be read.");
        return;
      }
      mirrored = { state, final };
      ack(id, null);
      // It sent a state, so it started: a handoff still held here can no longer be taken.
      handoff = null;
      if (!ready) requestReady();
      else if (entries.length > 0 || steps.length > 0) {
        wantWaiting = true;
        void pump();
      }
    },
    "assistant.busy": ({ busy }) => {
      if (options.poppedOut()) setRemoteBusy(busy);
    },
    "assistant.settings": () => assistant.rehydrateSettings(),
    "assistant.draft": ({ id, call }) => {
      if (!call) {
        ack(id, "The app window does not know that request.");
        return;
      }
      // The context goes first, so the window reads the draft as the call left it.
      void runNodeDraftCall(host.nodeDraft, call).then(
        (result) => {
          flush();
          send({ kind: "draft", id, result: result ?? null });
        },
        (error: unknown) => {
          flush();
          ack(id, error);
        },
      );
    },
    "assistant.command": ({ id, command }) => {
      if (!command) {
        ack(id, "The app window does not know that command.");
        return;
      }
      void host.run(command).then(
        () => {
          flush();
          ack(id, null);
        },
        (error: unknown) => {
          flush();
          ack(id, error);
        },
      );
    },
  };

  const scope = effectScope(true);
  scope.run(() => {
    watch(options.poppedOut, followPoppedOut, { flush: "sync", immediate: true });
    watch(options.poppedOut, (out) => (out ? startWatching() : stopWatching()), {
      immediate: true,
    });
  });

  holdHandoff = () => {
    if (options.poppedOut()) handoff = assistant.exportState();
  };
  entryRoute = routeEntry;
  offs.push(() => {
    holdHandoff = null;
    if (entryRoute === routeEntry) entryRoute = null;
  });
  offs.push(
    assistant.onSettingsSaved(() => {
      if (options.poppedOut() && ready) send({ kind: "settings" });
    }),
  );
  // The session ends: the window goes and this one unparks before its stores reset.
  offs.push(
    options.onSignedOut(() => {
      if (!options.poppedOut()) return;
      sessionEnded = true;
      options.endPopOut();
    }),
  );

  /** A Save As, from the change feed or made in this window: told to the AI window once. */
  const tellRekeyed = ({ from, to }: FlowRekey): void => {
    if (!options.poppedOut()) return;
    // A conversation still held for the window is this window's own, exported before the move.
    if (handoff !== null) handoff = assistant.exportState();
    for (const step of steps) if (step.flowId === from) step.flowId = to;
    const move = `${from}:${to}`;
    if (!ready || toldRekey === move) return;
    toldRekey = move;
    flush();
    send({ kind: "rekeyed", from, to });
  };
  offs.push(host.onFlowRekeyed(tellRekeyed));
  rekeyRoute = tellRekeyed;
  offs.push(() => {
    if (rekeyRoute === tellRekeyed) rekeyRoute = null;
  });

  const keep = (subscription: Promise<() => void>): void => {
    void subscription.then((off) => (stopped ? off() : offs.push(off))).catch(() => undefined);
  };
  keep(
    transport.onReady((popout) => {
      if (popout.kind === "ai") requestReady();
    }),
  );
  keep(
    transport.onCommand(({ ref, message }) => {
      if (ref.kind !== "ai") return;
      const read = readToMainWindow(message);
      if (!read) return;
      (HANDLERS[read.kind] as (message: ToMainWindow) => void)(read);
    }),
  );

  return () => {
    if (stopped) return;
    stopped = true;
    stopWatching();
    scope.stop();
    for (const off of offs.splice(0)) off();
    if (parked) assistant.setParked(false);
  };
}

let installed = false;

/** Once per main window, from `AppLayout`: the bridge over the shell's or the browser's pop-out channel. */
export function installAssistantBridge(): void {
  if (installed) return;
  installed = true;
  const editorStore = useEditorStore();
  startAssistantBridge({
    host: assistantHost(),
    poppedOut: () => editorStore.isPoppedOut("ai", FLOWLESS_FLOW_ID),
    assistant: mainAssistant(),
    endPopOut: () => {
      editorStore.clearPoppedOut("ai", FLOWLESS_FLOW_ID);
      void desktop.closePopoutWindow("ai", FLOWLESS_FLOW_ID).catch(() => undefined);
    },
    onSignedOut: (handler) => authService.onSignedOut(handler),
    transport: {
      post: (message) => desktop.postToPopoutWindow("ai", FLOWLESS_FLOW_ID, message),
      onReady: (handler) => desktop.onPopoutWindowReady(handler),
      onCommand: (handler) => desktop.onPopoutCommand(handler),
    },
  });
}
