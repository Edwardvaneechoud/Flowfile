/**
 * The AI window's side of the conversation: the only writer while it exists. It takes no input before
 * it knows where it stands (the main window's first full context says whether the conversation it
 * held follows as a handoff, which it waits for a few seconds at most before it starts from its own
 * storage), keeps the main window's mirror at turn granularity (its state whenever it
 * settles, and on each full context, which is how a reloaded main window gets it back), tells it whether
 * a response is in flight, runs the work its pages start, follows AI settings changed there, and docks
 * back with a last state the main window acks.
 */
import { effectScope, readonly, ref, watch, type Ref } from "vue";
import type { PopoutCommand } from "../../../../lib/popoutWindow";
import { useAiAgentStore } from "../../../stores/ai-agent-store";
import { useAiDiffStore } from "../../../stores/ai-diff-store";
import { useAiSettingsStore } from "../../../stores/ai-settings-store";
import { useAiStore } from "../../../stores/ai-store";
import { useAssistantAskStore } from "../../../stores/assistant-ask-store";
import { setAssistantMoving, useAssistantWork, type BusyKind } from "../assistantBusy";
import { runAssistantEntry } from "../assistantDelivery";
import type { AssistantEntry } from "../assistantEntries";
import { exportAssistantState, importAssistantState } from "../assistantState";
import type { RemoteAssistantHost } from "./remoteHost";

/** How long a settled state waits for more changes before it goes to the main window. */
export const STATE_DEBOUNCE_MS = 500;
/** How long Dock back waits for the main window to ack the last state before it goes anyway. */
export const DOCK_BACK_ACK_MS = 2000;
/** How long an announced handoff is waited for before the window starts from its own storage. */
export const HANDOFF_WAIT_MS = 5000;

/** What `changes()` reads as while busy: nothing is traversed during a stream. */
const WHILE_BUSY = Symbol("busy");

/** The assistant's stores as the session reads and writes them. */
export interface AssistantWindowParts {
  busy: Readonly<Ref<boolean>>;
  /** What this window's own stores have in flight (`busy` also counts a move). */
  busyKind(): BusyKind | null;
  /** Set for the whole of a Dock back, so nothing starts meanwhile. */
  setMoving(on: boolean): void;
  exportState(): Record<string, unknown>;
  importState(state: unknown): boolean;
  /** Read in a deep watch: what moves when the diff, the agent, the asks, the send mode or the chat
   * trail change (a Clear or a removed message has no busy cycle to sync after). */
  changes(): unknown;
  rehydrateSettings(): void;
  onSettingsSaved(listener: () => void): () => void;
  runEntry(entry: AssistantEntry): Promise<unknown>;
}

export interface AssistantWindowOptions extends AssistantWindowParts {
  remote: RemoteAssistantHost;
  debounceMs?: number;
  ackWaitMs?: number;
  handoffWaitMs?: number;
}

export interface AssistantWindowSession {
  /** True once the window took the main window's conversation, or knew none was coming. */
  started: Readonly<Ref<boolean>>;
  /** Refused (false) while busy; else the last state, its ack awaited a moment, then `returnWindow`. */
  dockBack(returnWindow: () => Promise<void>): Promise<boolean>;
  stop(): void;
}

/** The real stores; call once the window's host is installed. */
export const assistantWindowParts = (busy: Readonly<Ref<boolean>>): AssistantWindowParts => {
  const chat = useAiStore();
  const agent = useAiAgentStore();
  const diff = useAiDiffStore();
  const ask = useAssistantAskStore();
  const settings = useAiSettingsStore();
  const work = useAssistantWork();
  return {
    busy,
    busyKind: () => work.value,
    setMoving: setAssistantMoving,
    exportState: () => exportAssistantState() as unknown as Record<string, unknown>,
    importState: importAssistantState,
    changes: () => [diff.$state, agent.$state, ask.$state, chat.mode, chat.messages],
    rehydrateSettings: () => settings.rehydrate(),
    onSettingsSaved: (listener) => settings.onSaved(listener),
    runEntry: runAssistantEntry,
  };
};

export function startAssistantWindow(options: AssistantWindowOptions): AssistantWindowSession {
  const { remote, busy } = options;
  const debounceMs = options.debounceMs ?? STATE_DEBOUNCE_MS;
  const ackWaitMs = options.ackWaitMs ?? DOCK_BACK_ACK_MS;
  const handoffWaitMs = options.handoffWaitMs ?? HANDOFF_WAIT_MS;
  let handoffTimer: ReturnType<typeof setTimeout> | null = null;
  const started = ref(false);
  // From the first full context: whether a handoff follows it; null before one came.
  let announced: boolean | null = null;
  let handedOver: Record<string, unknown> | null = null;
  let queued: AssistantEntry[] = [];
  let timer: ReturnType<typeof setTimeout> | null = null;

  const post = (message: PopoutCommand): void => {
    void remote
      .send(message)
      .catch((error) => console.warn("[assistant] not delivered to the app window:", error));
  };

  const clearTimer = (): void => {
    if (timer) clearTimeout(timer);
    timer = null;
  };

  /** This window's state to the main window, acked; never while busy unless it is the last. */
  const sync = (final = false): Promise<void> => {
    clearTimer();
    if (!started.value || (busy.value && !final)) return Promise.resolve();
    const message = { type: "assistant.state", state: options.exportState(), final };
    return remote
      .request(message)
      .catch((error) => console.warn("[assistant] the app window did not take the state:", error));
  };

  /** A state Dock back exported, sent whatever `busy` says (the move itself makes it busy). */
  const sendState = (state: Record<string, unknown>, final: boolean): Promise<void> => {
    clearTimer();
    if (!started.value) return Promise.resolve();
    return remote
      .request({ type: "assistant.state", state, final })
      .catch((error) => console.warn("[assistant] the app window did not take the state:", error));
  };

  const syncSoon = (): void => {
    if (!started.value || busy.value) return;
    clearTimer();
    timer = setTimeout(() => void sync(), debounceMs);
  };

  const run = (entry: AssistantEntry): void => {
    void options
      .runEntry(entry)
      .catch((error) => console.error("[assistant] the app window's request failed:", error));
  };

  const begin = (): void => {
    if (started.value || announced === null || (announced && handedOver === null)) return;
    if (handoffTimer) clearTimeout(handoffTimer);
    handoffTimer = null;
    if (handedOver !== null && !options.importState(handedOver)) {
      console.warn("[assistant] the app window's conversation could not be read; keeping this one");
    }
    handedOver = null;
    started.value = true;
    for (const entry of queued.splice(0)) run(entry);
  };

  const scope = effectScope(true);
  const offs: Array<() => void> = [];
  const busyNow = (): BusyKind | null => (busy.value ? (options.busyKind() ?? "other") : null);
  scope.run(() => {
    watch(busyNow, (now, before) => {
      post({ type: "assistant.busy", busy: now });
      if (now === null && before !== null) void sync();
    });
    // While busy the getter reads nothing; the one sync after it is the busy watch's.
    watch(
      () => (busy.value ? WHILE_BUSY : options.changes()),
      (_now, before) => {
        if (before !== WHILE_BUSY) syncSoon();
      },
      { deep: true },
    );
  });

  offs.push(
    remote.listen({
      full: (handoff) => {
        post({ type: "assistant.busy", busy: busyNow() });
        if (!started.value) {
          announced = handoff;
          begin();
          if (!started.value && !handoffTimer) {
            handoffTimer = setTimeout(() => {
              handoffTimer = null;
              if (started.value) return;
              console.warn("[assistant] the app window's conversation did not come; starting here");
              announced = false;
              begin();
              void sync();
            }, handoffWaitMs);
          }
        }
        void sync();
      },
      handoff: (state) => {
        if (started.value) return;
        handedOver = state;
        begin();
        void sync();
      },
      entry: (entry) => {
        if (started.value) run(entry);
        else queued.push(entry);
      },
      settings: () => options.rehydrateSettings(),
    }),
  );
  offs.push(options.onSettingsSaved(() => post({ type: "assistant.settings" })));

  /** The last state, then the window goes; refused while busy, and given up when work started while
   * the state went (an entry from the main window), the state then sent again as not the last.
   * Nothing new starts meanwhile. */
  const dockBack = async (returnWindow: () => Promise<void>): Promise<boolean> => {
    if (busy.value) return false;
    const last = options.exportState();
    options.setMoving(true);
    try {
      let waited: ReturnType<typeof setTimeout> | null = null;
      const giveUp = new Promise<void>((resolve) => (waited = setTimeout(resolve, ackWaitMs)));
      await Promise.race([sendState(last, true), giveUp]);
      if (waited) clearTimeout(waited);
      if (options.busyKind() !== null) {
        // The window stays, so the state just sent is not its last: the app window is told.
        void sendState(last, false);
        return false;
      }
      await returnWindow();
      return true;
    } finally {
      options.setMoving(false);
    }
  };

  const stop = (): void => {
    clearTimer();
    if (handoffTimer) clearTimeout(handoffTimer);
    handoffTimer = null;
    scope.stop();
    for (const off of offs.splice(0)) off();
    queued = [];
  };

  return { started: readonly(started), dockBack, stop };
}
