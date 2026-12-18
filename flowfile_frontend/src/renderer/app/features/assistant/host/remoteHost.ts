/**
 * The assistant host of the AI window: a mirror of what the main window shows, filled from its
 * snapshots and patches, and every command posted to it and settled by its ack. The rest of what the
 * main window says (a handoff, an entry, a settings change, whether a full context announces a
 * handoff) goes to the `events` the AI window's session listens with. The window may be
 * locked to the page it showed: the mirror then stays as it was (only a Save As moves its flow ids)
 * while the latest context is kept aside, applied on unlock, or when the locked flow was closed in the
 * main window and another flow is open there.
 */
import { reactive, readonly, ref, type Ref } from "vue";
import type { PopoutCommand, PopoutMessage } from "../../../../lib/popoutWindow";
import { emptyAssistantContext } from "./emptyContext";
import type { AssistantEntry } from "../assistantEntries";
import {
  commandMessage,
  readToAiWindow,
  type ContextPatch,
  type ToAiWindow,
  type ToAiWindowKind,
} from "./bridge";
import type { AssistantCommandType, AssistantContext, AssistantHost, FlowRekey } from "./types";

export const COMMAND_TIMEOUT_MS = 10_000;

/**
 * Where each command is carried out: `app` in the main window, which comes forward for it; `background`
 * in the main window, left where it is; `here` in the AI window itself.
 */
export const COMMAND_PLACE: Record<AssistantCommandType, "app" | "background" | "here"> = {
  openFlow: "app",
  showAnswerStep: "app",
  openAiSettings: "app",
  openCatalogTable: "app",
  openCatalogFlow: "app",
  openSemanticModel: "app",
  buildDashboard: "app",
  reloadFlow: "background",
  resetLayout: "background",
  setNodeDescription: "background",
  notify: "background",
  revealAssistant: "here",
};

/** Commands that change the page the assistant reads: a locked window follows again before sending
 * one, so its mirror shows the page the command leads to. */
const FOLLOWS: ReadonlySet<AssistantCommandType> = new Set(["openFlow", "showAnswerStep"]);

export interface RemoteHostOptions {
  /** Posts to the main window, bringing it forward when `focus`. */
  post(message: PopoutCommand, options: { focus: boolean }): Promise<void>;
  /** `revealAssistant`: the AI window shows itself. */
  focusSelf?(): void;
  /** The main window's `hello`: this window reports ready to it again. */
  reportReady?(): void;
  timeoutMs?: number;
  newId?(): string;
}

/** What the AI window's session hears of the main window beyond the context. */
export interface RemoteHostEvents {
  /** A full context arrived; `handoff` says whether the main window's conversation follows it. */
  full(handoff: boolean): void;
  handoff(state: Record<string, unknown>): void;
  entry(entry: AssistantEntry): void;
  settings(): void;
}

export interface RemoteAssistantHost {
  host: AssistantHost;
  /** Posts a message the main window acks; settles with the ack, or refused after the time limit. */
  request(message: PopoutCommand, options?: { focus?: boolean }): Promise<void>;
  /** Posts a message the main window does not answer. */
  send(message: PopoutCommand): Promise<void>;
  /** Listens for what `RemoteHostEvents` names; returns the stop. One listener at a time. */
  listen(events: RemoteHostEvents): () => void;
  /** A message from the main window; anything not the assistant's is ignored. */
  receive(message: PopoutMessage): void;
  /** True once a full snapshot arrived. */
  connected: Readonly<Ref<boolean>>;
  /** True while the mirror stays on the page it showed when locked. */
  locked: Readonly<Ref<boolean>>;
  setLocked(locked: boolean): void;
  /** Settles every command still waiting, as refused. */
  dispose(): void;
}

let seq = 0;
const defaultId = (): string => `${Date.now().toString(36)}-${(++seq).toString(36)}`;

const json = (value: unknown): string => JSON.stringify(value ?? null);

export function createRemoteAssistantHost(options: RemoteHostOptions): RemoteAssistantHost {
  const timeoutMs = options.timeoutMs ?? COMMAND_TIMEOUT_MS;
  const newId = options.newId ?? defaultId;
  const mirror = reactive(emptyAssistantContext()) as AssistantContext;
  const latest: AssistantContext = emptyAssistantContext();
  const connected = ref(false);
  const locked = ref(false);
  let lockedFlowId: number | null = null;
  let lockedClosedFlows = 0;
  const rekeyListeners = new Set<(move: FlowRekey) => void>();
  let events: RemoteHostEvents | null = null;
  const waiting = new Map<
    string,
    { resolve: () => void; reject: (error: Error) => void; timer: ReturnType<typeof setTimeout> }
  >();

  /** Writes the fields that changed into the mirror, so a field that did not move triggers nothing. */
  const writeMirror = (fields: ContextPatch): void => {
    const target = mirror as unknown as Record<string, unknown>;
    for (const [key, value] of Object.entries(fields)) {
      if (json(target[key]) !== json(value)) target[key] = value;
    }
  };

  const unlock = (): void => {
    locked.value = false;
    lockedFlowId = null;
    writeMirror(latest);
  };

  /** The locked flow was closed in the main window, which shows another flow now. */
  const lockedFlowClosed = (): boolean =>
    lockedFlowId !== null &&
    latest.flowId !== lockedFlowId &&
    latest.closedFlows !== lockedClosedFlows &&
    latest.closedFlowId === lockedFlowId;

  const rekeyMirror = ({ from, to }: FlowRekey): void => {
    if (lockedFlowId === from) lockedFlowId = to;
    if (mirror.flowId === from) mirror.flowId = to;
    if (mirror.designerFlowId === from) mirror.designerFlowId = to;
    if (mirror.lastRun?.flowId === from) mirror.lastRun = { ...mirror.lastRun, flowId: to };
  };

  const HANDLERS: { [K in ToAiWindowKind]: (message: Extract<ToAiWindow, { kind: K }>) => void } = {
    context: (message) => {
      Object.assign(latest, message.patch);
      if (message.full) connected.value = true;
      if (!locked.value) writeMirror(message.patch);
      else if (lockedFlowClosed()) unlock();
      if (message.full) events?.full(message.handoff);
    },
    handoff: ({ state }) => events?.handoff(state),
    entry: ({ entry }) => events?.entry(entry),
    settings: () => events?.settings(),
    hello: () => options.reportReady?.(),
    rekeyed: (move) => {
      if (locked.value) rekeyMirror(move);
      for (const listener of [...rekeyListeners]) listener({ from: move.from, to: move.to });
    },
    ack: ({ id, ok, error }) => {
      const entry = waiting.get(id);
      if (!entry) return;
      waiting.delete(id);
      clearTimeout(entry.timer);
      if (ok) entry.resolve();
      else entry.reject(new Error(error || "The app window refused that."));
    },
  };

  const receive = (message: PopoutMessage): void => {
    const read = readToAiWindow(message);
    if (read) (HANDLERS[read.kind] as (message: ToAiWindow) => void)(read);
  };

  const setLocked = (value: boolean): void => {
    if (value === locked.value) return;
    if (!value) {
      unlock();
      return;
    }
    locked.value = true;
    lockedFlowId = mirror.flowId;
    lockedClosedFlows = latest.closedFlows;
  };

  /** Posts the message `make` builds around a new id and settles with the ack for that id. */
  const awaitAck = (make: (id: string) => PopoutCommand, focus: boolean): Promise<void> => {
    const id = newId();
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        waiting.delete(id);
        reject(new Error("The app window did not answer."));
      }, timeoutMs);
      waiting.set(id, { resolve, reject, timer });
      options.post(make(id), { focus }).catch((error) => {
        if (!waiting.delete(id)) return;
        clearTimeout(timer);
        reject(error instanceof Error ? error : new Error(String(error)));
      });
    });
  };

  const host: AssistantHost = {
    context: readonly(mirror) as Readonly<AssistantContext>,
    run: (command) => {
      const place = COMMAND_PLACE[command.type];
      if (place === "here") {
        options.focusSelf?.();
        return Promise.resolve();
      }
      if (FOLLOWS.has(command.type)) setLocked(false);
      return awaitAck((id) => commandMessage(id, command), place === "app");
    },
    onFlowRekeyed: (callback) => {
      rekeyListeners.add(callback);
      return () => rekeyListeners.delete(callback);
    },
  };

  const dispose = (): void => {
    for (const [id, entry] of waiting) {
      clearTimeout(entry.timer);
      entry.reject(new Error("The assistant window closed."));
      waiting.delete(id);
    }
    rekeyListeners.clear();
    events = null;
  };

  const listen = (next: RemoteHostEvents): (() => void) => {
    events = next;
    return () => {
      if (events === next) events = null;
    };
  };

  return {
    host,
    request: (message, { focus = false } = {}) => awaitAck((id) => ({ ...message, id }), focus),
    send: (message) => options.post(message, { focus: false }),
    listen,
    receive,
    connected: readonly(connected),
    locked: readonly(locked),
    setLocked,
    dispose,
  };
}
