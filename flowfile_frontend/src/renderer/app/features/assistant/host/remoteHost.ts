/**
 * The AI window's assistant host: a mirror of the main window fed by its snapshots and patches, and
 * commands posted there and settled by ack. Other messages go to `events` for the session.
 */
import { reactive, readonly, ref, type Ref } from "vue";
import type { PopoutCommand, PopoutMessage } from "../../../../lib/popoutWindow";
import { emptyAssistantContext } from "./emptyContext";
import type { AssistantEntry } from "../assistantEntries";
import {
  commandMessage,
  draftCallMessage,
  readToAiWindow,
  type ContextPatch,
  type ToAiWindow,
  type ToAiWindowKind,
} from "./bridge";
import { isNodeDraftResult, readNodeDraftResult, type NodeDraftCall } from "./nodeDraftWire";
import type { AssistantCommandType, AssistantContext, AssistantHost, FlowRekey } from "./types";

export const COMMAND_TIMEOUT_MS = 10_000;
/** How long the app window may wait on the person's answer about unsaved work before a new node. */
export const START_NEW_TIMEOUT_MS = 10 * 60_000;
/** How long a run may take to start: the app window saves the open settings and core claims the run. */
export const RUN_FLOW_TIMEOUT_MS = 10 * 60_000;

/** `app`: in main, brought forward; `background`: in main, left as is; `here`: in the AI window. */
export const COMMAND_PLACE: Record<AssistantCommandType, "app" | "background" | "here"> = {
  openFlow: "app",
  showAnswerStep: "app",
  openAiSettings: "app",
  openCatalogTable: "app",
  openCatalogFlow: "app",
  openSemanticModel: "app",
  buildDashboard: "app",
  showNodeControl: "app",
  showNodeCode: "app",
  openNodeFile: "app",
  reloadFlow: "background",
  resetLayout: "background",
  undoLastChange: "background",
  runFlow: "background",
  setExecutionMode: "background",
  setNodeDescription: "background",
  notify: "background",
  revealAssistant: "here",
};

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
  const connected = ref(false);
  const rekeyListeners = new Set<(move: FlowRekey) => void>();
  let events: RemoteHostEvents | null = null;
  const waiting = new Map<
    string,
    {
      resolve: (answer: unknown) => void;
      reject: (error: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  /** Takes the call `id` off the waiting list, its time limit with it. */
  const settled = (id: string) => {
    const entry = waiting.get(id);
    if (!entry) return null;
    waiting.delete(id);
    clearTimeout(entry.timer);
    return entry;
  };

  /** Writes the fields that changed into the mirror, so a field that did not move triggers nothing. */
  const writeMirror = (fields: ContextPatch): void => {
    const target = mirror as unknown as Record<string, unknown>;
    for (const [key, value] of Object.entries(fields)) {
      if (json(target[key]) !== json(value)) target[key] = value;
    }
  };

  const rekeyMirror = ({ from, to }: FlowRekey): void => {
    if (mirror.flowId === from) mirror.flowId = to;
    if (mirror.designerFlowId === from) mirror.designerFlowId = to;
    if (mirror.lastRun?.flowId === from) mirror.lastRun = { ...mirror.lastRun, flowId: to };
  };

  const HANDLERS: { [K in ToAiWindowKind]: (message: Extract<ToAiWindow, { kind: K }>) => void } = {
    context: (message) => {
      if (message.full) connected.value = true;
      writeMirror(message.patch);
      if (message.full) events?.full(message.handoff);
    },
    handoff: ({ state }) => events?.handoff(state),
    entry: ({ entry }) => events?.entry(entry),
    settings: () => events?.settings(),
    hello: () => {
      // It lost track of this window (a reload), so what was asked of it will never be answered.
      for (const id of [...waiting.keys()]) {
        settled(id)?.reject(new Error("The app window restarted."));
      }
      options.reportReady?.();
    },
    rekeyed: (move) => {
      rekeyMirror(move);
      for (const listener of [...rekeyListeners]) listener({ from: move.from, to: move.to });
    },
    ack: ({ id, ok, error }) => {
      const entry = settled(id);
      if (!entry) return;
      if (ok) entry.resolve(null);
      else entry.reject(new Error(error || "The app window refused that."));
    },
    draft: ({ id, result }) => settled(id)?.resolve(result),
  };

  const receive = (message: PopoutMessage): void => {
    const read = readToAiWindow(message);
    if (read) (HANDLERS[read.kind] as (message: ToAiWindow) => void)(read);
  };

  /** Posts the message `make` builds around a new id and settles with the answer for that id. */
  const awaitAnswer = (
    make: (id: string) => PopoutCommand,
    focus: boolean,
    limitMs: number = timeoutMs,
  ): Promise<unknown> => {
    const id = newId();
    return new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(() => {
        waiting.delete(id);
        reject(new Error("The app window did not answer."));
      }, limitMs);
      waiting.set(id, { resolve, reject, timer });
      options.post(make(id), { focus }).catch((error) => {
        if (!settled(id)) return;
        reject(error instanceof Error ? error : new Error(String(error)));
      });
    });
  };
  const awaitAck = (
    make: (id: string) => PopoutCommand,
    focus: boolean,
    limitMs?: number,
  ): Promise<void> => awaitAnswer(make, focus, limitMs).then(() => undefined);

  /** One call on the main window's draft, its answer checked against what that call can answer. */
  const draftCall = async <T>(
    call: NodeDraftCall,
    { focus = false, limitMs = timeoutMs }: { focus?: boolean; limitMs?: number } = {},
  ): Promise<T> => {
    const answer = await awaitAnswer((id) => draftCallMessage(id, call), focus, limitMs);
    if (!isNodeDraftResult(call.op, answer)) {
      throw new Error("The app window's answer could not be read.");
    }
    return readNodeDraftResult(call.op, answer) as T;
  };

  const host: AssistantHost = {
    context: readonly(mirror) as Readonly<AssistantContext>,
    run: (command) => {
      const place = COMMAND_PLACE[command.type];
      if (place === "here") {
        options.focusSelf?.();
        return Promise.resolve();
      }
      const limitMs = command.type === "runFlow" ? RUN_FLOW_TIMEOUT_MS : undefined;
      return awaitAck((id) => commandMessage(id, command), place === "app", limitMs);
    },
    onFlowRekeyed: (callback) => {
      rekeyListeners.add(callback);
      return () => rekeyListeners.delete(callback);
    },
    nodeDraft: {
      turnInput: (handEditsSince) => draftCall({ op: "turnInput", handEditsSince }),
      stamp: () => draftCall({ op: "stamp" }),
      apply: (change) => draftCall({ op: "apply", change }),
      undo: (entryId) => draftCall({ op: "undo", entryId }),
      forget: () => draftCall<null>({ op: "forget" }).then(() => undefined),
      // The app window comes forward: it may ask about unsaved work before it answers.
      startNew: () => draftCall({ op: "startNew" }, { focus: true, limitMs: START_NEW_TIMEOUT_MS }),
      copy: (fileName, name) =>
        draftCall<null>({ op: "copy", fileName, name }).then(() => undefined),
    },
  };

  const dispose = (): void => {
    for (const id of [...waiting.keys()]) {
      settled(id)?.reject(new Error("The assistant window closed."));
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
    dispose,
  };
}
