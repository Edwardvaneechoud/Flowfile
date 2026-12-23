/**
 * The wire between the main and AI windows: plain JSON, parsed strictly, anything unknown is null.
 * One parser table per direction keyed by kind, typed over the unions the receivers' handlers use.
 */
import type { AssistantMessage, PopoutCommand, PopoutMessage } from "../../../../lib/popoutWindow";
import {
  hasKeys,
  isNodeId,
  isNullableString,
  isPlainObject,
  isPositiveInteger as isFlowId,
} from "../../../stores/stateGuards";
import type { BusyKind } from "../assistantBusy";
import { parseAssistantEntry, type AssistantEntry } from "../assistantEntries";
import { parseAssistantCommand } from "./commands";
import {
  isNodeDraftContext,
  nodeDraftCallWire,
  parseNodeDraftCall,
  type NodeDraftCall,
} from "./nodeDraftWire";
import type { AssistantCommand, AssistantContext } from "./types";

export type ContextPatch = Partial<AssistantContext>;

/** What the main window tells the AI window. */
export type ToAiWindow =
  /** Changed context fields, or all when `full`; a full one says whether a `handoff` follows. */
  | { kind: "context"; full: false; patch: ContextPatch }
  | { kind: "context"; full: true; patch: ContextPatch; handoff: boolean }
  /** The main window's `exportAssistantState()`, sent once after the first full context. */
  | { kind: "handoff"; state: Record<string, unknown> }
  /** Save As gave a flow a new id. */
  | { kind: "rekeyed"; from: number; to: number }
  /** The outcome of the AI window's command or state `id`. */
  | { kind: "ack"; id: string; ok: boolean; error?: string }
  /** The answer to the AI window's draft call `id`; a failed call gets an `ack` instead. */
  | { kind: "draft"; id: string; result: unknown }
  /** Assistant work a page of the main window started. */
  | { kind: "entry"; entry: AssistantEntry }
  /** The AI settings changed in the main window. */
  | { kind: "settings" }
  /** The main window asks the AI window to report ready again (it lost track, e.g. after a reload). */
  | { kind: "hello" };

/** What the AI window tells main; `command` is null for one the host does not know. */
export type ToMainWindow =
  | { kind: "assistant.command"; id: string; command: AssistantCommand | null }
  /** A call on the Node Designer's draft; `call` is null for one the host does not know. */
  | { kind: "assistant.draft"; id: string; call: NodeDraftCall | null }
  /** The AI window's `exportAssistantState()`; `final` when it is about to dock back. */
  | { kind: "assistant.state"; id: string; state: Record<string, unknown>; final: boolean }
  /** What is in flight in the AI window, null for nothing. */
  | { kind: "assistant.busy"; busy: BusyKind | null }
  /** The AI settings changed in the AI window. */
  | { kind: "assistant.settings" };

export type ToAiWindowKind = ToAiWindow["kind"];
export type ToMainWindowKind = ToMainWindow["kind"];

const MAX_ID_LENGTH = 100;
const BUSY_KINDS: readonly unknown[] = ["reply", "agent", "other"];
const MAX_ERROR_LENGTH = 200;

type Fields = Record<string, unknown>;

const isNullableFlowId = (value: unknown): boolean => value === null || isFlowId(value);
const isCount = (value: unknown): boolean => Number.isSafeInteger(value) && (value as number) >= 0;

const hasExactly = (value: unknown, keys: string[]): value is Fields => hasKeys(value, keys);

const isQuery = (value: unknown): boolean =>
  isPlainObject(value) &&
  Object.values(value).every(
    (v) => isNullableString(v) || (Array.isArray(v) && v.every(isNullableString)),
  );

const isParams = (value: unknown): boolean =>
  isPlainObject(value) &&
  Object.values(value).every(
    (v) => typeof v === "string" || (Array.isArray(v) && v.every((s) => typeof s === "string")),
  );

const isNodeRef = (value: unknown): boolean =>
  hasExactly(value, ["id", "label"]) && isNodeId(value.id) && isNullableString(value.label);

const CANVAS_NODE_TEXT = ["label", "type", "typeName", "image", "description"];
const isCanvasNode = (value: unknown): boolean =>
  hasExactly(value, ["id", ...CANVAS_NODE_TEXT]) &&
  isNodeId(value.id) &&
  CANVAS_NODE_TEXT.every((key) => isNullableString(value[key]));

const isRunState = (value: unknown): boolean => {
  if (value === null) return true;
  if (!hasExactly(value, ["flowId", "startTime", "failedNode"])) return false;
  const failed = value.failedNode;
  return (
    isFlowId(value.flowId) &&
    isNullableString(value.startTime) &&
    (failed === null ||
      (hasExactly(failed, ["nodeId", "label"]) &&
        isNodeId(failed.nodeId) &&
        typeof failed.label === "string"))
  );
};

const isHistoryStep = (value: unknown): boolean =>
  value === null ||
  (hasExactly(value, ["flowId", "action", "description", "seq"]) &&
    isFlowId(value.flowId) &&
    (value.action === "undo" || value.action === "redo") &&
    isNullableString(value.description) &&
    isCount(value.seq));

const listOf =
  (item: (value: unknown) => boolean) =>
  (value: unknown): boolean =>
    Array.isArray(value) && value.every(item);

/** Each context field's check; the keys are the fields a snapshot carries. */
const CONTEXT_FIELDS: { [K in keyof AssistantContext]: (value: unknown) => boolean } = {
  routeName: isNullableString,
  routePath: isNullableString,
  query: isQuery,
  params: isParams,
  flowId: isNullableFlowId,
  designerFlowId: isNullableFlowId,
  selectedNodes: listOf(isNodeRef),
  nodes: listOf(isCanvasNode),
  flowRunning: (value) => typeof value === "boolean",
  lastRun: isRunState,
  closedFlows: isCount,
  historyStep: isHistoryStep,
  nodeDraft: isNodeDraftContext,
};

export const CONTEXT_KEYS = Object.keys(CONTEXT_FIELDS) as (keyof AssistantContext)[];

const isContextKey = (key: string): key is keyof AssistantContext =>
  Object.prototype.hasOwnProperty.call(CONTEXT_FIELDS, key);

/** A copy of a valid patch (every field present when `full`), else null. */
export const readContextPatch = (value: unknown, full: boolean): ContextPatch | null => {
  if (!isPlainObject(value)) return null;
  const keys = Object.keys(value);
  if (!keys.every(isContextKey)) return null;
  if (full && keys.length !== CONTEXT_KEYS.length) return null;
  if (!keys.every((key) => CONTEXT_FIELDS[key](value[key]))) return null;
  return JSON.parse(JSON.stringify(value)) as ContextPatch;
};

/** A field as plain JSON text: what is compared and what is sent. */
export const fieldJson = (value: unknown): string => JSON.stringify(value ?? null);

export const isMessageId = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= MAX_ID_LENGTH;

/** An error as the short sentence an ack carries. */
export const shortError = (error: unknown): string => {
  const text = error instanceof Error ? error.message : typeof error === "string" ? error : "";
  const sentence = text.trim() || "The app window could not do that.";
  return sentence.length > MAX_ERROR_LENGTH
    ? `${sentence.slice(0, MAX_ERROR_LENGTH - 1)}…`
    : sentence;
};

const TO_AI_WINDOW: {
  [K in ToAiWindowKind]: (body: Fields) => Extract<ToAiWindow, { kind: K }> | null;
} = {
  context: (body) => {
    if (body.full === true) {
      if (!hasExactly(body, ["kind", "full", "patch", "handoff"])) return null;
      if (typeof body.handoff !== "boolean") return null;
      const patch = readContextPatch(body.patch, true);
      return patch ? { kind: "context", full: true, patch, handoff: body.handoff } : null;
    }
    if (body.full !== false || !hasExactly(body, ["kind", "full", "patch"])) return null;
    const patch = readContextPatch(body.patch, false);
    return patch ? { kind: "context", full: false, patch } : null;
  },
  handoff: (body) =>
    hasExactly(body, ["kind", "state"]) && isPlainObject(body.state)
      ? { kind: "handoff", state: body.state }
      : null,
  rekeyed: (body) =>
    hasExactly(body, ["kind", "from", "to"]) && isFlowId(body.from) && isFlowId(body.to)
      ? { kind: "rekeyed", from: body.from, to: body.to }
      : null,
  ack: (body) => {
    const withError = Object.prototype.hasOwnProperty.call(body, "error");
    if (!hasExactly(body, withError ? ["kind", "id", "ok", "error"] : ["kind", "id", "ok"])) {
      return null;
    }
    if (!isMessageId(body.id) || typeof body.ok !== "boolean") return null;
    if (!withError) return { kind: "ack", id: body.id, ok: body.ok };
    return typeof body.error === "string"
      ? { kind: "ack", id: body.id, ok: body.ok, error: body.error.slice(0, MAX_ERROR_LENGTH) }
      : null;
  },
  draft: (body) =>
    hasExactly(body, ["kind", "id", "result"]) && isMessageId(body.id)
      ? { kind: "draft", id: body.id, result: body.result }
      : null,
  entry: (body) => {
    const entry = hasExactly(body, ["kind", "entry"]) ? parseAssistantEntry(body.entry) : null;
    return entry ? { kind: "entry", entry } : null;
  },
  settings: (body) => (hasExactly(body, ["kind"]) ? { kind: "settings" } : null),
  hello: (body) => (hasExactly(body, ["kind"]) ? { kind: "hello" } : null),
};

const TO_MAIN_WINDOW: {
  [K in ToMainWindowKind]: (message: Fields) => Extract<ToMainWindow, { kind: K }> | null;
} = {
  "assistant.command": (message) =>
    hasExactly(message, ["type", "id", "command"]) && isMessageId(message.id)
      ? {
          kind: "assistant.command",
          id: message.id,
          command: parseAssistantCommand(message.command),
        }
      : null,
  "assistant.draft": (message) =>
    hasExactly(message, ["type", "id", "call"]) && isMessageId(message.id)
      ? { kind: "assistant.draft", id: message.id, call: parseNodeDraftCall(message.call) }
      : null,
  "assistant.state": (message) =>
    hasExactly(message, ["type", "id", "state", "final"]) &&
    isMessageId(message.id) &&
    isPlainObject(message.state) &&
    typeof message.final === "boolean"
      ? { kind: "assistant.state", id: message.id, state: message.state, final: message.final }
      : null,
  "assistant.busy": (message) =>
    hasExactly(message, ["type", "busy"]) &&
    (message.busy === null || BUSY_KINDS.includes(message.busy as BusyKind))
      ? { kind: "assistant.busy", busy: message.busy as BusyKind | null }
      : null,
  "assistant.settings": (message) =>
    hasExactly(message, ["type"]) ? { kind: "assistant.settings" } : null,
};

const lookup = <T>(table: Record<string, T>, kind: unknown): T | null =>
  typeof kind === "string" && Object.prototype.hasOwnProperty.call(table, kind)
    ? table[kind]
    : null;

/** The main window's message for the AI window, or null for any other message. */
export const readToAiWindow = (message: PopoutMessage): ToAiWindow | null => {
  if (message.type !== "assistant") return null;
  const parse = lookup<(body: Fields) => ToAiWindow | null>(TO_AI_WINDOW, message.body.kind);
  return parse ? parse(message.body) : null;
};

/** The AI window's message for the main window, or null for any other message. */
export const readToMainWindow = (message: PopoutCommand): ToMainWindow | null => {
  const parse = lookup<(message: Fields) => ToMainWindow | null>(TO_MAIN_WINDOW, message.type);
  return parse ? parse(message) : null;
};

/** The wire form of a message for the AI window: plain JSON, so it survives any transport the same way. */
export const aiWindowMessage = (message: ToAiWindow): AssistantMessage => ({
  type: "assistant",
  body: JSON.parse(JSON.stringify(message)) as Record<string, unknown>,
});

/** The wire form of the AI window's message for the main window: its kind as the `type`. */
export const mainWindowMessage = (message: ToMainWindow): PopoutCommand => {
  const { kind, ...fields } = JSON.parse(JSON.stringify(message)) as ToMainWindow;
  return { type: kind, ...fields };
};

/** The wire form of the AI window's call on the Node Designer's draft. */
export const draftCallMessage = (id: string, call: NodeDraftCall): PopoutCommand => ({
  type: "assistant.draft",
  id,
  call: JSON.parse(JSON.stringify(nodeDraftCallWire(call))),
});

/** The wire form of the AI window's command for the main window. */
export const commandMessage = (id: string, command: AssistantCommand): PopoutCommand =>
  mainWindowMessage({ kind: "assistant.command", id, command });
