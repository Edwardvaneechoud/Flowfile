/**
 * The Node Designer's draft on the wire between the main and AI windows: the calls the AI window
 * makes on the draft and their answers, read strictly like every bridge message. A draft itself is
 * checked to be plain JSON only: it is core's own shape, taken as it comes.
 */
import {
  hasKeys,
  isNullableString,
  isPlainObject,
  isStringList,
} from "../../../stores/stateGuards";
import type { NodeDraftChange, NodeDraftPort } from "./types";

/** One call on the main window's `NodeDraftPort`. */
export type NodeDraftCall =
  | { op: "turnInput"; handEditsSince: string | null }
  | { op: "stamp" }
  | { op: "apply"; change: NodeDraftChange }
  | { op: "undo"; entryId: number }
  | { op: "forget" }
  | { op: "startNew" }
  | { op: "copy"; fileName: string; name: string };

export type NodeDraftOp = NodeDraftCall["op"];

type Fields = Record<string, unknown>;

const MAX_NAME = 300;
const NEW_NODE_OUTCOMES: readonly unknown[] = ["new", "kept", "none"];

const isCount = (value: unknown): value is number =>
  Number.isSafeInteger(value) && (value as number) >= 0;
const isName = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= MAX_NAME;
const isCountList = (value: unknown): boolean => Array.isArray(value) && value.every(isCount);

const isJsonObject = (text: unknown): boolean => {
  if (typeof text !== "string") return false;
  try {
    return isPlainObject(JSON.parse(text));
  } catch {
    return false;
  }
};

/** The `nodeDraft` field of a context snapshot or patch. */
export const isNodeDraftContext = (value: unknown): boolean =>
  value === null ||
  (hasKeys(value, ["draftId", "name", "sourceFile", "dirty", "controls", "undoable"]) &&
    isCount(value.draftId) &&
    typeof value.name === "string" &&
    isNullableString(value.sourceFile) &&
    typeof value.dirty === "boolean" &&
    isCount(value.controls) &&
    typeof value.undoable === "boolean");

const isSelection = (value: unknown): boolean =>
  value === null ||
  (hasKeys(value, ["section", "control"]) &&
    isNullableString(value.section) &&
    isNullableString(value.control));

const isReview = (value: unknown): boolean =>
  value === null ||
  (hasKeys(value, ["controls", "lines"]) &&
    Array.isArray(value.controls) &&
    value.controls.every(
      (c) =>
        hasKeys(c, ["section", "control"]) &&
        typeof c.section === "string" &&
        typeof c.control === "string",
    ) &&
    isCountList(value.lines));

const readChange = (value: unknown): NodeDraftChange | null =>
  hasKeys(value, ["entryId", "draftId", "candidate", "sentJson", "review"]) &&
  isCount(value.entryId) &&
  isCount(value.draftId) &&
  isPlainObject(value.candidate) &&
  isJsonObject(value.sentJson) &&
  isReview(value.review)
    ? (JSON.parse(JSON.stringify(value)) as NodeDraftChange)
    : null;

const CALLS: { [K in NodeDraftOp]: (v: Fields) => Extract<NodeDraftCall, { op: K }> | null } = {
  turnInput: (v) =>
    hasKeys(v, ["op", "handEditsSince"]) &&
    (v.handEditsSince === null || isJsonObject(v.handEditsSince))
      ? { op: "turnInput", handEditsSince: v.handEditsSince as string | null }
      : null,
  stamp: (v) => (hasKeys(v, ["op"]) ? { op: "stamp" } : null),
  apply: (v) => {
    const change = hasKeys(v, ["op", "change"]) ? readChange(v.change) : null;
    return change ? { op: "apply", change } : null;
  },
  undo: (v) =>
    hasKeys(v, ["op", "entryId"]) && isCount(v.entryId) ? { op: "undo", entryId: v.entryId } : null,
  forget: (v) => (hasKeys(v, ["op"]) ? { op: "forget" } : null),
  startNew: (v) => (hasKeys(v, ["op"]) ? { op: "startNew" } : null),
  copy: (v) =>
    hasKeys(v, ["op", "fileName", "name"]) && isName(v.fileName) && isName(v.name)
      ? { op: "copy", fileName: v.fileName, name: v.name }
      : null,
};

/** The call `value` names, or null for an unknown op or a bad field. */
export const parseNodeDraftCall = (value: unknown): NodeDraftCall | null => {
  if (!isPlainObject(value) || typeof value.op !== "string") return null;
  if (!Object.prototype.hasOwnProperty.call(CALLS, value.op)) return null;
  return CALLS[value.op as NodeDraftOp](value);
};

const isTurnInput = (value: unknown): boolean =>
  value === null ||
  (hasKeys(value, [
    "draftId",
    "revision",
    "design",
    "key",
    "fileName",
    "unsaved",
    "selection",
    "handEdits",
    "replaceableInputs",
    "replaceableSettings",
  ]) &&
    isCount(value.draftId) &&
    isCount(value.revision) &&
    isPlainObject(value.design) &&
    typeof value.key === "string" &&
    isNullableString(value.fileName) &&
    typeof value.unsaved === "boolean" &&
    isSelection(value.selection) &&
    isStringList(value.handEdits) &&
    isCountList(value.replaceableInputs) &&
    isStringList(value.replaceableSettings));

const isStamp = (value: unknown): boolean =>
  value === null ||
  (hasKeys(value, ["draftId", "key"]) && isCount(value.draftId) && typeof value.key === "string");

const isNothing = (value: unknown): boolean => value === null;
const isFlag = (value: unknown): boolean => typeof value === "boolean";

const RESULTS: Record<NodeDraftOp, (value: unknown) => boolean> = {
  turnInput: isTurnInput,
  stamp: isStamp,
  apply: isFlag,
  undo: isFlag,
  forget: isNothing,
  startNew: (value) => NEW_NODE_OUTCOMES.includes(value),
  copy: isNothing,
};

/** Whether `value` is an answer the call `op` can have. */
export const isNodeDraftResult = (op: NodeDraftOp, value: unknown): boolean => RESULTS[op](value);

/** Carries out one call on `port`; the answer is plain JSON, null for a call that answers nothing. */
export const runNodeDraftCall = async (
  port: NodeDraftPort,
  call: NodeDraftCall,
): Promise<unknown> => {
  switch (call.op) {
    case "turnInput":
      return port.turnInput(call.handEditsSince);
    case "stamp":
      return port.stamp();
    case "apply":
      return port.apply(call.change);
    case "undo":
      return port.undo(call.entryId);
    case "forget":
      await port.forget();
      return null;
    case "startNew":
      return port.startNew();
    case "copy":
      await port.copy(call.fileName, call.name);
      return null;
  }
};
