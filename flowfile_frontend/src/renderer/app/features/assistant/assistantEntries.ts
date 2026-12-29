// The ways the main window starts assistant work, as plain JSON, so the work can run in the AI window.
import type { AskBody } from "../../api/assistant.api";
import type { InlineActionType } from "../../services/aiStreamClient";
import {
  hasKeys,
  isNodeId,
  isNullableString,
  isPlainObject,
  isPositiveInteger,
  isStringList,
} from "../../stores/stateGuards";
import { isGraphDiff, type GraphDiffPayload } from "../ai/aiDiffTypes";

/** One piece of assistant work a page of the main window starts. */
export type AssistantEntry =
  /** The run card's Fix with AI on a failed node. */
  | {
      kind: "explainRunFailure";
      flowId: number;
      nodeId: number;
      error: string;
      nodeName: string | null;
    }
  /** The canvas menu's Generate documentation. */
  | { kind: "generateDocumentation"; flowId: number; flowName: string | null }
  /** The node drawer's AI menu. */
  | {
      kind: "inlineAction";
      flowId: number;
      nodeId: number;
      action: InlineActionType;
      nodeName: string | null;
    }
  /** The canvas menu's lineage question, on the flow or one node. */
  | { kind: "lineageQuestion"; flowId: number; question: string; focusNodeId: number | null }
  /** The canvas menu's Add description to all nodes, quietly, one node after another. */
  | { kind: "bulkDescriptions"; flowId: number; nodeIds: number[] }
  /** A change the Cmd+K palette staged, shown in the chat's change box. */
  | { kind: "stageDiff"; diff: GraphDiffPayload }
  /** A question asked from a card in History. */
  | { kind: "askFromCard"; body: AskBody }
  /** History's Continue in the chat. */
  | { kind: "showAnswer"; taskId: string }
  /** History's Forget this: every card of the answer says it is gone. */
  | { kind: "forgetAnswer"; taskId: string }
  /** The Node Designer's Build with AI: the assistant shows, the node chip back in its row. */
  | { kind: "nodeChip" };

export type AssistantEntryKind = AssistantEntry["kind"];

type Fields = Record<string, unknown>;

const INLINE_ACTIONS: ReadonlyArray<InlineActionType> = [
  "explain",
  "add_description",
  "regenerate_code",
];
const MAX_TASK_ID = 200;

/** A catalog row's id; a remote catalog's is negative. */
const isRowId = (value: unknown): boolean => Number.isSafeInteger(value) && value !== 0;
const isTableNames = (value: unknown): boolean =>
  isPlainObject(value) &&
  Object.entries(value).every(([id, name]) => isRowId(Number(id)) && typeof name === "string");
const isNullableId = (value: unknown): boolean => value === null || isPositiveInteger(value);
const isTaskId = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= MAX_TASK_ID;

const isTurn = (value: unknown): boolean =>
  hasKeys(value, ["role", "content"]) &&
  (value.role === "user" || value.role === "assistant") &&
  typeof value.content === "string";

const isNear = (value: unknown): boolean =>
  hasKeys(value, ["namespace_id", "dashboard_id"], ["flow_id"]) &&
  isNullableId(value.namespace_id) &&
  isNullableId(value.dashboard_id) &&
  (value.flow_id === undefined || isNullableId(value.flow_id));

const isFlowOutput = (value: unknown): boolean =>
  hasKeys(value, ["flow_id"], ["node_id"]) &&
  isPositiveInteger(value.flow_id) &&
  (value.node_id === undefined || isNodeId(value.node_id));

const ASK_OPTIONAL: Record<string, (value: unknown) => boolean> = {
  follows: isNullableString,
  find_tables: (value) => typeof value === "boolean",
  near: isNear,
  turns: (value) => Array.isArray(value) && value.every(isTurn),
  flow_output: isFlowOutput,
  table_names: isTableNames,
};

const readAskBody = (value: unknown): AskBody | null => {
  const required = ["question", "files", "table_ids", "send_values", "provider", "model"];
  if (!hasKeys(value, required, Object.keys(ASK_OPTIONAL))) return null;
  const valid =
    typeof value.question === "string" &&
    isStringList(value.files) &&
    Array.isArray(value.table_ids) &&
    value.table_ids.every(isRowId) &&
    typeof value.send_values === "boolean" &&
    typeof value.provider === "string" &&
    isNullableString(value.model) &&
    Object.entries(ASK_OPTIONAL).every(([key, check]) => !(key in value) || check(value[key]));
  return valid ? (value as unknown as AskBody) : null;
};

const ENTRIES: {
  [K in AssistantEntryKind]: (v: Fields) => Extract<AssistantEntry, { kind: K }> | null;
} = {
  explainRunFailure: (v) =>
    hasKeys(v, ["kind", "flowId", "nodeId", "error", "nodeName"]) &&
    isPositiveInteger(v.flowId) &&
    isNodeId(v.nodeId) &&
    typeof v.error === "string" &&
    isNullableString(v.nodeName)
      ? {
          kind: "explainRunFailure",
          flowId: v.flowId,
          nodeId: v.nodeId,
          error: v.error,
          nodeName: v.nodeName,
        }
      : null,
  generateDocumentation: (v) =>
    hasKeys(v, ["kind", "flowId", "flowName"]) &&
    isPositiveInteger(v.flowId) &&
    isNullableString(v.flowName)
      ? { kind: "generateDocumentation", flowId: v.flowId, flowName: v.flowName }
      : null,
  inlineAction: (v) => {
    const action = INLINE_ACTIONS.find((a) => a === v.action);
    return hasKeys(v, ["kind", "flowId", "nodeId", "action", "nodeName"]) &&
      isPositiveInteger(v.flowId) &&
      isNodeId(v.nodeId) &&
      action &&
      isNullableString(v.nodeName)
      ? { kind: "inlineAction", flowId: v.flowId, nodeId: v.nodeId, action, nodeName: v.nodeName }
      : null;
  },
  lineageQuestion: (v) =>
    hasKeys(v, ["kind", "flowId", "question", "focusNodeId"]) &&
    isPositiveInteger(v.flowId) &&
    typeof v.question === "string" &&
    (v.focusNodeId === null || isNodeId(v.focusNodeId))
      ? {
          kind: "lineageQuestion",
          flowId: v.flowId,
          question: v.question,
          focusNodeId: v.focusNodeId,
        }
      : null,
  bulkDescriptions: (v) =>
    hasKeys(v, ["kind", "flowId", "nodeIds"]) &&
    isPositiveInteger(v.flowId) &&
    Array.isArray(v.nodeIds) &&
    v.nodeIds.every(isNodeId)
      ? { kind: "bulkDescriptions", flowId: v.flowId, nodeIds: [...v.nodeIds] }
      : null,
  stageDiff: (v) =>
    hasKeys(v, ["kind", "diff"]) && isGraphDiff(v.diff)
      ? { kind: "stageDiff", diff: v.diff }
      : null,
  askFromCard: (v) => {
    const body = hasKeys(v, ["kind", "body"]) ? readAskBody(v.body) : null;
    return body ? { kind: "askFromCard", body } : null;
  },
  showAnswer: (v) =>
    hasKeys(v, ["kind", "taskId"]) && isTaskId(v.taskId)
      ? { kind: "showAnswer", taskId: v.taskId }
      : null,
  forgetAnswer: (v) =>
    hasKeys(v, ["kind", "taskId"]) && isTaskId(v.taskId)
      ? { kind: "forgetAnswer", taskId: v.taskId }
      : null,
  nodeChip: (v) => (hasKeys(v, ["kind"]) ? { kind: "nodeChip" } : null),
};

/** A copy of the entry `value` names, or null for an unknown kind or a bad field. */
export const parseAssistantEntry = (value: unknown): AssistantEntry | null => {
  if (!isPlainObject(value) || typeof value.kind !== "string") return null;
  if (!Object.prototype.hasOwnProperty.call(ENTRIES, value.kind)) return null;
  const read = ENTRIES[value.kind as AssistantEntryKind](value);
  return read ? (JSON.parse(JSON.stringify(read)) as AssistantEntry) : null;
};
