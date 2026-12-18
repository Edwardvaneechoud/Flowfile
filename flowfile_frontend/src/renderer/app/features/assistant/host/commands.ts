// A command that arrives from another window is checked field by field before it runs.
import { isPlainObject, isPositiveInteger as isId } from "../../../stores/stateGuards";
import { AI_SETTINGS_TAB_KEYS } from "../../../views/AiSettingsView/aiSettingsTabs";
import type { AssistantCommand } from "./types";

type Fields = Record<string, unknown>;

const MAX_NOTICE = 200;

const hasOnly = (value: Fields, keys: string[]): boolean =>
  Object.keys(value).every((key) => key === "type" || keys.includes(key));

const ids = (value: unknown): number[] | null =>
  Array.isArray(value) && value.every(isId) ? [...value] : null;

/** The command `value` names, or null for anything else: an unknown type, a missing, extra or
 * wrongly typed field, or an id that is not a positive integer. */
export const parseAssistantCommand = (value: unknown): AssistantCommand | null => {
  if (!isPlainObject(value)) return null;
  const v = value as Fields;
  switch (v.type) {
    case "openFlow":
    case "reloadFlow":
    case "resetLayout":
      return hasOnly(v, ["flowId"]) && isId(v.flowId) ? { type: v.type, flowId: v.flowId } : null;
    case "showAnswerStep":
      return hasOnly(v, ["flowId", "nodeId"]) && isId(v.flowId) && isId(v.nodeId)
        ? { type: v.type, flowId: v.flowId, nodeId: v.nodeId }
        : null;
    case "setNodeDescription":
      return hasOnly(v, ["flowId", "nodeId", "description"]) &&
        isId(v.flowId) &&
        isId(v.nodeId) &&
        typeof v.description === "string"
        ? { type: v.type, flowId: v.flowId, nodeId: v.nodeId, description: v.description }
        : null;
    case "openAiSettings": {
      const tab = AI_SETTINGS_TAB_KEYS.find((key) => key === v.tab);
      return hasOnly(v, ["tab"]) && tab ? { type: v.type, tab } : null;
    }
    case "openCatalogTable":
      return hasOnly(v, ["tableId"]) && isId(v.tableId)
        ? { type: v.type, tableId: v.tableId }
        : null;
    case "openCatalogFlow":
      return hasOnly(v, ["registrationId"]) && isId(v.registrationId)
        ? { type: v.type, registrationId: v.registrationId }
        : null;
    case "openSemanticModel":
      return hasOnly(v, ["namespaceId", "focusTableId"]) &&
        isId(v.namespaceId) &&
        (v.focusTableId === null || isId(v.focusTableId))
        ? { type: v.type, namespaceId: v.namespaceId, focusTableId: v.focusTableId }
        : null;
    case "buildDashboard": {
      const tableIds = ids(v.tableIds);
      return hasOnly(v, ["question", "tableIds"]) && typeof v.question === "string" && tableIds
        ? { type: v.type, question: v.question, tableIds }
        : null;
    }
    case "revealAssistant":
      return hasOnly(v, []) ? { type: v.type } : null;
    case "notify":
      return hasOnly(v, ["level", "message"]) &&
        (v.level === "success" || v.level === "warning") &&
        typeof v.message === "string" &&
        v.message.length <= MAX_NOTICE
        ? { type: v.type, level: v.level, message: v.message }
        : null;
    default:
      return null;
  }
};
