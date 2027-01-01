// A command that arrives from another window is checked field by field before it runs.
import { isPlainObject, isPositiveInteger as isId } from "../../../stores/stateGuards";
import { AI_SETTINGS_TAB_KEYS } from "../../../views/AiSettingsView/aiSettingsTabs";
import type { AssistantCommand } from "./types";

type Fields = Record<string, unknown>;

const MAX_NOTICE = 200;

const MAX_NAME = 300;

const isName = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= MAX_NAME;

const hasOnly = (value: Fields, keys: string[]): boolean =>
  Object.keys(value).every((key) => key === "type" || keys.includes(key));

const ids = (value: unknown): number[] | null =>
  Array.isArray(value) && value.every(isId) ? [...value] : null;

/** The command `value` names, or null for an unknown type, a bad field or a non-positive id. */
export const parseAssistantCommand = (value: unknown): AssistantCommand | null => {
  if (!isPlainObject(value)) return null;
  const v = value as Fields;
  switch (v.type) {
    case "openFlow":
    case "reloadFlow":
    case "resetLayout":
    case "undoLastChange":
    case "runFlow":
      return hasOnly(v, ["flowId"]) && isId(v.flowId) ? { type: v.type, flowId: v.flowId } : null;
    case "setExecutionMode":
      return hasOnly(v, ["flowId", "mode"]) &&
        isId(v.flowId) &&
        (v.mode === "Development" || v.mode === "Performance")
        ? { type: v.type, flowId: v.flowId, mode: v.mode }
        : null;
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
    case "showNodeControl":
      return hasOnly(v, ["section", "control"]) &&
        isName(v.section) &&
        (v.control === null || isName(v.control))
        ? { type: v.type, section: v.section, control: v.control }
        : null;
    case "openNodeFile":
      return hasOnly(v, ["fileName"]) && isName(v.fileName)
        ? { type: v.type, fileName: v.fileName }
        : null;
    case "showNodeCode":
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
