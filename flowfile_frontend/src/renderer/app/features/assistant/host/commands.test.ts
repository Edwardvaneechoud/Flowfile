import { describe, expect, it } from "vitest";
import { parseAssistantCommand } from "./commands";
import type { AssistantCommand } from "./types";

const VALID: AssistantCommand[] = [
  { type: "openFlow", flowId: 3 },
  { type: "showAnswerStep", flowId: 3, nodeId: 7 },
  { type: "reloadFlow", flowId: 3 },
  { type: "resetLayout", flowId: 3 },
  { type: "undoLastChange", flowId: 3 },
  { type: "runFlow", flowId: 3 },
  { type: "setExecutionMode", flowId: 3, mode: "Development" },
  { type: "setExecutionMode", flowId: 3, mode: "Performance" },
  { type: "setNodeDescription", flowId: 3, nodeId: 7, description: "Keeps the open orders." },
  { type: "setNodeDescription", flowId: 3, nodeId: 7, description: "" },
  { type: "openAiSettings", tab: "history" },
  { type: "openCatalogTable", tableId: 12 },
  { type: "openCatalogFlow", registrationId: 4 },
  { type: "openSemanticModel", namespaceId: 2, focusTableId: 12 },
  { type: "openSemanticModel", namespaceId: 2, focusTableId: null },
  { type: "buildDashboard", question: "Sales by region", tableIds: [12, 13] },
  { type: "buildDashboard", question: "", tableIds: [] },
  { type: "showNodeControl", section: "options", control: "column" },
  { type: "showNodeControl", section: "options", control: null },
  { type: "showNodeCode" },
  { type: "openNodeFile", fileName: "trim_text.py" },
  { type: "revealAssistant" },
  { type: "notify", level: "warning", message: "Updated 2 of 3 (1 failed)." },
];

describe("parseAssistantCommand", () => {
  it("gives back every command as sent, also after a trip through JSON", () => {
    for (const command of VALID) {
      expect(parseAssistantCommand(command)).toEqual(command);
      expect(parseAssistantCommand(JSON.parse(JSON.stringify(command)))).toEqual(command);
    }
  });

  it("returns a copy, so a later change to what came in cannot change the command", () => {
    const sent = { type: "buildDashboard", question: "q", tableIds: [1] };
    const parsed = parseAssistantCommand(sent);
    sent.tableIds.push(2);
    expect(parsed).toEqual({ type: "buildDashboard", question: "q", tableIds: [1] });
  });

  it.each([
    ["not an object", "openFlow"],
    ["null", null],
    ["an array", [{ type: "openFlow", flowId: 1 }]],
    ["no type", { flowId: 1 }],
    ["an unknown type", { type: "deleteFlow", flowId: 1 }],
    ["a missing id", { type: "openFlow" }],
    ["an id as text", { type: "openFlow", flowId: "1" }],
    ["a zero id", { type: "reloadFlow", flowId: 0 }],
    ["a negative id", { type: "resetLayout", flowId: -3 }],
    ["a fractional id", { type: "openCatalogTable", tableId: 1.5 }],
    ["a missing node", { type: "showAnswerStep", flowId: 1 }],
    ["a run without its flow", { type: "runFlow" }],
    ["a run with a mode of its own", { type: "runFlow", flowId: 1, mode: "Development" }],
    ["a mode that is none of the two", { type: "setExecutionMode", flowId: 1, mode: "debug" }],
    ["a mode change without a mode", { type: "setExecutionMode", flowId: 1 }],
    [
      "a description that is not text",
      { type: "setNodeDescription", flowId: 1, nodeId: 1, description: 3 },
    ],
    ["a description without its flow", { type: "setNodeDescription", nodeId: 1, description: "d" }],
    ["an unknown settings tab", { type: "openAiSettings", tab: "keys" }],
    ["a focus table of zero", { type: "openSemanticModel", namespaceId: 1, focusTableId: 0 }],
    ["no focus table field", { type: "openSemanticModel", namespaceId: 1 }],
    [
      "a table id that is not positive",
      { type: "buildDashboard", question: "q", tableIds: [1, -2] },
    ],
    ["tables that are not a list", { type: "buildDashboard", question: "q", tableIds: "1,2" }],
    ["a question that is not text", { type: "buildDashboard", question: null, tableIds: [] }],
    ["an extra field", { type: "openFlow", flowId: 1, route: "/main/designer" }],
    ["a field on a command that takes none", { type: "revealAssistant", flowId: 1 }],
  ])("refuses %s", (_, value) => {
    expect(parseAssistantCommand(value)).toBeNull();
  });
});
