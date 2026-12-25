// Assistant work a page of the main window starts runs here while the assistant is docked and in the
// AI window while it has one; each entry travels as JSON read strictly.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const m = vi.hoisted(() => ({
  chat: {
    explainRunFailure: vi.fn(async () => undefined),
    generateDocumentation: vi.fn(async () => undefined),
    runInlineAction: vi.fn(async () => undefined),
    askLineageQuestion: vi.fn(async () => undefined),
    runBulkAddDescriptions: vi.fn(async () => ({ succeeded: 2, failed: 1, aborted: false })),
    askFromCard: vi.fn(async () => true),
    showAnswer: vi.fn(),
    forgetAsk: vi.fn(),
    openAiDrawer: vi.fn(),
    rekeyFlow: vi.fn(),
  },
  diff: { setCurrentDiff: vi.fn() },
  node: { showChip: vi.fn() },
  send: vi.fn(async (entry: unknown) => void entry),
  rekey: vi.fn(),
  run: vi.fn(async () => undefined),
}));

vi.mock("../../stores/ai-store", () => ({ useAiStore: () => m.chat }));
vi.mock("../../stores/ai-diff-store", () => ({ useAiDiffStore: () => m.diff }));
vi.mock("../../stores/ai-node-designer-store", () => ({ useAiNodeDesignerStore: () => m.node }));
vi.mock("./host", () => ({ assistantHost: () => ({ run: m.run }) }));
vi.mock("./host/mainBridge", () => ({
  sendEntryToAiWindow: (entry: unknown) => m.send(entry),
  sendRekeyToAiWindow: (move: unknown) => m.rekey(move),
}));

import type { GraphDiffPayload } from "../ai/aiDiffTypes";
import { setAssistantParked } from "./assistantParking";
import { parseAssistantEntry, type AssistantEntry } from "./assistantEntries";
import { bulkDescriptionsText, deliverToAssistant, rekeyAssistantFlow } from "./assistantDelivery";

const diff: GraphDiffPayload = {
  diff_id: "d1",
  session_id: "s1",
  flow_id: 3,
  rationale: null,
  additions: [],
  modifications: [],
  connections_added: [],
  deletions: [],
  connections_removed: [],
};

const askBody = {
  question: "Which city?",
  files: [],
  table_ids: [7],
  send_values: true,
  provider: "openai",
  model: null,
  follows: "t0",
  near: { namespace_id: 2, dashboard_id: null, flow_id: 3 },
  turns: [{ role: "user" as const, content: "hi" }],
};

/** Each entry with the store call it makes here. */
const CASES: [AssistantEntry, () => unknown, boolean][] = [
  [
    { kind: "explainRunFailure", flowId: 3, nodeId: 4, error: "boom", nodeName: "Orders" },
    () => expect(m.chat.explainRunFailure).toHaveBeenCalledWith(3, 4, "boom", "Orders"),
    true,
  ],
  [
    { kind: "generateDocumentation", flowId: 3, flowName: null },
    () => expect(m.chat.generateDocumentation).toHaveBeenCalledWith(3, undefined),
    true,
  ],
  [
    { kind: "inlineAction", flowId: 3, nodeId: 4, action: "explain", nodeName: "Orders" },
    () => expect(m.chat.runInlineAction).toHaveBeenCalledWith(3, 4, "explain", "Orders"),
    true,
  ],
  [
    { kind: "lineageQuestion", flowId: 3, question: "Where from?", focusNodeId: 4 },
    () => expect(m.chat.askLineageQuestion).toHaveBeenCalledWith(3, "Where from?", 4),
    true,
  ],
  [
    { kind: "bulkDescriptions", flowId: 3, nodeIds: [4, 5, 6] },
    () => {
      expect(m.chat.runBulkAddDescriptions).toHaveBeenCalledWith(3, [4, 5, 6]);
      // the result shows in the window showing the app, through its host
      expect(m.run).toHaveBeenCalledWith({
        type: "notify",
        level: "warning",
        message: "Updated 2 of 3 (1 failed).",
      });
    },
    false,
  ],
  [
    { kind: "stageDiff", diff },
    () => {
      expect(m.diff.setCurrentDiff).toHaveBeenCalledWith(diff);
      expect(m.chat.openAiDrawer).toHaveBeenCalledOnce();
    },
    true,
  ],
  [
    { kind: "askFromCard", body: askBody },
    () => expect(m.chat.askFromCard).toHaveBeenCalledWith(askBody),
    true,
  ],
  [
    { kind: "showAnswer", taskId: "t1" },
    () => expect(m.chat.showAnswer).toHaveBeenCalledWith("t1"),
    true,
  ],
  [
    { kind: "forgetAnswer", taskId: "t1" },
    () => expect(m.chat.forgetAsk).toHaveBeenCalledWith("t1"),
    false,
  ],
  [{ kind: "nodeChip" }, () => expect(m.node.showChip).toHaveBeenCalled(), true],
];

beforeEach(() => vi.clearAllMocks());
afterEach(() => setAssistantParked(false));

describe("delivering the main window's assistant work", () => {
  it.each(CASES.map(([entry, ran]) => [entry.kind, entry, ran] as const))(
    "runs %s here while docked",
    async (_kind, entry, ran) => {
      expect(await deliverToAssistant(entry)).toBe(true);
      ran();
      expect(m.send).not.toHaveBeenCalled();
    },
  );

  it.each(CASES.map(([entry, , reveals]) => [entry.kind, entry, reveals] as const))(
    "posts %s to the AI window while popped out, which comes forward when the dock would",
    async (_kind, entry, reveals) => {
      setAssistantParked(true);
      expect(await deliverToAssistant(entry)).toBe(true);
      expect(Object.values(m.chat).every((fn) => fn.mock.calls.length === 0)).toBe(true);
      expect(m.diff.setCurrentDiff).not.toHaveBeenCalled();
      expect(m.send).toHaveBeenCalledExactlyOnceWith(entry);
      expect(m.run.mock.calls).toEqual(reveals ? [[{ type: "revealAssistant" }]] : []);
    },
  );

  it("says the work did not go out when the AI window cannot be reached", async () => {
    setAssistantParked(true);
    m.send.mockRejectedValueOnce(new Error("no window"));
    expect(await deliverToAssistant({ kind: "showAnswer", taskId: "t1" })).toBe(false);
    expect(m.run).not.toHaveBeenCalled();
  });

  it("passes on a card's question that was refused here", async () => {
    m.chat.askFromCard.mockResolvedValueOnce(false);
    expect(await deliverToAssistant({ kind: "askFromCard", body: askBody })).toBe(false);
  });

  it("moves a flow's id here, and in the AI window too while it has the conversation", () => {
    rekeyAssistantFlow(3, 8);
    expect(m.chat.rekeyFlow).toHaveBeenCalledExactlyOnceWith(3, 8);
    expect(m.rekey).not.toHaveBeenCalled();
    setAssistantParked(true);
    rekeyAssistantFlow(8, 9);
    expect(m.chat.rekeyFlow).toHaveBeenLastCalledWith(8, 9);
    expect(m.rekey).toHaveBeenCalledExactlyOnceWith({ from: 8, to: 9 });
  });

  it("words the bulk result as the canvas did", () => {
    const words = (succeeded: number, failed: number, aborted: boolean, total: number) =>
      bulkDescriptionsText({ succeeded, failed, aborted }, total);
    expect(words(1, 0, false, 1)).toEqual({ type: "success", message: "Updated 1 description." });
    expect(words(3, 0, false, 3).message).toBe("Updated 3 descriptions.");
    expect(words(1, 1, true, 4)).toEqual({ type: "warning", message: "Aborted. Updated 1 of 4." });
  });
});

describe("reading an entry", () => {
  it.each(CASES.map(([entry]) => [entry.kind, entry] as const))(
    "reads %s as a copy",
    (_k, entry) => {
      const wire = JSON.parse(JSON.stringify(entry));
      const read = parseAssistantEntry(wire);
      expect(read).toEqual(entry);
      expect(read).not.toBe(wire);
    },
  );

  it("reads a card's question over a remote catalog's table, with the name kept for it", () => {
    const body = { ...askBody, table_ids: [-3, 7], table_names: { "-3": "lake.trade.invoices" } };
    expect(parseAssistantEntry({ kind: "askFromCard", body })).toEqual({
      kind: "askFromCard",
      body,
    });
  });

  it.each([
    ["an unknown kind", { kind: "format" }],
    ["a kind inherited from Object", { kind: "toString" }],
    ["no kind", { taskId: "t1" }],
    ["an extra field", { kind: "showAnswer", taskId: "t1", focus: true }],
    ["an empty task id", { kind: "forgetAnswer", taskId: "" }],
    ["a flow id of 0", { kind: "generateDocumentation", flowId: 0, flowName: null }],
    ["a missing node name", { kind: "explainRunFailure", flowId: 3, nodeId: 4, error: "x" }],
    [
      "an inline action it does not know",
      { kind: "inlineAction", flowId: 3, nodeId: 4, action: "delete", nodeName: null },
    ],
    [
      "a lineage focus that is a string",
      { kind: "lineageQuestion", flowId: 3, question: "q", focusNodeId: "4" },
    ],
    ["node ids holding a string", { kind: "bulkDescriptions", flowId: 3, nodeIds: [1, "2"] }],
    ["a diff without its lists", { kind: "stageDiff", diff: { diff_id: "d", session_id: "s" } }],
    ["an ask without a question", { kind: "askFromCard", body: { ...askBody, question: 3 } }],
    ["an ask with a field it does not know", { kind: "askFromCard", body: { ...askBody, x: 1 } }],
    [
      "an ask whose turn has a role it does not know",
      { kind: "askFromCard", body: { ...askBody, turns: [{ role: "system", content: "x" }] } },
    ],
    ["an ask table id of 0", { kind: "askFromCard", body: { ...askBody, table_ids: [0] } }],
    [
      "an ask table id that is no whole number",
      { kind: "askFromCard", body: { ...askBody, table_ids: [1.5] } },
    ],
    [
      "an ask whose table name is no text",
      { kind: "askFromCard", body: { ...askBody, table_names: { "-3": 4 } } },
    ],
    ["a list", []],
    ["null", null],
  ])("refuses %s", (_label, value) => {
    expect(parseAssistantEntry(value)).toBeNull();
  });
});
