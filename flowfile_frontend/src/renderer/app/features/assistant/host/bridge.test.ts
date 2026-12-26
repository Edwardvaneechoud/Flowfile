// Every message between the windows is read strictly: anything unknown or malformed reads as null.
import { describe, expect, it } from "vitest";
import { emptyAssistantContext } from "./emptyContext";
import {
  aiWindowMessage,
  commandMessage,
  draftCallMessage,
  mainWindowMessage,
  readContextPatch,
  readToAiWindow,
  readToMainWindow,
  shortError,
} from "./bridge";

const full = () => ({
  ...emptyAssistantContext(),
  routeName: "designer",
  routePath: "/main/designer?x=1",
  query: { x: "1", many: ["a", null] },
  params: { id: "3", parts: ["a", "b"] },
  flowId: 3,
  designerFlowId: 3,
  selectedNodes: [{ id: 4, label: null }],
  nodes: [
    { id: 4, label: "Orders", type: "filter", typeName: "Filter", image: null, description: null },
  ],
  flowRunning: true,
  lastRun: { flowId: 3, startTime: null, failedNode: { nodeId: 4, label: "Orders (node 4)" } },
  closedFlows: 2,
  historyStep: { flowId: 3, action: "undo" as const, description: "AI diff (1 ops)", seq: 4 },
  nodeDraft: {
    draftId: 4,
    name: "Trim text",
    sourceFile: null,
    dirty: true,
    controls: 2,
    undoable: false,
  },
});

const toWindow = (body: Record<string, unknown>) => readToAiWindow({ type: "assistant", body });

describe("the context on the wire", () => {
  it("reads a full snapshot and a patch, as copies", () => {
    const snapshot = full();
    const read = readContextPatch(snapshot, true);
    expect(read).toEqual(snapshot);
    expect(read?.nodes).not.toBe(snapshot.nodes);
    expect(readContextPatch({ flowId: null, flowRunning: false }, false)).toEqual({
      flowId: null,
      flowRunning: false,
    });
  });

  it("refuses a full snapshot with a field missing", () => {
    const rest: Record<string, unknown> = full();
    delete rest.closedFlows;
    expect(readContextPatch(rest, true)).toBeNull();
    expect(readContextPatch(rest, false)).not.toBeNull();
  });

  it.each([
    ["an unknown field", { colour: "red" }],
    ["a flow id of 0", { flowId: 0 }],
    ["a fractional flow id", { designerFlowId: 1.5 }],
    ["a route name that is a number", { routeName: 3 }],
    ["a query holding a number", { query: { x: 1 } }],
    ["params holding null", { params: { id: null } }],
    ["a node ref with an extra field", { selectedNodes: [{ id: 1, label: "a", x: 0 }] }],
    [
      "a canvas node without its image",
      { nodes: [{ id: 1, label: null, type: null, typeName: null, description: null }] },
    ],
    ["a run without a start", { lastRun: { flowId: 1, failedNode: null } }],
    ["a negative count", { closedFlows: -1 }],
    [
      "a history step that is neither undo nor redo",
      { historyStep: { flowId: 1, action: "clear", description: null, seq: 1 } },
    ],
    [
      "a history step with no count",
      { historyStep: { flowId: 1, action: "undo", description: null } },
    ],
    ["a running flag that is a string", { flowRunning: "yes" }],
    ["an array", []],
    ["null", null],
  ])("refuses %s", (_label, patch) => {
    expect(readContextPatch(patch, false)).toBeNull();
  });
});

describe("messages to the AI window", () => {
  it("round-trips each kind through its wire form", () => {
    for (const message of [
      { kind: "context" as const, full: true as const, patch: full(), handoff: true },
      { kind: "context" as const, full: false as const, patch: { flowRunning: false } },
      { kind: "handoff" as const, state: { version: 1, chat: { messages: [] } } },
      { kind: "rekeyed" as const, from: 3, to: 9 },
      { kind: "ack" as const, id: "a-1", ok: true },
      { kind: "ack" as const, id: "a-2", ok: false, error: "No such flow" },
      { kind: "draft" as const, id: "d-1", result: { draftId: 4, key: "k" } },
      { kind: "draft" as const, id: "d-2", result: null },
      { kind: "entry" as const, entry: { kind: "showAnswer" as const, taskId: "t1" } },
      { kind: "settings" as const },
      { kind: "hello" as const },
    ]) {
      const wire = aiWindowMessage(message);
      expect(JSON.parse(JSON.stringify(wire))).toEqual(wire);
      expect(readToAiWindow(wire)).toEqual(message);
    }
  });

  it("leaves an absent error out of the wire form", () => {
    const wire = aiWindowMessage({ kind: "ack", id: "a", ok: true, error: undefined } as never);
    expect(Object.keys(wire.body)).toEqual(["kind", "id", "ok"]);
  });

  it.each([
    ["an unknown kind", { kind: "state", value: 1 }],
    ["no kind", { full: true, patch: {} }],
    ["a kind inherited from Object", { kind: "toString" }],
    ["a context without full", { kind: "context", patch: {} }],
    ["a context with a bad field", { kind: "context", full: false, patch: { flowId: "3" } }],
    ["a context with an extra key", { kind: "context", full: false, patch: {}, x: 1 }],
    ["a full context without its handoff flag", { kind: "context", full: true, patch: full() }],
    [
      "a full context whose handoff flag is a string",
      { kind: "context", full: true, patch: full(), handoff: "yes" },
    ],
    ["a patch with a handoff flag", { kind: "context", full: false, patch: {}, handoff: false }],
    ["a handoff whose state is a list", { kind: "handoff", state: [] }],
    ["a handoff without state", { kind: "handoff" }],
    ["a handoff with an extra key", { kind: "handoff", state: {}, x: 1 }],
    ["an entry of an unknown kind", { kind: "entry", entry: { kind: "format" } }],
    ["an entry with a bad field", { kind: "entry", entry: { kind: "showAnswer", taskId: 3 } }],
    ["settings with a value", { kind: "settings", value: 1 }],
    ["a hello with a value", { kind: "hello", value: 1 }],
    ["a rekey to 0", { kind: "rekeyed", from: 3, to: 0 }],
    ["an ack without an id", { kind: "ack", ok: true }],
    ["an ack with an empty id", { kind: "ack", id: "", ok: true }],
    ["an ack whose error is a number", { kind: "ack", id: "a", ok: false, error: 3 }],
  ])("ignores %s", (_label, body) => {
    expect(toWindow(body)).toBeNull();
  });

  it("ignores the designer's selection message", () => {
    expect(readToAiWindow({ type: "selection", previewNodeId: 1, previewToken: 1 })).toBeNull();
  });
});

describe("messages to the main window", () => {
  it("reads a command with its id", () => {
    const wire = commandMessage("c-1", { type: "openFlow", flowId: 4 });
    expect(readToMainWindow(wire)).toEqual({
      kind: "assistant.command",
      id: "c-1",
      command: { type: "openFlow", flowId: 4 },
    });
  });

  it("reads the AI window's state, its busy flag and a settings change through their wire forms", () => {
    for (const message of [
      { kind: "assistant.state" as const, id: "s-1", state: { version: 1 }, final: true },
      { kind: "assistant.busy" as const, busy: "reply" as const },
      { kind: "assistant.busy" as const, busy: null },
      { kind: "assistant.settings" as const },
    ]) {
      const wire = mainWindowMessage(message);
      expect(wire.type).toBe(message.kind);
      expect(readToMainWindow(wire)).toEqual(message);
    }
  });

  it("reads a call on the Node Designer's draft, and keeps the id of one it does not know", () => {
    const call = { op: "undo" as const, entryId: 7 };
    expect(readToMainWindow(draftCallMessage("d-1", call))).toEqual({
      kind: "assistant.draft",
      id: "d-1",
      call,
    });
    expect(readToMainWindow({ type: "assistant.draft", id: "d-2", call: { op: "save" } })).toEqual({
      kind: "assistant.draft",
      id: "d-2",
      call: null,
    });
    expect(readToMainWindow({ type: "assistant.draft", call })).toBeNull();
  });

  it("keeps the id of a command the host does not know, so it can be refused", () => {
    expect(
      readToMainWindow({ type: "assistant.command", id: "c-2", command: { type: "format" } }),
    ).toEqual({ kind: "assistant.command", id: "c-2", command: null });
  });

  it.each([
    ["an unknown type", { type: "assistant.other", id: "c", command: {} }],
    ["no id", { type: "assistant.command", command: { type: "revealAssistant" } }],
    ["a numeric id", { type: "assistant.command", id: 3, command: { type: "revealAssistant" } }],
    ["an overlong id", { type: "assistant.command", id: "x".repeat(101), command: {} }],
    ["an extra key", { type: "assistant.command", id: "c", command: {}, focus: true }],
    ["a state without an id", { type: "assistant.state", state: {}, final: false }],
    ["a state that is a string", { type: "assistant.state", id: "s", state: "x", final: false }],
    ["a state whose final is missing", { type: "assistant.state", id: "s", state: {} }],
    ["a state whose final is a number", { type: "assistant.state", id: "s", state: {}, final: 1 }],
    ["a busy flag that is a string", { type: "assistant.busy", busy: "yes" }],
    ["a busy flag that is a boolean", { type: "assistant.busy", busy: true }],
    ["a busy without its flag", { type: "assistant.busy" }],
    ["settings with a value", { type: "assistant.settings", value: 1 }],
  ])("ignores %s", (_label, message) => {
    expect(readToMainWindow(message)).toBeNull();
  });
});

describe("shortError", () => {
  it("is the error's message, cut to a short sentence", () => {
    expect(shortError(new Error("refused"))).toBe("refused");
    expect(shortError("no flow")).toBe("no flow");
    expect(shortError({})).toBe("The app window could not do that.");
    expect(shortError(new Error("x".repeat(500)))).toHaveLength(200);
  });
});
