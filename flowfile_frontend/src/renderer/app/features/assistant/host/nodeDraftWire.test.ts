// A call on the Node Designer's draft and its answer are read strictly; the draft itself only as JSON.
import { describe, expect, it, vi } from "vitest";
import { fakeNodeDraftPort } from "../../../__fixtures__/assistantHost";
import {
  isNodeDraftContext,
  isNodeDraftResult,
  parseNodeDraftCall,
  runNodeDraftCall,
  type NodeDraftCall,
} from "./nodeDraftWire";

const change = {
  entryId: 7,
  draftId: 4,
  candidate: { node_name: "Trim text", sections: [] },
  sentJson: '{"node_name":"Trim text"}',
  review: { controls: [{ section: "options", control: "column" }], lines: [3, 4] },
};

const input = {
  draftId: 4,
  revision: 12,
  design: { node_name: "Trim text" },
  key: "k",
  fileName: null,
  unsaved: true,
  selection: { section: "options", control: null },
  handEdits: ["Renamed a control"],
  replaceableInputs: [0],
  replaceableSettings: ["options.column"],
};

const CALLS = [
  { op: "turnInput", handEditsSince: null },
  { op: "turnInput", handEditsSince: "{}" },
  { op: "stamp" },
  { op: "apply", change },
  { op: "apply", change: { ...change, review: null } },
  { op: "undo", entryId: 7 },
  { op: "forget" },
  { op: "startNew" },
  { op: "copy", fileName: "trim_text.py", name: "Trim text copy" },
] as unknown as NodeDraftCall[];

describe("a call on the draft", () => {
  it("is given back as sent, as a copy, also after a trip through JSON", () => {
    for (const call of CALLS) {
      expect(parseNodeDraftCall(call)).toEqual(call);
      expect(parseNodeDraftCall(JSON.parse(JSON.stringify(call)))).toEqual(call);
    }
    const sent = { op: "apply", change: JSON.parse(JSON.stringify(change)) };
    const read = parseNodeDraftCall(sent) as Extract<NodeDraftCall, { op: "apply" }>;
    sent.change.candidate.node_name = "Changed later";
    expect(read.change.candidate).toMatchObject({ node_name: "Trim text" });
  });

  it.each([
    ["not an object", "undo"],
    ["an op it does not know", { op: "save" }],
    ["an op inherited from Object", { op: "toString" }],
    ["an extra field", { op: "stamp", draftId: 4 }],
    ["a missing field", { op: "undo" }],
    ["a negative entry", { op: "undo", entryId: -1 }],
    ["hand edits since something that is no draft", { op: "turnInput", handEditsSince: "" }],
    ["a copy without a name", { op: "copy", fileName: "a.py", name: "" }],
    ["a change whose candidate is a list", { op: "apply", change: { ...change, candidate: [] } }],
    [
      "a change whose sent draft is not JSON",
      { op: "apply", change: { ...change, sentJson: "{" } },
    ],
    [
      "a change lighting a line that is no number",
      { op: "apply", change: { ...change, review: { controls: [], lines: ["3"] } } },
    ],
  ])("refuses %s", (_, value) => {
    expect(parseNodeDraftCall(value)).toBeNull();
  });
});

describe("an answer to a call on the draft", () => {
  it.each([
    ["turnInput", input],
    ["turnInput", null],
    ["stamp", { draftId: 4, key: "k" }],
    ["stamp", null],
    ["apply", true],
    ["undo", false],
    ["forget", null],
    ["startNew", "kept"],
    ["copy", null],
  ] as const)("takes what %s can answer", (op, value) => {
    expect(isNodeDraftResult(op, value)).toBe(true);
  });

  it.each([
    ["turnInput", { ...input, design: null }],
    ["turnInput", { ...input, extra: 1 }],
    ["turnInput", { ...input, replaceableInputs: ["0"] }],
    ["stamp", { draftId: 4 }],
    ["apply", null],
    ["undo", "yes"],
    ["forget", true],
    ["startNew", "started"],
    ["copy", undefined],
  ] as const)("refuses what %s cannot answer", (op, value) => {
    expect(isNodeDraftResult(op, value)).toBe(false);
  });
});

describe("the draft in the context", () => {
  it("is null or every field of it", () => {
    const draft = {
      draftId: 4,
      name: "",
      sourceFile: null,
      dirty: false,
      controls: 0,
      undoable: false,
    };
    expect(isNodeDraftContext(null)).toBe(true);
    expect(isNodeDraftContext(draft)).toBe(true);
    expect(isNodeDraftContext({ ...draft, sourceFile: 3 })).toBe(false);
    expect(isNodeDraftContext({ ...draft, code: "x" })).toBe(false);
    const missing: Record<string, unknown> = { ...draft };
    delete missing.undoable;
    expect(isNodeDraftContext(missing)).toBe(false);
  });
});

describe("carrying out a call", () => {
  it("passes it to the port and answers JSON, null for a call that answers nothing", async () => {
    const port = fakeNodeDraftPort({
      turnInput: vi.fn(async () => input as never),
      apply: vi.fn(async () => true),
      undo: vi.fn(async () => false),
      forget: vi.fn(async () => undefined),
      startNew: vi.fn(async () => "new" as const),
      copy: vi.fn(async () => undefined),
    });
    expect(await runNodeDraftCall(port, { op: "turnInput", handEditsSince: "{}" })).toBe(input);
    expect(port.turnInput).toHaveBeenCalledWith("{}");
    expect(await runNodeDraftCall(port, { op: "stamp" })).toBeNull();
    expect(await runNodeDraftCall(port, { op: "apply", change: change as never })).toBe(true);
    expect(port.apply).toHaveBeenCalledWith(change);
    expect(await runNodeDraftCall(port, { op: "undo", entryId: 7 })).toBe(false);
    expect(port.undo).toHaveBeenCalledWith(7);
    expect(await runNodeDraftCall(port, { op: "forget" })).toBeNull();
    expect(await runNodeDraftCall(port, { op: "startNew" })).toBe("new");
    expect(await runNodeDraftCall(port, { op: "copy", fileName: "a.py", name: "A" })).toBeNull();
    expect(port.copy).toHaveBeenCalledWith("a.py", "A");
  });
});
