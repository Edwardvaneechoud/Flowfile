// A call on the Node Designer's draft and its answer are read strictly; the draft itself only as JSON.
import { describe, expect, it, vi } from "vitest";
import { fakeNodeDraftPort } from "../../../__fixtures__/assistantHost";
import {
  isNodeDraftContext,
  isNodeDraftResult,
  nodeDraftCallWire,
  parseNodeDraftCall,
  readNodeDraftResult,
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

const design = { node_name: "Trim text", class_name: "TrimText" };

/** An object as the desktop shell relays it: every key in alphabetical order. */
const relayed = (value: unknown): unknown => {
  if (Array.isArray(value)) return value.map(relayed);
  if (value === null || typeof value !== "object") return value;
  const fields = value as Record<string, unknown>;
  return Object.fromEntries(
    Object.keys(fields)
      .sort()
      .map((key) => [key, relayed(fields[key])]),
  );
};

const input = {
  draftId: 4,
  revision: 12,
  designJson: JSON.stringify(design),
  key: "k",
  fileName: null,
  unsaved: true,
  selection: { section: "options", control: null },
  handEdits: ["Renamed a control"],
  replaceableInputs: [0],
  replaceableSettings: ["options.column"],
  testError: "column 'iban' not found",
};

const { candidate: wireCandidate, ...wireRest } = change;
const wireChange = { ...wireRest, candidateJson: JSON.stringify(wireCandidate) };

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
      const wire = nodeDraftCallWire(call);
      expect(parseNodeDraftCall(wire)).toEqual(call);
      expect(parseNodeDraftCall(JSON.parse(JSON.stringify(wire)))).toEqual(call);
    }
  });

  it("keeps a draft's keys in their order when the shell relays the call with keys sorted", () => {
    const candidate = {
      node_name: "Trim text",
      class_name: "TrimText",
      example: { b: [1], a: [2] },
    };
    const call = { op: "apply", change: { ...change, candidate } } as unknown as NodeDraftCall;
    const read = parseNodeDraftCall(relayed(nodeDraftCallWire(call))) as Extract<
      NodeDraftCall,
      { op: "apply" }
    >;
    expect(JSON.stringify(read.change.candidate)).toBe(JSON.stringify(candidate));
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
    ["a change whose candidate crosses as an object", { op: "apply", change }],
    [
      "a change whose candidate is a list",
      { op: "apply", change: { ...wireChange, candidateJson: "[]" } },
    ],
    [
      "a change whose sent draft is not JSON",
      { op: "apply", change: { ...wireChange, sentJson: "{" } },
    ],
    [
      "a change lighting a line that is no number",
      { op: "apply", change: { ...wireChange, review: { controls: [], lines: ["3"] } } },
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
    ["turnInput", { ...input, designJson: "[]" }],
    ["turnInput", { ...input, design }],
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
      turnInput: vi.fn(async () => ({ ...input, designJson: undefined, design }) as never),
      apply: vi.fn(async () => true),
      undo: vi.fn(async () => false),
      forget: vi.fn(async () => undefined),
      startNew: vi.fn(async () => "new" as const),
      copy: vi.fn(async () => undefined),
    });
    const answer = await runNodeDraftCall(port, { op: "turnInput", handEditsSince: "{}" });
    expect(answer).toEqual(input);
    // read back, the draft has its keys in the order the designer holds them, relayed or not
    const read = readNodeDraftResult("turnInput", relayed(answer)) as { design: unknown };
    expect(JSON.stringify(read.design)).toBe(JSON.stringify(design));
    expect(readNodeDraftResult("turnInput", null)).toBeNull();
    expect(readNodeDraftResult("apply", true)).toBe(true);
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
