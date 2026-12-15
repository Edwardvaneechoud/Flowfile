import { describe, expect, it } from "vitest";
import type { GraphDiffPayload, StagedAddition, StagedSchemaColumn } from "./aiDiffTypes";
import {
  columnBadge,
  columnChange,
  hasChange,
  inputSchemaOf,
  namesPreview,
  summaryText,
  typeSummary,
} from "./diffSteps";

const col = (name: string, data_type: string | null = "String"): StagedSchemaColumn => ({
  name,
  data_type,
  nullable: null,
});

const addition = (
  nodeId: number,
  upstream: number[],
  schema: StagedSchemaColumn[] | null,
  right: number | null = null,
): StagedAddition => ({
  node_type: "formula",
  settings: { node_id: nodeId },
  insertion_context: {
    upstream_node_ids: upstream,
    right_input_node_id: right,
    pos_x: 0,
    pos_y: 0,
  },
  predicted_output_schema: schema,
  audit_id: null,
});

const diffOf = (parts: Partial<GraphDiffPayload>): GraphDiffPayload => ({
  diff_id: "d1",
  session_id: "s1",
  flow_id: 1,
  rationale: null,
  additions: [],
  modifications: [],
  connections_added: [],
  deletions: [],
  connections_removed: [],
  ...parts,
});

describe("columnChange", () => {
  it("tells added, removed and retyped columns apart by name", () => {
    const change = columnChange(
      [col("a"), col("b"), col("c")],
      [col("c"), col("a", "Float64"), col("d")],
    );
    expect(change.added.map((c) => c.name)).toEqual(["d"]);
    expect(change.removed.map((c) => c.name)).toEqual(["b"]);
    expect(change.retyped).toEqual([{ name: "a", from: "String", to: "Float64" }]);
    expect(change.unchanged).toBe(1);
    expect(hasChange(change)).toBe(true);
  });

  it("does not count a new order as a change", () => {
    expect(hasChange(columnChange([col("a"), col("b")], [col("b"), col("a")]))).toBe(false);
  });
});

describe("columnBadge", () => {
  const base = [col("a"), col("b")];

  it("has no badge without a predicted output", () => {
    expect(columnBadge(base, null)).toBeNull();
    expect(columnBadge(base, [])).toBeNull();
  });

  it("counts the columns when the input is not known", () => {
    expect(columnBadge(null, base)).toEqual({ text: "2 columns", tone: "neutral" });
    expect(columnBadge(null, [col("a")])).toEqual({ text: "1 column", tone: "neutral" });
  });

  it("says the columns stay the same", () => {
    expect(columnBadge(base, base)).toEqual({ text: "Same columns", tone: "neutral" });
  });

  it("names a single kind of change in full", () => {
    expect(columnBadge(base, [...base, col("c")])).toEqual({ text: "+1 column", tone: "add" });
    expect(columnBadge(base, [col("a")])).toEqual({ text: "−1 column", tone: "remove" });
    expect(columnBadge(base, [col("a", "Int64"), col("b")])).toEqual({
      text: "1 column retyped",
      tone: "change",
    });
  });

  it("joins mixed changes", () => {
    expect(columnBadge(base, [col("a"), col("c"), col("d")])).toEqual({
      text: "+2, −1 columns",
      tone: "change",
    });
    expect(columnBadge(base, [col("a", "Int64"), col("c")])).toEqual({
      text: "+1, −1, 1 retyped",
      tone: "change",
    });
  });
});

describe("typeSummary and namesPreview", () => {
  it("names the type all columns share", () => {
    expect(typeSummary([col("a"), col("b")])).toBe("2 columns, all String");
    expect(typeSummary([col("a"), col("b", "Int64")])).toBe("2 columns");
    expect(typeSummary([col("a", null), col("b", null)])).toBe("2 columns");
    expect(typeSummary([col("a")])).toBe("1 column");
  });

  it("cuts a long list of names", () => {
    const columns = ["a", "b", "c", "d"].map((name) => col(name));
    expect(namesPreview(columns, 2)).toBe("a, b and 2 more");
    expect(namesPreview(columns, 4)).toBe("a, b, c, d");
  });
});

describe("inputSchemaOf", () => {
  const first = addition(1, [], [col("a")]);

  it("reads the step of the change that feeds it", () => {
    const second = addition(2, [1], [col("a"), col("b")]);
    expect(inputSchemaOf(diffOf({ additions: [first, second] }), second)).toEqual([col("a")]);
  });

  it("prefers what a changed step will put out", () => {
    const second = addition(2, [7], [col("x")]);
    const diff = diffOf({
      additions: [second],
      modifications: [
        {
          node_id: 7,
          node_type: "select",
          old_settings: {},
          new_settings: {},
          predicted_output_schema: [col("x"), col("y")],
          audit_id: null,
        },
      ],
    });
    expect(inputSchemaOf(diff, second)).toEqual([col("x"), col("y")]);
  });

  it("gives null for a source, a canvas input and a second input", () => {
    const fromCanvas = addition(2, [9], [col("a")]);
    const joined = addition(3, [1], [col("a")], 2);
    const diff = diffOf({ additions: [first, fromCanvas, joined] });
    expect(inputSchemaOf(diff, first)).toBeNull();
    expect(inputSchemaOf(diff, fromCanvas)).toBeNull();
    expect(inputSchemaOf(diff, joined)).toBeNull();
  });
});

describe("summaryText", () => {
  it("counts each kind of operation", () => {
    const diff = diffOf({
      additions: [addition(1, [], null), addition(2, [1], null)],
      deletions: [{ delete_node_id: 4, audit_id: null }],
      connections_removed: [{ connection: {}, audit_id: null }],
    });
    expect(summaryText(diff)).toBe("2 new steps, 1 step removed, 1 connection removed");
    expect(summaryText(diffOf({}))).toBe("No operations");
  });
});
