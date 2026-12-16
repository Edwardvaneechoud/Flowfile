// The code the review panel shows for a staged node, and the lines a change to it touched.
import { describe, expect, it } from "vitest";
import type { ModificationItem } from "./aiDiffTypes";
import { codeChangeOf, codeOfNode } from "./stagedCode";

const change = (node_type: string, before: unknown, after: unknown): ModificationItem => ({
  node_id: 4,
  node_type,
  old_settings: before as Record<string, unknown>,
  new_settings: after as Record<string, unknown>,
  predicted_output_schema: null,
  audit_id: null,
});

describe("codeOfNode", () => {
  it("shows the code of a Polars Code, SQL Query or Python Script node, and none for other nodes", () => {
    const polars = "output_df = input_df.filter(pl.col('amount') > 100)";
    expect(codeOfNode("polars_code", { polars_code_input: { polars_code: polars } })).toEqual({
      language: "python",
      code: polars,
    });
    expect(codeOfNode("sql_query", { sql_query_input: { sql_code: "select * from df" } })).toEqual({
      language: "sql",
      code: "select * from df",
    });
    const cells = [
      { id: "a", code: "x = 1\n" },
      { id: "b", code: " " },
      { id: "c", code: "y = 2" },
    ];
    expect(codeOfNode("python_script", { python_script_input: { code: "", cells } })).toEqual({
      language: "python",
      code: "# %%\nx = 1\n\n# %%\ny = 2",
    });
    expect(codeOfNode("python_script", { python_script_input: { code: "print(1)" } })?.code).toBe(
      "print(1)",
    );
    expect(codeOfNode("filter", { filter_input: { advanced_filter: "[a] > 1" } })).toBeNull();
    expect(codeOfNode("polars_code", {})).toBeNull();
  });
});

describe("codeChangeOf", () => {
  it("marks the lines the change removed and the ones it added", () => {
    const before = "df = input_df\ndf = df.filter(pl.col('a') > 1)\noutput_df = df";
    const after =
      "df = input_df\ndf = df.filter(pl.col('a') > 100)\ndf = df.sort('a')\noutput_df = df";
    const result = codeChangeOf(
      change(
        "polars_code",
        { polars_code_input: { polars_code: before } },
        { polars_code_input: { polars_code: after } },
      ),
    );
    expect(result).toMatchObject({ same: false, removed: [2], added: [2, 3] });
    expect(result?.before.code).toBe(before);
    expect(result?.after.code).toBe(after);

    const unchanged = codeChangeOf(
      change(
        "python_script",
        { python_script_input: { code: "x = 1" }, output_names: ["main"] },
        { python_script_input: { code: "x = 1" }, output_names: ["main", "other"] },
      ),
    );
    expect(unchanged).toMatchObject({ same: true, removed: [], added: [] });
    expect(codeChangeOf(change("filter", {}, {}))).toBeNull();
  });
});
