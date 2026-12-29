import { describe, expect, it } from "vitest";
import { changeText, stepLabel, stepRules } from "./stepLabel";

describe("stepLabel", () => {
  it("prefers the step's own description, then core's label, then its first rule", () => {
    const keepsOne = { select_input: [{ old_name: "a", new_name: "a", keep: true }] };
    expect(stepLabel("filter", { description: "Paid only" }, "[a] > 1")).toBe("Paid only");
    expect(stepLabel("filter", {}, "[a] > 1")).toBe("[a] > 1");
    expect(stepLabel("select", keepsOne, "")).toBe("Keeps a");
    expect(stepLabel("read", undefined)).toBeNull();
    expect(stepRules("someones_node", { settings: { a: 1 } })).toEqual([]);
    expect(stepRules("polars_code", {}, "input_df")).toEqual([]);
  });
});

describe("stepRules", () => {
  it("writes the rules as sentences", () => {
    const basic = { field: "status", operator: "not_equals", value: "refunded" };
    expect(stepRules("filter", { filter_input: { mode: "basic", basic_filter: basic } })).toEqual([
      "Keeps rows where status is not refunded",
    ]);
    expect(
      stepRules("filter", { filter_input: { mode: "advanced", advanced_filter: "[amount] > 5" } }),
    ).toEqual(["Keeps rows where [amount] > 5"]);
    expect(
      stepRules("formula", { function: { field: { name: "net" }, function: "[gross] - [tax]" } }),
    ).toEqual(["net = [gross] - [tax]"]);
    expect(
      stepRules("group_by", {
        groupby_input: {
          agg_cols: [
            { old_name: "month", agg: "groupby" },
            { old_name: "price", agg: "mean", new_name: "avg_price" },
          ],
        },
      }),
    ).toEqual(["One row per month", "avg_price: average of price"]);
  });
});

describe("changeText", () => {
  it("tells a move and a new description from new settings", () => {
    const before = { pos_x: 1, description: "a", sort_input: [] };
    expect(changeText(before, { ...before, pos_x: 9 })).toBe("Moved on the canvas");
    expect(changeText(before, { ...before, description: "b" })).toBe("Description changed");
    expect(changeText(before, { ...before, pos_x: 9, sort_input: [{ column: "a" }] })).toBe(
      "Settings changed",
    );
  });
});
