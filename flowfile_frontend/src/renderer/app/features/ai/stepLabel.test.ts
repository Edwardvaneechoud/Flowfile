import { describe, expect, it } from "vitest";
import { changeText, stepLabel, stepRules } from "./stepLabel";

describe("stepLabel", () => {
  const label = (type: string, settings: Record<string, unknown>) => stepLabel(type, settings);

  it("says what each kind of step does with which columns", () => {
    expect(label("read", { received_file: { path: "/data/in/orders.csv" } })).toBe("orders.csv");
    expect(
      label("join", {
        join_input: { how: "left", join_mapping: [{ left_col: "sku", right_col: "sku" }] },
      }),
    ).toBe("left join on sku");
    expect(
      label("sort", {
        sort_input: [
          { column: "month", how: "asc" },
          { column: "revenue", how: "desc" },
        ],
      }),
    ).toBe("by month, revenue (high to low)");
    expect(
      label("formula", {
        functions: [
          { field: { name: "revenue" }, function: "[quantity] * [unit_price]" },
          { field: { name: "margin" }, function: "[revenue] - [cost]" },
        ],
      }),
    ).toBe("revenue, margin");
    expect(
      label("group_by", {
        groupby_input: {
          agg_cols: [
            { old_name: "month", agg: "groupby", new_name: "month" },
            { old_name: "revenue", agg: "sum", new_name: "total" },
          ],
        },
      }),
    ).toBe("by month: sum of revenue");
    expect(
      label("select", {
        select_input: [
          { old_name: "a", new_name: "b", keep: true },
          { old_name: "c", new_name: "c", keep: false },
        ],
      }),
    ).toBe("rename a → b; drop c");
  });

  it("prefers the step's own description and says nothing it does not know", () => {
    expect(label("filter", { description: "Paid only", filter_input: {} })).toBe("Paid only");
    expect(label("polars_code", { polars_code_input: { polars_code: "input_df" } })).toBeNull();
    expect(stepLabel("read", undefined)).toBeNull();
    expect(stepRules("someones_node", { settings: { a: 1 } })).toEqual([]);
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
