import { describe, expect, it } from "vitest";
import {
  attributeLabel,
  exampleQuestions,
  periodText,
  rationaleText,
  shortDtype,
  statedBy,
  tableOutsideSchema,
} from "./semanticFormat";

describe("statedBy", () => {
  it("names rules and an AI with its model", () => {
    expect(statedBy("inferred:flowfile-rules")).toBe("Rules");
    expect(statedBy("ai:openai/gpt-x")).toBe("AI openai/gpt-x");
  });

  it("reads a source stored with its provider twice with it once", () => {
    expect(statedBy("ai:openai/openai/haiku")).toBe("AI openai/haiku");
  });
});

describe("what a person reads in place of a stored word", () => {
  it("is words, not a stored key", () => {
    expect(["from_columns", "time_column", "aggregate"].map((a) => attributeLabel(a))).toEqual([
      "from columns",
      "time column",
      "kind of calculation",
    ]);
  });

  it("says where a join that was not measured gets measured, and leaves other reasons as they are", () => {
    const stored = "Direction not checked: compute was not available.";
    expect(rationaleText(stored)).toBe("Direction not measured yet. The Joins tab measures it.");
    expect(rationaleText("Suggested by AI.")).toBe("Suggested by AI.");
  });

  it("shows a period's start as its date and a time of day as it is", () => {
    expect(periodText("2025-12-29 00:00:00")).toBe("2025-12-29");
    expect(periodText("2025-12-29 09:30:00")).toBe("2025-12-29 09:30:00");
  });

  it("words an example so a metric named in the plural reads right", () => {
    const metrics = [
      { name: "shipped_orders", dimensions: ["status"] },
      { name: "revenue", dimensions: [] },
    ];
    expect(exampleQuestions(metrics)).toEqual([
      "Show shipped orders",
      "shipped orders by status",
      "Show revenue",
    ]);
  });
});

describe("tableOutsideSchema", () => {
  it("names the first table of another schema", () => {
    expect(tableOutsideSchema(["shop.sales.orders", "shop.crm.customers"], "shop.sales")).toBe(
      "shop.crm.customers",
    );
  });

  it("is null when every table is in the schema, or the tables are not known", () => {
    expect(tableOutsideSchema(["shop.sales.orders", "shop.sales.lines"], "shop.sales")).toBeNull();
    expect(tableOutsideSchema(undefined, "shop.sales")).toBeNull();
  });

  it("does not take a schema whose name starts the same for this one", () => {
    expect(tableOutsideSchema(["shop.sales_eu.orders"], "shop.sales")).toBe("shop.sales_eu.orders");
  });
});

describe("shortDtype", () => {
  it("keeps a short type as it is", () => {
    expect(shortDtype("Int64")).toBe("Int64");
    expect(shortDtype("List(String)")).toBe("List(String)");
  });

  it("names a long type by its kind, with a datetime's zone", () => {
    expect(shortDtype("Datetime(time_unit='us', time_zone=None)")).toBe("Datetime");
    expect(shortDtype("Datetime(time_unit='us', time_zone='UTC')")).toBe("Datetime · UTC");
    expect(shortDtype("Struct({'a': Int64, 'b': String})")).toBe("Struct");
    expect(shortDtype("List(Datetime(time_unit='us', time_zone='UTC'))")).toBe("List");
  });
});
