import { describe, expect, it } from "vitest";
import { shortDtype, statedBy, tableOutsideSchema } from "./semanticFormat";

describe("statedBy", () => {
  it("names rules and an AI with its model", () => {
    expect(statedBy("inferred:flowfile-rules")).toBe("Rules");
    expect(statedBy("ai:openai/gpt-x")).toBe("AI openai/gpt-x");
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
