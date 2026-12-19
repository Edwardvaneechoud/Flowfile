import { describe, expect, it } from "vitest";
import { hasSampleData, inputPorts, populatedPortsBeyond, portSummary } from "./inputPorts";
import { emptyTable, type SampleTable } from "./sampleData";

const orders: SampleTable = {
  columns: [
    { name: "customer_id", dtype: "int" },
    { name: "amount", dtype: "int" },
  ],
  rows: [
    { customer_id: "7", amount: "40" },
    { customer_id: "8", amount: "12" },
  ],
};
const customers: SampleTable = {
  columns: [
    { name: "customer_id", dtype: "int" },
    { name: "name", dtype: "str" },
  ],
  rows: [{ customer_id: "7", name: "Ada" }],
};

describe("inputPorts", () => {
  it.each([0, 1, 2, 3, 10])("lists %i ports in handle order", (count) => {
    const ports = inputPorts(count, [], []);
    expect(ports.map((p) => p.index)).toEqual([...Array(count).keys()]);
    expect(ports.map((p) => p.name)).toEqual([...Array(count).keys()].map((i) => `Input ${i}`));
  });

  it("names ports by label and counts each table on its own", () => {
    const [first, second] = inputPorts(2, ["Orders", " Customers "], [orders, customers]);
    expect(first).toMatchObject({ name: "Orders", fullName: "Input 0: Orders", rows: 2 });
    expect(second).toMatchObject({ name: "Customers", fullName: "Input 1: Customers" });
    expect(portSummary(first)).toBe("2 rows · 2 columns");
    expect(portSummary(second)).toBe("1 row · 2 columns");
  });

  it("numbers repeated labels and keeps long ones whole", () => {
    const long = "A very long input name that has to be truncated";
    const ports = inputPorts(4, ["Orders", "", "Orders", long], []);
    expect(ports.map((p) => p.name)).toEqual(["Orders (0)", "Input 1", "Orders (2)", long]);
    expect(ports[3].fullName).toBe(`Input 3: ${long}`);
  });

  it("ignores labels past the port count", () => {
    expect(inputPorts(1, ["Orders", "Orders"], [])[0].name).toBe("Orders");
  });
});

describe("test data", () => {
  it("treats the blank starter grid as empty", () => {
    expect(hasSampleData(emptyTable())).toBe(false);
    expect(hasSampleData(undefined)).toBe(false);
    expect(portSummary(inputPorts(1, [], [emptyTable()])[0])).toBe("No rows yet");
    expect(hasSampleData({ ...emptyTable(), rows: [{ column_1: " " }] })).toBe(true);
    expect(hasSampleData(customers)).toBe(true);
  });

  it("finds the populated ports a reduction would remove", () => {
    const ports = inputPorts(3, ["Orders", "Customers"], [orders, customers, emptyTable()]);
    expect(populatedPortsBeyond(ports, 1).map((p) => p.name)).toEqual(["Customers"]);
    expect(populatedPortsBeyond(ports, 2)).toEqual([]);
  });
});
