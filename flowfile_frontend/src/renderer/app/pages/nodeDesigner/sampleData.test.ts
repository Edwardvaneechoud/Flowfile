// Sample-data helpers: row<->column conversion, dtype coercion, CSV parsing, caps.
import { describe, expect, it } from "vitest";
import {
  MAX_SAMPLE_COLS,
  MAX_SAMPLE_ROWS,
  coerceCell,
  columnDataToTable,
  parseCsv,
  sampleColumnsToFileColumns,
  tableToColumnData,
  tableToRawData,
  withSampleColumn,
  withSampleRow,
  type SampleTable,
} from "./sampleData";

describe("coerceCell", () => {
  it("coerces per dtype and treats empty as null", () => {
    expect(coerceCell("42", "int")).toBe(42);
    expect(coerceCell("3.5", "float")).toBe(3.5);
    expect(coerceCell("true", "bool")).toBe(true);
    expect(coerceCell("no", "bool")).toBe(false);
    expect(coerceCell("hello", "str")).toBe("hello");
    expect(coerceCell("", "int")).toBeNull();
    expect(coerceCell("not-a-number", "int")).toBeNull();
  });

  it("keeps date/datetime as strings", () => {
    expect(coerceCell("2024-01-01", "date")).toBe("2024-01-01");
    expect(coerceCell("2024-01-01T00:00:00", "datetime")).toBe("2024-01-01T00:00:00");
  });
});

describe("tableToColumnData", () => {
  it("produces column-oriented JSON scalars", () => {
    const table: SampleTable = {
      columns: [
        { name: "city", dtype: "str" },
        { name: "sales", dtype: "int" },
      ],
      rows: [
        { city: "NY", sales: "10" },
        { city: "SF", sales: "20" },
      ],
    };
    expect(tableToColumnData(table)).toEqual({
      city: ["NY", "SF"],
      sales: [10, 20],
    });
  });
});

describe("tableToRawData", () => {
  it("carries each column's Polars dtype so whole numbers stay floats on the wire", () => {
    const table: SampleTable = {
      columns: [
        { name: "name", dtype: "str" },
        { name: "value", dtype: "float" },
      ],
      rows: [
        { name: "bob", value: "21" },
        { name: "magret", value: "62.1" },
      ],
    };
    expect(tableToRawData(table)).toEqual({
      columns: [
        { name: "name", data_type: "String" },
        { name: "value", data_type: "Float64" },
      ],
      data: [
        ["bob", "magret"],
        [21, 62.1],
      ],
    });
  });

  it("coerces empty cells to null per column", () => {
    const table: SampleTable = {
      columns: [{ name: "n", dtype: "int" }],
      rows: [{ n: "1" }, { n: "" }],
    };
    expect(tableToRawData(table).data).toEqual([[1, null]]);
  });
});

describe("columnDataToTable", () => {
  it("round-trips column data back into a grid, inferring dtypes", () => {
    const table = columnDataToTable({ city: ["NY", "SF"], sales: [10, 20] });
    expect(table.columns).toEqual([
      { name: "city", dtype: "str" },
      { name: "sales", dtype: "int" },
    ]);
    expect(table.rows).toEqual([
      { city: "NY", sales: "10" },
      { city: "SF", sales: "20" },
    ]);
  });

  it("round trips through tableToColumnData for the same values", () => {
    const original = { a: [1, 2, 3], b: ["x", "y", "z"] };
    expect(tableToColumnData(columnDataToTable(original))).toEqual(original);
  });

  it("round trips nested list/struct example values without flattening them", () => {
    const original = {
      station_id: ["a", "b"],
      vehicle_types_available: [
        [
          { vehicle_type_id: "1", count: 3 },
          { vehicle_type_id: "2", count: 1 },
        ],
        [{ vehicle_type_id: "1", count: 0 }],
      ],
      meta: [
        { region: "north", tags: ["a", "b"] },
        { region: "south", tags: [] },
      ],
    };
    const table = columnDataToTable(original);
    expect(table.columns).toEqual([
      { name: "station_id", dtype: "str" },
      { name: "vehicle_types_available", dtype: "list" },
      { name: "meta", dtype: "struct" },
    ]);
    expect(tableToColumnData(table)).toEqual(original);
    expect(tableToRawData(table).columns).toEqual([
      { name: "station_id", data_type: "String" },
      { name: "vehicle_types_available", data_type: "List" },
      { name: "meta", data_type: "Struct" },
    ]);
  });

  it("coerces an unparseable nested cell to null instead of a string", () => {
    const table: SampleTable = {
      columns: [{ name: "items", dtype: "list" }],
      rows: [{ items: "[1, 2]" }, { items: "not json" }],
    };
    expect(tableToColumnData(table)).toEqual({ items: [[1, 2], null] });
  });
});

describe("sampleColumnsToFileColumns", () => {
  it("maps grid dtypes to the Polars type-names the ColumnSelector filters on", () => {
    const result = sampleColumnsToFileColumns([
      { name: "age", dtype: "int" },
      { name: "income", dtype: "float" },
      { name: "city", dtype: "str" },
      { name: "active", dtype: "bool" },
    ]);
    expect(result.map((c) => [c.name, c.data_type])).toEqual([
      ["age", "Int64"],
      ["income", "Float64"],
      ["city", "String"],
      ["active", "Boolean"],
    ]);
  });

  it("tags each column with its readable data_type_group for group filters", () => {
    const result = sampleColumnsToFileColumns([
      { name: "age", dtype: "int" },
      { name: "income", dtype: "float" },
      { name: "city", dtype: "str" },
      { name: "active", dtype: "bool" },
      { name: "created", dtype: "datetime" },
    ]);
    expect(result.map((c) => c.data_type_group)).toEqual([
      "Numeric",
      "Numeric",
      "String",
      "Boolean",
      "Date",
    ]);
  });
});

describe("parseCsv", () => {
  it("parses comma-delimited text with a header row", () => {
    const table = parseCsv("city,sales\nNY,10\nSF,20");
    expect(table.columns.map((c) => c.name)).toEqual(["city", "sales"]);
    expect(table.columns[1].dtype).toBe("int");
    expect(table.rows).toEqual([
      { city: "NY", sales: "10" },
      { city: "SF", sales: "20" },
    ]);
  });

  it("sniffs tab delimiters", () => {
    const table = parseCsv("a\tb\n1\t2");
    expect(table.columns.map((c) => c.name)).toEqual(["a", "b"]);
    expect(table.rows).toEqual([{ a: "1", b: "2" }]);
  });

  it("returns an empty table for blank text", () => {
    expect(parseCsv("   ")).toEqual({ columns: [], rows: [] });
  });

  it("caps rows and columns", () => {
    const header = Array.from({ length: MAX_SAMPLE_COLS + 5 }, (_, i) => `c${i}`).join(",");
    const bodyRow = Array.from({ length: MAX_SAMPLE_COLS + 5 }, () => "1").join(",");
    const rows = Array.from({ length: MAX_SAMPLE_ROWS + 10 }, () => bodyRow).join("\n");
    const table = parseCsv(`${header}\n${rows}`);
    expect(table.columns.length).toBe(MAX_SAMPLE_COLS);
    expect(table.rows.length).toBe(MAX_SAMPLE_ROWS);
  });
});

describe("adding to a table", () => {
  const table: SampleTable = {
    columns: [
      { name: "column_2", dtype: "int" },
      { name: "name", dtype: "str" },
    ],
    rows: [{ column_2: "1", name: "Ada" }],
  };

  it("adds a text column under a name none has, empty in every row", () => {
    const next = withSampleColumn(table);
    expect(next.columns.map((c) => c.name)).toEqual(["column_2", "name", "column_3"]);
    expect(next.rows).toEqual([{ column_2: "1", name: "Ada", column_3: "" }]);
    expect(table.columns).toHaveLength(2);
  });

  it("adds an empty row with every column", () => {
    const next = withSampleRow(table);
    expect(next.rows).toEqual([
      { column_2: "1", name: "Ada" },
      { column_2: "", name: "" },
    ]);
    expect(table.rows).toHaveLength(1);
  });

  it("leaves a table at its limit as it is", () => {
    const wide = parseCsv(Array.from({ length: MAX_SAMPLE_COLS }, (_, i) => `c${i}`).join(","));
    expect(withSampleColumn(wide)).toBe(wide);
    const tall: SampleTable = {
      columns: [{ name: "a", dtype: "str" }],
      rows: Array.from({ length: MAX_SAMPLE_ROWS }, () => ({ a: "" })),
    };
    expect(withSampleRow(tall)).toBe(tall);
  });
});
