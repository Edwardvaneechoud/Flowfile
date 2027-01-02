import { describe, expect, it } from "vitest";
import type { FileColumn, TableExample } from "../../../../../types/node.types";
import {
  ACTION_OPTIONS,
  columnOptions,
  geometryOptions,
  measureColumns,
  missingSettingsError,
  normalizeCrs,
  onlyGeometryColumn,
  optionHint,
  valueOptions,
} from "./geo";

const POINT = `Extension('geoarrow.point', Struct({'x': Float64, 'y': Float64}), '{"crs":"EPSG:4326"}')`;

const column = (name: string, geometry = false) =>
  ({
    name,
    data_type: geometry ? POINT : "String",
    semantic_type: geometry ? "geometry" : null,
  }) as FileColumn;

const table = (...table_schema: FileColumn[]) =>
  ({ table_schema, columns: table_schema.map((c) => c.name) }) as TableExample;

describe("column options", () => {
  it("lists every column with its type", () => {
    expect(columnOptions(table(column("city"), column("shop", true)))).toEqual([
      { value: "city", description: "String" },
      { value: "shop", description: "Point, EPSG:4326" },
    ]);
  });

  it("falls back to names when the types are not known", () => {
    expect(columnOptions({ ...table(), columns: ["x"] })).toEqual([
      { value: "x", description: "" },
    ]);
  });

  it("keeps only the columns core calls geometry", () => {
    const input = table(column("city"), column("shop", true));
    expect(geometryOptions(input).map((o) => o.value)).toEqual(["shop"]);
  });

  it("keeps only the plain columns to group or order by", () => {
    const input = table(column("city"), column("shop", true));
    expect(valueOptions(input).map((o) => o.value)).toEqual(["city"]);
    expect(valueOptions({ ...table(), columns: ["x"] }).map((o) => o.value)).toEqual(["x"]);
  });

  it("is empty without an input", () => {
    expect(columnOptions(null)).toEqual([]);
    expect(valueOptions(null)).toEqual([]);
    expect(geometryOptions(undefined)).toEqual([]);
  });
});

describe("onlyGeometryColumn", () => {
  it("names the column only when there is exactly one", () => {
    expect(onlyGeometryColumn(table(column("city"), column("shop", true)))).toBe("shop");
    expect(onlyGeometryColumn(table(column("a", true), column("b", true)))).toBe("");
    expect(onlyGeometryColumn(table(column("city")))).toBe("");
    expect(onlyGeometryColumn(null)).toBe("");
  });
});

describe("optionHint", () => {
  it("describes the chosen option as a sentence, and nothing for an unknown one", () => {
    expect(optionHint(ACTION_OPTIONS, "intersection")).toBe("The area the two share.");
    expect(optionHint(ACTION_OPTIONS, "")).toBe("");
  });
});

describe("measureColumns", () => {
  it("names a column after the geometry and the measure, in the order chosen", () => {
    const names = measureColumns("zone", ["centroid", "area", "bounding_box"]).map((c) => c.name);
    expect(names).toEqual(["zone_centroid", "zone_area", "zone_bounding_box"]);
  });
});

describe("normalizeCrs", () => {
  it("turns a cleared field into null and trims a typed code", () => {
    expect(normalizeCrs(undefined)).toBeNull();
    expect(normalizeCrs(" ")).toBeNull();
    expect(normalizeCrs(" EPSG:2154 ")).toBe("EPSG:2154");
  });
});

describe("missingSettingsError", () => {
  it("names every empty setting", () => {
    expect(missingSettingsError("Buffer", { "a geometry column": "" })).toBe(
      "Buffer still needs a geometry column.",
    );
    expect(
      missingSettingsError("Buffer", { "a column": "", "a distance": null, "a name": " " }),
    ).toBe("Buffer still needs a column, a distance and a name.");
  });

  it("accepts zero as filled in", () => {
    expect(missingSettingsError("Buffer", { "a distance": 0, "a column": "shop" })).toBeNull();
  });
});
