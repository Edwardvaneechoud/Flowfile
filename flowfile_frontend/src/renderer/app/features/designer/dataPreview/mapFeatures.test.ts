import { describe, expect, it } from "vitest";
import type { NodeMapRows } from "../../../types/node.types";
import { buildMapLayers, hoverLines, mapNotes, mapRefusal } from "./mapFeatures";

const answer = (over: Partial<NodeMapRows>): NodeMapRows => ({
  geometry_columns: [{ name: "point", crs: "EPSG:4326", boxed: 0 }],
  skipped: {},
  columns: ["city"],
  rows: [],
  limit: 1000,
  has_more: false,
  ...over,
});

describe("buildMapLayers", () => {
  it("draws one shape per filled geometry cell and frames them all", () => {
    const layers = buildMapLayers(
      answer({
        geometry_columns: [
          { name: "point", crs: "EPSG:4326", boxed: 0 },
          { name: "zone", crs: "EPSG:4326", boxed: 0 },
        ],
        rows: [
          { city: "Amsterdam", point: "POINT(4.9 52.37)", zone: "POLYGON((4 52,5 52,5 53,4 52))" },
          { city: "Nowhere", point: null, zone: "POLYGON EMPTY" },
          { city: "Utrecht", point: "POINT(5.12 52.09)", zone: null },
        ],
      }),
    );

    expect(layers.drawn).toEqual({ point: 2, zone: 1 });
    expect(layers.features.map((f) => [f.column, f.rowIndex])).toEqual([
      ["point", 0],
      ["point", 2],
      ["zone", 0],
    ]);
    expect(layers.bounds).toEqual([
      [52, 4],
      [53, 5.12],
    ]);
    expect(layers.unreadable).toBe(0);
  });

  it("leaves out a shape whose coordinates are not a longitude and latitude", () => {
    const layers = buildMapLayers(
      answer({ rows: [{ point: "POINT(136800 455900)" }, { point: "POINT(5 52)" }] }),
    );

    expect(layers.offMap).toEqual({ point: 1 });
    expect(layers.drawn).toEqual({ point: 1 });
    expect(layers.bounds).toEqual([
      [52, 5],
      [52, 5],
    ]);
  });

  it("counts text that is no geometry and has no bounds when nothing is drawn", () => {
    const layers = buildMapLayers(answer({ rows: [{ point: "0x0101000000" }] }));

    expect(layers.unreadable).toBe(1);
    expect(layers.features).toEqual([]);
    expect(layers.bounds).toBeNull();
  });
});

describe("hoverLines", () => {
  it("lists the other columns, skips empty values and cuts long ones", () => {
    const row = { city: "Amsterdam", note: null, n: 3, text: "x".repeat(200), point: "POINT(1 2)" };

    const lines = hoverLines(row, ["city", "note", "n", "text"]);

    expect(lines.slice(0, 2)).toEqual([
      ["city", "Amsterdam"],
      ["n", "3"],
    ]);
    expect(lines[2][1]).toHaveLength(81);
  });

  it("stops at the most lines a hover shows", () => {
    const columns = Array.from({ length: 20 }, (_, i) => `c${i}`);
    const row = Object.fromEntries(columns.map((c) => [c, 1]));

    expect(hoverLines(row, columns)).toHaveLength(8);
  });
});

describe("mapNotes", () => {
  it("says nothing when every row is drawn as it is", () => {
    const full = answer({ rows: [{ point: "POINT(5 52)" }] });

    expect(mapNotes(full, buildMapLayers(full))).toEqual([]);
  });

  it("says what is cut off, boxed, off the map and left out", () => {
    const partial = answer({
      geometry_columns: [
        { name: "point", crs: null, boxed: 0 },
        { name: "zone", crs: "EPSG:4326", boxed: 2 },
      ],
      skipped: {
        raw: '"raw" holds its geometry as wkb text: read it with geo.from_wkb in Polars code to draw it.',
      },
      rows: [{ point: "POINT(136800 455900)", zone: "POLYGON((4 52,5 52,5 53,4 52))" }],
      has_more: true,
    });

    expect(mapNotes(partial, buildMapLayers(partial))).toEqual([
      "Showing the first 1,000 rows.",
      '1 shape in "point" is not in longitude and latitude and the column names no coordinate system, so it is not drawn.',
      '2 shapes in "zone" have too many points to draw and are shown as a bounding box.',
      '"raw" holds its geometry as wkb text: read it with geo.from_wkb in Polars code to draw it.',
    ]);
  });
});

describe("mapRefusal", () => {
  it("passes on core's sentence for a 409 and a 422 only", () => {
    const refused = (status: number, detail: unknown) => ({
      response: { status, data: { detail } },
    });

    expect(mapRefusal(refused(409, "Run the flow first."))).toBe("Run the flow first.");
    expect(mapRefusal(refused(422, "This result has no geometry column to draw."))).toBe(
      "This result has no geometry column to draw.",
    );
    expect(mapRefusal(refused(500, "boom"))).toBeNull();
    expect(mapRefusal(refused(422, [{ msg: "x" }]))).toBeNull();
    expect(mapRefusal(new Error("network"))).toBeNull();
  });
});
