import { describe, expect, it } from "vitest";
import { positionsOf, wktToGeoJson } from "./wktGeometry";

describe("wktToGeoJson", () => {
  it("reads each kind of geometry", () => {
    expect(wktToGeoJson("POINT(4.9 52.37)")).toEqual({ type: "Point", coordinates: [4.9, 52.37] });
    expect(wktToGeoJson("LINESTRING (0 0, 1 1.5, 2 0)")).toEqual({
      type: "LineString",
      coordinates: [
        [0, 0],
        [1, 1.5],
        [2, 0],
      ],
    });
    expect(wktToGeoJson("POLYGON((0 0,4 0,4 4,0 0),(1 1,2 1,2 2,1 1))")).toEqual({
      type: "Polygon",
      coordinates: [
        [
          [0, 0],
          [4, 0],
          [4, 4],
          [0, 0],
        ],
        [
          [1, 1],
          [2, 1],
          [2, 2],
          [1, 1],
        ],
      ],
    });
    expect(wktToGeoJson("MULTILINESTRING((0 0,1 1),(2 2,3 3))")).toEqual({
      type: "MultiLineString",
      coordinates: [
        [
          [0, 0],
          [1, 1],
        ],
        [
          [2, 2],
          [3, 3],
        ],
      ],
    });
    expect(wktToGeoJson("MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))")).toEqual({
      type: "MultiPolygon",
      coordinates: [
        [
          [
            [0, 0],
            [1, 0],
            [1, 1],
            [0, 0],
          ],
        ],
        [
          [
            [5, 5],
            [6, 5],
            [6, 6],
            [5, 5],
          ],
        ],
      ],
    });
  });

  it("reads a multipoint written with or without inner parentheses", () => {
    const expected = {
      type: "MultiPoint",
      coordinates: [
        [1, 2],
        [3, 4],
      ],
    };
    expect(wktToGeoJson("MULTIPOINT((1 2),(3 4))")).toEqual(expected);
    expect(wktToGeoJson("MULTIPOINT(1 2, 3 4)")).toEqual(expected);
  });

  it("keeps x and y and reads past a third and fourth number", () => {
    expect(wktToGeoJson("POINT Z (1 2 3)")).toEqual({ type: "Point", coordinates: [1, 2] });
    expect(wktToGeoJson("POINT ZM (1 2 3 4)")).toEqual({ type: "Point", coordinates: [1, 2] });
    expect(wktToGeoJson("point(-1.5e2 .5)")).toEqual({ type: "Point", coordinates: [-150, 0.5] });
  });

  it("reads a collection and leaves its empty parts out", () => {
    expect(wktToGeoJson("GEOMETRYCOLLECTION(POINT(1 2),POINT EMPTY,LINESTRING(0 0,1 1))")).toEqual({
      type: "GeometryCollection",
      geometries: [
        { type: "Point", coordinates: [1, 2] },
        {
          type: "LineString",
          coordinates: [
            [0, 0],
            [1, 1],
          ],
        },
      ],
    });
  });

  it("answers null for empty geometry and for text that is not WKT in full", () => {
    for (const text of [
      "POINT EMPTY",
      "GEOMETRYCOLLECTION(POINT EMPTY)",
      "",
      "hello",
      "POINT(1)",
      "POINT(1 2",
      "POINT(1 2) trailing",
      "POINT(inf inf)",
      "CIRCLE(1 2)",
      "0x0101",
      null,
      42,
    ]) {
      expect(wktToGeoJson(text), String(text)).toBeNull();
    }
  });
});

describe("positionsOf", () => {
  it("lists every coordinate of a nested geometry", () => {
    const shape = wktToGeoJson(
      "GEOMETRYCOLLECTION(POINT(1 2),MULTIPOLYGON(((0 0,1 0,0 0)),((5 5,6 5,5 5))))",
    );
    expect(positionsOf(shape!)).toHaveLength(7);
  });
});
