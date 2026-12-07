import { describe, expect, it } from "vitest";
import { computeDropCell, firstFreeRow, makeRoomFor, rowsRestoredAfterResize } from "./gridDrop";

// Defaults matching DashboardCanvas: 12 cols, row height 40, margin [8,8],
// default tile width 6. A 1000px-wide grid → colW = (1000 - 8*13)/12 = 74.6667.
const base = { rect: { left: 0, top: 0, width: 1000 }, cols: 12, rowHeight: 40, margin: 8, w: 6 };

describe("computeDropCell", () => {
  it("rounds a mid-grid drop to the nearest cell", () => {
    expect(computeDropCell({ ...base, clientX: 400, clientY: 200 })).toEqual({ x: 5, y: 4 });
  });

  it("clamps x so a 6-wide tile never overflows past the last column", () => {
    expect(computeDropCell({ ...base, clientX: 990, clientY: 0 }).x).toBe(6); // cols - w
  });

  it("clamps negative offsets to the origin", () => {
    expect(computeDropCell({ ...base, clientX: 0, clientY: 0 })).toEqual({ x: 0, y: 0 });
  });

  it("subtracts the grid's left/top offset (scroll-corrected via getBoundingClientRect)", () => {
    // Same relative pointer as the mid-grid case, but the grid box is offset.
    const offset = { ...base, rect: { left: 100, top: 50, width: 1000 } };
    expect(computeDropCell({ ...offset, clientX: 500, clientY: 250 })).toEqual({ x: 5, y: 4 });
  });

  it("lands a drop below every tile right under them", () => {
    expect(computeDropCell({ ...base, clientX: 400, clientY: 200, maxY: 0 })).toEqual({
      x: 5,
      y: 0,
    });
    expect(computeDropCell({ ...base, clientX: 400, clientY: 200, maxY: 2 }).y).toBe(2);
    expect(computeDropCell({ ...base, clientX: 400, clientY: 200, maxY: 10 }).y).toBe(4);
  });

  it("falls back to the origin when the grid has no measurable width", () => {
    expect(
      computeDropCell({ ...base, rect: { left: 0, top: 0, width: 0 }, clientX: 50, clientY: 50 }),
    ).toEqual({
      x: 0,
      y: 0,
    });
  });
});

describe("firstFreeRow", () => {
  it("is the row below the tiles, in a column span when one is given", () => {
    const tiles = [
      { x: 0, y: 0, w: 24, h: 4 },
      { x: 24, y: 0, w: 24, h: 10 },
    ];
    expect(firstFreeRow([])).toBe(0);
    expect(firstFreeRow(tiles)).toBe(10);
    expect(firstFreeRow(tiles, { x: 0, w: 24 })).toBe(4);
    expect(firstFreeRow(tiles, { x: 20, w: 10 })).toBe(10);
  });
});

describe("makeRoomFor", () => {
  const tile = (id: string, x: number, y: number, w: number, h: number) => ({ id, x, y, w, h });

  it("pushes a covered tile down below the placed one and keeps it in its columns", () => {
    const tiles = [tile("a", 0, 0, 6, 4), tile("new", 0, 2, 6, 3)];
    expect(makeRoomFor(tiles, "new")).toEqual([tile("a", 0, 5, 6, 4), tile("new", 0, 2, 6, 3)]);
  });

  it("pushes the tiles below a pushed tile down in turn", () => {
    const tiles = [tile("a", 0, 0, 6, 4), tile("b", 0, 4, 6, 2), tile("new", 0, 0, 6, 3)];
    expect(makeRoomFor(tiles, "new").map((t) => [t.id, t.y])).toEqual([
      ["a", 3],
      ["b", 7],
      ["new", 0],
    ]);
  });

  it("leaves gaps and tiles that are not in the way alone, and never moves a tile up", () => {
    const tiles = [tile("a", 6, 0, 6, 4), tile("b", 0, 10, 6, 2), tile("new", 0, 0, 6, 3)];
    expect(makeRoomFor(tiles, "new")).toBe(tiles);
  });

  it("returns the tiles unchanged when the placed tile is not among them", () => {
    const tiles = [tile("a", 0, 0, 6, 4)];
    expect(makeRoomFor(tiles, "missing")).toBe(tiles);
  });
});

describe("rowsRestoredAfterResize", () => {
  const item = (i: string, x: number, y: number, w: number, h: number) => ({ i, x, y, w, h });
  const start = { a: 0, b: 4, c: 6 };

  it("brings tiles a grown tile pushed down back up once it shrinks", () => {
    const shrunk = [item("a", 0, 0, 12, 4), item("b", 0, 10, 6, 2), item("c", 0, 12, 6, 2)];
    expect(rowsRestoredAfterResize(shrunk, start)).toEqual(
      new Map([
        ["b", 4],
        ["c", 6],
      ]),
    );
  });

  it("raises a tile only as far as the resized tile leaves room", () => {
    const halfway = [item("a", 0, 0, 12, 7), item("b", 0, 10, 6, 2), item("c", 0, 12, 6, 2)];
    expect(rowsRestoredAfterResize(halfway, start)).toEqual(
      new Map([
        ["b", 7],
        ["c", 9],
      ]),
    );
  });

  it("never raises a tile above the row it started on, so gaps stay", () => {
    const tiles = [item("a", 0, 0, 12, 2), item("b", 0, 4, 6, 2), item("c", 0, 6, 6, 2)];
    expect(rowsRestoredAfterResize(tiles, start).size).toBe(0);
  });

  it("moves nothing while the resized tile still covers the rows", () => {
    const grown = [item("a", 0, 0, 12, 10), item("b", 0, 10, 6, 2), item("c", 0, 12, 6, 2)];
    expect(rowsRestoredAfterResize(grown, start).size).toBe(0);
  });
});
