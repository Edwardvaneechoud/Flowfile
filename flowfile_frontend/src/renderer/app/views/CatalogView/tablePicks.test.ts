import { describe, expect, it } from "vitest";

import { nextPicks, useTablePicks, type PickGesture } from "./tablePicks";

const siblings = [1, 2, 3, 4, 5];
const gesture = (id: number, extra: Partial<PickGesture> = {}): PickGesture => ({
  id,
  siblings,
  range: false,
  open: null,
  ...extra,
});
const empty = { picked: [], anchor: null };

describe("nextPicks", () => {
  it("toggles a table in and out", () => {
    const one = nextPicks(empty, gesture(2));
    expect(one).toEqual({ picked: [2], anchor: 2 });
    const two = nextPicks(one, gesture(4));
    expect(two.picked).toEqual([2, 4]);
    expect(nextPicks(two, gesture(2)).picked).toEqual([4]);
    expect(nextPicks({ picked: [4], anchor: 4 }, gesture(4))).toEqual(empty);
  });

  it("picks the open table too on the first modifier-click", () => {
    expect(nextPicks(empty, gesture(3, { open: 1 }))).toEqual({ picked: [1, 3], anchor: 3 });
    expect(nextPicks(empty, gesture(3, { open: 3 }))).toEqual({ picked: [3], anchor: 3 });
  });

  it("leaves out an open table the clicked row is not listed with", () => {
    expect(nextPicks(empty, gesture(3, { open: 9 }))).toEqual({ picked: [3], anchor: 3 });
    expect(nextPicks(empty, gesture(3, { open: 9, range: true }))).toEqual({
      picked: [3],
      anchor: 3,
    });
  });

  it("picks a range from the anchor, either way, keeping earlier picks", () => {
    expect(nextPicks({ picked: [2], anchor: 2 }, gesture(4, { range: true })).picked).toEqual([
      2, 3, 4,
    ]);
    expect(nextPicks({ picked: [5, 4], anchor: 4 }, gesture(2, { range: true })).picked).toEqual([
      5, 4, 2, 3,
    ]);
  });

  it("ranges from the open table when nothing is picked yet", () => {
    expect(nextPicks(empty, gesture(3, { range: true, open: 1 })).picked).toEqual([1, 2, 3]);
  });

  it("toggles when the anchor is not among the clicked row's siblings", () => {
    expect(nextPicks({ picked: [9], anchor: 9 }, gesture(2, { range: true })).picked).toEqual([
      9, 2,
    ]);
  });
});

describe("useTablePicks", () => {
  it("is shared, and drops picks that left the tree", () => {
    const a = useTablePicks();
    const b = useTablePicks();
    a.pick(gesture(1));
    a.pick(gesture(2));
    expect(b.isPicked(2)).toBe(true);
    b.keepOnly(new Set([1]));
    expect(a.state.value).toEqual({ picked: [1], anchor: null });
    a.clear();
    expect(b.state.value).toEqual(empty);
  });
});
