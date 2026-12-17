import { describe, expect, it } from "vitest";

import {
  DOCK_DEFAULT_WIDTH,
  DOCK_MIN_WIDTH,
  FLOAT_MARGIN,
  FLOAT_MIN_HEIGHT,
  FLOAT_MIN_WIDTH,
  PAGE_MIN_WIDTH,
  defaultFloatRect,
  defaultPlacement,
  dockedWidth,
  dragDockWidth,
  fitFloatRect,
  moveFloatRect,
  nearestDockSide,
  readPlacement,
  resizeFloatRect,
  snapDockSide,
  stepDockWidth,
} from "./assistantPlacement";

const page = { width: 1200, height: 800 };

describe("readPlacement", () => {
  it("falls back to the default for nothing, junk or a broken rect", () => {
    expect(readPlacement(null)).toEqual(defaultPlacement());
    expect(readPlacement("{nope")).toEqual(defaultPlacement());
    expect(readPlacement(JSON.stringify({ floating: true, rect: { left: -5 } }))).toEqual(
      defaultPlacement(),
    );
  });

  it("keeps a saved side, width and window", () => {
    const rect = { left: 10, top: 20, width: 500, height: 400 };
    expect(
      readPlacement(JSON.stringify({ floating: true, side: "left", width: 610, rect })),
    ).toEqual({ floating: true, side: "left", width: 610, rect });
  });
});

describe("docked width", () => {
  it("stays between its minimum and what leaves the page its room", () => {
    expect(dockedWidth(100, 1600)).toBe(DOCK_MIN_WIDTH);
    expect(dockedWidth(5000, 1600)).toBe(1600 - PAGE_MIN_WIDTH);
    expect(dockedWidth(DOCK_DEFAULT_WIDTH, 1600)).toBe(DOCK_DEFAULT_WIDTH);
    expect(dockedWidth(600, 500)).toBe(DOCK_MIN_WIDTH);
  });

  it("widens as the page-facing edge moves towards the page, on either side", () => {
    expect(dragDockWidth(420, -100, "right", 1600)).toBe(520);
    expect(dragDockWidth(420, 100, "left", 1600)).toBe(520);
    expect(stepDockWidth(420, -1, "right", 1600)).toBe(436);
    expect(stepDockWidth(420, -1, "left", 1600)).toBe(404);
  });
});

describe("floating window", () => {
  it("starts on the side it was docked on, clear of the snap zone", () => {
    const right = defaultFloatRect(page, 420, "right");
    expect(right.left + right.width).toBe(page.width - FLOAT_MARGIN);
    expect(snapDockSide(right, page)).toBeNull();
    expect(defaultFloatRect(page, 420, "left").left).toBe(FLOAT_MARGIN);
  });

  it("stays inside the page when the page shrinks, and never under its minimum", () => {
    const rect = { left: 700, top: 500, width: 450, height: 280 };
    expect(fitFloatRect(rect, { width: 900, height: 600 })).toEqual({
      left: 450,
      top: 320,
      width: 450,
      height: 280,
    });
    expect(fitFloatRect({ left: 0, top: 0, width: 50, height: 50 }, page)).toEqual({
      left: 0,
      top: 0,
      width: FLOAT_MIN_WIDTH,
      height: FLOAT_MIN_HEIGHT,
    });
  });

  it("moves by its header and resizes from an edge with the opposite edge kept", () => {
    const start = { left: 300, top: 100, width: 400, height: 500 };
    expect(moveFloatRect(start, -50, 20, page)).toEqual({ ...start, left: 250, top: 120 });
    const fromLeft = resizeFloatRect(start, -100, 0, { left: true }, page);
    expect(fromLeft).toEqual({ ...start, left: 200, width: 500 });
    const tooNarrow = resizeFloatRect(start, 300, 0, { left: true }, page);
    expect(tooNarrow.width).toBe(FLOAT_MIN_WIDTH);
    expect(tooNarrow.left + tooNarrow.width).toBe(start.left + start.width);
    expect(resizeFloatRect(start, 0, 900, { bottom: true }, page).height).toBe(page.height - 100);
  });

  it("docks to a page edge it is released near, and the Dock button picks the nearer half", () => {
    expect(snapDockSide({ left: 10, top: 50, width: 400, height: 400 }, page)).toBe("left");
    expect(snapDockSide({ left: 790, top: 50, width: 400, height: 400 }, page)).toBe("right");
    expect(nearestDockSide({ left: 100, top: 0, width: 400, height: 400 }, page)).toBe("left");
    expect(nearestDockSide({ left: 500, top: 0, width: 400, height: 400 }, page)).toBe("right");
  });
});
