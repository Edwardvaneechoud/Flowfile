import { describe, expect, it } from "vitest";
import {
  RAIL_DEFAULT_WIDTH,
  RAIL_FOLD_BELOW,
  RAIL_KEY_STEP,
  RAIL_MAX_WIDTH,
  RAIL_MIN_WIDTH,
  RAIL_NARROW_MAX_WIDTH,
  clampRailWidth,
  maxRailWidth,
  railDrag,
  railKeyStep,
} from "./railResize";

const WIDE = 1600;

describe("railDrag", () => {
  it("follows the pointer between the minimum and the maximum", () => {
    expect(railDrag(200, WIDE)).toEqual({ collapsed: false, width: 200 });
    expect(railDrag(260.4, WIDE)).toEqual({ collapsed: false, width: 260 });
  });

  it("stops at the minimum, then folds once dragged well under it", () => {
    expect(railDrag(RAIL_MIN_WIDTH - 10, WIDE)).toEqual({
      collapsed: false,
      width: RAIL_MIN_WIDTH,
    });
    expect(railDrag(RAIL_FOLD_BELOW, WIDE).collapsed).toBe(false);
    expect(railDrag(RAIL_FOLD_BELOW - 1, WIDE).collapsed).toBe(true);
  });

  it("stops at the maximum", () => {
    expect(railDrag(900, WIDE)).toEqual({ collapsed: false, width: RAIL_MAX_WIDTH });
  });

  it("opens from the icons in one drag", () => {
    expect(railDrag(46, WIDE).collapsed).toBe(true);
    expect(railDrag(180, WIDE)).toEqual({ collapsed: false, width: 180 });
  });
});

describe("the window's cap", () => {
  it("leaves the page the room it has at the narrow breakpoint", () => {
    expect(maxRailWidth(1200)).toBe(238);
    expect(clampRailWidth(RAIL_MAX_WIDTH, 1200)).toBe(238);
  });

  it("never drops under the minimum", () => {
    expect(maxRailWidth(1000)).toBe(RAIL_MIN_WIDTH);
    expect(clampRailWidth(RAIL_DEFAULT_WIDTH, 1000)).toBe(RAIL_MIN_WIDTH);
  });

  it("fits the default width just above the narrow breakpoint", () => {
    expect(clampRailWidth(RAIL_DEFAULT_WIDTH, RAIL_NARROW_MAX_WIDTH + 1)).toBe(RAIL_DEFAULT_WIDTH);
  });
});

describe("railKeyStep", () => {
  it("moves one step and stays in range", () => {
    expect(railKeyStep(200, 1, WIDE)).toBe(200 + RAIL_KEY_STEP);
    expect(railKeyStep(200, -1, WIDE)).toBe(200 - RAIL_KEY_STEP);
    expect(railKeyStep(RAIL_MIN_WIDTH, -1, WIDE)).toBe(RAIL_MIN_WIDTH);
    expect(railKeyStep(RAIL_MAX_WIDTH, 1, WIDE)).toBe(RAIL_MAX_WIDTH);
  });
});
