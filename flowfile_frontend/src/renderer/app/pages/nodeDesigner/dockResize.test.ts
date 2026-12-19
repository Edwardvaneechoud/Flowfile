import { describe, expect, it } from "vitest";
import {
  AUTHORING_MIN_HEIGHT,
  DOCK_FOLD_BELOW,
  DOCK_KEY_STEP,
  DOCK_MIN_HEIGHT,
  clampDockHeight,
  dockDrag,
  dockKeyStep,
  maxDockHeight,
} from "./dockResize";

describe("the Test dock's height", () => {
  it("follows the pointer between its minimum and what the form and code leave", () => {
    expect(dockDrag(420, 900)).toEqual({ open: true, height: 420 });
    expect(dockDrag(880, 900)).toEqual({ open: true, height: 900 - AUTHORING_MIN_HEIGHT });
    expect(dockDrag(DOCK_MIN_HEIGHT - 20, 900)).toEqual({ open: true, height: DOCK_MIN_HEIGHT });
  });

  it("folds once dragged well under its minimum, and opens again above it", () => {
    expect(dockDrag(DOCK_FOLD_BELOW - 1, 900).open).toBe(false);
    expect(dockDrag(DOCK_FOLD_BELOW, 900).open).toBe(true);
  });

  it("never goes under its minimum in a short page", () => {
    expect(maxDockHeight(300)).toBe(DOCK_MIN_HEIGHT);
    expect(clampDockHeight(600, 300)).toBe(DOCK_MIN_HEIGHT);
  });

  it("moves one step per arrow key and stops at its limits", () => {
    expect(dockKeyStep(400, 1, 900)).toBe(400 + DOCK_KEY_STEP);
    expect(dockKeyStep(400, -1, 900)).toBe(400 - DOCK_KEY_STEP);
    expect(dockKeyStep(DOCK_MIN_HEIGHT, -1, 900)).toBe(DOCK_MIN_HEIGHT);
    expect(dockKeyStep(700, 1, 900)).toBe(700);
  });
});
