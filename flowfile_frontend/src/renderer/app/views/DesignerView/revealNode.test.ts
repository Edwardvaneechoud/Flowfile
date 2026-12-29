// A node a docked panel covers is slid back into view by the smallest move, never into another panel.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  createRevealScheduler,
  freeArea,
  nodesAddedByAi,
  revealShift,
  showAllView,
  type DockedPanel,
  type ScreenRect,
} from "./revealNode";

const rect = (left: number, top: number, width: number, height: number): ScreenRect => ({
  left,
  top,
  right: left + width,
  bottom: top + height,
});

// A 1600x900 canvas with the palette on the left, Settings on the right and the Data dock below.
const canvas = rect(0, 0, 1600, 900);
const palette: DockedPanel = { side: "left", rect: rect(0, 0, 230, 900) };
const settings: DockedPanel = { side: "right", rect: rect(1000, 0, 600, 675) };
const dataDock: DockedPanel = { side: "bottom", rect: rect(230, 675, 1370, 225) };

describe("freeArea", () => {
  it("cuts the canvas back to each docked panel's inner edge", () => {
    expect(freeArea(canvas, [palette, settings, dataDock])).toEqual(rect(230, 0, 770, 675));
  });

  it("ignores a panel with no size", () => {
    const hidden: DockedPanel = { side: "bottom", rect: rect(0, 0, 0, 0) };
    expect(freeArea(canvas, [hidden])).toEqual(canvas);
  });
});

describe("revealShift", () => {
  it("leaves a node no panel covers alone", () => {
    expect(revealShift(rect(500, 300, 80, 80), canvas, [palette, settings, dataDock])).toBeNull();
  });

  it("reveals an offscreen node without changing the zoom", () => {
    expect(revealShift(rect(-180, 200, 80, 80), canvas, [])).toEqual({ dx: 204, dy: 0 });
  });

  it("slides a node under Settings left until it clears the panel", () => {
    expect(revealShift(rect(1200, 300, 80, 80), canvas, [palette, settings])).toEqual({
      dx: 1000 - 24 - 1280,
      dy: 0,
    });
  });

  it("slides a node Settings only partly covers by just enough", () => {
    expect(revealShift(rect(960, 300, 80, 80), canvas, [settings])).toEqual({ dx: -64, dy: 0 });
  });

  it("slides a node under the Data dock up", () => {
    expect(revealShift(rect(500, 700, 80, 80), canvas, [palette, dataDock])).toEqual({
      dx: 0,
      dy: 675 - 24 - 780,
    });
  });

  it("slides a node in the corner both ways", () => {
    expect(revealShift(rect(1100, 750, 80, 80), canvas, [palette, settings, dataDock])).toEqual({
      dx: 1000 - 24 - 1180,
      dy: 675 - 24 - 830,
    });
  });

  it("slides a node under the palette right", () => {
    expect(revealShift(rect(200, 300, 80, 80), canvas, [palette])).toEqual({ dx: 54, dy: 0 });
  });

  it("brings a covered node that is also off the top edge down into view", () => {
    expect(revealShift(rect(1200, -40, 80, 80), canvas, [settings])).toEqual({
      dx: 1000 - 24 - 1280,
      dy: 64,
    });
  });

  it("narrows the margin when the free area is only just wide enough", () => {
    const wide: DockedPanel = { side: "right", rect: rect(100, 0, 1500, 900) };
    expect(revealShift(rect(300, 300, 90, 80), canvas, [wide])).toEqual({ dx: -295, dy: 0 });
  });

  it("does not move when the free area cannot hold the node", () => {
    const wide: DockedPanel = { side: "right", rect: rect(60, 0, 1540, 900) };
    expect(revealShift(rect(300, 300, 80, 80), canvas, [wide])).toBeNull();
  });

  it("ignores a panel with no size", () => {
    const hidden: DockedPanel = { side: "right", rect: rect(1200, 300, 0, 0) };
    expect(revealShift(rect(1200, 300, 80, 80), canvas, [hidden])).toBeNull();
  });
});

describe("createRevealScheduler", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("reveals after the delay", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.request(7);
    vi.advanceTimersByTime(399);
    expect(reveal).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(reveal).toHaveBeenCalledWith(7);
  });

  it("keeps only the latest request", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.request(7);
    vi.advanceTimersByTime(300);
    scheduler.request(8);
    vi.advanceTimersByTime(400);
    expect(reveal).toHaveBeenCalledTimes(1);
    expect(reveal).toHaveBeenCalledWith(8);
  });

  it("restarts the wait on a press, as the second click of a double-click", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.request(7);
    vi.advanceTimersByTime(300);
    scheduler.pointerDown();
    scheduler.pointerUp();
    vi.advanceTimersByTime(300);
    expect(reveal).not.toHaveBeenCalled();
    vi.advanceTimersByTime(100);
    expect(reveal).toHaveBeenCalledWith(7);
  });

  it("waits while a button is held and reveals a delay after release", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.request(7);
    scheduler.pointerDown();
    vi.advanceTimersByTime(2000);
    expect(reveal).not.toHaveBeenCalled();
    scheduler.pointerUp();
    vi.advanceTimersByTime(400);
    expect(reveal).toHaveBeenCalledWith(7);
  });

  it("does nothing on a press with no pending reveal", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.pointerDown();
    scheduler.pointerUp();
    vi.advanceTimersByTime(1000);
    expect(reveal).not.toHaveBeenCalled();
  });

  it("drops a cancelled reveal", () => {
    const reveal = vi.fn();
    const scheduler = createRevealScheduler(reveal, 400);
    scheduler.request(7);
    scheduler.cancel();
    vi.advanceTimersByTime(1000);
    expect(reveal).not.toHaveBeenCalled();
  });
});

describe("showAllView", () => {
  const view = { x: 0, y: 0, zoom: 1 };

  it("leaves the canvas alone when every new step already shows", () => {
    const shown = [rect(300, 100, 80, 80), rect(600, 400, 80, 80)];
    expect(showAllView(shown, canvas, [palette], view, 0.5)).toBeNull();
  });

  it("moves new steps out from under the palette and in from outside, at the same zoom", () => {
    const under = rect(100, 300, 80, 80);
    expect(showAllView([under], canvas, [palette], view, 0.5)).toEqual({ x: 154, y: 0, zoom: 1 });
    const below = rect(500, 1500, 80, 80);
    expect(showAllView([below], canvas, [palette], view, 0.5)).toEqual({
      x: 0,
      y: 900 - 24 - 1580,
      zoom: 1,
    });
  });

  it("zooms out around steps that do not fit, clear of the panels", () => {
    const moved = { x: 40, y: 20, zoom: 0.8 };
    const nodes = [rect(0, 100, 80, 80), rect(2400, 700, 80, 80)];
    const next = showAllView(nodes, canvas, [palette], moved, 0.1)!;
    const place = (x: number) => ((x - moved.x) / moved.zoom) * next.zoom + next.x;
    expect(next.zoom).toBeLessThan(moved.zoom);
    expect(place(0)).toBeCloseTo(230 + 24);
    expect(place(2480)).toBeCloseTo(1600 - 24);
  });

  it("never zooms out past the canvas's own limit", () => {
    const nodes = [rect(0, 100, 80, 80), rect(9000, 100, 80, 80)];
    expect(showAllView(nodes, canvas, [], view, 0.5)?.zoom).toBe(0.5);
  });
});

describe("nodesAddedByAi", () => {
  it("names the steps an accepted AI change added, and none after any other change", () => {
    const before = new Set(["1", "2"]);
    expect(nodesAddedByAi(before, ["1", "2", "3"], "AI diff: Adds a filter")).toEqual(["3"]);
    expect(nodesAddedByAi(before, ["1", "2", "3"], "Add filter node")).toEqual([]);
    expect(nodesAddedByAi(before, ["1", "2", "3"], null)).toEqual([]);
  });
});
