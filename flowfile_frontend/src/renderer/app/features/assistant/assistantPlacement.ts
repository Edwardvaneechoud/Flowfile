/** Where the assistant panel sits (docked left or right, or floating): saved as chosen, shown fitted to the room. */
import {
  clampRectToBounds,
  snapSideForRect,
  type Bounds,
  type RenderRect,
} from "../../components/common/DraggableItem/layoutGeometry";
import { clampPaneWidth } from "../../views/DesignerView/codeDockResize";

export type { Bounds, RenderRect };
export type DockSide = "left" | "right";

export interface AssistantPlacement {
  floating: boolean;
  side: DockSide;
  /** The docked width the person chose. */
  width: number;
  /** The floating window, relative to the page area; null until it first floats. */
  rect: RenderRect | null;
}

export const PLACEMENT_KEY = "flowfile.assistantDock.v1";
export const DOCK_DEFAULT_WIDTH = 420;
export const DOCK_MIN_WIDTH = 320;
/** The page beside the docked panel keeps at least this much. */
export const PAGE_MIN_WIDTH = 480;
export const DOCK_KEY_STEP = 16;
export const FLOAT_MIN_WIDTH = 320;
export const FLOAT_MIN_HEIGHT = 240;
export const FLOAT_DEFAULT_HEIGHT = 640;
/** Wider than the snap zone, so a new floating window is not docked by a small nudge. */
export const FLOAT_MARGIN = 48;
const FLOAT_TOP = 24;

export const defaultPlacement = (): AssistantPlacement => ({
  floating: false,
  side: "right",
  width: DOCK_DEFAULT_WIDTH,
  rect: null,
});

const isNumber = (value: unknown): value is number =>
  typeof value === "number" && Number.isFinite(value);

const readRect = (value: unknown): RenderRect | null => {
  if (!value || typeof value !== "object") return null;
  const r = value as Record<string, unknown>;
  if (![r.left, r.top, r.width, r.height].every(isNumber)) return null;
  const rect = r as unknown as RenderRect;
  if (rect.left < 0 || rect.top < 0 || rect.width <= 0 || rect.height <= 0) return null;
  return { left: rect.left, top: rect.top, width: rect.width, height: rect.height };
};

/** The saved placement, or the default for anything missing or broken. */
export const readPlacement = (raw: string | null): AssistantPlacement => {
  const fallback = defaultPlacement();
  if (!raw) return fallback;
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return fallback;
  }
  if (!value || typeof value !== "object") return fallback;
  const v = value as Record<string, unknown>;
  const rect = readRect(v.rect);
  return {
    floating: v.floating === true && rect !== null,
    side: v.side === "left" ? "left" : "right",
    width: isNumber(v.width) && v.width > 0 ? Math.round(v.width) : fallback.width,
    rect,
  };
};

/** The docked width shown when the page and the panel share `available` px. */
export const dockedWidth = (width: number, available: number): number =>
  clampPaneWidth(width, available, DOCK_MIN_WIDTH, PAGE_MIN_WIDTH);

/** The docked width while its page-facing edge is dragged `dx` px. */
export const dragDockWidth = (
  startWidth: number,
  dx: number,
  side: DockSide,
  available: number,
): number => dockedWidth(side === "right" ? startWidth - dx : startWidth + dx, available);

/** The docked width after one arrow key on the edge: -1 moves the edge left, 1 right. */
export const stepDockWidth = (
  width: number,
  direction: -1 | 1,
  side: DockSide,
  available: number,
): number => dragDockWidth(width, direction * DOCK_KEY_STEP, side, available);

/** The floating window shown in a page area of `bounds`: at least its minimum, never outside. */
export const fitFloatRect = (rect: RenderRect, bounds: Bounds): RenderRect =>
  clampRectToBounds(
    {
      ...rect,
      width: Math.max(rect.width, FLOAT_MIN_WIDTH),
      height: Math.max(rect.height, FLOAT_MIN_HEIGHT),
    },
    bounds,
  );

/** Where the window first floats: the docked width, towards the side it was docked on. */
export const defaultFloatRect = (bounds: Bounds, width: number, side: DockSide): RenderRect => {
  const w = Math.min(width, Math.max(FLOAT_MIN_WIDTH, bounds.width - 2 * FLOAT_MARGIN));
  const h = Math.min(
    FLOAT_DEFAULT_HEIGHT,
    Math.max(FLOAT_MIN_HEIGHT, bounds.height - 2 * FLOAT_TOP),
  );
  const left = side === "right" ? bounds.width - w - FLOAT_MARGIN : FLOAT_MARGIN;
  return fitFloatRect({ left, top: FLOAT_TOP, width: w, height: h }, bounds);
};

/** The window dragged by its header `dx`, `dy` px. */
export const moveFloatRect = (
  start: RenderRect,
  dx: number,
  dy: number,
  bounds: Bounds,
): RenderRect => fitFloatRect({ ...start, left: start.left + dx, top: start.top + dy }, bounds);

export interface ResizeEdges {
  left?: boolean;
  right?: boolean;
  bottom?: boolean;
}

/** The window resized from `edges` by `dx`, `dy` px; the opposite edges stay put. */
export const resizeFloatRect = (
  start: RenderRect,
  dx: number,
  dy: number,
  edges: ResizeEdges,
  bounds: Bounds,
): RenderRect => {
  const rect = { ...start };
  if (edges.right) {
    rect.width = Math.min(
      Math.max(start.width + dx, FLOAT_MIN_WIDTH),
      Math.max(FLOAT_MIN_WIDTH, bounds.width - start.left),
    );
  }
  if (edges.left) {
    const right = start.left + start.width;
    rect.width = Math.min(
      Math.max(start.width - dx, FLOAT_MIN_WIDTH),
      Math.max(FLOAT_MIN_WIDTH, right),
    );
    rect.left = right - rect.width;
  }
  if (edges.bottom) {
    rect.height = Math.min(
      Math.max(start.height + dy, FLOAT_MIN_HEIGHT),
      Math.max(FLOAT_MIN_HEIGHT, bounds.height - start.top),
    );
  }
  return fitFloatRect(rect, bounds);
};

/** The side a window released here docks to: a page edge within the snap zone, else none. */
export const snapDockSide = (rect: RenderRect, bounds: Bounds): DockSide | null =>
  snapSideForRect(rect, bounds, ["right", "left"]) as DockSide | null;

/** The side the Dock button puts the window on: the half of the page it sits in. */
export const nearestDockSide = (rect: RenderRect, bounds: Bounds): DockSide =>
  rect.left + rect.width / 2 < bounds.width / 2 ? "left" : "right";
