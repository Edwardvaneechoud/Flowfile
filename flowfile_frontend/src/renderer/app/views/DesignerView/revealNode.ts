// Slides the canvas so a node a docked panel covers comes back into view. Pure: no Vue, no DOM.
import type { DockSide } from "../../components/common/DraggableItem/layoutGeometry";

export interface ScreenRect {
  left: number;
  top: number;
  right: number;
  bottom: number;
}

export interface DockedPanel {
  side: DockSide;
  rect: ScreenRect;
}

export interface CanvasShift {
  dx: number;
  dy: number;
}

export const REVEAL_MARGIN_PX = 24;
// Long enough for the second click of a double-click to land before the canvas moves.
export const REVEAL_DELAY_MS = 400;
export const REVEAL_DURATION_MS = 250;

const hasArea = (r: ScreenRect): boolean => r.right > r.left && r.bottom > r.top;

const overlaps = (a: ScreenRect, b: ScreenRect): boolean =>
  a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;

/** The canvas cut back to the inner edge of every docked panel. */
export function freeArea(canvas: ScreenRect, panels: DockedPanel[]): ScreenRect {
  const free = { ...canvas };
  for (const { side, rect } of panels) {
    if (!hasArea(rect)) continue;
    if (side === "left") free.left = Math.max(free.left, rect.right);
    else if (side === "right") free.right = Math.min(free.right, rect.left);
    else if (side === "top") free.top = Math.max(free.top, rect.bottom);
    else free.bottom = Math.min(free.bottom, rect.top);
  }
  return free;
}

/** The smallest move that puts [start, end] inside [min, max], or null when it does not fit. */
function axisShift(start: number, end: number, min: number, max: number, margin: number) {
  const room = max - min - (end - start);
  if (room < 0) return null;
  const pad = Math.min(margin, room / 2);
  if (start < min + pad) return min + pad - start;
  if (end > max - pad) return max - pad - end;
  return 0;
}

/**
 * How far to pan the canvas, in screen pixels, so `node` sits clear of the docked panels.
 * Null for a fully visible node, or when the uncovered area cannot hold it.
 */
export function revealShift(
  node: ScreenRect,
  canvas: ScreenRect,
  panels: DockedPanel[],
  margin: number = REVEAL_MARGIN_PX,
): CanvasShift | null {
  const inside =
    node.left >= canvas.left &&
    node.right <= canvas.right &&
    node.top >= canvas.top &&
    node.bottom <= canvas.bottom;
  if (inside && !panels.some((p) => hasArea(p.rect) && overlaps(node, p.rect))) return null;
  const free = freeArea(canvas, panels);
  const dx = axisShift(node.left, node.right, free.left, free.right, margin);
  const dy = axisShift(node.top, node.bottom, free.top, free.bottom, margin);
  if (dx === null || dy === null || (dx === 0 && dy === 0)) return null;
  return { dx, dy };
}

export interface CanvasView {
  x: number;
  y: number;
  zoom: number;
}

/**
 * The view that shows every one of `nodes` clear of the docked panels: the smallest move, or zoomed
 * out around them when they do not fit (never below `minZoom`). Null when they all show already.
 */
export function showAllView(
  nodes: ScreenRect[],
  canvas: ScreenRect,
  panels: DockedPanel[],
  view: CanvasView,
  minZoom: number,
  margin: number = REVEAL_MARGIN_PX,
): CanvasView | null {
  const free = freeArea(canvas, panels);
  if (nodes.length === 0 || !hasArea(free)) return null;
  const all: ScreenRect = {
    left: Math.min(...nodes.map((n) => n.left)),
    top: Math.min(...nodes.map((n) => n.top)),
    right: Math.max(...nodes.map((n) => n.right)),
    bottom: Math.max(...nodes.map((n) => n.bottom)),
  };
  if (
    all.left >= free.left &&
    all.top >= free.top &&
    all.right <= free.right &&
    all.bottom <= free.bottom
  ) {
    return null;
  }
  const dx = axisShift(all.left, all.right, free.left, free.right, margin);
  const dy = axisShift(all.top, all.bottom, free.top, free.bottom, margin);
  if (dx !== null && dy !== null) return { x: view.x + dx, y: view.y + dy, zoom: view.zoom };

  const width = all.right - all.left;
  const height = all.bottom - all.top;
  const freeWidth = free.right - free.left;
  const freeHeight = free.bottom - free.top;
  const fit = Math.min((freeWidth - 2 * margin) / width, (freeHeight - 2 * margin) / height, 1);
  const zoom = Math.max(view.zoom * fit, Math.min(minZoom, view.zoom));
  const scale = zoom / view.zoom;
  // Centred, or from its start when even the smallest zoom is too large for it.
  const place = (min: number, room: number, size: number) =>
    min + Math.max((room - size * scale) / 2, margin);
  return {
    x: place(free.left, freeWidth, width) - canvas.left - (all.left - canvas.left - view.x) * scale,
    y: place(free.top, freeHeight, height) - canvas.top - (all.top - canvas.top - view.y) * scale,
    zoom,
  };
}

// Core's description of the undo step an accepted AI change makes starts with this.
const AI_CHANGE = "AI diff";

/** The nodes a reload of the same flow added, when the flow's last change is an accepted AI change. */
export function nodesAddedByAi(
  before: ReadonlySet<string>,
  after: string[],
  lastChange: string | null | undefined,
): string[] {
  return lastChange?.startsWith(AI_CHANGE) ? after.filter((id) => !before.has(id)) : [];
}

export interface RevealScheduler<T> {
  /** Reveal `target` once the pointer has been still for the delay; replaces any pending one. */
  request(target: T): void;
  pointerDown(): void;
  pointerUp(): void;
  cancel(): void;
}

/**
 * Holds one pending reveal. A press while it waits restarts the wait, and nothing fires while a
 * button is held, so a double-click or a drag finishes before the canvas moves.
 */
export function createRevealScheduler<T>(
  reveal: (target: T) => void,
  delayMs: number = REVEAL_DELAY_MS,
): RevealScheduler<T> {
  let pending: { target: T } | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let pressed = false;

  const clear = () => {
    if (timer !== null) clearTimeout(timer);
    timer = null;
  };
  const fire = () => {
    timer = null;
    if (!pending || pressed) return;
    const { target } = pending;
    pending = null;
    reveal(target);
  };
  const arm = () => {
    clear();
    timer = setTimeout(fire, delayMs);
  };

  return {
    request(target) {
      pending = { target };
      arm();
    },
    pointerDown() {
      pressed = true;
      if (pending) arm();
    },
    pointerUp() {
      pressed = false;
      if (pending && timer === null) arm();
    },
    cancel() {
      pending = null;
      clear();
    },
  };
}
