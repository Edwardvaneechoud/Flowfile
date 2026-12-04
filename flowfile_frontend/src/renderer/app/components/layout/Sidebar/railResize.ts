/** Side-menu width math, kept pure so the drag gesture is unit-testable. */
export const RAIL_DEFAULT_WIDTH = 168;
export const RAIL_MIN_WIDTH = 144;
export const RAIL_MAX_WIDTH = 320;
/** Dragged left of this, the menu folds to icons. */
export const RAIL_FOLD_BELOW = 104;
export const RAIL_KEY_STEP = 16;
/** The page keeps at least this much of the window beside the open menu. */
const PAGE_MIN_WIDTH = 962;
/** The widest window in which the default-width menu leaves the page no more than that. */
export const RAIL_NARROW_MAX_WIDTH = PAGE_MIN_WIDTH + RAIL_DEFAULT_WIDTH;

/** The widest the open menu may be in a window: never under the minimum. */
export const maxRailWidth = (windowWidth: number): number =>
  Math.max(RAIL_MIN_WIDTH, Math.min(RAIL_MAX_WIDTH, windowWidth - PAGE_MIN_WIDTH));

/** A width the open menu may settle at. */
export const clampRailWidth = (width: number, windowWidth: number): number =>
  Math.round(Math.min(Math.max(width, RAIL_MIN_WIDTH), maxRailWidth(windowWidth)));

/** The menu mid-drag: it follows the pointer, and folds once dragged well under its minimum. */
export const railDrag = (
  pointerX: number,
  windowWidth: number,
): { collapsed: boolean; width: number } => ({
  collapsed: pointerX < RAIL_FOLD_BELOW,
  width: clampRailWidth(pointerX, windowWidth),
});

/** The width after one arrow key on the edge: -1 narrower, 1 wider. */
export const railKeyStep = (width: number, direction: -1 | 1, windowWidth: number): number =>
  clampRailWidth(width + direction * RAIL_KEY_STEP, windowWidth);
