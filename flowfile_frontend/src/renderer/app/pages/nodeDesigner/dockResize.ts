/** Test dock height math, kept pure so the drag gesture is unit-testable. */
export const DOCK_MIN_HEIGHT = 280;
/** The form and code keep at least this much above the open dock. */
export const AUTHORING_MIN_HEIGHT = 200;
/** Dragged lower than this, the dock folds to its bar and graph. */
export const DOCK_FOLD_BELOW = 200;
export const DOCK_KEY_STEP = 24;

/** The tallest the open dock may be in a page of `available` height: never under the minimum. */
export const maxDockHeight = (available: number): number =>
  Math.max(DOCK_MIN_HEIGHT, available - AUTHORING_MIN_HEIGHT);

/** A height the open dock may settle at. */
export const clampDockHeight = (height: number, available: number): number =>
  Math.round(Math.min(Math.max(height, DOCK_MIN_HEIGHT), maxDockHeight(available)));

/** The dock mid-drag: its top edge follows the pointer, and it folds once dragged well under its minimum. */
export const dockDrag = (height: number, available: number): { open: boolean; height: number } => ({
  open: height >= DOCK_FOLD_BELOW,
  height: clampDockHeight(height, available),
});

/** The height after one arrow key on the edge: 1 taller, -1 shorter. */
export const dockKeyStep = (height: number, direction: -1 | 1, available: number): number =>
  clampDockHeight(height + direction * DOCK_KEY_STEP, available);
