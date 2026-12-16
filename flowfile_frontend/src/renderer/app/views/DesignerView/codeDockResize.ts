/** Code-dock width math, kept pure so the resize gesture is unit-testable. */
export const CODE_DOCK_MIN_WIDTH = 360;
export const CODE_DOCK_CLOSE_DRAG = 100;
export const CODE_DOCK_MAX_STRETCH = 48;
/** The canvas keeps at least this much of the page. */
const CANVAS_MIN_WIDTH = 360;

/** A side pane's width: at least `minWidth`, and leaving the page beside it `pageMinWidth` where the room allows. */
export const clampPaneWidth = (
  width: number,
  availableWidth: number,
  minWidth: number,
  pageMinWidth: number,
): number =>
  Math.round(
    Math.min(Math.max(width, minWidth), Math.max(minWidth, availableWidth - pageMinWidth)),
  );

/** A width the pane may settle at: at least the minimum, even in a page too narrow for both. */
export const clampDockWidth = (width: number, availableWidth: number): number =>
  clampPaneWidth(width, availableWidth, CODE_DOCK_MIN_WIDTH, CANVAS_MIN_WIDTH);

/** How far the pane gives way when dragged `overshoot` px past its minimum. */
export const stretch = (overshoot: number): number =>
  CODE_DOCK_MAX_STRETCH * (1 - Math.exp(-overshoot / CODE_DOCK_MAX_STRETCH));

/** The width shown mid-drag: rubber-bands past the minimum (arming a close), clamped otherwise. */
export const dragWidth = (
  startWidth: number,
  dx: number,
  availableWidth: number,
): { width: number; closeArmed: boolean } => {
  const width = startWidth + dx;
  const overshoot = CODE_DOCK_MIN_WIDTH - width;
  if (overshoot > 0) {
    return {
      width: Math.round(CODE_DOCK_MIN_WIDTH - stretch(overshoot)),
      closeArmed: overshoot >= CODE_DOCK_CLOSE_DRAG,
    };
  }
  return { width: clampDockWidth(width, availableWidth), closeArmed: false };
};
