/** The first row below the given tiles in columns `x` to `x + w`; below all of them without a span. */
export const firstFreeRow = (
  tiles: { x: number; y: number; w: number; h: number }[],
  span?: { x: number; w: number },
): number => {
  const under = span ? tiles.filter((t) => t.x < span.x + span.w && span.x < t.x + t.w) : tiles;
  return under.length ? Math.max(...under.map((t) => t.y + t.h)) : 0;
};

type GridBox = { x: number; y: number; w: number; h: number };

const boxesOverlap = (a: GridBox, b: GridBox): boolean =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

/**
 * Keep the tile `placedId` where it is and push every tile it covers down below it, and any tile
 * those land on further down, as the grid does while a tile is dragged. Nothing moves up and a
 * tile in nobody's way keeps its row; the tiles come back in their own order.
 */
export const makeRoomFor = <T extends GridBox & { id: string }>(
  tiles: T[],
  placedId: string,
): T[] => {
  const placed = tiles.find((t) => t.id === placedId);
  if (!placed) return tiles;
  const settled: GridBox[] = [placed];
  const moved = new Map<string, number>();
  const others = tiles.filter((t) => t.id !== placedId).sort((a, b) => a.y - b.y || a.x - b.x);
  for (const tile of others) {
    const box = { x: tile.x, y: tile.y, w: tile.w, h: tile.h };
    let blocker = settled.find((s) => boxesOverlap(s, box));
    while (blocker) {
      box.y = blocker.y + blocker.h;
      blocker = settled.find((s) => boxesOverlap(s, box));
    }
    settled.push(box);
    if (box.y !== tile.y) moved.set(tile.id, box.y);
  }
  if (!moved.size) return tiles;
  return tiles.map((t) => (moved.has(t.id) ? { ...t, y: moved.get(t.id)! } : t));
};

/**
 * The rows tiles move back up to while a resize goes on: each rises towards its row in
 * `startRows` (never above it) while the row above is free, so tiles a growing tile pushed down
 * follow it back up when it shrinks, as the grid does for a drag. Only the tiles that move are
 * listed.
 */
export const rowsRestoredAfterResize = (
  tiles: (GridBox & { i: string })[],
  startRows: Record<string, number>,
): Map<string, number> => {
  const settled: GridBox[] = [];
  const rows = new Map<string, number>();
  for (const tile of [...tiles].sort((a, b) => a.y - b.y || a.x - b.x)) {
    const box = { x: tile.x, y: tile.y, w: tile.w, h: tile.h };
    const startRow = startRows[tile.i] ?? box.y;
    while (box.y > startRow && !settled.some((s) => boxesOverlap(s, { ...box, y: box.y - 1 }))) {
      box.y -= 1;
    }
    let blocker = settled.find((s) => boxesOverlap(s, box));
    while (blocker) {
      box.y = blocker.y + blocker.h;
      blocker = settled.find((s) => boxesOverlap(s, box));
    }
    settled.push(box);
    if (box.y !== tile.y) rows.set(tile.i, box.y);
  }
  return rows;
};

export interface GridDropParams {
  /** Bounding box of the grid root (`.vgl-layout`), viewport-relative. */
  rect: { left: number; top: number; width: number };
  clientX: number;
  clientY: number;
  cols: number;
  rowHeight: number;
  /** Single-axis margin (grid uses `[margin, margin]`). */
  margin: number;
  /** Width of the tile being dropped, in grid columns. */
  w: number;
  /** The lowest row a drop may take: a drop below every tile lands right under them. */
  maxY?: number;
}

/**
 * Convert a pointer position into a grid cell, mirroring grid-layout-plus's
 * own `calcXY` (round-to-cell against the `.vgl-layout` box). The returned
 * `x` is clamped so a `w`-wide tile never overflows past `cols`, and `y` to `maxY`.
 */
export function computeDropCell({
  rect,
  clientX,
  clientY,
  cols,
  rowHeight,
  margin,
  w,
  maxY = Infinity,
}: GridDropParams): { x: number; y: number } {
  // Degenerate grid (not laid out yet): drop at the origin.
  if (rect.width <= 0 || cols <= 0) return { x: 0, y: 0 };
  const colW = (rect.width - margin * (cols + 1)) / cols;
  const denomX = colW + margin;
  const denomY = rowHeight + margin;
  const relX = clientX - rect.left;
  const relY = clientY - rect.top;
  let x = denomX > 0 ? Math.round((relX - margin) / denomX) : 0;
  let y = denomY > 0 ? Math.round((relY - margin) / denomY) : 0;
  x = Math.max(0, Math.min(x, cols - w));
  y = Math.max(0, Math.min(y, maxY));
  return { x, y };
}
