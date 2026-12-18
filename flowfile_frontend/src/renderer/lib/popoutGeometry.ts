/**
 * What a pop-out window remembers between openings, kept by the renderer in localStorage per kind:
 * its size and, on desktop, its place (logical pixels), and whether it was pinned on top. The
 * desktop shell's window-state plugin leaves pop-outs alone, so this is the only memory they have.
 * Only the kinds in `REMEMBERING_KINDS` keep a size and place; the others open at their default.
 */

import { scopedKey } from "../config/basePath";
import { POPOUT_SIZES, type PopoutKind } from "./popoutWindow";

export interface RememberedGeometry {
  width: number;
  height: number;
  x?: number;
  y?: number;
}

/** The geometry an open asks the shell for: the kind's size, a remembered one over it, and a place if one is known. */
export interface PopoutOpenGeometry {
  width: number;
  height: number;
  minWidth: number;
  minHeight: number;
  x?: number;
  y?: number;
}

export const REMEMBERING_KINDS: readonly PopoutKind[] = ["ai"];

const SMALLEST = 100;
const LARGEST = 10_000;
const FARTHEST = 100_000;

export const remembersGeometry = (kind: PopoutKind): boolean => REMEMBERING_KINDS.includes(kind);

export const geometryKey = (kind: PopoutKind): string =>
  scopedKey(`flowfile.popout.geometry.v1.${kind}`);

export const pinnedKey = (kind: PopoutKind): string =>
  scopedKey(`flowfile.popout.pinned.v1.${kind}`);

type Store = Pick<Storage, "getItem" | "setItem" | "removeItem">;

const defaultStore = (): Store | null => {
  try {
    return typeof localStorage === "undefined" ? null : localStorage;
  } catch {
    return null;
  }
};

const isSize = (value: unknown): value is number =>
  typeof value === "number" && Number.isFinite(value) && value >= SMALLEST && value <= LARGEST;

const isCoordinate = (value: unknown): value is number =>
  typeof value === "number" && Number.isFinite(value) && Math.abs(value) <= FARTHEST;

/** A remembered geometry from any value, or null when its size is not a usable one; a place is kept only whole. */
export function readGeometryValue(value: unknown): RememberedGeometry | null {
  if (typeof value !== "object" || value === null) return null;
  const { width, height, x, y } = value as Record<string, unknown>;
  if (!isSize(width) || !isSize(height)) return null;
  const geometry: RememberedGeometry = { width: Math.round(width), height: Math.round(height) };
  if (isCoordinate(x) && isCoordinate(y)) {
    geometry.x = Math.round(x);
    geometry.y = Math.round(y);
  }
  return geometry;
}

export function readRememberedGeometry(
  kind: PopoutKind,
  store: Store | null = defaultStore(),
): RememberedGeometry | null {
  if (!remembersGeometry(kind) || !store) return null;
  try {
    const raw = store.getItem(geometryKey(kind));
    return raw ? readGeometryValue(JSON.parse(raw)) : null;
  } catch {
    return null;
  }
}

/** Keep a window's geometry; a kind that does not remember, or a geometry that is not usable, writes nothing. */
export function writeRememberedGeometry(
  kind: PopoutKind,
  geometry: RememberedGeometry,
  store: Store | null = defaultStore(),
): boolean {
  const clean = readGeometryValue(geometry);
  if (!remembersGeometry(kind) || !store || !clean) return false;
  try {
    store.setItem(geometryKey(kind), JSON.stringify(clean));
    return true;
  } catch {
    return false;
  }
}

/** The kind's default size with a remembered geometry over it, never below the kind's minimum. */
export function popoutOpenGeometry(
  kind: PopoutKind,
  remembered: RememberedGeometry | null,
): PopoutOpenGeometry {
  const size = POPOUT_SIZES[kind];
  const geometry: PopoutOpenGeometry = {
    width: Math.max(remembered?.width ?? size.width, size.minWidth),
    height: Math.max(remembered?.height ?? size.height, size.minHeight),
    minWidth: size.minWidth,
    minHeight: size.minHeight,
  };
  if (remembered?.x !== undefined && remembered.y !== undefined) {
    geometry.x = remembered.x;
    geometry.y = remembered.y;
  }
  return geometry;
}

export function readPinned(kind: PopoutKind, store: Store | null = defaultStore()): boolean {
  try {
    return store?.getItem(pinnedKey(kind)) === "1";
  } catch {
    return false;
  }
}

export function writePinned(
  kind: PopoutKind,
  pinned: boolean,
  store: Store | null = defaultStore(),
): void {
  try {
    if (pinned) store?.setItem(pinnedKey(kind), "1");
    else store?.removeItem(pinnedKey(kind));
  } catch {
    // Storage full or blocked: the pin holds for this window only.
  }
}
