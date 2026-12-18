import { describe, expect, it } from "vitest";
import {
  geometryKey,
  pinnedKey,
  popoutOpenGeometry,
  readGeometryValue,
  readPinned,
  readRememberedGeometry,
  remembersGeometry,
  writePinned,
  writeRememberedGeometry,
} from "./popoutGeometry";

const memoryStore = () => {
  const items = new Map<string, string>();
  return {
    items,
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  };
};

describe("popoutGeometry", () => {
  it("only the assistant remembers its window", () => {
    expect(remembersGeometry("ai")).toBe(true);
    expect(remembersGeometry("notebook")).toBe(false);
    expect(geometryKey("ai")).toBe("flowfile.popout.geometry.v1.ai");
    expect(pinnedKey("ai")).toBe("flowfile.popout.pinned.v1.ai");
  });

  it("writes and reads back a size and place, rounded", () => {
    const store = memoryStore();
    expect(
      writeRememberedGeometry("ai", { width: 480.4, height: 800, x: 12.6, y: -40 }, store),
    ).toBe(true);
    expect(readRememberedGeometry("ai", store)).toEqual({ width: 480, height: 800, x: 13, y: -40 });
  });

  it("a kind that does not remember writes and reads nothing", () => {
    const store = memoryStore();
    expect(writeRememberedGeometry("notebook", { width: 900, height: 700 }, store)).toBe(false);
    expect(store.items.size).toBe(0);
    store.setItem(
      "flowfile.popout.geometry.v1.notebook",
      JSON.stringify({ width: 900, height: 700 }),
    );
    expect(readRememberedGeometry("notebook", store)).toBeNull();
  });

  it("refuses what is not a usable geometry, on write and on read", () => {
    const store = memoryStore();
    expect(writeRememberedGeometry("ai", { width: 0, height: 700 }, store)).toBe(false);
    expect(writeRememberedGeometry("ai", { width: Number.NaN, height: 700 }, store)).toBe(false);
    expect(store.items.size).toBe(0);

    for (const raw of ["not json", "null", "[]", '{"width":"440","height":700}', '{"width":440}']) {
      store.setItem(geometryKey("ai"), raw);
      expect(readRememberedGeometry("ai", store)).toBeNull();
    }
    expect(readGeometryValue({ width: 1e9, height: 700 })).toBeNull();
  });

  it("keeps a place only when both coordinates are usable", () => {
    expect(readGeometryValue({ width: 440, height: 700, x: 10 })).toEqual({
      width: 440,
      height: 700,
    });
    expect(readGeometryValue({ width: 440, height: 700, x: 10, y: "5" })).toEqual({
      width: 440,
      height: 700,
    });
    expect(readGeometryValue({ width: 440, height: 700, x: 1e9, y: 5 })).toEqual({
      width: 440,
      height: 700,
    });
  });

  it("opens at the kind's size, or what it remembers, never below the minimum", () => {
    expect(popoutOpenGeometry("ai", null)).toEqual({
      width: 440,
      height: 760,
      minWidth: 360,
      minHeight: 480,
    });
    expect(popoutOpenGeometry("notebook", null)).toEqual({
      width: 1100,
      height: 800,
      minWidth: 720,
      minHeight: 500,
    });
    expect(popoutOpenGeometry("ai", { width: 520, height: 900, x: 30, y: 40 })).toEqual({
      width: 520,
      height: 900,
      minWidth: 360,
      minHeight: 480,
      x: 30,
      y: 40,
    });
    expect(popoutOpenGeometry("ai", { width: 200, height: 300 })).toEqual({
      width: 360,
      height: 480,
      minWidth: 360,
      minHeight: 480,
    });
  });

  it("keeps the pin per kind", () => {
    const store = memoryStore();
    expect(readPinned("ai", store)).toBe(false);
    writePinned("ai", true, store);
    expect(readPinned("ai", store)).toBe(true);
    expect(readPinned("notebook", store)).toBe(false);
    writePinned("ai", false, store);
    expect(readPinned("ai", store)).toBe(false);
    expect(store.items.size).toBe(0);
  });

  it("works without storage", () => {
    expect(readRememberedGeometry("ai", null)).toBeNull();
    expect(writeRememberedGeometry("ai", { width: 440, height: 700 }, null)).toBe(false);
    expect(readPinned("ai", null)).toBe(false);
    expect(() => writePinned("ai", true, null)).not.toThrow();
  });
});
