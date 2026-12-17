import { describe, expect, it } from "vitest";
import type { AcceptDiffResponse } from "../../services/aiDiffClient";
import type { StagedConnection } from "./aiDiffTypes";
import { appliedText, connectionText, stepText } from "./diffWords";

const applied = (over: Partial<AcceptDiffResponse>): AcceptDiffResponse =>
  ({
    applied_node_ids: [],
    modified_node_ids: [],
    removed_node_ids: [],
    applied_connection_count: 0,
    removed_connection_count: 0,
    ...over,
  }) as AcceptDiffResponse;

const link = (from: [number, string], to: [number, string]): StagedConnection =>
  ({
    connection: {
      output_connection: { node_id: from[0], connection_class: from[1] },
      input_connection: { node_id: to[0], connection_class: to[1] },
    },
  }) as unknown as StagedConnection;

describe("appliedText", () => {
  it("counts changed and removed steps and connections", () => {
    expect(appliedText(applied({ modified_node_ids: [5] }))).toBe("1 step changed");
    expect(appliedText(applied({ removed_node_ids: [3], applied_connection_count: 1 }))).toBe(
      "1 step removed, 1 connection added",
    );
  });

  it("says so when nothing changed", () => {
    expect(appliedText(applied({}))).toBe("nothing changed");
  });
});

describe("stepText and connectionText", () => {
  it("names a step by type and description, else by the fallback", () => {
    expect(stepText({ type: "Filter data", name: "[a] > 1" }, "#2")).toBe("Filter data ([a] > 1)");
    expect(stepText(null, "#2")).toBe("#2");
  });

  it("names a connection by its two steps and a second input", () => {
    const names: Record<number, string> = { 1: "Read data", 4: "Join" };
    const text = connectionText(link([1, "output-0"], [4, "input-1"]), (id) => names[id]);
    expect(text).toBe("Read data → Join, input 2");
  });
});
