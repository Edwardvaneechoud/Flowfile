import { describe, expect, it } from "vitest";
import type { AcceptDiffResponse } from "../../services/aiDiffClient";
import type { StagedConnection } from "./aiDiffTypes";
import { appliedText, besideTheSteps, stepText, wireRows } from "./diffWords";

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

describe("stepText and wireRows", () => {
  it("names a step by type and description, else by the fallback", () => {
    expect(stepText({ type: "Filter data", name: "[a] > 1" }, "#2")).toBe("Filter data ([a] > 1)");
    expect(stepText(null, "#2")).toBe("#2");
  });

  const NAMES: Record<number, string> = { 1: "Read data", 2: "Filter", 3: "Sort", 4: "Join" };
  const rows = (added: StagedConnection[], removed: StagedConnection[], gone: number[] = []) =>
    wireRows(added, removed, gone, (id) => NAMES[id]).map((row) => [row.change, row.text]);

  it("reads a moved step as one line, from the step it goes into", () => {
    const now = link([2, "output-0"], [4, "input-1"]);
    const before = link([1, "output-0"], [4, "input-1"]);
    expect(rows([now], [before])).toEqual([
      ["rewired", "Join now reads from Filter instead of Read data as input 2"],
    ]);
  });

  it("says a connection that only comes or goes, but not one a removed step takes along", () => {
    const first = link([1, "output-0"], [4, "input-0"]);
    expect(rows([first], [])).toEqual([["connected", "Join now reads from Read data"]]);
    expect(rows([], [first])).toEqual([["disconnected", "Join no longer reads from Read data"]]);
    expect(rows([], [first], [1])).toEqual([]);
  });
});

describe("what a change says beside its steps", () => {
  it("reads the fields as they are, whatever words the app's sentence uses", () => {
    const words = {
      rationale: "One step goes.\nThe run ended.\nThe model's note: Done.",
      summary: "One step goes.",
      stopped_early: "The run ended.",
      model_note: "Done.",
    };
    expect(besideTheSteps(words)).toBe("The run ended.\nThe model's note: Done.");
    expect(besideTheSteps({ ...words, stopped_early: null, model_note: null })).toBe("");
    expect(besideTheSteps({ ...words, app_note: "2 steps stay." })).toContain("\n2 steps stay.\n");
  });

  it("falls back to the rationale of a change without them", () => {
    const old = { rationale: "Adds 1 step: Filter.\nThe model's note: Done." };
    expect(besideTheSteps(old)).toBe("The model's note: Done.");
    expect(besideTheSteps({ ...old, summary: null, model_note: null })).toBe(
      "The model's note: Done.",
    );
    expect(besideTheSteps({ rationale: null })).toBe("");
  });
});
