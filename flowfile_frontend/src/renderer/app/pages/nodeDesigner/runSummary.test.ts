import { describe, expect, it } from "vitest";
import type { DryRunResponse } from "../../api/nodeDesigner";
import { outputSummaries, runSummary } from "./runSummary";

function result(outputs: [number, number][], error: string | null = null): DryRunResponse {
  return {
    success: !error,
    outputs: outputs.map(([rows, cols], i) => ({
      name: `output_${i}`,
      row_count: rows,
      truncated: false,
      columns: Array.from({ length: cols }, (_, c) => ({ name: `c${c}`, data_type: "String" })),
      rows: [],
    })),
    logs: [],
    error,
    error_kind: null,
    traceback: null,
    duration_ms: 1,
    executed_in: "worker",
  } as unknown as DryRunResponse;
}

describe("outputSummaries", () => {
  it("names one output plainly and several by their declared names", () => {
    const idle = { running: false, result: null, error: null };
    expect(outputSummaries(idle, ["main"], 1)).toEqual([
      { name: "Output", tone: "idle", text: "Not run yet" },
    ]);
    expect(outputSummaries(idle, ["kept", "", "x"], 3).map((o) => o.name)).toEqual([
      "kept",
      "Output 1",
      "x",
    ]);
  });

  it("sizes each output by name, then by position, and marks a missing one", () => {
    const run = {
      running: false,
      result: result([
        [2, 3],
        [0, 1],
      ]),
      error: null,
    };
    expect(outputSummaries(run, ["output_1", "output_0", "late"], 3)).toEqual([
      { name: "output_1", tone: "ok", text: "0 rows · 1 column" },
      { name: "output_0", tone: "ok", text: "2 rows · 3 columns" },
      { name: "late", tone: "idle", text: "No output" },
    ]);
  });

  it("fails and runs every output together", () => {
    const failed = { running: false, result: result([], "boom"), error: null };
    expect(outputSummaries(failed, ["a", "b"], 2).map((o) => o.tone)).toEqual(["error", "error"]);
    const running = { running: true, result: null, error: null };
    expect(outputSummaries(running, ["a", "b"], 2).map((o) => o.text)).toEqual([
      "Running…",
      "Running…",
    ]);
  });
});

describe("runSummary", () => {
  it("says nothing ran, then that a run is going", () => {
    expect(runSummary({ running: false, result: null, error: null })).toEqual({
      tone: "idle",
      text: "Not run yet",
    });
    expect(runSummary({ running: true, result: result([[2, 3]]), error: null }).tone).toBe(
      "running",
    );
  });

  it("sizes one output and counts several", () => {
    expect(runSummary({ running: false, result: result([[2, 3]]), error: null })).toEqual({
      tone: "ok",
      text: "2 rows · 3 columns",
    });
    expect(runSummary({ running: false, result: result([[1, 1]]), error: null }).text).toBe(
      "1 row · 1 column",
    );
    expect(
      runSummary({
        running: false,
        result: result([
          [2, 3],
          [0, 1],
        ]),
        error: null,
      }).text,
    ).toBe("2 outputs · first 2 rows · 3 columns");
    expect(runSummary({ running: false, result: result([]), error: null }).text).toBe("No output");
  });

  it("reports a node error and a failed request alike", () => {
    expect(runSummary({ running: false, result: result([], "boom"), error: null }).tone).toBe(
      "error",
    );
    expect(runSummary({ running: false, result: null, error: "offline" })).toEqual({
      tone: "error",
      text: "Failed",
    });
  });
});
