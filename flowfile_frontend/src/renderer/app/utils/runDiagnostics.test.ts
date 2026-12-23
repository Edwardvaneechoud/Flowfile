import { describe, expect, it } from "vitest";
import type { NodeResult, RunInformation } from "../types";
import {
  diagnosis,
  elapsed,
  failures,
  formatClock,
  formatElapsed,
  nodeLabel,
  nodeTitle,
  nodeStatus,
  nodeTone,
  runDuration,
  runSummary,
  sharedComputeFailure,
  shortDiagnosis,
} from "./runDiagnostics";

const row = (node_id: number, fields: Partial<NodeResult> = {}): NodeResult => ({
  node_id,
  start_timestamp: 0,
  end_timestamp: 0,
  success: false,
  is_running: false,
  error: "worker refused",
  compute_error: "Refusal",
  backend_id: "worker",
  run_time_ms: 0,
  ...fields,
});

describe("run diagnostics", () => {
  it("combines matching compute messages without merging different backends, causes or untyped failures", () => {
    const groups = failures([
      row(1),
      row(2),
      row(3, { backend_id: "other" }),
      row(4, { compute_error: "ComputeUnavailable" }),
      row(5, { error: "other" }),
      row(6, { compute_error: null }),
      row(7, { compute_error: null }),
    ]);
    expect(groups.map((group) => group.map((step) => step.node_id))).toEqual([
      [1, 2],
      [3],
      [4],
      [5],
      [6],
      [7],
    ]);
    expect(diagnosis(groups[0][0])).toBe(
      "This node can't run where the flow is set to run: worker refused",
    );
    expect(diagnosis(groups[2][0])).toBe(
      "Flowfile couldn't reach the worker that runs this flow. Check that it's running.",
    );
  });

  it("does not infer connectivity from arbitrary step text", () => {
    const error = "Failed to resolve worker";
    expect(diagnosis(row(1, { error, compute_error: null }))).toBe(error);
    expect(diagnosis(row(1, { error, compute_error: "TaskFailed" }))).toBe(error);
    expect(diagnosis(row(1, { error, compute_error: "ComputeUnavailable" }))).toContain(
      "its address could not be found",
    );
  });

  it("shows missing columns even when the engine wraps the error", () => {
    expect(
      diagnosis(
        row(2, {
          compute_error: "TaskFailed",
          error: 'unable to find column "product"; valid columns: ["id"]',
        }),
      ),
    ).toBe("Column “product” is missing from the input.");
  });

  it("does not count cancelled, gated or unfinished steps as failures", () => {
    const rows = [
      row(1, { cancelled: true }),
      row(2, { skipped: true, success: true }),
      row(3, { success: null, is_running: true }),
      row(4, { success: null }),
    ];
    expect(failures(rows)).toEqual([]);
    expect(rows.map(nodeStatus)).toEqual([
      "Cancelled",
      "Skipped (gate closed)",
      "Running",
      "Not run",
    ]);
    expect(rows.map(nodeTone)).toEqual(["cancelled", "skipped", "running", "none"]);
    expect(elapsed(rows[0])).toBe("");
  });
});

const ok = (node_id: number, fields: Partial<NodeResult> = {}): NodeResult =>
  row(node_id, {
    success: true,
    error: "",
    compute_error: null,
    start_timestamp: 1000,
    end_timestamp: 1001,
    run_time_ms: 1000,
    ...fields,
  });

const report = (fields: Partial<RunInformation> = {}): RunInformation => ({
  flow_id: 1,
  start_time: "2026-12-21T14:03:00.000000",
  end_time: "2026-12-21T14:03:04.200000",
  success: true,
  is_running: false,
  execution_mode: "Development",
  nodes_completed: 5,
  number_of_nodes: 5,
  node_step_result: [1, 2, 3, 4, 5].map((id) => ok(id, { node_name: "Node" + id })),
  run_type: "full_run",
  ...fields,
});

describe("words and durations", () => {
  it("formats durations the designer way", () => {
    expect(formatElapsed(12)).toBe("12 ms");
    expect(formatElapsed(4200)).toBe("4.2 s");
    expect(formatElapsed(7000)).toBe("7 s");
    expect(formatElapsed(65000)).toBe("1 min 5 s");
    expect(formatElapsed(119600)).toBe("2 min");
  });

  it("counts a running node up from its start", () => {
    const running = ok(1, { is_running: true, success: null, start_timestamp: 100 });
    expect(elapsed(running, 103_000)).toBe("3 s");
    expect(elapsed({ ...running, start_timestamp: 0 }, 103_000)).toBe("");
    expect(elapsed(ok(2, { run_time_ms: 523 }))).toBe("523 ms");
  });

  it("adds the id only when two rows read the same", () => {
    const rows = [
      ok(1, { node_name: "formula" }),
      ok(2, { node_name: "formula" }),
      ok(3, { description: " Clean names ", node_name: "formula" }),
      ok(4),
    ];
    expect(rows.map((r) => nodeLabel(r, rows))).toEqual([
      "Formula (#1)",
      "Formula (#2)",
      "Clean names",
      "Node 4",
    ]);
    expect(nodeLabel(rows[0])).toBe("Formula");
  });

  it("names a node by its type for sentences, with the id only when two types match", () => {
    const rows = [
      ok(1, { node_name: "filter", description: "[salary]>6000" }),
      ok(2, { node_name: "formula" }),
      ok(3, { node_name: "filter" }),
    ];
    expect(rows.map((r) => nodeTitle(r, rows))).toEqual(["Filter (#1)", "Formula", "Filter (#3)"]);
    expect(nodeTitle(rows[0])).toBe("Filter");
  });

  it("keeps short diagnoses within 40 characters", () => {
    for (const compute_error of [
      "ComputeUnavailable",
      "VersionMismatch",
      "Refusal",
      "ResultMissing",
      null,
    ]) {
      expect(
        shortDiagnosis(row(1, { compute_error, error: "x".repeat(90) })).length,
      ).toBeLessThanOrEqual(40);
    }
    expect(shortDiagnosis(row(1, { compute_error: null, error: 'column "salry" not found' }))).toBe(
      "Column “salry” is missing",
    );
    expect(diagnosis(row(1, { compute_error: null, error: "" }))).toBe(
      "This node failed without saying why. The logs may have more detail.",
    );
  });

  it("shows one compute banner only when every failure shares one typed error", () => {
    expect(
      sharedComputeFailure([
        row(1, { compute_error: "ComputeUnavailable", error: "a" }),
        row(2, { compute_error: "ComputeUnavailable", error: "a", backend_id: "other" }),
        row(3, { compute_error: "ComputeUnavailable", error: "b" }),
        ok(4),
      ]),
    ).toEqual({ title: "The compute backend could not be reached", messages: ["a", "b"] });
    expect(sharedComputeFailure([row(1), row(2, { compute_error: null })])).toBeNull();
    expect(sharedComputeFailure([row(1, { compute_error: "TaskFailed" })])).toBeNull();
    expect(sharedComputeFailure([ok(1)])).toBeNull();
  });
});

describe("runDuration", () => {
  it("uses the difference of the server's start and end times", () => {
    expect(runDuration(report())).toBe(4200);
  });

  it("falls back to the nodes' timestamps, then counts up from the client start", () => {
    const rows = [
      ok(1, { start_timestamp: 100, end_timestamp: 101.5 }),
      ok(2, { start_timestamp: 101, end_timestamp: 103 }),
    ];
    expect(runDuration(report({ end_time: null, node_step_result: rows }))).toBe(3000);
    const running = report({ is_running: true, success: null, end_time: null });
    expect(runDuration(running, 9_000, 2_000)).toBe(7000);
    expect(runDuration({ ...running, node_step_result: rows }, 105_000)).toBe(5000);
    expect(runDuration(report({ end_time: null, node_step_result: [] }))).toBeNull();
  });
});

describe("runSummary", () => {
  it("says nothing ran yet, then starting, then running", () => {
    expect(runSummary(null)).toMatchObject({ tone: "none", icon: "article", short: "" });
    expect(runSummary(null).headline).toBe("Your flow hasn't run yet");
    expect(runSummary(report(), { starting: true }).headline).toBe("Starting your flow…");
    const running = report({
      is_running: true,
      success: null,
      end_time: null,
      nodes_completed: 2,
      node_step_result: [ok(1), ok(2), ok(3, { is_running: true, success: null })],
    });
    const summary = runSummary(running, { now: 9_000, clientStart: 2_000, starting: true });
    expect(summary).toMatchObject({
      tone: "running",
      short: "Running · 7 s",
      inline: "Running · 2 of 5 nodes · 7 s",
      headline: "Running… 2 of 5 nodes done",
      detail: "7 s",
    });
  });

  it("states a success with its duration and when it finished", () => {
    const summary = runSummary(report());
    const at = formatClock(new Date(1001 * 1000));
    expect(summary).toMatchObject({
      tone: "success",
      icon: "check_circle",
      short: "Succeeded · 4.2 s",
      inline: "Flow finished · 5 nodes · 4.2 s",
      headline: "Flow finished in 4.2 s",
      detail: "All 5 nodes succeeded · finished at " + at,
      durationMs: 4200,
      notRun: 0,
    });
    const gated = report({
      node_step_result: [ok(1), ok(2), ok(3), ok(4), ok(5, { skipped: true, run_time_ms: 0 })],
    });
    expect(runSummary(gated).detail).toBe(
      "4 nodes succeeded, 1 skipped (gate closed) · finished at " + at,
    );
  });

  it("names where a failed flow stopped and what did not run", () => {
    const failed = report({
      success: false,
      end_time: "2026-12-21T14:03:01.800000",
      node_step_result: [ok(1), ok(2), row(3, { node_name: "Formula", compute_error: null })],
    });
    const summary = runSummary(failed);
    expect(summary).toMatchObject({
      tone: "failed",
      icon: "error",
      short: "Failed",
      inline: "Stopped at Formula · 1.8 s",
      headline: "Flow stopped at Formula after 1.8 s",
      notRun: 2,
    });
    expect(summary.detail).toMatch(/^2 succeeded · 1 failed · 2 did not run · finished at /);
    expect(summary.firstFailure?.node_id).toBe(3);

    const several = runSummary({
      ...failed,
      node_step_result: [ok(1), row(2, { compute_error: null }), row(3, { compute_error: null })],
    });
    expect(several.inline).toBe("2 nodes failed · 1.8 s");
    expect(several.headline).toBe("2 nodes failed · the flow stopped after 1.8 s");
    expect(several.firstFailure?.node_id).toBe(2);

    expect(runSummary({ ...failed, node_step_result: [ok(1)] }).headline).toBe(
      "The flow stopped before any node reported an error.",
    );
  });

  it("tells a cancel apart from a failure", () => {
    const summary = runSummary(
      report({
        success: false,
        cancelled: true,
        end_time: "2026-12-21T14:03:03.100000",
        node_step_result: [ok(1), ok(2), row(3, { cancelled: true, success: null })],
      }),
    );
    expect(summary).toMatchObject({
      tone: "cancelled",
      icon: "block",
      short: "Cancelled",
      inline: "Cancelled · 2 of 5 nodes finished · 3.1 s",
      headline: "Run cancelled after 3.1 s",
      detail: "2 nodes finished before you cancelled · 3 did not finish",
      notRun: 3,
    });
  });

  it("says when contact with the run was lost", () => {
    expect(runSummary(report(), { statusLost: true })).toMatchObject({
      tone: "unknown",
      short: "Status unknown",
      headline: "We lost contact with this run",
    });
  });
});
