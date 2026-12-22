// Unit tests for applySettingsValidation: backend-owned validation entries are
// replaced per flow on every apply (fixed nodes revert to valid), while
// client-written entries (in-drawer config checks, no source marker) survive.

import { setActivePinia, createPinia } from "pinia";
import { beforeEach, describe, expect, it } from "vitest";
import type { FlowSettingsValidation, NodeResult, RunInformation } from "../types";
import { crossesBackends } from "../utils/boundaryEdges";

import { endSession } from "./sessionScoped";
import { useResultsStore } from "./results-store";

const backendResult = (nodes: FlowSettingsValidation["nodes"]): FlowSettingsValidation => ({
  enabled: true,
  nodes,
});

const issue = (message: string, missing: string[] = ["a"]) => ({
  input_handle: "main" as const,
  missing_columns: missing,
  message,
  kind: "missing_columns" as const,
});

describe("applySettingsValidation", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
  });

  it("marks nodes from the backend response as invalid with joined messages", () => {
    const store = useResultsStore();
    store.applySettingsValidation(
      1,
      backendResult([{ node_id: 3, issues: [issue("left is broken"), issue("right is broken")] }]),
    );

    const validation = store.getNodeValidation(1, 3);
    expect(validation.isValid).toBe(false);
    expect(validation.error).toBe("left is broken\nright is broken");
    expect(validation.validationTime).toBeGreaterThan(0);
  });

  it("clears backend entries absent from the next response", () => {
    const store = useResultsStore();
    store.applySettingsValidation(1, backendResult([{ node_id: 3, issues: [issue("broken")] }]));
    expect(store.getNodeValidation(1, 3).isValid).toBe(false);

    store.applySettingsValidation(1, backendResult([]));
    expect(store.getNodeValidation(1, 3).isValid).toBe(true);
  });

  it("clears backend entries when validation is disabled", () => {
    const store = useResultsStore();
    store.applySettingsValidation(1, backendResult([{ node_id: 3, issues: [issue("broken")] }]));

    store.applySettingsValidation(1, { enabled: false, nodes: [] });
    expect(store.getNodeValidation(1, 3).isValid).toBe(true);
  });

  it("preserves client-written entries across backend applies", () => {
    const store = useResultsStore();
    store.setNodeValidation(1, 7, { isValid: false, error: "Please select at least one field." });

    store.applySettingsValidation(1, backendResult([{ node_id: 3, issues: [issue("broken")] }]));

    expect(store.getNodeValidation(1, 7).error).toBe("Please select at least one field.");
    expect(store.getNodeValidation(1, 3).isValid).toBe(false);
  });

  it("lets a backend entry take over a client entry for the same node", () => {
    const store = useResultsStore();
    store.setNodeValidation(1, 3, { isValid: true, error: "" });

    store.applySettingsValidation(1, backendResult([{ node_id: 3, issues: [issue("broken")] }]));
    expect(store.getNodeValidation(1, 3).error).toBe("broken");
  });

  it("does not touch other flows", () => {
    const store = useResultsStore();
    store.applySettingsValidation(
      2,
      backendResult([{ node_id: 5, issues: [issue("other flow")] }]),
    );

    store.applySettingsValidation(1, backendResult([]));
    expect(store.getNodeValidation(2, 5).isValid).toBe(false);
  });
});

describe("insertRunResult", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
  });

  const run = (flowId: number): RunInformation => ({
    flow_id: flowId,
    start_time: "t1",
    end_time: "t1",
    success: true,
    is_running: false,
    execution_mode: "Development",
    nodes_completed: 1,
    number_of_nodes: 1,
    node_step_result: [{ node_id: 3, success: true } as NodeResult],
    run_type: "full_run",
  });

  it("records a run that is not current without replacing the shown one", () => {
    const store = useResultsStore();
    store.insertRunResult(run(2));
    store.insertRunResult(run(1), false);
    expect(store.currentRunResult?.flow_id).toBe(2);
    expect(store.getRunResult(1)?.flow_id).toBe(1);
    expect(store.runNodeResults[1][3].success).toBe(true);
  });

  it("forgets a settings change once a new run covers it", () => {
    const store = useResultsStore();
    store.insertRunResult(run(1));
    store.settingsChanged[1] = true;
    store.insertRunResult(run(1));
    expect(store.settingsChanged[1]).toBe(true);
    store.markRunStarted(1);
    expect(store.settingsChanged[1]).toBeUndefined();
    // Saved while that run was going: its first report does not cover the change.
    store.settingsChanged[1] = true;
    store.insertRunResult({ ...run(1), start_time: "t2" });
    expect(store.settingsChanged[1]).toBe(true);
    // A run started elsewhere does.
    store.insertRunResult({ ...run(1), start_time: "t3" });
    expect(store.settingsChanged[1]).toBeUndefined();
  });

  it("keeps the flow report across polling, separate from other flows and fetches", () => {
    const store = useResultsStore();
    store.insertRunResult(run(1));
    store.insertRunResult({ ...run(1), is_running: true });
    expect(store.reportFor(1)?.is_running).toBe(false);
    store.insertRunResult({ ...run(1), run_type: "fetch_one" });
    const progress = {
      ...run(1),
      start_time: "t2",
      end_time: null,
      success: null,
      is_running: true,
    };
    store.insertRunResult(progress);
    store.insertRunResult(progress);
    store.insertRunResult({ ...run(1), start_time: "t2", end_time: "t3" });
    expect(store.reportFor(1)?.start_time).toBe("t2");
    store.insertRunResult(run(2));
    expect(store.reportFor(1)?.start_time).toBe("t2");
    store.forgetReports(1);
    expect(store.reportFor(1)).toBeNull();
    expect(store.reportFor(2)).toEqual(run(2));
    endSession();
    expect(store.reportFor(2)).toBeNull();
  });

  it("never makes a fetch the headline, and keeps a failed flow report across fetches", () => {
    const store = useResultsStore();
    store.insertRunResult({ ...run(1), run_type: "fetch_one" });
    expect(store.reportFor(1)).toBeNull();
    expect(store.latestFetch(1)?.run_type).toBe("fetch_one");

    store.insertRunResult({ ...run(1), start_time: "t2", success: false });
    expect(store.latestFetch(1)).toBeNull();
    store.diagnosticNode[1] = 3;
    store.insertRunResult({ ...run(1), run_type: "fetch_one", start_time: "t3" });
    expect(store.reportFor(1)?.success).toBe(false);
    expect(store.latestFetch(1)?.start_time).toBe("t3");
    expect(store.diagnosticNode[1]).toBe(3);
  });

  it("times a run from its start here, and one started elsewhere from its nodes", () => {
    const store = useResultsStore();
    store.insertRunResult(run(1));
    store.markRunStarted(1);
    const clock = store.runClock[1];
    expect(store.runPending[1]).toBe(true);

    store.insertRunResult(run(1));
    store.insertRunResult({ ...run(1), run_type: "init", start_time: null, end_time: null });
    expect(store.runPending[1]).toBe(true);
    expect(store.runClock[1]).toBe(clock);

    const running = {
      ...run(1),
      start_time: "t2",
      end_time: null,
      success: null,
      is_running: true,
    };
    store.insertRunResult(running);
    expect(store.runPending[1]).toBeUndefined();
    expect(store.runClock[1]).toBe(clock);

    // A run started elsewhere is timed from its nodes, not from when this window saw it.
    store.insertRunResult({ ...run(2), is_running: true, end_time: null, success: null });
    expect(store.runClock[2]).toBeUndefined();

    store.markRunStarted(3, "Performance");
    expect(store.runMode[3]).toBe("Performance");
    store.clearRunStarted(3);
    expect(store.runPending[3]).toBeUndefined();
    store.revealFailure(3, 7);
    store.revealFailure(3, 7);
    expect(store.diagnosticNode[3]).toBe(7);
    expect(store.failureReveal[3]).toBe(2);
    store.forgetReports(1);
    expect(store.runClock[1]).toBeUndefined();
  });

  it("moves a starting run to the flow's new id, and leaves nothing starting on the old one", () => {
    const store = useResultsStore();
    store.markRunStarted(1, "Performance");
    const clock = store.runClock[1];
    store.rekeyPendingRun(1, 2);
    expect(store.runPending).toEqual({ 2: true });
    expect(store.runClock).toEqual({ 2: clock });
    expect(store.runMode).toEqual({ 2: "Performance" });

    store.insertRunResult({ ...run(2), is_running: true, end_time: null, success: null });
    expect(store.runPending[2]).toBeUndefined();
    store.rekeyPendingRun(2, 3);
    expect(store.runPending[3]).toBeUndefined();
    expect(store.runClock[2]).toBe(clock);
  });

  it("changes only the fetched node's status when a fetch fails", () => {
    const store = useResultsStore();
    const node = (id: number, success: boolean) =>
      ({ node_id: id, success, is_running: false }) as RunInformation["node_step_result"][number];
    store.insertRunResult({ ...run(1), node_step_result: [node(1, true), node(2, true)] });
    store.insertRunResult({
      ...run(1),
      run_type: "fetch_one",
      success: false,
      node_step_result: [node(1, false)],
    });
    expect(store.getNodeResult(1, 1)?.success).toBe(false);
    expect(store.getNodeResult(1, 2)?.success).toBe(true);
    expect(store.reportFor(1)?.success).toBe(true);
  });

  const report = (
    runType: RunInformation["run_type"],
    boundaries: [number, number][],
  ): RunInformation => ({ ...run(1), run_type: runType, boundaries });

  const edges: [number, number][] = [
    [1, 2],
    [2, 3],
  ];

  const badged = (store: ReturnType<typeof useResultsStore>) =>
    edges.filter(([source, target]) => crossesBackends(store.getRunResult(1), source, target));

  it("keeps the badges of the edges a single-node fetch did not run into", () => {
    const store = useResultsStore();
    store.insertRunResult(report("full_run", edges));

    store.insertRunResult(report("fetch_one", [[2, 3]]));
    store.insertRunResult(report("fetch_one", [[2, 3]]));
    expect(badged(store)).toEqual(edges);

    store.insertRunResult(report("fetch_one", []));
    expect(badged(store)).toEqual([[1, 2]]);
  });

  it("lets a full run replace the badges a fetch kept", () => {
    const store = useResultsStore();
    store.insertRunResult(report("full_run", edges));
    store.insertRunResult(report("fetch_one", [[2, 3]]));

    store.insertRunResult(report("full_run", []));
    expect(badged(store)).toEqual([]);
  });
});

describe("forgetFetch", () => {
  const row = (nodeId: number, running: boolean): NodeResult => ({
    node_id: nodeId,
    success: running ? null : true,
    is_running: running,
    run_time_ms: 0,
    error: "",
    start_timestamp: 0,
    end_timestamp: 0,
  });
  const report = (type: RunInformation["run_type"], rows: NodeResult[]): RunInformation => ({
    flow_id: 1,
    start_time: "2026-01-01T00:00:00",
    end_time: "",
    success: true,
    nodes_completed: rows.length,
    number_of_nodes: rows.length,
    node_step_result: rows,
    run_type: type,
    is_running: type === "fetch_one",
    execution_mode: "Performance",
  });

  beforeEach(() => {
    setActivePinia(createPinia());
  });

  it("puts the run's report back and leaves no row of the lost fetch running", () => {
    const store = useResultsStore();
    store.insertRunResult(report("full_run", [row(1, false), row(2, false)]));
    store.insertRunResult(report("fetch_one", [row(2, true), row(3, true)]));

    store.forgetFetch(1);

    expect(store.flowReports[1].run_type).toBe("full_run");
    expect(store.runResults[1].run_type).toBe("full_run");
    expect(store.currentRunResult?.run_type).toBe("full_run");
    expect(store.getNodeResult(1, 1)?.success).toBe(true);
    expect(store.getNodeResult(1, 2)?.is_running).toBe(false);
    expect(store.getNodeResult(1, 3)).toBeUndefined();
  });

  it("does nothing when the latest result is no fetch, and clears a fetch with no report", () => {
    const store = useResultsStore();
    store.insertRunResult(report("full_run", [row(1, false)]));
    store.forgetFetch(1);
    expect(store.runResults[1].run_type).toBe("full_run");

    store.forgetReports(1);
    store.insertRunResult(report("fetch_one", [row(2, true)]));
    store.forgetFetch(1);
    expect(store.runResults[1]).toBeUndefined();
    expect(store.getNodeResult(1, 2)).toBeUndefined();
  });
});
