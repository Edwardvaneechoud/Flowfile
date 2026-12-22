// Results Store - Manages run results, node results, and caching
import { onSessionEnd } from "./sessionScoped";
import { defineStore } from "pinia";
import type {
  RunInformation,
  RunInformationDictionary,
  NodeResult,
  NodeValidation,
  NodeValidationInput,
  FlowSettingsValidation,
  PlacementPreview,
} from "../types";

export const useResultsStore = defineStore("results", {
  state: () => ({
    runResults: {} as RunInformationDictionary,
    // The last full run per flow; runResults holds the latest operation, a node fetch included.
    flowReports: {} as RunInformationDictionary,
    diagnosticNode: {} as Record<number, number>,
    // Client Date.now() when this window started the flow's current run.
    runClock: {} as Record<number, number>,
    // A run was started here and core has not reported it yet.
    runPending: {} as Record<number, boolean>,
    // The execution mode of the run started here, shown while it starts.
    runMode: {} as Record<number, string>,
    // A node's settings were saved with a change since the flow's last run.
    settingsChanged: {} as Record<number, boolean>,
    // Bumped whenever a failure is (re)selected, so a folded failure opens again.
    failureReveal: {} as Record<number, number>,
    runNodeResults: {} as Record<number, Record<number, NodeResult>>,
    runNodeValidations: {} as Record<number, Record<number, NodeValidation>>,
    // Core's placement preview per flow: where each node would run now.
    placements: {} as Record<number, PlacementPreview>,
    currentRunResult: null as RunInformation | null,
    resultVersion: 0,
  }),

  getters: {
    // The flow report is the headline: a single-node fetch never replaces it.
    reportFor:
      (state) =>
      (id: number): RunInformation | null =>
        state.flowReports[id] ??
        (state.runResults[id]?.run_type !== "fetch_one" ? state.runResults[id] : null) ??
        null,
    latestFetch:
      (state) =>
      (id: number): RunInformation | null =>
        state.runResults[id]?.run_type === "fetch_one" ? state.runResults[id] : null,
    getCurrentRunResult: (state) => state.currentRunResult,
  },

  actions: {
    // ========== Result Cache Management ==========
    initializeResultCache(flowId: number): void {
      if (!this.runNodeResults[flowId]) {
        this.runNodeResults[flowId] = {};
      }
    },

    setNodeResult(flowId: number, nodeId: number, result: NodeResult): void {
      this.initializeResultCache(flowId);
      this.runNodeResults[flowId][nodeId] = result;
    },

    getNodeResult(flowId: number, nodeId: number): NodeResult | undefined {
      return this.runNodeResults[flowId]?.[nodeId];
    },

    clearFlowResults(flowId: number): void {
      if (this.runNodeResults[flowId]) {
        delete this.runNodeResults[flowId];
      }
    },

    // ========== Validation Cache Management ==========
    initializeValidationCache(flowId: number): void {
      if (!this.runNodeValidations[flowId]) {
        this.runNodeValidations[flowId] = {};
      }
    },

    setNodeValidation(
      flowId: number,
      nodeId: number | string,
      nodeValidationInput: NodeValidationInput,
    ): void {
      if (typeof nodeId === "string") {
        nodeId = parseInt(nodeId);
      }
      this.initializeValidationCache(flowId);
      const nodeValidation: NodeValidation = {
        ...nodeValidationInput,
        validationTime: Date.now() / 1000,
      };
      this.runNodeValidations[flowId][nodeId] = nodeValidation;
    },

    resetNodeValidation(): void {
      this.runNodeValidations = {};
    },

    getNodeValidation(flowId: number, nodeId: number): NodeValidation {
      return (
        this.runNodeValidations[flowId]?.[nodeId] || {
          isValid: true,
          error: "",
          validationTime: 0,
        }
      );
    },

    // Replaces this flow's backend-owned validation entries with the backend
    // result: nodes absent from the response (fixed, or validation disabled)
    // revert to valid. Client-written entries (in-drawer config checks, no
    // source marker) are preserved.
    applySettingsValidation(flowId: number, result: FlowSettingsValidation): void {
      const current = this.runNodeValidations[flowId] ?? {};
      const next: Record<number, NodeValidation> = {};
      for (const [nodeId, validation] of Object.entries(current)) {
        if (validation.source !== "backend") {
          next[Number(nodeId)] = validation;
        }
      }
      for (const node of result.nodes) {
        next[node.node_id] = {
          isValid: false,
          error: node.issues.map((issue) => issue.message).join("\n"),
          validationTime: Date.now() / 1000,
          source: "backend",
        };
      }
      this.runNodeValidations[flowId] = next;
    },

    applyPlacement(flowId: number, preview: PlacementPreview): void {
      this.placements[flowId] = preview;
    },

    // ========== Run Results Management ==========
    forgetReports(id: number) {
      delete this.flowReports[id];
      delete this.diagnosticNode[id];
      delete this.settingsChanged[id];
      delete this.runClock[id];
      delete this.runPending[id];
      delete this.runMode[id];
      delete this.runResults[id];
      this.clearFlowResults(id);
      if (this.currentRunResult?.flow_id === id) this.currentRunResult = null;
    },

    /** A node fetch was lost: the flow's report is the latest result again, without the fetch's rows. */
    forgetFetch(id: number) {
      const fetched = this.runResults[id];
      if (fetched?.run_type !== "fetch_one") return;
      const report = this.flowReports[id];
      for (const { node_id } of fetched.node_step_result) {
        const row = report?.node_step_result.find((r) => r.node_id === node_id);
        if (row) this.setNodeResult(id, node_id, row);
        else delete this.runNodeResults[id]?.[node_id];
      }
      if (report) this.runResults[id] = report;
      else delete this.runResults[id];
      if (this.currentRunResult?.flow_id === id) this.currentRunResult = report ?? null;
      this.resultVersion++;
    },

    /** A full run was started from this window: its clock starts now. */
    markRunStarted(flowId: number, mode?: string) {
      this.runClock[flowId] = Date.now();
      this.runPending[flowId] = true;
      delete this.settingsChanged[flowId];
      if (mode) this.runMode[flowId] = mode;
      else delete this.runMode[flowId];
    },

    /** Selects a failure and opens it, even when it was selected and folded before. */
    revealFailure(flowId: number, nodeId: number) {
      this.diagnosticNode[flowId] = nodeId;
      this.failureReveal[flowId] = (this.failureReveal[flowId] ?? 0) + 1;
    },

    /** The run never started (core refused it): stop showing it as starting. */
    clearRunStarted(flowId: number) {
      delete this.runPending[flowId];
    },

    /** A Save As moved the flow while its run was starting: the pending run follows it. */
    rekeyPendingRun(from: number, to: number) {
      if (from === to || !this.runPending[from]) return;
      this.runPending[to] = true;
      this.runClock[to] = this.runClock[from];
      if (this.runMode[from]) this.runMode[to] = this.runMode[from];
      delete this.runPending[from];
      delete this.runClock[from];
      delete this.runMode[from];
    },

    insertRunResult(runResult: RunInformation, current = true): void {
      const id = runResult.flow_id;
      const previous = this.runResults[id];
      const full = this.flowReports[id];
      // Core may claim a new operation before replacing the last report.
      if (runResult.is_running && (runResult.end_time || runResult.run_type === "init")) return;
      if (runResult.run_type === "init") {
        const clock = this.runClock[id];
        const pending = this.runPending[id];
        const mode = this.runMode[id];
        this.forgetReports(id);
        // A run started here may still be on its way.
        if (pending) {
          this.runClock[id] = clock;
          this.runPending[id] = true;
          if (mode) this.runMode[id] = mode;
        }
      }
      if (runResult.run_type === "full_run") {
        if (!full || full.start_time !== runResult.start_time) {
          delete this.diagnosticNode[id];
          this.clearFlowResults(id);
          // A run started elsewhere is timed from its nodes' own start times.
          if (!this.runPending[id]) {
            delete this.runClock[id];
            delete this.settingsChanged[id];
          }
          delete this.runPending[id];
        }
        this.flowReports[id] = runResult;
      }
      let stored = runResult;
      // A fetch places only the node it runs: edges into other nodes keep the last report's badges.
      if (runResult.run_type === "fetch_one" && previous) {
        const ran = new Set(runResult.node_step_result.map((nodeResult) => nodeResult.node_id));
        const kept = (previous.boundaries ?? []).filter(([, target]) => !ran.has(target));
        stored = { ...runResult, boundaries: [...kept, ...(runResult.boundaries ?? [])] };
      }
      if (current) this.currentRunResult = stored;
      this.runResults[runResult.flow_id] = stored;
      this.initializeResultCache(runResult.flow_id);

      runResult.node_step_result.forEach((nodeResult) => {
        this.runNodeResults[runResult.flow_id][nodeResult.node_id] = nodeResult;
      });

      this.resultVersion++;
    },

    resetRunResults(): void {
      this.runNodeResults = {};
      this.runResults = {};
      this.flowReports = {};
      this.diagnosticNode = {};
      this.runClock = {};
      this.runPending = {};
      this.runMode = {};
      this.failureReveal = {};
      this.settingsChanged = {};
      this.currentRunResult = null;
    },

    getRunResult(flowId: number): RunInformation | null {
      return this.runResults[flowId] || null;
    },
  },
});

onSessionEnd(() => useResultsStore().$reset());
