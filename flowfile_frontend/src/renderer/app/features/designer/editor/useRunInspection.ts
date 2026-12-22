import { computed } from "vue";
import { useDrawerStore } from "../../../stores/drawer-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useResultsStore } from "../../../stores/results-store";
import { usePopout } from "../../../composables/usePopout";
import { failures } from "../../../utils/runDiagnostics";

export function useRunInspection() {
  const editor = useEditorStore();
  const drawer = useDrawerStore();
  const flow = useFlowStore();
  const results = useResultsStore();
  const report = computed(() => results.reportFor(flow.flowId));
  const latest = computed(() => results.runResults[flow.flowId]);
  // The flow report, with no newer full run on its way; a fetch never demotes it.
  const current = computed(() => {
    const shown = report.value;
    if (!shown || shown !== results.flowReports[flow.flowId]) return false;
    if (results.runPending[flow.flowId]) return false;
    return !editor.isRunning || shown.is_running || latest.value?.run_type === "fetch_one";
  });
  const groups = computed(() => failures(report.value?.node_step_result ?? []));
  const selected = computed(() => results.diagnosticNode[flow.flowId]);
  const group = computed(
    () =>
      groups.value.find((rows) => rows.some((r) => r.node_id === selected.value)) ??
      groups.value[0],
  );
  const problem = computed(
    () => group.value?.find((r) => r.node_id === selected.value) ?? group.value?.[0],
  );
  function selectFailure(nodeId: number) {
    results.revealFailure(flow.flowId, nodeId);
    // Logs beside Results follow the selected failure.
    if (current.value && drawer.logsBesideActive && drawer.logsBeside && drawer.logTarget)
      drawer.logTarget = { flowId: flow.flowId, nodeId };
  }
  function exists(nodeId: number) {
    return !!flow.vueFlowInstance?.findNode(String(nodeId));
  }
  /** The log, at this node's first error when one is given. */
  function logsFor(nodeId?: number) {
    if (editor.isPoppedOut("logs", flow.flowId)) {
      void usePopout("logs").focus(flow.flowId);
      return;
    }
    drawer.showLogs(nodeId);
  }
  return {
    editor,
    drawer,
    flow,
    results,
    report,
    latest,
    current,
    groups,
    group,
    problem,
    selectFailure,
    exists,
    logsFor,
  };
}
