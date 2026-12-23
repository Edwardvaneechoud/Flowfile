// What the AI bar of a code step sends: the step, its code on screen, and the error its last run ended with.
import { computed, type Ref } from "vue";
import type { CodeHelpPlace } from "../api/ai.api";
import { useResultsStore } from "../stores/results-store";
import type { CodeHelpContext } from "../features/ai/code/codeHelp";

export function useStepCodeHelp(
  place: Extract<CodeHelpPlace, "polars_code" | "sql_query">,
  settings: Ref<{ flow_id: number | string; node_id: number | string } | null>,
  code: () => string,
) {
  const results = useResultsStore();
  const flowId = computed(() => Number(settings.value?.flow_id));
  const nodeId = computed(() => Number(settings.value?.node_id));

  const lastError = computed(() => {
    const run = results.getNodeResult(flowId.value, nodeId.value);
    return run?.success === false && run.error ? run.error : null;
  });

  const context = (): CodeHelpContext => ({
    place,
    flowId: flowId.value,
    nodeId: nodeId.value,
    code: code(),
    error: lastError.value,
  });

  return { context, lastError };
}
