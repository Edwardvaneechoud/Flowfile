<script setup lang="ts">
import { computed, ref, unref, watch } from "vue";
import type { Edge } from "@vue-flow/core";
import { ElMessage } from "element-plus";
import { useAiSettingsStore } from "../../../stores/ai-settings-store";
import { useAuthStore } from "../../../stores/auth-store";
import type { NodeResult } from "../../../types";
import { copyTextEverywhere } from "../../../utils/clipboardUtils";
import { diagnosis, nodeLabel, nodeTitle } from "../../../utils/runDiagnostics";
import { useAssistantBusy } from "../../assistant/assistantBusy";
import { deliverToAssistant } from "../../assistant/assistantDelivery";
import { useRunInspection } from "./useRunInspection";
import { useNodeTypeName } from "../../../composables/useNodeTypeName";

const props = defineProps<{ row?: NodeResult; compact?: boolean; inline?: boolean }>();
const inspection = useRunInspection();
const { editor, flow, results, report, drawer, current, groups, selectFailure, exists, logsFor } =
  inspection;
const problem = computed(() => props.row ?? inspection.problem.value);
const rows = computed(() => report.value?.node_step_result ?? []);
const group = computed(
  () =>
    groups.value.find((list) => list.some((r) => r.node_id === problem.value?.node_id)) ??
    (problem.value ? [problem.value] : []),
);
const auth = useAuthStore();
const aiSettings = useAiSettingsStore();
const busy = useAssistantBusy();
const sending = ref(false);
const showText = ref(false);
const typeName = useNodeTypeName();
const typeLabel = computed(() => typeName(problem.value?.node_name) || "Node");
const description = computed(() => problem.value?.description?.trim() ?? "");
const comparable = (text: string) =>
  text
    .trim()
    .replace(/^[^:\n]{0,60}\b(expression|error)\s*:\s*/i, "")
    .replace(/\s+/g, " ")
    .toLowerCase();
/** True when the settings warning only repeats what the run already reported. */
function repeatsRunError(text: string, row: NodeResult) {
  const warning = comparable(text);
  if (!warning) return true;
  return [diagnosis(row), row.error ?? ""].some((reported) => {
    const other = comparable(reported);
    return !!other && (other.includes(warning) || warning.includes(other));
  });
}
const compute = computed(() =>
  ["ComputeUnavailable", "VersionMismatch", "Refusal"].includes(problem.value?.compute_error ?? ""),
);
const warning = computed(() => {
  if (!problem.value || compute.value || !current.value) return "";
  const entry = results.runNodeValidations[flow.flowId]?.[problem.value.node_id];
  if (!entry?.error || entry.isValid) return "";
  const missing = entry.error.match(/Column\(s\) not available from the main input:\s*(.+)/i);
  const text = missing ? "Missing from the input: " + missing[1] : entry.error;
  if (missing && diagnosis(problem.value).includes("“" + missing[1] + "”")) return "";
  return repeatsRunError(text, problem.value) ? "" : text;
});
const inputs = computed(() => {
  const edges: Edge[] = unref(flow.vueFlowInstance?.getEdges) ?? [];
  const own = edges.filter(
    (edge) =>
      edge.target === String(problem.value?.node_id) &&
      /^\d+$/.test(edge.source) &&
      exists(Number(edge.source)),
  );
  // A self-join reads one output twice: one button shows it.
  const key = (edge: Edge) => edge.source + ":" + (edge.sourceHandle ?? "");
  return own.filter((edge, i) => own.findIndex((other) => key(other) === key(edge)) === i);
});
function inputLabel(edge: Edge) {
  if (inputs.value.length <= 1) return "View input";
  const sources = inputs.value.map((input) => input.source);
  const sourceRows = rows.value.filter((r) => sources.includes(String(r.node_id)));
  const source = sourceRows.find((r) => String(r.node_id) === edge.source);
  const name = source ? nodeTitle(source, sourceRows) : "Node " + edge.source;
  // One node feeding this one twice: tell its outputs apart.
  const output = Number(edge.sourceHandle?.match(/^output-(\d+)$/)?.[1] ?? 0) + 1;
  const twice = sources.filter((id) => id === edge.source).length > 1;
  return "View input from " + name + (twice ? ", output " + output : "");
}
const groupIndex = computed(() => groups.value.indexOf(group.value));
const technical = computed(() => {
  const row = problem.value;
  if (!row) return "";
  return [
    "Node #" + row.node_id,
    row.compute_error,
    row.backend_id,
    row.run_time_ms >= 0 ? row.run_time_ms + " ms" : "",
  ]
    .filter(Boolean)
    .join(" · ");
});
const canFix = computed(
  () =>
    !!problem.value?.error &&
    current.value &&
    !compute.value &&
    exists(problem.value.node_id) &&
    !editor.isRunning &&
    !aiSettings.aiDisabled,
);
watch([() => problem.value?.node_id, () => report.value?.start_time], () => {
  showText.value = false;
});
function move(by: number) {
  const list = groups.value;
  selectFailure(list[(groupIndex.value + by + list.length) % list.length][0].node_id);
}
function seeAll() {
  if (problem.value) drawer.showFailure(problem.value.node_id);
}
async function copy() {
  if (!problem.value?.error) return;
  if (await copyTextEverywhere(problem.value.error)) ElMessage.success("Error copied");
  else ElMessage.error("Could not copy. Select the error text to copy it.");
}
async function fixWithAi() {
  const node = problem.value;
  if (!canFix.value || !node?.error || sending.value || busy.value) return;
  sending.value = true;
  try {
    await deliverToAssistant({
      kind: "explainRunFailure",
      flowId: flow.flowId,
      nodeId: node.node_id,
      nodeName: nodeLabel(node),
      error: node.error,
    });
  } finally {
    sending.value = false;
  }
}
</script>

<template>
  <section
    v-if="problem"
    class="execution-strip failure-card"
    :class="{ compact, inline }"
    :aria-label="typeLabel + (description ? ' ' + description : '') + ' failed'"
  >
    <header v-if="!inline" class="heading">
      <span class="material-icons heading-icon" aria-hidden="true">error</span>
      <h3 class="title">
        <button
          class="subject"
          type="button"
          title="Show on canvas"
          :disabled="!exists(problem.node_id)"
          @click="editor.requestLocate(problem.node_id)"
        >
          {{ typeLabel }}
        </button>
        failed
        <span v-if="description" class="description">{{ description }}</span>
      </h3>
      <div v-if="!compact && groups.length > 1" class="pager">
        <button type="button" aria-label="Previous error" @click="move(-1)">
          <span class="material-icons" aria-hidden="true">chevron_left</span>
        </button>
        <span>Error {{ groupIndex + 1 }} of {{ groups.length }}</span>
        <button type="button" aria-label="Next error" @click="move(1)">
          <span class="material-icons" aria-hidden="true">chevron_right</span>
        </button>
      </div>
    </header>
    <p role="status" class="issue">{{ diagnosis(problem) }}</p>
    <p v-if="warning" class="warning">
      <span class="material-icons" aria-hidden="true">warning_amber</span>
      <span>Your current settings also report: {{ warning }}</span>
    </p>
    <p v-if="group.length > 1" class="meta">The same error happened on {{ group.length }} nodes.</p>
    <div class="actions">
      <template v-if="compute">
        <el-button
          v-if="problem.compute_error === 'Refusal'"
          size="small"
          @click="editor.requestOpenFlowSettings()"
        >
          Flow settings
        </el-button>
        <router-link
          v-if="auth.isAdmin"
          class="el-button el-button--small check-workers"
          :to="{ name: 'compute', query: { tab: 'backends' } }"
          >Check workers</router-link
        >
        <span v-else class="meta">Ask your administrator to check the worker.</span>
      </template>
      <template v-else-if="exists(problem.node_id)">
        <el-button size="small" @click="editor.requestNodeSettings(problem.node_id)">
          Edit settings
        </el-button>
        <el-button
          v-for="edge in inputs"
          :key="edge.id"
          size="small"
          @click="
            editor.requestNodeData(
              Number(edge.source),
              edge.sourceHandle ?? undefined,
              problem.node_id,
            )
          "
        >
          {{ inputLabel(edge) }}
        </el-button>
        <el-button
          v-if="canFix"
          size="small"
          class="fix-with-ai"
          :loading="sending"
          :disabled="busy"
          @click="fixWithAi"
        >
          <span class="material-icons" aria-hidden="true">auto_awesome</span>
          Fix with AI
        </el-button>
      </template>
      <span v-else class="meta">This node was removed from the flow.</span>
    </div>
    <div class="links">
      <button
        v-if="inline && exists(problem.node_id)"
        type="button"
        class="show-on-canvas"
        @click="editor.requestLocate(problem.node_id)"
      >
        Show on canvas
      </button>
      <button v-if="current" type="button" @click="logsFor(problem.node_id)">View logs</button>
      <button type="button" :aria-expanded="showText" @click="showText = !showText">
        {{ showText ? "Hide error text" : "Show error text" }}
      </button>
      <span v-if="compact && groups.length > 1 && groupIndex >= 0" class="see-all">
        {{ groupIndex + 1 }} of {{ groups.length }} errors ·
        <button type="button" @click="seeAll">See all</button>
      </span>
    </div>
    <div v-if="showText" class="diagnostic">
      <div class="technical">
        <span>{{ technical }}</span>
        <button v-if="problem.error" type="button" @click="copy">
          <span class="material-icons" aria-hidden="true">content_copy</span>
          Copy error
        </button>
      </div>
      <pre>{{ problem.error || "No error text was returned." }}</pre>
    </div>
  </section>
</template>

<style scoped>
button:not(.el-button) {
  border: 0;
  background: none;
  cursor: pointer;
  color: var(--color-accent-dark);
  font: inherit;
  padding: 0;
  text-align: left;
}
.failure-card {
  padding: 10px 14px 12px;
  overflow-wrap: anywhere;
  color: var(--color-text-primary);
  font-size: var(--font-size-md);
  line-height: 1.45;
  border-left: 3px solid var(--color-danger);
}
.failure-card.inline {
  padding: 2px 12px 10px 36px;
  border-left: 0;
}
.heading {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  flex-wrap: wrap;
}
.heading-icon {
  font-size: 18px;
  margin-top: 1px;
  color: var(--color-danger);
}
.title {
  flex: 1;
  min-width: 0;
  margin: 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}
.description {
  display: block;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-normal);
  color: var(--color-text-secondary);
  overflow-wrap: anywhere;
}
button.subject {
  color: inherit;
  font-weight: inherit;
  padding: 0;
}
button.subject:not(:disabled):hover {
  color: var(--color-accent-dark);
}
.pager {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  font-variant-numeric: tabular-nums;
}
button:not(.el-button):disabled {
  cursor: default;
  color: inherit;
}
.pager button {
  display: inline-flex;
  padding: 2px;
  border-radius: var(--border-radius-sm, 4px);
  color: var(--color-text-secondary);
}
.pager button:hover {
  background: var(--color-background-secondary);
  text-decoration: none;
}
.pager .material-icons {
  font-size: 18px;
}
.issue,
.warning,
.meta {
  margin: 6px 0 0;
}
.issue {
  user-select: text;
}
.warning {
  display: flex;
  align-items: flex-start;
  gap: 6px;
  padding: 6px 8px;
  border-radius: var(--border-radius-md, 6px);
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
  user-select: text;
}
.warning .material-icons {
  font-size: 16px;
  margin-top: 1px;
}
.meta {
  color: var(--color-text-secondary);
}
.actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-top: 10px;
}
.actions :deep(.el-button + .el-button) {
  margin-left: 0;
}
.actions :deep(.fix-with-ai) {
  --el-button-text-color: #ffffff;
  --el-button-bg-color: var(--color-ai);
  --el-button-border-color: var(--color-ai);
  --el-button-hover-text-color: #ffffff;
  --el-button-hover-bg-color: var(--color-ai-hover);
  --el-button-hover-border-color: var(--color-ai-hover);
  --el-button-active-text-color: #ffffff;
  --el-button-active-bg-color: var(--color-ai-hover);
  --el-button-active-border-color: var(--color-ai-hover);
  --el-button-disabled-text-color: #ffffff;
  --el-button-disabled-bg-color: var(--color-ai);
  --el-button-disabled-border-color: var(--color-ai);
}
.actions :deep(.fix-with-ai.is-disabled) {
  opacity: 0.5;
}
.actions .fix-with-ai .material-icons {
  margin-right: 4px;
  font-size: 13px;
}
.check-workers {
  text-decoration: none;
}
.links {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px 14px;
  margin-top: 8px;
  font-size: var(--font-size-sm);
}
/* A wide row carries this action itself. */
@container (min-width: 640px) {
  .links .show-on-canvas {
    display: none;
  }
}
.see-all {
  color: var(--color-text-secondary);
}
.links button:hover,
.technical button:hover {
  text-decoration: underline;
}
.diagnostic {
  margin-top: 8px;
  padding: 8px 10px;
  border-radius: var(--border-radius-md, 6px);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
}
.technical {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 6px 12px;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  font-variant-numeric: tabular-nums;
}
.technical button {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.technical .material-icons {
  font-size: 14px;
}
pre {
  max-height: 240px;
  overflow: auto;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  user-select: text;
  margin: 6px 0 0;
  font-family: var(--font-family-mono);
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
}
.compact {
  padding: 10px 12px;
}
</style>
