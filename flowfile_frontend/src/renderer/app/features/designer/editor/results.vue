<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useAuthStore } from "../../../stores/auth-store";
import type { NodeResult } from "../../../types";
import { fallbackNotice } from "../../../utils/placement";
import {
  NODE_TONE_ICON,
  elapsed,
  formatClock,
  formatElapsed,
  nodeStatus,
  nodeTitle,
  nodeTone,
  runDuration,
  runSummary,
  sharedComputeFailure,
  shortDiagnosis,
} from "../../../utils/runDiagnostics";
import FailureCard from "./FailureCard.vue";
import RunSummary from "./RunSummary.vue";
import { useNodeTypeName } from "../../../composables/useNodeTypeName";
import { useRunInspection } from "./useRunInspection";

const props = withDefaults(defineProps<{ compact?: boolean }>(), { compact: false });
const { editor, flow, results, report, current, problem, selectFailure, exists, logsFor } =
  useRunInspection();
const auth = useAuthStore();

const lost = computed(() => editor.runStatusLost);
const starting = computed(() => !!results.runPending[flow.flowId] && !report.value?.is_running);
const hasRun = computed(() => !!report.value && report.value.run_type !== "init");
const neverRun = computed(() => !hasRun.value && !starting.value && !lost.value);
const showRows = computed(() => hasRun.value && !starting.value);
const running = computed(() => !!report.value?.is_running);
const modeText = computed(() => {
  if (props.compact) return "";
  const mode = running.value
    ? report.value?.execution_mode
    : starting.value
      ? results.runMode[flow.flowId]
      : "";
  return mode ? mode + " mode" : "";
});
const finished = computed(() => showRows.value && !running.value);
const rows = computed(() => (showRows.value ? (report.value?.node_step_result ?? []) : []));
const summary = computed(() => (report.value ? runSummary(report.value) : null));
const progress = computed(() => {
  const info = report.value;
  if (!info?.is_running || !info.number_of_nodes) return 0;
  return Math.min(100, Math.round((100 * info.nodes_completed) / info.number_of_nodes));
});

const now = ref(Date.now());
let timer: ReturnType<typeof setInterval> | undefined;
watch(
  running,
  (on) => {
    clearInterval(timer);
    timer = undefined;
    now.value = Date.now();
    if (on) timer = setInterval(() => (now.value = Date.now()), 1000);
  },
  { immediate: true },
);
onBeforeUnmount(() => clearInterval(timer));

const banner = computed(() => (finished.value ? sharedComputeFailure(rows.value) : null));
const bannerKind = computed(
  () => rows.value.find((row) => row.success === false && row.compute_error)?.compute_error ?? "",
);
const placement = computed(() => (finished.value ? fallbackNotice(rows.value) : null));
const perfNotice = computed(
  () =>
    finished.value &&
    report.value?.success === true &&
    report.value.execution_mode === "Performance",
);
const noNodeError = computed(
  () =>
    finished.value &&
    report.value?.success === false &&
    !report.value.cancelled &&
    !summary.value?.firstFailure,
);
const settingsChanged = computed(() => finished.value && !!results.settingsChanged[flow.flowId]);

const perfDismissed = ref(false);
const placementDismissed = ref(false);
const placementOpen = ref(false);
const warningsOpen = ref(false);

function nameOf(nodeId: number) {
  const row = rows.value.find((r) => r.node_id === nodeId);
  return row ? nodeTitle(row, rows.value) : "Node " + nodeId;
}

const warnings = computed(() =>
  Object.entries(results.runNodeValidations[flow.flowId] ?? {})
    .filter(
      ([id, entry]) => !entry.isValid && (!current.value || Number(id) !== problem.value?.node_id),
    )
    .map(([id, entry]) => ({ nodeId: Number(id), error: entry.error })),
);

const notRunText = computed(() => {
  const info = report.value;
  // Nodes with no row of their own: the run never reached them.
  const count = info ? Math.max(0, info.number_of_nodes - rows.value.length) : 0;
  if (!finished.value || !info || !count) return "";
  const nodes = count === 1 ? "1 node" : count + " nodes";
  if (info.cancelled) return nodes + " did not run because the run was cancelled.";
  if (info.success !== false) return "";
  const later = count === 1 ? "1 later node" : count + " later nodes";
  const failed = rows.value.filter((r) => nodeTone(r) === "failed");
  const cause =
    failed.length === 1 ? nameOf(failed[0].node_id) + " failed" : "earlier nodes failed";
  return later + " did not run because " + cause + ".";
});

const fetchLine = computed(() => {
  const info = results.latestFetch(flow.flowId);
  const ran = info?.node_step_result ?? [];
  const failed = ran.find((r) => nodeTone(r) === "failed");
  const row = failed ?? ran[ran.length - 1];
  if (!info || !row) return null;
  const label = nodeTitle(row, ran);
  if (info.is_running)
    return {
      tone: "running",
      text: "Refreshing the preview of " + label + "…",
      nodeId: row.node_id,
    };
  if (failed || info.success === false)
    return { tone: "failed", text: "Preview of " + label + " failed", nodeId: row.node_id };
  const ms = runDuration(info);
  const took = ms != null ? " in " + formatElapsed(ms) : "";
  return {
    tone: "success",
    text: "Preview of " + label + " refreshed" + took,
    nodeId: row.node_id,
  };
});

// A failed row is open when it is the selected failure; the banner case keeps rows plain.
const open = ref<number | null>(null);
const failureFolded = ref(false);
const isFailure = (row: NodeResult) => nodeTone(row) === "failed" && !banner.value;
/** The actions a node row offers: inside the row when wide, in its expanded body otherwise. */
function quickActions(row: NodeResult) {
  const id = row.node_id;
  const actions = [
    { label: "Show on canvas", icon: "center_focus_strong", run: () => editor.requestLocate(id) },
    { label: "Preview data", icon: "table_view", run: () => editor.requestNodeData(id) },
    { label: "Open settings", icon: "tune", run: () => editor.requestNodeSettings(id) },
  ];
  if (current.value) actions.push({ label: "View logs", icon: "article", run: () => logsFor(id) });
  return actions;
}
function isOpen(row: NodeResult) {
  if (isFailure(row)) return row.node_id === problem.value?.node_id && !failureFolded.value;
  return open.value === row.node_id;
}
function toggle(row: NodeResult) {
  if (!isFailure(row)) {
    open.value = open.value === row.node_id ? null : row.node_id;
    return;
  }
  if (row.node_id === problem.value?.node_id) {
    failureFolded.value = !failureFolded.value;
    return;
  }
  failureFolded.value = false;
  selectFailure(row.node_id);
}
const typeName = useNodeTypeName();
/** The node's type and, when it has one, its description; " (#id)" only when two rows read alike. */
function rowParts(row: NodeResult) {
  const type = typeName(row.node_name) || "Node";
  const desc = row.description?.trim() ?? "";
  const clash = rows.value.some(
    (other) =>
      other.node_id !== row.node_id &&
      other.node_name === row.node_name &&
      (other.description?.trim() ?? "") === desc,
  );
  const id = clash ? " (#" + row.node_id + ")" : "";
  return desc ? { type, desc: desc + id } : { type: type + id, desc: "" };
}
function rowNote(row: NodeResult) {
  const tone = nodeTone(row);
  if (tone === "success") return "";
  if (tone === "failed") return isOpen(row) ? "" : shortDiagnosis(row);
  if (tone === "running") return "Running";
  return nodeStatus(row);
}
function rowTitle(row: NodeResult) {
  const parts = ["Node #" + row.node_id];
  if (row.start_timestamp > 0)
    parts.push("started " + formatClock(new Date(row.start_timestamp * 1000), true));
  if (row.backend_id) parts.push("ran on " + row.backend_id);
  return parts.join(" · ");
}
function rowAria(row: NodeResult) {
  const { type, desc } = rowParts(row);
  return [type, desc, nodeStatus(row), elapsed(row, now.value)].filter(Boolean).join(", ");
}
function rowMeta(row: NodeResult) {
  const tone = nodeTone(row);
  if (tone === "skipped") return "A gate before this node was closed, so it did not run.";
  if (tone === "cancelled") return "The run was cancelled before this node finished.";
  const parts: string[] = [];
  if (row.start_timestamp > 0)
    parts.push("Started " + formatClock(new Date(row.start_timestamp * 1000), true));
  const took = elapsed(row, now.value);
  if (took) parts.push((tone === "running" ? "running for " : "took ") + took);
  return parts.join(" · ");
}

const root = ref<HTMLElement | null>(null);
watch(
  () => report.value?.start_time,
  () => {
    open.value = null;
    failureFolded.value = false;
    perfDismissed.value = false;
    placementDismissed.value = false;
    placementOpen.value = false;
  },
);
// A newly selected failure, or one selected again, opens and scrolls into view.
async function revealFailure() {
  const id = problem.value?.node_id;
  failureFolded.value = false;
  if (id == null || props.compact) return;
  await nextTick();
  root.value?.querySelector(`[data-node-row="${id}"]`)?.scrollIntoView?.({ block: "nearest" });
}
watch([() => problem.value?.node_id, () => results.failureReveal[flow.flowId]], revealFailure);
// The dock mounts this on opening, so a failure selected just before is revealed here.
onMounted(revealFailure);
</script>

<template>
  <div ref="root" class="results" :class="{ compact }">
    <div v-if="neverRun && !compact" class="empty" data-testid="results-empty">
      <span class="empty-icon material-icons" aria-hidden="true">play_circle_outline</span>
      <h3>Your flow hasn't run yet</h3>
      <p>
        Press Run to process your data. Each node shows up here as it finishes, with how long it
        took.
      </p>
      <el-button
        type="primary"
        size="small"
        class="run-flow"
        :disabled="editor.isRunning"
        @click="editor.requestRun()"
      >
        <span class="material-icons btn-icon" aria-hidden="true">play_arrow</span>
        Run flow
      </el-button>
    </div>
    <template v-else>
      <div class="head">
        <RunSummary variant="headline" class="summary" :brief="compact" />
        <span v-if="modeText" class="mode">{{ modeText }}</span>
      </div>
      <div
        v-if="running"
        class="progress"
        role="progressbar"
        :aria-valuenow="report?.nodes_completed"
        :aria-valuemax="report?.number_of_nodes"
        aria-valuemin="0"
      >
        <span :style="{ width: progress + '%' }" />
      </div>

      <FailureCard v-if="compact && problem" :row="problem" compact />

      <template v-if="!compact">
        <div v-if="lost" class="inline-action">
          <el-button size="small" @click="editor.requestRetryStatus()">
            <span class="material-icons btn-icon" aria-hidden="true">refresh</span>
            Retry status
          </el-button>
        </div>
        <div v-if="noNodeError" class="inline-action">
          <button type="button" class="link" @click="logsFor()">Open logs</button>
        </div>

        <div v-if="fetchLine" class="fetch-line" :class="'tone-' + fetchLine.tone">
          <span class="material-icons" aria-hidden="true">{{
            fetchLine.tone === "failed" ? "error_outline" : "visibility"
          }}</span>
          <span>{{ fetchLine.text }}</span>
          <button
            v-if="exists(fetchLine.nodeId) && fetchLine.tone !== 'running'"
            type="button"
            class="link"
            @click="editor.requestNodeData(fetchLine.nodeId)"
          >
            {{ fetchLine.tone === "failed" ? "See why" : "Preview data" }}
          </button>
        </div>

        <div v-if="banner" class="compute-error-banner" role="alert" data-testid="compute-banner">
          <span class="material-icons notice-icon" aria-hidden="true">cloud_off</span>
          <div class="notice-body">
            <strong class="compute-error-banner__title">{{ banner.title }}</strong>
            <p
              v-for="message in banner.messages"
              :key="message"
              class="compute-error-banner__message"
            >
              {{ message }}
            </p>
            <div class="notice-actions">
              <el-button
                v-if="bannerKind === 'Refusal'"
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
              <span v-else class="muted">Ask your administrator to check the worker.</span>
              <button
                v-if="current && summary?.firstFailure"
                type="button"
                class="link"
                @click="logsFor(summary.firstFailure.node_id)"
              >
                View logs
              </button>
            </div>
          </div>
        </div>

        <div v-if="settingsChanged" class="notice notice--info" role="status">
          <span class="material-icons notice-icon" aria-hidden="true">edit_note</span>
          <span class="notice-body">You changed settings after this run.</span>
          <el-button
            size="small"
            type="primary"
            class="notice-action"
            :disabled="editor.isRunning"
            @click="editor.requestRun()"
          >
            <span class="material-icons" aria-hidden="true">play_arrow</span>
            Run again
          </el-button>
        </div>

        <div v-if="perfNotice && !perfDismissed" class="notice notice--info perf-mode-notice">
          <span class="material-icons notice-icon" aria-hidden="true">info_outline</span>
          <span class="notice-body">
            This flow ran in <strong>Performance mode</strong>, so each node's data isn't kept. To
            look at the data node by node, switch to
            <button type="button" class="link" @click="editor.requestOpenFlowSettings()">
              Development mode
            </button>
            and run again.
          </span>
          <button
            type="button"
            class="dismiss"
            aria-label="Dismiss notice"
            @click="perfDismissed = true"
          >
            ×
          </button>
        </div>

        <div
          v-if="placement && !placementDismissed"
          class="notice notice--warning placement-notice"
          role="status"
          data-testid="placement-notice"
        >
          <span class="material-icons notice-icon" aria-hidden="true">swap_horiz</span>
          <div class="notice-body">
            <span>{{ placement.title }}.</span>
            <button
              type="button"
              class="link toggle"
              :aria-expanded="placementOpen"
              @click="placementOpen = !placementOpen"
            >
              {{ placementOpen ? "Hide details" : "Show details" }}
            </button>
            <ul v-if="placementOpen" class="notice-list">
              <li v-for="line in placement.lines" :key="line.nodeId">
                <button
                  type="button"
                  class="node-link"
                  :title="'Show on canvas · Node #' + line.nodeId"
                  :disabled="!exists(line.nodeId)"
                  @click="editor.requestLocate(line.nodeId)"
                >
                  {{ nameOf(line.nodeId) }}
                </button>
                {{ line.reason }}
              </li>
            </ul>
          </div>
          <button
            type="button"
            class="dismiss"
            aria-label="Dismiss notice"
            @click="placementDismissed = true"
          >
            ×
          </button>
        </div>

        <ol v-if="rows.length" class="rows" aria-label="Nodes in run order">
          <li
            v-for="row in rows"
            :key="row.node_id"
            class="row"
            :class="['tone-' + nodeTone(row), { open: isOpen(row) }]"
            :data-node-row="row.node_id"
          >
            <div class="row-line" :title="rowTitle(row)" @click="toggle(row)">
              <button
                type="button"
                class="row-head"
                :aria-expanded="isOpen(row)"
                :aria-label="rowAria(row)"
              >
                <span class="material-icons status-icon" aria-hidden="true">{{
                  NODE_TONE_ICON[nodeTone(row)]
                }}</span>
                <span class="type">{{ rowParts(row).type }}</span>
                <span v-if="rowParts(row).desc" class="name">{{ rowParts(row).desc }}</span>
                <span v-if="rowNote(row)" class="note">{{ rowNote(row) }}</span>
              </button>
              <span v-if="exists(row.node_id)" class="quick-actions" @click.stop>
                <button
                  v-for="action in quickActions(row)"
                  :key="action.label"
                  type="button"
                  :title="action.label"
                  :aria-label="action.label + ': ' + rowParts(row).type"
                  @click="action.run()"
                >
                  <span class="material-icons" aria-hidden="true">{{ action.icon }}</span>
                  <span class="quick-label">{{ action.label }}</span>
                </button>
              </span>
              <span class="duration">{{ elapsed(row, now) }}</span>
              <span class="material-icons chevron" aria-hidden="true">expand_more</span>
            </div>
            <FailureCard v-if="isOpen(row) && isFailure(row)" :row="row" inline />
            <div v-else-if="isOpen(row)" class="row-body">
              <p v-if="rowMeta(row)" class="row-meta">{{ rowMeta(row) }}</p>
              <p v-if="nodeTone(row) === 'failed'" class="row-meta">
                {{ shortDiagnosis(row) }}
              </p>
              <div v-if="exists(row.node_id)" class="row-actions">
                <button
                  v-for="action in quickActions(row)"
                  :key="action.label"
                  type="button"
                  @click="action.run()"
                >
                  <span class="material-icons" aria-hidden="true">{{ action.icon }}</span>
                  {{ action.label }}
                </button>
              </div>
              <p v-else class="row-meta">This node was removed from the flow.</p>
            </div>
          </li>
        </ol>
        <p v-if="notRunText" class="not-run">
          <span class="material-icons" aria-hidden="true">radio_button_unchecked</span>
          {{ notRunText }}
        </p>
      </template>
    </template>

    <div
      v-if="!compact && warnings.length"
      class="notice notice--warning settings-warnings"
      data-testid="settings-warnings"
    >
      <span class="material-icons notice-icon" aria-hidden="true">warning_amber</span>
      <div class="notice-body">
        <span>
          {{ warnings.length === 1 ? "1 node has" : warnings.length + " nodes have" }} settings to
          check.
        </span>
        <button
          type="button"
          class="link toggle"
          :aria-expanded="warningsOpen"
          @click="warningsOpen = !warningsOpen"
        >
          {{ warningsOpen ? "Hide" : "Show" }}
        </button>
        <ul v-if="warningsOpen" class="notice-list">
          <li v-for="warning in warnings" :key="warning.nodeId">
            <button
              type="button"
              class="node-link"
              title="Open settings"
              :disabled="!exists(warning.nodeId)"
              @click="editor.requestNodeSettings(warning.nodeId)"
            >
              {{ nameOf(warning.nodeId) }}</button
            >: {{ warning.error }}
          </li>
        </ul>
      </div>
    </div>
  </div>
</template>

<style scoped>
.results {
  display: flex;
  flex-direction: column;
  overflow: auto;
  color: var(--color-text-primary);
  font-size: var(--font-size-md);
  overflow-wrap: anywhere;
  padding-bottom: 8px;
}
.results > * {
  flex: none;
}
/* The settings notice sits with the other notices, above the rows. */
.results > .rows,
.results > .not-run {
  order: 2;
}
.results > .settings-warnings {
  order: 1;
}
.results > .empty {
  flex: 1 0 auto;
}
p {
  margin: 0;
}
button:not(.el-button) {
  border: 0;
  background: none;
  font: inherit;
  color: inherit;
  padding: 0;
  cursor: pointer;
  text-align: left;
}
button:not(.el-button):disabled {
  cursor: default;
}
button.link {
  color: var(--color-accent-dark);
  font-weight: var(--font-weight-medium);
}
.link:hover {
  text-decoration: underline;
  text-underline-offset: 2px;
}
.muted {
  color: var(--color-text-secondary);
}
.btn-icon {
  font-size: 16px;
  margin-right: 4px;
}

.empty {
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 6px;
  padding: 20px 24px;
  text-align: center;
  box-sizing: border-box;
}
.empty-icon {
  font-size: 30px;
  padding: 8px;
  border-radius: 50%;
  color: var(--color-accent);
  background: var(--color-accent-subtle);
}
.empty h3 {
  margin: 6px 0 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
}
.empty p {
  max-width: 360px;
  color: var(--color-text-secondary);
  line-height: 1.45;
}
.run-flow {
  margin-top: 8px;
}

.head {
  display: flex;
  align-items: center;
  gap: 8px;
  padding-right: 14px;
}
.summary {
  flex: 1;
  min-width: 0;
}
.mode {
  flex: none;
  padding: 1px 8px;
  border-radius: 999px;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
  background: var(--color-background-secondary);
}
.progress {
  height: 3px;
  margin: 0 14px 6px;
  border-radius: 2px;
  background: var(--color-background-soft);
  overflow: hidden;
}
.progress span {
  display: block;
  height: 100%;
  background: var(--color-info);
  transition: width 0.3s ease;
}
.inline-action {
  padding: 0 14px 8px 46px;
}
.fetch-line {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  margin: 0 14px 8px;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}
.fetch-line .material-icons {
  font-size: 15px;
}
.fetch-line.tone-failed {
  color: var(--color-danger-dark);
}

.notice,
.compute-error-banner {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  margin: 0 12px 8px;
  padding: 8px 12px;
  border: 1px solid;
  border-radius: 8px;
  line-height: 1.45;
}
.notice--info {
  border-color: var(--color-info-light);
  background: color-mix(in srgb, var(--color-info-light) 45%, transparent);
}
.notice--warning {
  border-color: var(--color-warning-light);
  background: color-mix(in srgb, var(--color-warning-light) 55%, transparent);
}
.compute-error-banner {
  border-color: var(--color-danger);
  background: color-mix(in srgb, var(--color-danger-light) 45%, transparent);
}
.notice-icon {
  flex: none;
  font-size: 17px;
  margin-top: 1px;
  color: var(--color-info);
}
.notice--warning .notice-icon {
  color: var(--color-warning);
}
.compute-error-banner .notice-icon {
  color: var(--color-danger);
}
.notice-body {
  flex: 1;
  min-width: 0;
}
.notice-action {
  flex: none;
  align-self: center;
}
.notice-action .material-icons {
  font-size: 16px;
  margin-right: 2px;
}
.compute-error-banner__message {
  margin-top: 4px;
  color: var(--color-text-secondary);
  user-select: text;
}
.notice-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 12px;
  margin-top: 8px;
}
.notice-actions :deep(.el-button + .el-button) {
  margin-left: 0;
}
.check-workers {
  text-decoration: none;
}
.toggle {
  margin-left: 6px;
}
.notice-list {
  margin: 6px 0 0;
  padding-left: 16px;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}
.notice-list li {
  margin-top: 2px;
}
button.node-link {
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}
.node-link:not(:disabled):hover {
  text-decoration: underline;
}
button.dismiss {
  flex: none;
  font-size: 16px;
  line-height: 1;
  padding: 0 2px;
  color: var(--color-text-secondary);
}
.dismiss:hover {
  color: var(--color-text-primary);
}

.rows {
  container-type: inline-size;
  list-style: none;
  margin: 0;
  padding: 2px 8px;
}
.row {
  border-radius: 6px;
}
.row + .row {
  margin-top: 1px;
}
button.row-head {
  display: flex;
  flex: 1 1 auto;
  align-items: center;
  gap: 8px;
  min-width: 0;
  min-height: 32px;
  padding: 4px 8px;
  border-radius: 6px;
}
.row-line {
  display: flex;
  align-items: center;
  gap: 8px;
  min-height: 32px;
  padding: 0 8px 0 0;
  border-radius: 6px;
  cursor: pointer;
}
.row-line:hover,
.row.open > .row-line {
  background: var(--color-background-secondary);
}
.row-head:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.quick-actions {
  display: none;
  flex: none;
  align-items: center;
  gap: 2px;
  cursor: default;
}
.quick-actions button {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 3px 6px;
  border-radius: 4px;
  color: var(--color-accent-dark);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
}
.quick-actions button:hover {
  background: var(--color-accent-subtle);
}
.quick-actions button:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.quick-actions .material-icons {
  font-size: 16px;
}
.quick-label {
  display: none;
}
@container (min-width: 640px) {
  .quick-actions {
    display: inline-flex;
    opacity: 0;
  }
  .row-line:hover .quick-actions,
  .row-line:focus-within .quick-actions,
  .row.open:not(.tone-failed) .quick-actions {
    opacity: 1;
  }
  .row-body .row-actions {
    display: none;
  }
}
@container (min-width: 960px) {
  .quick-label {
    display: inline;
  }
}
.status-icon {
  flex: none;
  width: 18px;
  font-size: 18px;
  text-align: center;
}
.tone-success .status-icon {
  color: var(--color-success);
}
.tone-failed .status-icon {
  color: var(--color-danger);
}
.tone-running .status-icon {
  color: var(--color-info);
  animation: results-spin 1.2s linear infinite;
}
.tone-cancelled .status-icon,
.tone-skipped .status-icon,
.tone-none .status-icon {
  color: var(--color-text-tertiary);
}
.tone-none .status-icon {
  font-size: 14px;
}
.type {
  flex: none;
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}
.tone-failed .type {
  color: var(--color-danger-dark);
}
.name {
  flex: 0 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--color-text-secondary);
}
.tone-skipped .name,
.tone-cancelled .name,
.tone-none .name {
  color: var(--color-text-secondary);
}
.note {
  flex: 1 1 0;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}
.tone-failed .note {
  color: var(--color-danger-dark);
  opacity: 0.85;
}
.tone-running .note {
  color: var(--color-info);
}
.duration {
  flex: none;
  margin-left: auto;
  font-size: var(--font-size-sm);
  font-variant-numeric: tabular-nums;
  color: var(--color-text-secondary);
}
.chevron {
  flex: none;
  font-size: 18px;
  color: var(--color-text-tertiary);
  transition: transform 0.15s ease;
}
.row.open .chevron {
  transform: rotate(180deg);
}
.row.tone-failed.open {
  background: color-mix(in srgb, var(--color-danger-light) 35%, transparent);
  box-shadow: inset 3px 0 0 var(--color-danger);
}
.row.tone-failed.open > .row-line {
  background: transparent;
}
.row-body {
  padding: 2px 12px 10px 36px;
}
.row-meta {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  font-variant-numeric: tabular-nums;
}
.row-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 14px;
  margin-top: 6px;
}
.row-actions button {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  color: var(--color-accent-dark);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
}
.row-actions button:hover {
  text-decoration: underline;
}
.row-actions .material-icons {
  font-size: 15px;
}
.not-run {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 6px 16px 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}
.not-run .material-icons {
  font-size: 14px;
  color: var(--color-text-tertiary);
}
.compact .head {
  padding-right: 0;
}
@keyframes results-spin {
  to {
    transform: rotate(360deg);
  }
}
@media (prefers-reduced-motion: reduce) {
  .tone-running .status-icon {
    animation: none;
  }
  .chevron,
  .progress span {
    transition: none;
  }
}
</style>
