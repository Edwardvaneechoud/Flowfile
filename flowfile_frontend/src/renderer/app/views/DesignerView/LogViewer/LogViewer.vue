<script setup lang="ts">
import { computed, nextTick, ref, watch } from "vue";
import { useDrawerStore } from "../../../stores/drawer-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useResultsStore } from "../../../stores/results-store";
import type { NodeResult } from "../../../types";
import { runSummary } from "../../../utils/runDiagnostics";
import { useNodeTypeName } from "../../../composables/useNodeTypeName";
import { isErrorLevel, nodeLinkLabel, nodeShortLabel, parseLog, type LogLine } from "./logLines";
import { useLogStream } from "./useLogStream";

const props = withDefaults(defineProps<{ active?: boolean; inDesigner?: boolean }>(), {
  active: true,
});
const drawer = useDrawerStore();
const editor = useEditorStore();
const flow = useFlowStore();
const results = useResultsStore();
// Node links name the node's type.
useNodeTypeName();
const container = ref<HTMLElement | null>(null);
const following = ref(true);
let jumpPending = false;
let jumpedTo: number | null = null;
const filter = ref(false);
const query = ref("");
const cleared = ref(false);
const {
  logs,
  connectionStatus,
  errorMessage,
  retrying,
  startStreamingLogs,
  stopStreamingLogs,
  clearLogs,
  ensureRead,
} = useLogStream(() => props.active);

const target = computed(() =>
  props.inDesigner && drawer.logTarget?.flowId === flow.flowId ? drawer.logTarget : null,
);
const rows = computed<NodeResult[]>(() => [
  ...(results.reportFor(flow.flowId)?.node_step_result ?? []),
  ...(results.latestFetch(flow.flowId)?.node_step_result ?? []),
]);
// A node the run never reached has no row; the canvas still knows its type.
const canvasName = (nodeId: number): string =>
  flow.vueFlowInstance?.findNode(String(nodeId))?.data?.nodeTemplate?.name ?? "";
const linkLabel = (nodeId: number) => nodeLinkLabel(nodeId, rows.value, canvasName(nodeId));
const targetLabel = computed(() => (target.value ? linkLabel(target.value.nodeId) : ""));
const targetName = computed(() =>
  target.value
    ? nodeShortLabel(target.value.nodeId, rows.value, canvasName(target.value.nodeId))
    : "",
);

const lines = computed(() => parseLog(logs.value.split("\n").filter(Boolean)));
const search = computed(() => query.value.trim().toLowerCase());
const visible = computed(() =>
  lines.value.filter(
    (line) =>
      (!filter.value || !target.value || line.nodeId === target.value.nodeId) &&
      (!search.value || line.text.toLowerCase().includes(search.value)),
  ),
);
const match = computed<LogLine | undefined>(() => {
  if (!target.value) return undefined;
  const id = target.value.nodeId;
  const ofNode = visible.value.filter((line) => line.nodeId === id);
  return ofNode.find((line) => !line.continuation && isErrorLevel(line.level)) ?? ofNode[0];
});

type Status = "live" | "connecting" | "error" | "finished" | "failed" | "cancelled" | "waiting";
const status = computed<Status>(() => {
  if (connectionStatus.value === "connected") return "live";
  if (retrying.value) return "connecting";
  if (connectionStatus.value === "error") return "error";
  if (editor.isRunning) return "connecting";
  if (!logs.value) return "waiting";
  // The same outcome the dock header shows, never a green dot beside a failed run.
  const tone = runSummary(results.reportFor(flow.flowId)).tone;
  return tone === "failed" ? "failed" : tone === "cancelled" ? "cancelled" : "finished";
});
const STATUS_TEXT: Record<Status, string> = {
  live: "Live",
  connecting: "Connecting…",
  error: "Couldn't load the log",
  finished: "Run finished",
  failed: "Run failed",
  cancelled: "Run cancelled",
  waiting: "Waiting for a run",
};

function canLocate(nodeId: number | null) {
  return props.inDesigner && nodeId !== null && !!flow.vueFlowInstance?.findNode(String(nodeId));
}
function levelBadge(line: LogLine) {
  if (line.continuation || !line.level || line.level === "INFO") return "";
  return line.level === "WARNING" ? "Warning" : line.level === "DEBUG" ? "Debug" : "Error";
}
function flowEnd(line: LogLine) {
  if (line.continuation || line.nodeId !== null) return "";
  // Core writes this line after a failed or cancelled run too: green only for a good one.
  if (/^Flow completed/.test(line.message)) return status.value === "finished" ? "flow-done" : "";
  if (/^Flow cancell?ed/.test(line.message)) return "flow-cancelled";
  return "";
}

function bottom() {
  jumpPending = false;
  following.value = true;
  if (container.value) container.value.scrollTop = container.value.scrollHeight;
}
/** The reader moved the log themselves: a jump still waiting for an error is off. */
function onReaderInput() {
  jumpPending = false;
}
function onScroll() {
  const el = container.value;
  // Emptying the log for a re-read scrolls it too; that is not the reader following the end.
  if (jumpPending) return;
  if (el && props.active) following.value = el.scrollHeight - el.scrollTop - el.clientHeight <= 4;
}
function clearTarget() {
  drawer.logTarget = null;
  filter.value = false;
  void nextTick(bottom);
}
function clearSearch() {
  query.value = "";
}
function reload() {
  cleared.value = false;
  if (target.value) {
    jumpPending = true;
    jumpedTo = null;
    following.value = false;
  }
  void startStreamingLogs();
}
function clearView() {
  clearLogs();
  cleared.value = true;
}

watch(logs, (value) => {
  if (value) cleared.value = false;
});
watch(
  () => editor.isRunning,
  (running) => {
    if (!running) return;
    if (props.inDesigner) drawer.logTarget = null;
    filter.value = false;
    query.value = "";
    following.value = true;
  },
);
watch(
  target,
  (value) => {
    jumpPending = !!value;
    jumpedTo = null;
    filter.value = false;
    if (value) {
      query.value = "";
      following.value = false;
    }
  },
  { immediate: true },
);
// A jump is explicit. Switching tabs or opening Settings does not reset the scroll position.
watch(
  [target, match, filter, () => props.active],
  async ([value, line, only], previous) => {
    if (only !== previous?.[2]) {
      jumpPending = true;
      jumpedTo = null;
    }
    if (!props.active || !value || !line || !jumpPending) return;
    // While the log is still arriving, the node's error may be yet to come.
    jumpPending = connectionStatus.value === "connected" && !isErrorLevel(line.level);
    if (line.index === jumpedTo) return;
    jumpedTo = line.index;
    following.value = false;
    await nextTick();
    const el = container.value;
    const row = el?.querySelector<HTMLElement>(`[data-line="${line.index}"]`);
    if (el && row) el.scrollTop = Math.max(0, row.offsetTop - el.clientHeight / 3);
  },
  { immediate: true },
);
// The log beside Results or a returned pop-out can show without a run or the Logs tab.
watch(
  () => props.active,
  (active) => {
    if (active && !cleared.value) ensureRead();
  },
  { immediate: true },
);
watch([logs, () => props.active], async () => {
  await nextTick();
  if (props.active && following.value && !jumpPending && !query.value) bottom();
});
defineExpose({ startStreamingLogs, stopStreamingLogs, clearLogs, logs });
</script>

<template>
  <div class="log-container">
    <div class="log-header">
      <span class="log-status" :class="'is-' + status" role="status">
        <span class="log-status__dot" aria-hidden="true"></span>
        {{ STATUS_TEXT[status] }}
      </span>
      <span v-if="!inDesigner" class="log-caption">Log of the latest run</span>
      <label class="log-search">
        <span class="material-icons" aria-hidden="true">search</span>
        <input
          v-model="query"
          type="search"
          placeholder="Search the log"
          aria-label="Search the log"
          @keydown.stop
        />
      </label>
      <div v-if="target" class="log-target">
        <span class="log-target__chip">
          <span class="log-target__text">Showing {{ targetLabel }}</span>
          <button
            type="button"
            class="log-target__close"
            :aria-label="'Stop showing ' + targetLabel"
            title="Show the whole log"
            @click="clearTarget"
          >
            <span class="material-icons" aria-hidden="true">close</span>
          </button>
        </span>
        <label class="log-target__only">
          <input v-model="filter" type="checkbox" /> Only lines from {{ targetName }}
        </label>
      </div>
      <div class="log-tools">
        <button type="button" title="Read the log again" aria-label="Reload" @click="reload">
          <span class="material-icons" aria-hidden="true">refresh</span>
          <span class="tool-label">Reload</span>
        </button>
        <button
          type="button"
          title="Jump to the latest line"
          aria-label="Jump to latest"
          :disabled="!logs || following"
          @click="bottom"
        >
          <span class="material-icons" aria-hidden="true">vertical_align_bottom</span>
          <span class="tool-label">Jump to latest</span>
        </button>
        <button
          type="button"
          title="Clear this view; the log itself is kept"
          aria-label="Clear view"
          :disabled="!logs"
          @click="clearView"
        >
          <span class="material-icons" aria-hidden="true">delete_sweep</span>
          <span class="tool-label">Clear view</span>
        </button>
      </div>
    </div>
    <div
      v-if="errorMessage"
      class="log-notice"
      :class="retrying ? 'is-info' : 'is-error'"
      role="status"
    >
      <span class="material-icons log-notice__icon" :class="{ spin: retrying }" aria-hidden="true">
        {{ retrying ? "autorenew" : "error_outline" }}
      </span>
      <span class="log-notice__text">{{ errorMessage }}</span>
      <el-button v-if="!retrying" size="small" @click="reload">Reload</el-button>
    </div>
    <div
      ref="container"
      class="log-lines"
      tabindex="0"
      aria-label="Flow log lines"
      role="region"
      @scroll="onScroll"
      @wheel.passive="onReaderInput"
      @pointerdown="onReaderInput"
      @keydown="onReaderInput"
    >
      <div v-if="!lines.length && !errorMessage" class="log-empty">
        <template v-if="cleared">
          <span class="material-icons log-empty__icon" aria-hidden="true">delete_sweep</span>
          <p class="log-empty__title">View cleared</p>
          <p>Reload to show the whole log again.</p>
          <el-button size="small" @click="reload">Reload</el-button>
        </template>
        <template v-else-if="editor.isRunning">
          <span class="material-icons log-empty__icon spin" aria-hidden="true">autorenew</span>
          <p class="log-empty__title">Waiting for the first lines</p>
          <p>Each node writes what it is doing here as the flow runs.</p>
        </template>
        <template v-else>
          <span class="material-icons log-empty__icon" aria-hidden="true">article</span>
          <p class="log-empty__title">Nothing logged yet</p>
          <p>Run the flow and each node writes what it is doing here.</p>
        </template>
      </div>
      <div v-else-if="lines.length && !visible.length" class="log-empty">
        <template v-if="search">
          <p class="log-empty__title">No lines match “{{ query.trim() }}”.</p>
          <el-button size="small" @click="clearSearch">Clear search</el-button>
        </template>
        <template v-else>
          <p class="log-empty__title">{{ targetName }} wrote no lines.</p>
          <el-button size="small" @click="filter = false">Show all lines</el-button>
        </template>
      </div>
      <template v-for="line in visible" :key="line.index">
        <div v-if="line.runStart" class="run-separator" :data-line="line.index">
          <span>Run started{{ line.time ? " · " + line.time : "" }}</span>
        </div>
        <div
          v-else
          class="line"
          :data-line="line.index"
          :class="[
            {
              error: isErrorLevel(line.level),
              warning: line.level === 'WARNING',
              debug: line.level === 'DEBUG',
              continuation: line.continuation,
              targeted: target !== null && line.nodeId === target.nodeId,
            },
            flowEnd(line),
          ]"
        >
          <span class="ts" :title="line.timestamp">{{ line.continuation ? "" : line.time }}</span>
          <span class="body"
            ><template v-if="line.continuation">{{ line.text }}</template
            ><template v-else
              ><span v-if="levelBadge(line)" class="level">{{ levelBadge(line) }}</span
              ><button
                v-if="line.nodeId !== null && canLocate(line.nodeId)"
                type="button"
                class="node-link"
                :title="'Show ' + linkLabel(line.nodeId) + ' on the canvas'"
                @click="editor.requestLocate(line.nodeId)"
              >
                {{ linkLabel(line.nodeId) }}</button
              ><span v-else-if="line.nodeId !== null" class="node-link is-static">{{
                linkLabel(line.nodeId)
              }}</span
              ><span class="msg">{{ line.message }}</span
              ><button
                v-if="inDesigner && isErrorLevel(line.level) && canLocate(line.nodeId)"
                type="button"
                class="line-action"
                @click="editor.requestNodeSettings(line.nodeId!)"
              >
                Open settings
              </button></template
            ></span
          >
        </div>
      </template>
    </div>
  </div>
</template>

<style scoped>
.log-container {
  container-type: inline-size;
  display: flex;
  flex-direction: column;
  min-height: 0;
  height: 100%;
  color: var(--color-text-primary);
  background: var(--color-background-primary);
  font-size: var(--font-size-sm);
}
.log-header {
  display: flex;
  gap: 8px;
  align-items: center;
  flex-wrap: wrap;
  padding: 4px 8px 4px 10px;
  min-height: 34px;
  background: var(--color-background-secondary);
  color: var(--color-text-secondary);
  border-bottom: 1px solid var(--color-border-primary);
}
.log-status {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  white-space: nowrap;
  font-weight: 500;
}
.log-status__dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: var(--color-text-muted);
}
.log-status.is-live {
  color: var(--color-success-dark);
}
.log-status.is-live .log-status__dot {
  background: var(--color-success);
  animation: pulse 1.6s ease-in-out infinite;
}
.log-status.is-connecting .log-status__dot {
  background: var(--color-info);
  animation: pulse 1.6s ease-in-out infinite;
}
.log-status.is-error {
  color: var(--color-danger-dark);
}
.log-status.is-error .log-status__dot {
  background: var(--color-danger);
}
.log-status.is-finished .log-status__dot {
  background: var(--color-success);
}
.log-status.is-failed {
  color: var(--color-danger-dark);
}
.log-status.is-failed .log-status__dot {
  background: var(--color-danger);
}
.log-status.is-cancelled .log-status__dot {
  background: var(--color-text-tertiary);
}
.log-caption {
  color: var(--color-text-tertiary);
  white-space: nowrap;
}
.log-search {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  flex: 1 1 140px;
  min-width: 110px;
  max-width: 260px;
  padding: 2px 6px;
  border: 1px solid var(--color-border-secondary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
}
.log-search:focus-within {
  border-color: var(--color-accent);
}
.log-search .material-icons {
  font-size: 16px;
  color: var(--color-text-tertiary);
}
.log-search input {
  flex: 1;
  min-width: 0;
  border: none;
  outline: none;
  background: transparent;
  color: var(--color-text-primary);
  font: inherit;
  padding: 1px 0;
}
.log-target {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}
.log-target__chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  max-width: 260px;
  padding: 1px 2px 1px 9px;
  border-radius: var(--border-radius-full);
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-weight: 500;
}
.log-target__text {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.log-target__close {
  display: grid;
  place-items: center;
  width: 18px;
  height: 18px;
  padding: 0;
  border: none;
  border-radius: 50%;
  background: none;
  color: inherit;
  cursor: pointer;
}
.log-target__close:hover {
  background: var(--color-background-hover);
}
.log-target__close .material-icons {
  font-size: 14px;
}
.log-target__only {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  cursor: pointer;
  white-space: nowrap;
}
.log-tools {
  margin-left: auto;
  display: flex;
  gap: 2px;
}
.log-tools button {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 3px 7px;
  border: none;
  border-radius: var(--border-radius-md);
  background: none;
  color: var(--color-text-secondary);
  font: inherit;
  cursor: pointer;
  white-space: nowrap;
}
.log-tools button:hover:not(:disabled) {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}
.log-tools button:disabled {
  opacity: 0.45;
  cursor: default;
}
.log-tools .material-icons {
  font-size: 16px;
}
@container (max-width: 640px) {
  .tool-label {
    display: none;
  }
  .log-tools button {
    padding: 3px 5px;
  }
}
.log-notice {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 8px 10px 0;
  padding: 8px 10px;
  border-radius: var(--border-radius-md);
  border: 1px solid transparent;
}
.log-notice.is-error {
  background: var(--color-danger-light);
  border-color: var(--color-danger-light);
  color: var(--color-danger-dark);
}
.log-notice.is-info {
  background: var(--color-info-light);
  color: var(--color-text-primary);
}
.log-notice__icon {
  font-size: 18px;
}
.log-notice.is-info .log-notice__icon {
  color: var(--color-info);
}
.log-notice__text {
  flex: 1;
}
.log-lines {
  position: relative;
  overflow: auto;
  min-height: 45px;
  flex: 1;
  padding: 4px 0;
  font: var(--font-size-sm) / 1.55 var(--font-family-mono);
  user-select: text;
}
.log-empty {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 4px;
  padding: 28px 16px;
  text-align: center;
  font-family: var(--font-family-base, inherit);
  color: var(--color-text-secondary);
}
.log-empty p {
  margin: 0;
}
.log-empty__title {
  color: var(--color-text-primary);
  font-weight: 600;
}
.log-empty__icon {
  font-size: 28px;
  color: var(--color-text-muted);
  margin-bottom: 4px;
}
.log-empty .el-button {
  margin-top: 8px;
}
.run-separator {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 6px 10px;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  white-space: nowrap;
}
.run-separator::before,
.run-separator::after {
  content: "";
  flex: 1;
  border-top: 1px dashed var(--color-border-secondary);
}
.line {
  display: flex;
  gap: 10px;
  padding: 1px 10px;
  border-left: 3px solid transparent;
}
.line:hover {
  background: var(--color-background-hover);
}
.ts {
  flex: none;
  width: 8ch;
  color: var(--color-text-tertiary);
}
.body {
  flex: 1;
  min-width: 0;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.level {
  display: inline-block;
  margin-right: 6px;
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  font-size: var(--font-size-xs);
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.02em;
  vertical-align: 1px;
}
.node-link,
.line-action {
  white-space: nowrap;
}
.node-link {
  margin-right: 6px;
  padding: 0;
  border: none;
  background: none;
  font: inherit;
  font-weight: 600;
  color: var(--color-accent-dark);
  cursor: pointer;
}
.node-link:hover {
  text-decoration: underline;
  text-underline-offset: 2px;
}
.node-link.is-static {
  color: var(--color-text-secondary);
  cursor: default;
}
.node-link::after {
  content: " ·";
  color: var(--color-text-tertiary);
  font-weight: 400;
}
.line-action {
  margin-left: 8px;
  padding: 0;
  border: none;
  background: none;
  font: inherit;
  font-family: var(--font-family-base, inherit);
  color: var(--color-accent-dark);
  text-decoration: underline;
  text-underline-offset: 2px;
  cursor: pointer;
}
.line.error {
  background: var(--color-danger-light);
  color: var(--color-danger-dark);
}
.line.error .level,
.line.warning .level {
  background: transparent;
  color: inherit;
  box-shadow: inset 0 0 0 1px currentColor;
}
.line.warning {
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
}
.line.debug {
  color: var(--color-text-tertiary);
}
.line.debug .level {
  background: var(--color-background-tertiary);
}
.line.flow-done .msg {
  color: var(--color-success-dark);
  font-weight: 600;
}
.line.flow-cancelled .msg {
  color: var(--color-text-secondary);
  font-weight: 600;
}
.line.targeted {
  border-left-color: var(--color-accent);
}
.spin {
  animation: spin 1.2s linear infinite;
}
@keyframes spin {
  to {
    transform: rotate(360deg);
  }
}
@keyframes pulse {
  50% {
    opacity: 0.35;
  }
}
@media (prefers-reduced-motion: reduce) {
  .spin,
  .log-status__dot {
    animation: none !important;
  }
}
</style>
