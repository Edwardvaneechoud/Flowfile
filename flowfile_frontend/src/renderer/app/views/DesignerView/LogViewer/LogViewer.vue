<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from "vue";
import { useDrawerStore } from "../../../stores/drawer-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useResultsStore } from "../../../stores/results-store";
import type { NodeResult } from "../../../types";
import { runSummary } from "../../../utils/runDiagnostics";
import { useNodeTypeName } from "../../../composables/useNodeTypeName";
import {
  bySource,
  detailMatches,
  matchesFilter,
  nodeLinkLabel,
  nodeShortLabel,
  severityOf,
  sourceOf,
  sourceOptions,
  type LogEntry,
  type LogSeverity,
  type LogSource,
  type RunEvent,
} from "./logLines";
import LogEntryRow from "./LogEntryRow.vue";
import LogNodeFilter from "./LogNodeFilter.vue";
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
/** The most rows drawn at once; a log can hold tens of thousands. */
const ROWS = 1000;
const container = ref<HTMLElement | null>(null);
const following = ref(true);
// Only the reader's own scrolling starts or ends following: a filter, or lines arriving in bursts, scroll it too.
let readerMoved = false;
// A pointer pressed on the log may be dragging its scrollbar: a line arriving meanwhile does not end that.
let held = false;
let lastTop = 0;
// The end of the list before its newest lines: a scrollbar pulled right down stops there when they came just then.
let endBefore = Infinity;
// Where the reader was when the first filter went on, to go back to once all are off.
let place: number | null = null;
let rerun = false;
let jumpPending = false;
let jumpedTo: number | null = null;
// Whose lines show; kept over a rerun, so one node can be watched while its settings change.
const sources = ref<ReadonlySet<LogSource>>(new Set());
const severities = ref<ReadonlySet<LogSeverity>>(new Set());
const query = ref("");
const cleared = ref(false);
const {
  entries,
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
// The type core sent names a node this window has no canvas or report for.
const typeOf = computed(
  () => new Map(entries.value.map((entry) => [entry.nodeId, entry.nodeType] as const)),
);
const labels = computed(
  () =>
    new Map(
      [...typeOf.value].map(([nodeId, type]) => [
        nodeId,
        nodeId === null ? "" : nodeLinkLabel(nodeId, rows.value, canvasName(nodeId), type),
      ]),
    ),
);
const linkLabel = (nodeId: number) =>
  labels.value.get(nodeId) ?? nodeLinkLabel(nodeId, rows.value, canvasName(nodeId));
const sourceName = (source: LogSource) =>
  source === "flow" ? "Messages about the flow" : linkLabel(source);
const nameOf = (entry: LogEntry) => (entry.nodeId === null ? "" : linkLabel(entry.nodeId));
const targetLabel = computed(() => (target.value ? linkLabel(target.value.nodeId) : ""));
const targetName = computed(() =>
  target.value
    ? nodeShortLabel(
        target.value.nodeId,
        rows.value,
        canvasName(target.value.nodeId),
        typeOf.value.get(target.value.nodeId),
      )
    : "",
);

const options = computed(() => sourceOptions(entries.value, sources.value));
const isOnly = (source: LogSource) => sources.value.size === 1 && sources.value.has(source);
const onlyTarget = computed({
  get: () => !!target.value && isOnly(target.value.nodeId),
  set: (only) => {
    sources.value = new Set(only && target.value ? [target.value.nodeId] : []);
  },
});
const counts = computed(() => {
  const count = { error: 0, warning: 0 };
  for (const entry of entries.value) {
    const severity = severityOf(entry);
    if (severity && bySource(entry, sources.value)) count[severity] += 1;
  }
  return count;
});
const LEVELS: { severity: LogSeverity; one: string; many: string }[] = [
  { severity: "error", one: "error", many: "errors" },
  { severity: "warning", one: "warning", many: "warnings" },
];
const levelChips = computed(() =>
  LEVELS.map(({ severity, one, many }) => ({
    severity,
    on: severities.value.has(severity),
    text: counts.value[severity] + " " + (counts.value[severity] === 1 ? one : many),
  })).filter(({ severity, on }) => on || counts.value[severity]),
);
function toggleSeverity(severity: LogSeverity) {
  const next = new Set(severities.value);
  if (!next.delete(severity)) next.add(severity);
  severities.value = next;
}
const filtered = computed(() => sources.value.size > 0 || severities.value.size > 0);
function showAll() {
  sources.value = new Set();
  severities.value = new Set();
}

const search = computed(() => query.value.trim().toLowerCase());
const visible = computed(() =>
  entries.value.filter((entry) =>
    matchesFilter(
      entry,
      { sources: sources.value, severities: severities.value, search: search.value },
      nameOf,
    ),
  ),
);
// The part of `visible` that is drawn. It stays put while the reader is not at the end, so nothing moves under them.
const firstRow = ref(0);
const rowCount = ref(ROWS);
const drawn = computed(() => visible.value.slice(firstRow.value, firstRow.value + rowCount.value));
const rowsBelow = computed(() => visible.value.length - firstRow.value - drawn.value.length);
function drawLastRows() {
  firstRow.value = Math.max(0, visible.value.length - ROWS);
  rowCount.value = ROWS;
}
const match = computed<LogEntry | undefined>(() => {
  if (!target.value) return undefined;
  const id = target.value.nodeId;
  const ofNode = visible.value.filter((entry) => entry.nodeId === id);
  return ofNode.find((entry) => severityOf(entry) === "error") ?? ofNode[0];
});

type Status = "live" | "connecting" | "error" | "finished" | "failed" | "cancelled" | "waiting";
const RUN_END_STATUS: Partial<Record<RunEvent, Status>> = {
  run_finished: "finished",
  run_failed: "failed",
  run_cancelled: "cancelled",
};
const runEnd = computed(() => {
  const last = entries.value.reduce<RunEvent | undefined>(
    (seen, { event }) => event ?? seen,
    undefined,
  );
  return last === "run_started" ? undefined : last;
});
const status = computed<Status>(() => {
  if (connectionStatus.value === "connected") return "live";
  if (retrying.value) return "connecting";
  if (connectionStatus.value === "error") return "error";
  // The log knows how its run ended before the run's report reaches this window.
  if (runEnd.value) return RUN_END_STATUS[runEnd.value] ?? "finished";
  if (editor.isRunning) return "connecting";
  if (!entries.value.length) return "waiting";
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

async function bottom() {
  jumpPending = false;
  readerMoved = held;
  following.value = true;
  if (rowsBelow.value) {
    drawLastRows();
    await nextTick();
  }
  if (container.value) container.value.scrollTop = container.value.scrollHeight;
}
/** The reader moved the log themselves: a jump still waiting for an error is off. */
function onReaderInput() {
  jumpPending = false;
  readerMoved = true;
}
function onPress() {
  held = true;
  onReaderInput();
}
// A move with no button down ends a press whose release the browser did not report.
const RELEASES = ["pointerup", "touchend", "pointermove"] as const;
function onRelease(event: Event) {
  if (event.type !== "pointermove" || !(event as PointerEvent).buttons) held = false;
}
onMounted(() => RELEASES.forEach((type) => window.addEventListener(type, onRelease)));
onUnmounted(() => RELEASES.forEach((type) => window.removeEventListener(type, onRelease)));
function onScroll() {
  const el = container.value;
  // Emptying the log for a re-read scrolls it too; that is not the reader following the end.
  const pulledDown = held && !!el && el.scrollTop > lastTop;
  lastTop = el?.scrollTop ?? 0;
  if (jumpPending) return;
  if (!el || !props.active || !readerMoved) return;
  const atEnd = el.scrollHeight - el.scrollTop - el.clientHeight <= 4;
  following.value = !rowsBelow.value && (atEnd || (pulledDown && el.scrollTop >= endBefore - 4));
}
/** The record at the top of the view. */
function topRecord() {
  const el = container.value;
  const row = Array.from(el?.querySelectorAll<HTMLElement>("[data-line]") ?? []).find(
    (candidate) => candidate.offsetTop + candidate.offsetHeight > el!.scrollTop,
  );
  return row ? Number(row.dataset.line) : null;
}
/** Draws a record if it is not, and scrolls it to `offset` below the top of the view. */
async function scrollToRecord(index: number, offset = 0) {
  // After the watcher that starts a changed list from its last rows.
  await nextTick();
  const position = visible.value.findIndex((entry) => entry.index >= index);
  if (position < 0) return;
  if (position < firstRow.value || position >= firstRow.value + rowCount.value) {
    firstRow.value = Math.max(0, position - 50);
    rowCount.value = ROWS;
  }
  await nextTick();
  const el = container.value;
  const line = visible.value[position]?.index;
  const row = el?.querySelector<HTMLElement>(`[data-line="${line}"]`);
  if (el && row) el.scrollTop = Math.max(0, row.offsetTop - offset);
}
function showEarlier() {
  const top = topRecord();
  const added = Math.min(ROWS, firstRow.value);
  endBefore = Infinity;
  firstRow.value -= added;
  rowCount.value += added;
  following.value = false;
  if (top !== null) void scrollToRecord(top);
}
function clearTarget() {
  sources.value = new Set();
  drawer.logTarget = null;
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

watch(entries, (value) => {
  if (value.length) cleared.value = false;
});
watch(
  () => flow.flowId,
  () => {
    showAll();
    place = null;
  },
);
watch(filtered, (on) => {
  readerMoved = false;
  if (target.value) return;
  if (on) place = following.value ? null : topRecord();
  else if (place !== null) {
    following.value = false;
    void scrollToRecord(place);
    place = null;
  }
});
// Before the rows are drawn: a filter, a search or a new line while following starts from the last rows again.
watch(
  [visible, sources, severities, search],
  ([rows, ...filters], [, ...before]) => {
    const refiltered = filters.some((value, i) => value !== before[i]);
    const el = container.value;
    endBefore = el && !refiltered ? el.scrollHeight - el.clientHeight : Infinity;
    if (following.value || refiltered || firstRow.value > rows.length) drawLastRows();
  },
  { immediate: true },
);
watch(
  () => editor.isRunning,
  (running) => {
    if (!running) return;
    // The pick made for a target is kept over the rerun, though the target is not.
    rerun = target.value !== null;
    if (props.inDesigner) drawer.logTarget = null;
    place = null;
    severities.value = new Set();
    query.value = "";
    following.value = true;
  },
);
watch(
  target,
  (value, old) => {
    if (!value && old && !rerun && isOnly(old.nodeId)) sources.value = new Set();
    rerun = false;
    jumpPending = !!value;
    jumpedTo = null;
    if (value) {
      showAll();
      query.value = "";
      following.value = false;
    }
  },
  { immediate: true },
);
// A jump is explicit. Switching tabs or opening Settings does not reset the scroll position.
watch(
  [target, match, sources, () => props.active],
  async ([value, line, picked], previous) => {
    if (value && picked !== previous?.[2]) {
      if (picked.size && !picked.has(value.nodeId)) {
        drawer.logTarget = null;
        return;
      }
      jumpPending = true;
      jumpedTo = null;
    }
    if (!props.active || !value || !line || !jumpPending) return;
    // While the log is still arriving, the node's error may be yet to come.
    jumpPending = connectionStatus.value === "connected" && severityOf(line) !== "error";
    if (line.index === jumpedTo) return;
    jumpedTo = line.index;
    following.value = false;
    await scrollToRecord(line.index, (container.value?.clientHeight ?? 0) / 3);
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
watch([visible, () => props.active], async () => {
  await nextTick();
  if (props.active && following.value && !jumpPending && !query.value) bottom();
});
defineExpose({ startStreamingLogs, stopStreamingLogs, clearLogs });
</script>

<template>
  <div class="log-container">
    <div class="log-header">
      <span class="log-status" :class="'is-' + status" role="status">
        <span class="log-status__dot" aria-hidden="true"></span>
        {{ STATUS_TEXT[status] }}
      </span>
      <span v-if="!inDesigner" class="log-caption">Log of the latest run</span>
      <LogNodeFilter v-model="sources" :options="options" :name-of="sourceName" />
      <button
        v-for="chip in levelChips"
        :key="chip.severity"
        type="button"
        class="log-level"
        :class="['is-' + chip.severity, { 'is-on': chip.on }]"
        :aria-pressed="chip.on"
        @click="toggleSeverity(chip.severity)"
      >
        {{ chip.text }}
      </button>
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
          <input v-model="onlyTarget" type="checkbox" /> Only lines from {{ targetName }}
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
          :disabled="!entries.length || following"
          @click="bottom"
        >
          <span class="material-icons" aria-hidden="true">vertical_align_bottom</span>
          <span class="tool-label">Jump to latest</span>
        </button>
        <button
          type="button"
          title="Clear this view; the log itself is kept"
          aria-label="Clear view"
          :disabled="!entries.length"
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
      @pointerdown="onPress"
      @keydown="onReaderInput"
    >
      <div v-if="!entries.length && !errorMessage" class="log-empty">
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
      <div v-else-if="entries.length && !visible.length" class="log-empty">
        <template v-if="search">
          <p class="log-empty__title">No lines match “{{ query.trim() }}”.</p>
          <el-button size="small" @click="clearSearch">Clear search</el-button>
        </template>
        <template v-else>
          <p class="log-empty__title">Nothing in this log matches the filter.</p>
        </template>
        <el-button v-if="filtered" size="small" @click="showAll">Show all lines</el-button>
      </div>
      <button v-if="firstRow > 0" type="button" class="log-more" @click="showEarlier">
        Show earlier lines ({{ firstRow.toLocaleString() }} above)
      </button>
      <template v-for="(entry, position) in drawn" :key="entry.index">
        <div v-if="entry.event === 'run_started'" class="run-separator" :data-line="entry.index">
          <span>{{ entry.message }}{{ entry.time ? " · " + entry.time : "" }}</span>
        </div>
        <LogEntryRow
          v-else
          :entry="entry"
          :detail-count="entry.detail.length"
          :name="nameOf(entry)"
          :repeated="
            position > 0 &&
            !drawn[position - 1].event &&
            drawn[position - 1].nodeId === entry.nodeId
          "
          :targeted="target !== null && entry.nodeId === target.nodeId"
          :can-locate="canLocate(entry.nodeId)"
          :can-filter="!isOnly(sourceOf(entry))"
          :can-edit="severityOf(entry) === 'error' && canLocate(entry.nodeId)"
          :detail-found="detailMatches(entry, search)"
          @locate="editor.requestLocate(entry.nodeId!)"
          @filter="sources = new Set([sourceOf(entry)])"
          @edit="editor.requestNodeSettings(entry.nodeId!)"
        />
      </template>
      <button v-if="rowsBelow" type="button" class="log-more" @click="rowCount += ROWS">
        Show later lines ({{ rowsBelow.toLocaleString() }} below)
      </button>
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
.log-level {
  padding: 1px 8px;
  border: 1px solid var(--color-border-secondary);
  border-radius: var(--border-radius-full);
  background: none;
  color: var(--color-text-secondary);
  font: inherit;
  white-space: nowrap;
  cursor: pointer;
}
.log-level.is-error {
  color: var(--color-danger-dark);
}
.log-level.is-warning {
  color: var(--color-warning-dark);
}
.log-level:hover,
.log-level.is-on {
  border-color: currentColor;
}
.log-level.is-on.is-error {
  background: var(--color-danger-light);
}
.log-level.is-on.is-warning {
  background: var(--color-warning-light);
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
.log-more {
  display: block;
  margin: 2px auto 6px;
  padding: 2px 10px;
  border: none;
  background: none;
  color: var(--color-accent-dark);
  font: inherit;
  font-family: var(--font-family-base, inherit);
  cursor: pointer;
}
.log-more:hover {
  text-decoration: underline;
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
