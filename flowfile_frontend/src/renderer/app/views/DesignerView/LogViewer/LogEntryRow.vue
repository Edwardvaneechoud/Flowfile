<script setup lang="ts">
// One record of the log: when, which node, what; a long plan or listing stays folded until asked for.
import { computed, ref } from "vue";
import { severityOf, type LogEntry } from "./logLines";

const FOLD_FROM = 4;

const props = defineProps<{
  entry: LogEntry;
  /** `entry.detail` grows in place while the log arrives; its length is what re-renders the row. */
  detailCount: number;
  /** The node's name with its number; empty for a record about the flow. */
  name: string;
  /** The row above is about the same node. */
  repeated: boolean;
  targeted: boolean;
  canLocate: boolean;
  canFilter: boolean;
  canEdit: boolean;
  /** The search matches a line that may be folded away. */
  detailFound: boolean;
}>();
defineEmits<{ (e: "locate"): void; (e: "filter"): void; (e: "edit"): void }>();

const opened = ref(false);
const severity = computed(() => severityOf(props.entry));
const foldable = computed(() => severity.value !== "error" && props.detailCount >= FOLD_FROM);
const folded = computed(() => foldable.value && !opened.value && !props.detailFound);
const detailText = computed(() => props.entry.detail.slice(0, props.detailCount).join("\n"));
const badge = computed(() => {
  if (severity.value) return severity.value === "error" ? "Error" : "Warning";
  return props.entry.level === "DEBUG" ? "Debug" : "";
});
const RUN_END = {
  run_started: "",
  run_finished: "flow-done",
  run_failed: "flow-failed",
  run_cancelled: "flow-cancelled",
};
</script>

<template>
  <div
    class="line"
    :data-line="entry.index"
    :class="[
      severity,
      { debug: entry.level === 'DEBUG', targeted, repeated },
      entry.event && RUN_END[entry.event],
    ]"
  >
    <span class="ts" :title="entry.timestamp">{{ entry.time }}</span>
    <span class="source">
      <button
        v-if="name && canLocate"
        type="button"
        class="node-link"
        :title="'Show ' + name + ' on the canvas'"
        @click="$emit('locate')"
      >
        {{ name }}
      </button>
      <span v-else-if="name" class="node-link is-static" :title="name">{{ name }}</span>
      <span v-else class="node-link is-static is-flow">Flow</span>
      <button
        v-if="canFilter"
        type="button"
        class="source__filter"
        :title="'Only lines from ' + (name || 'the flow')"
        :aria-label="'Only lines from ' + (name || 'the flow')"
        @click="$emit('filter')"
      >
        <span class="material-icons" aria-hidden="true">filter_alt</span>
      </button>
    </span>
    <span class="body">
      <span v-if="badge" class="level">{{ badge }}</span
      ><span class="msg">{{ entry.message }}</span
      ><button v-if="canEdit" type="button" class="line-action" @click="$emit('edit')">
        Open settings</button
      ><button
        v-if="foldable && !detailFound"
        type="button"
        class="line-action"
        :aria-expanded="!folded"
        @click="opened = !opened"
      >
        {{ folded ? "Show " + detailCount + " more lines" : "Hide them" }}
      </button>
      <span v-if="detailCount && !folded" class="detail">{{ detailText }}</span>
    </span>
  </div>
</template>

<style scoped>
.line {
  display: grid;
  grid-template-columns: 8ch minmax(0, 22ch) minmax(0, 1fr);
  gap: 0 12px;
  padding: 1px 10px;
  border-left: 3px solid transparent;
}
.line:hover {
  background: var(--color-background-hover);
}
.ts {
  color: var(--color-text-tertiary);
}
.source {
  display: flex;
  align-items: flex-start;
  gap: 2px;
  min-width: 0;
}
.node-link {
  min-width: 0;
  padding: 0;
  overflow: hidden;
  border: none;
  background: none;
  color: var(--color-accent-dark);
  font: inherit;
  font-weight: 600;
  text-align: left;
  text-overflow: ellipsis;
  white-space: nowrap;
  cursor: pointer;
}
.node-link:hover {
  text-decoration: underline;
  text-underline-offset: 2px;
}
.node-link.is-static {
  color: var(--color-text-secondary);
  text-decoration: none;
  cursor: default;
}
.node-link.is-flow {
  color: var(--color-text-tertiary);
  font-weight: 400;
}
.line.repeated .node-link {
  color: var(--color-text-tertiary);
  font-weight: 400;
}
.source__filter {
  flex: none;
  display: grid;
  place-items: center;
  height: 1.55em;
  padding: 0 2px;
  border: none;
  border-radius: var(--border-radius-sm);
  background: none;
  color: var(--color-text-tertiary);
  cursor: pointer;
  opacity: 0;
}
.line:hover .source__filter,
.source__filter:focus-visible {
  opacity: 1;
}
.source__filter:hover {
  color: var(--color-accent-dark);
}
.source__filter .material-icons {
  font-size: 14px;
}
.body {
  min-width: 0;
  overflow-wrap: anywhere;
}
.msg,
.detail {
  white-space: pre-wrap;
}
.detail {
  display: block;
  margin: 1px 0 3px;
  padding-left: 10px;
  border-left: 1px solid var(--color-border-secondary);
  color: var(--color-text-secondary);
}
.level {
  display: inline-block;
  margin-right: 6px;
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  font-size: var(--font-size-xs);
  font-weight: 600;
  letter-spacing: 0.02em;
  text-transform: uppercase;
  vertical-align: 1px;
}
.line-action {
  margin-left: 8px;
  padding: 0;
  border: none;
  background: none;
  color: var(--color-accent-dark);
  font: inherit;
  font-family: var(--font-family-base, inherit);
  text-decoration: underline;
  text-underline-offset: 2px;
  white-space: nowrap;
  cursor: pointer;
}
.line.error {
  background: var(--color-danger-light);
  color: var(--color-danger-dark);
}
.line.warning {
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
}
.line.error .detail,
.line.warning .detail {
  border-left-color: currentColor;
  color: inherit;
}
.line.error .level,
.line.warning .level {
  box-shadow: inset 0 0 0 1px currentColor;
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
.line.flow-failed .msg {
  color: var(--color-danger-dark);
  font-weight: 600;
}
.line.flow-cancelled .msg {
  font-weight: 600;
}
.line.targeted {
  border-left-color: var(--color-accent);
}
/* Beside Results there is no room for a node column: its name goes above the first of its lines. */
@container (max-width: 560px) {
  .line {
    grid-template-columns: 8ch minmax(0, 1fr);
  }
  .source,
  .body {
    grid-column: 2;
  }
  .line.repeated .source {
    display: none;
  }
}
</style>
