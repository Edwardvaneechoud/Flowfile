<script setup lang="ts">
// Picks whose lines the log shows: any number of nodes, and the flow's own messages.
import { computed, ref } from "vue";
import type { LogSource, SourceOption } from "./logLines";

const props = defineProps<{ options: SourceOption[]; nameOf: (source: LogSource) => string }>();
const picked = defineModel<ReadonlySet<LogSource>>({ required: true });

const summary = computed(() => {
  if (!picked.value.size) return "All nodes";
  if (picked.value.size === 1) return props.nameOf([...picked.value][0]);
  return picked.value.size + " picked";
});

// The menu sits at the end of the page, a Tab through every row away from its button.
const menu = ref<HTMLElement | null>(null);
const opener = ref<HTMLElement | null>(null);
const enterMenu = () => menu.value?.querySelector("input")?.focus();
function leaveMenu() {
  if (menu.value?.contains(document.activeElement)) opener.value?.focus();
}

function toggle(source: LogSource) {
  const next = new Set(picked.value);
  if (!next.delete(source)) next.add(source);
  picked.value = next;
}
</script>

<template>
  <el-popover
    trigger="click"
    placement="bottom-start"
    :width="300"
    :show-arrow="false"
    @after-enter="enterMenu"
    @before-leave="leaveMenu"
  >
    <template #reference>
      <button
        ref="opener"
        type="button"
        class="node-filter"
        :class="{ 'is-on': picked.size }"
        data-testid="log-node-filter"
        :title="
          picked.size ? 'Showing: ' + [...picked].map(nameOf).join(', ') : 'Pick nodes to show'
        "
      >
        <span class="material-icons" aria-hidden="true">filter_alt</span>
        <span class="node-filter__text">{{ summary }}</span>
        <span class="material-icons" aria-hidden="true">expand_more</span>
      </button>
    </template>
    <!-- nokey: Backspace in here must not delete the node selected on the canvas. -->
    <div ref="menu" class="node-filter-menu nokey" data-testid="log-node-filter-menu">
      <p v-if="!options.length" class="node-filter-menu__empty">Nothing logged yet.</p>
      <ul v-else>
        <li v-for="option in options" :key="option.source">
          <label>
            <input
              type="checkbox"
              :checked="picked.has(option.source)"
              @change="toggle(option.source)"
            />
            <span class="node-filter-menu__name">{{ nameOf(option.source) }}</span>
            <span
              v-if="option.severity"
              class="material-icons node-filter-menu__severity"
              :class="'is-' + option.severity"
              :title="option.severity === 'error' ? 'Logged an error' : 'Logged a warning'"
              >{{ option.severity }}</span
            >
            <span class="node-filter-menu__count">{{ option.count }}</span>
          </label>
        </li>
      </ul>
      <button
        v-if="picked.size"
        type="button"
        class="node-filter-menu__all"
        @click="picked = new Set()"
      >
        Show all nodes
      </button>
    </div>
  </el-popover>
</template>

<style scoped>
.node-filter {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
  max-width: 240px;
  padding: 2px 4px 2px 6px;
  border: 1px solid var(--color-border-secondary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font: inherit;
  cursor: pointer;
}
.node-filter:hover {
  color: var(--color-text-primary);
  border-color: var(--color-accent);
}
.node-filter.is-on {
  border-color: transparent;
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-weight: 500;
}
.node-filter .material-icons {
  font-size: 16px;
}
.node-filter__text {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.node-filter-menu ul {
  max-height: 300px;
  margin: 0 -6px;
  padding: 0;
  overflow-y: auto;
  list-style: none;
}
.node-filter-menu label {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 4px 6px;
  border-radius: var(--border-radius-md);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
  cursor: pointer;
}
.node-filter-menu label:hover {
  background: var(--color-background-hover);
}
.node-filter-menu__name {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.node-filter-menu__severity {
  font-size: 16px;
}
.node-filter-menu__severity.is-error {
  color: var(--color-danger);
}
.node-filter-menu__severity.is-warning {
  color: var(--color-warning);
}
.node-filter-menu__count {
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}
.node-filter-menu__empty {
  margin: 0;
  color: var(--color-text-secondary);
}
.node-filter-menu__all {
  margin-top: 6px;
  padding: 2px 0;
  border: none;
  background: none;
  color: var(--color-accent-dark);
  font: inherit;
  font-size: var(--font-size-sm);
  cursor: pointer;
}
.node-filter-menu__all:hover {
  text-decoration: underline;
}
</style>
