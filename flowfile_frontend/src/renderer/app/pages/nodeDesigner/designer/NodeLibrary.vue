<template>
  <div class="node-library-host" @keydown.esc="onEscape">
    <div v-if="shown && !docked" class="library-backdrop" @click="close" />
    <aside
      v-if="shown"
      id="nd-library"
      class="node-library"
      :class="{ overlay: !docked }"
      aria-labelledby="nd-library-title"
    >
      <header class="library-head">
        <h2 id="nd-library-title">
          Custom nodes <span v-if="nodes.length" class="count">{{ nodes.length }}</span>
        </h2>
        <button
          type="button"
          class="btn btn-sm btn-icon btn-ghost"
          title="New node"
          aria-label="New node"
          data-testid="library-new"
          @click="emit('new')"
        >
          <i class="fa-solid fa-plus" />
        </button>
        <button
          type="button"
          class="btn btn-sm btn-icon btn-ghost"
          title="Hide custom nodes"
          aria-label="Hide custom nodes"
          aria-controls="nd-library"
          :aria-expanded="true"
          data-testid="library-hide"
          @click="close"
        >
          <i class="fa-solid fa-angles-left" />
        </button>
      </header>
      <div class="library-search">
        <el-input
          ref="searchInput"
          v-model="search"
          size="small"
          placeholder="Search nodes"
          clearable
          aria-label="Search custom nodes"
        >
          <template #prefix><i class="fa-solid fa-magnifying-glass" /></template>
        </el-input>
      </div>
      <div class="library-list">
        <p v-if="loading && !nodes.length" class="library-note">
          <i class="fa-solid fa-spinner fa-spin" /> Loading…
        </p>
        <p v-else-if="!nodes.length" class="library-note">Saved nodes appear here.</p>
        <p v-else-if="!groups.length" class="library-note">No nodes match “{{ search.trim() }}”.</p>
        <section v-for="group in groups" :key="group.key" class="library-group">
          <h3 class="group-head">
            <span>{{ group.label }}</span>
            <span class="count">{{ group.nodes.length }}</span>
          </h3>
          <ul>
            <li v-for="node in group.nodes" :key="node.file_name">
              <button
                type="button"
                class="library-row"
                :class="{ current: node.file_name === currentFile }"
                :aria-current="node.file_name === currentFile ? 'page' : undefined"
                :data-testid="`library-node-${node.file_name}`"
                :title="node.intro || node.node_name || node.file_name"
                @click="pick(node.file_name)"
              >
                <NodeIcon :icon="node.node_icon" :size="18" />
                <span class="row-name">{{ node.node_name || node.file_name }}</span>
                <i
                  v-if="node.error"
                  class="fa-solid fa-triangle-exclamation row-broken"
                  title="Failed to load"
                />
                <span v-else-if="node.environment === 'kernel'" class="row-tag">Kernel</span>
              </button>
            </li>
          </ul>
        </section>
      </div>
      <footer class="library-foot">
        <button type="button" class="btn btn-sm btn-ghost" @click="emit('browse')">
          <i class="fa-solid fa-folder-open" /> Browse and manage
        </button>
      </footer>
    </aside>
    <button
      v-if="!shown || !docked"
      ref="rail"
      type="button"
      class="library-rail"
      title="Show custom nodes"
      aria-label="Show custom nodes"
      :aria-controls="shown ? 'nd-library' : undefined"
      :aria-expanded="shown"
      data-testid="library-show"
      @click="show"
    >
      <i class="fa-solid fa-angles-right" aria-hidden="true" />
      <span class="rail-label" aria-hidden="true">Custom nodes</span>
    </button>
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, ref, watch } from "vue";
import { ElInput } from "element-plus";
import NodeIcon from "./NodeIcon.vue";
import { filterNodes, groupByCategory } from "../customNodeFilter";
import type { CustomNodeInfo } from "../types";

const props = defineProps<{
  nodes: CustomNodeInfo[];
  loading: boolean;
  currentFile: string | null;
  /** Wide enough to sit beside the designer; otherwise it opens over it. */
  docked: boolean;
}>();
const emit = defineEmits<{
  (e: "open", fileName: string): void;
  (e: "new" | "browse"): void;
}>();

const STORAGE_KEY = "flowfile.nodeDesigner.library.v1";
const open = ref(localStorage.getItem(STORAGE_KEY) !== "closed");
// Opened over a narrow designer; never saved, so the docked choice stays the person's.
const peek = ref(false);
const shown = computed(() => (props.docked ? open.value : peek.value));
const rail = ref<HTMLButtonElement>();
const searchInput = ref<InstanceType<typeof ElInput>>();

watch(
  () => props.docked,
  () => (peek.value = false),
);

function show() {
  if (props.docked) {
    open.value = true;
    localStorage.setItem(STORAGE_KEY, "open");
  } else {
    peek.value = true;
  }
  void nextTick(() => searchInput.value?.focus());
}

function close() {
  if (props.docked) {
    open.value = false;
    localStorage.setItem(STORAGE_KEY, "closed");
  } else {
    peek.value = false;
  }
  void nextTick(() => rail.value?.focus());
}

function onEscape() {
  if (shown.value && !props.docked) close();
}

function pick(fileName: string) {
  if (!props.docked) peek.value = false;
  if (fileName !== props.currentFile) emit("open", fileName);
}

const search = ref("");
const groups = computed(() => groupByCategory(filterNodes(props.nodes, search.value)));
</script>

<style scoped>
.node-library-host {
  display: flex;
  flex: none;
  min-height: 0;
}
.node-library,
.library-rail {
  box-sizing: border-box;
  min-height: 0;
  border: none;
  border-right: 1px solid var(--color-border-primary);
  background: var(--color-background-primary);
}
.node-library {
  display: flex;
  flex-direction: column;
  width: 264px;
}
.node-library.overlay {
  position: absolute;
  inset: 0 auto 0 0;
  width: min(288px, 100%);
  z-index: 20;
  box-shadow: var(--shadow-lg, 0 8px 24px rgb(0 0 0 / 16%));
}
.library-backdrop {
  position: absolute;
  inset: 0;
  z-index: 19;
  background: rgb(0 0 0 / 15%);
}
/* Same look as the catalog's folded tree. */
.library-rail {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: var(--spacing-3);
  width: 40px;
  padding: var(--spacing-4) 0;
  color: var(--color-text-tertiary);
  font: inherit;
  cursor: pointer;
  transition:
    background-color var(--transition-fast),
    color var(--transition-fast);
}
.library-rail:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}
.library-rail:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.rail-label {
  writing-mode: vertical-rl;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  letter-spacing: 0.06em;
  text-transform: uppercase;
}
/* Its bottom border lines up with the designer header's. */
.library-head {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  min-height: 56px;
  padding: var(--spacing-2) var(--spacing-2) var(--spacing-2) var(--spacing-3);
  box-sizing: border-box;
  border-bottom: 1px solid var(--color-border-primary);
}
.library-head h2 {
  flex: 1;
  min-width: 0;
  margin: 0;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}
.count {
  margin-left: var(--spacing-1);
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
}
.library-search {
  padding: var(--spacing-3) var(--spacing-3) var(--spacing-2);
}
.library-list {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: 0 var(--spacing-2) var(--spacing-2);
}
.library-note {
  margin: var(--spacing-2) var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
.library-group + .library-group {
  margin-top: var(--spacing-2);
}
.group-head {
  display: flex;
  justify-content: space-between;
  margin: 0;
  padding: var(--spacing-1-5) var(--spacing-1);
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  letter-spacing: 0.04em;
  text-transform: uppercase;
}
ul {
  margin: 0;
  padding: 0;
  list-style: none;
}
.library-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  min-height: 30px;
  padding: var(--spacing-1) var(--spacing-1-5);
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
  text-align: left;
  cursor: pointer;
}
.library-row:hover {
  background: var(--color-background-tertiary);
}
.library-row:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.library-row.current {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-weight: var(--font-weight-medium);
  cursor: default;
}
.row-name {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.row-tag {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-2xs);
  text-transform: uppercase;
  letter-spacing: 0.04em;
}
.row-broken {
  color: var(--color-warning);
}
.library-foot {
  padding: var(--spacing-2) var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}
.library-foot .btn {
  padding-inline: var(--spacing-1);
}
@media (prefers-reduced-motion: reduce) {
  .library-rail {
    transition: none;
  }
}
</style>
