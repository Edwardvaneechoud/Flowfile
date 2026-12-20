<template>
  <div v-if="inputCount === 0" class="no-inputs">This node takes no inputs.</div>
  <div v-else ref="root" class="input-tabs">
    <div
      v-if="inputCount > 1"
      class="input-tab-row"
      role="tablist"
      aria-label="Test input"
      @keydown="onTabKey"
    >
      <button
        v-for="port in ports"
        :id="`${uid}-tab-${port.index}`"
        :key="port.index"
        class="input-tab"
        :class="{ active: activeInput === port.index }"
        type="button"
        role="tab"
        :aria-selected="activeInput === port.index"
        :aria-controls="`${uid}-table`"
        :tabindex="activeInput === port.index ? 0 : -1"
        :title="`${port.fullName} · ${portSummary(port)}`"
        @click="selectInput(port.index)"
      >
        <span class="input-tab-name">{{ port.name }}</span>
        <span v-if="port.hasData" class="input-tab-count" aria-hidden="true">{{ port.rows }}</span>
      </button>
    </div>
    <div
      :id="`${uid}-table`"
      class="input-table"
      :role="inputCount > 1 ? 'tabpanel' : undefined"
      :aria-labelledby="inputCount > 1 ? `${uid}-tab-${activeInput}` : undefined"
    >
      <SampleInputEditor
        :key="`${store.draftId}-${activeInput}`"
        :table="tables[activeInput]"
        :port="activeInput"
        :draft-id="store.draftId"
        @update:table="setTable($event.port, $event.table, $event.draftId)"
      />
    </div>
  </div>
</template>

<script setup lang="ts">
import { nextTick, ref, useId } from "vue";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import SampleInputEditor from "./SampleInputEditor.vue";
import { useDryRunTest } from "../../composables/useDryRunTest";
import { portSummary } from "../../inputPorts";

const store = useNodeDesignerStore();
const { tables, ports, activeInput, selectInput, inputCount, setTable } = useDryRunTest();
const root = ref<HTMLElement>();
const uid = `nd-inputs-${useId()}`;

/** Puts the cursor in the shown input's table. */
function focus() {
  const editor = root.value?.querySelector<HTMLElement>(".sample-input-editor");
  editor?.querySelector<HTMLElement>("input, textarea")?.focus();
  editor?.scrollIntoView({ block: "nearest" });
}
defineExpose({ focus });

// Arrow keys move along the port tabs, as in any tab list.
function onTabKey(event: KeyboardEvent) {
  const step = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[event.key];
  const last = inputCount.value - 1;
  let next: number | null = null;
  if (step) next = (activeInput.value + step + inputCount.value) % inputCount.value;
  else if (event.key === "Home") next = 0;
  else if (event.key === "End") next = last;
  if (next === null) return;
  event.preventDefault();
  selectInput(next);
  void nextTick(() => document.getElementById(`${uid}-tab-${next}`)?.focus());
}
</script>

<style scoped>
.input-tabs,
.input-table {
  display: flex;
  flex: 1 1 auto;
  flex-direction: column;
  min-height: 0;
}
.input-tab-row {
  display: flex;
  flex-shrink: 0;
  gap: var(--spacing-1);
  margin-bottom: var(--spacing-2);
  overflow-x: auto;
  scrollbar-width: thin;
}
.input-tab {
  display: inline-flex;
  align-items: center;
  flex-shrink: 0;
  gap: var(--spacing-1-5);
  max-width: 14rem;
  height: 28px;
  padding: 0 var(--spacing-2-5);
  font-size: var(--font-size-sm);
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  white-space: nowrap;
  cursor: pointer;
}
.input-tab:hover {
  background: var(--color-background-tertiary);
  color: var(--color-text-primary);
}
.input-tab:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}
.input-tab.active {
  background: var(--color-accent-subtle);
  border-color: var(--color-accent);
  color: var(--color-accent-dark);
}
.input-tab-name {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
}
.input-tab-count {
  padding: 0 var(--spacing-1-5);
  border-radius: var(--border-radius-full, 999px);
  background: var(--color-background-tertiary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  line-height: 18px;
}
.no-inputs {
  text-align: center;
  padding: 2rem 1rem;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
</style>
