<template>
  <div class="sample-input-editor">
    <div class="editor-bar">
      <div class="editor-tabs">
        <button
          class="editor-tab"
          :class="{ active: mode === 'grid' }"
          type="button"
          @click="mode = 'grid'"
        >
          <i class="fa-solid fa-table-cells"></i> Grid
        </button>
        <button
          class="editor-tab"
          :class="{ active: mode === 'csv' }"
          type="button"
          @click="mode = 'csv'"
        >
          <i class="fa-solid fa-paste"></i> Paste CSV
        </button>
      </div>
      <template v-if="mode === 'grid'">
        <button
          class="grid-btn"
          type="button"
          :disabled="props.table.columns.length >= MAX_SAMPLE_COLS"
          @click="onTableUpdate(withSampleColumn(props.table))"
        >
          <i class="fa-solid fa-plus"></i> Column
        </button>
        <button
          class="grid-btn"
          type="button"
          :disabled="props.table.rows.length >= MAX_SAMPLE_ROWS"
          @click="onTableUpdate(withSampleRow(props.table))"
        >
          <i class="fa-solid fa-plus"></i> Row
        </button>
        <span class="grid-info">
          {{ props.table.columns.length }} cols · {{ props.table.rows.length }} rows
        </span>
      </template>
    </div>

    <SampleDataGrid v-if="mode === 'grid'" :table="props.table" @update:table="onTableUpdate" />

    <div v-else class="csv-panel">
      <textarea
        v-model="csvText"
        class="csv-textarea"
        rows="8"
        placeholder="col_a,col_b&#10;1,hello&#10;2,world"
      ></textarea>
      <button class="btn btn-sm btn-primary csv-apply" type="button" @click="applyCsv">
        <i class="fa-solid fa-check"></i> Apply to grid
      </button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref } from "vue";
import SampleDataGrid from "./SampleDataGrid.vue";
import {
  MAX_SAMPLE_COLS,
  MAX_SAMPLE_ROWS,
  parseCsv,
  withSampleColumn,
  withSampleRow,
  type SampleTable,
} from "../../sampleData";

interface PortTableUpdate {
  port: number;
  draftId: number;
  table: SampleTable;
}

// The port and draft are fixed for this editor's life, so a late edit still reaches its own table.
const props = defineProps<{ table: SampleTable; port: number; draftId: number }>();
const emit = defineEmits<{ (e: "update:table", value: PortTableUpdate): void }>();

const mode = ref<"grid" | "csv">("grid");
const csvText = ref("");

function onTableUpdate(next: SampleTable) {
  emit("update:table", { port: props.port, draftId: props.draftId, table: next });
}

function applyCsv() {
  if (!csvText.value.trim()) return;
  onTableUpdate(parseCsv(csvText.value));
  mode.value = "grid";
}
</script>

<style scoped>
.sample-input-editor {
  display: flex;
  flex: 1 1 auto;
  flex-direction: column;
  gap: 0.5rem;
  min-height: 0;
}

.editor-bar {
  display: flex;
  align-items: center;
  flex-shrink: 0;
  flex-wrap: wrap;
  gap: 0.5rem;
}

.editor-tabs {
  display: flex;
  gap: 0.25rem;
  margin-right: 0.25rem;
}

.grid-btn {
  display: inline-flex;
  align-items: center;
  gap: 0.375rem;
  padding: 0.25rem 0.625rem;
  font-size: 0.75rem;
  border: 1px solid var(--color-border-primary, #d1d5db);
  border-radius: 4px;
  background: var(--color-background-primary, #fff);
  color: var(--color-text-primary, #374151);
  cursor: pointer;
}

.grid-btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.grid-info {
  margin-left: auto;
  font-size: 0.6875rem;
  color: var(--color-text-secondary, #6b7280);
  white-space: nowrap;
}

.editor-tab {
  display: inline-flex;
  align-items: center;
  gap: 0.375rem;
  padding: 0.25rem 0.625rem;
  font-size: 0.75rem;
  border: 1px solid transparent;
  border-radius: 4px;
  background: transparent;
  color: var(--color-text-secondary, #6b7280);
  cursor: pointer;
}

.editor-tab.active {
  background: var(--color-background-secondary, #f3f4f6);
  color: var(--color-text-primary, #374151);
  border-color: var(--color-border-primary, #d1d5db);
}

.csv-panel {
  display: flex;
  flex-direction: column;
  gap: 0.5rem;
}

.csv-textarea {
  width: 100%;
  font-family: var(--font-family-mono, monospace);
  font-size: 0.75rem;
  padding: 0.5rem;
  border: 1px solid var(--color-border-primary, #d1d5db);
  border-radius: 6px;
  resize: vertical;
}

.csv-apply {
  align-self: flex-start;
}
</style>
