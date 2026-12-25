<script setup lang="ts">
// What one staged step does to its columns: the difference first, the whole list on request.
import { computed, ref } from "vue";

import type { StagedSchemaColumn } from "./aiDiffTypes";
import { columnChange, hasChange, namesPreview, typeSummary } from "./diffSteps";
import { plural } from "../../utils/text";
import { describeDataType } from "../../utils/geometry";

const props = defineProps<{
  /** The columns the step reads; null when the change does not say. */
  before: StagedSchemaColumn[] | null;
  after: StagedSchemaColumn[] | null;
}>();

const SHOWN = 5;

const showAll = ref(false);

const columns = computed<StagedSchemaColumn[]>(() => props.after ?? []);
const change = computed(() =>
  props.before && columns.value.length > 0 ? columnChange(props.before, columns.value) : null,
);
const changed = computed<boolean>(() => change.value !== null && hasChange(change.value));

const more = (count: number): string | null => (count > SHOWN ? `and ${count - SHOWN} more` : null);

const typeOf = (dataType: string | null): string => describeDataType(dataType) || "?";
</script>

<template>
  <div class="ai-diff-columns" data-testid="ai-diff-columns">
    <p v-if="columns.length === 0" class="ai-diff-columns__unknown">No predicted output</p>

    <template v-else-if="change && changed">
      <div v-if="change.added.length > 0" class="ai-diff-columns__group">
        <span class="ai-diff-columns__label">Adds</span>
        <div
          v-for="col in change.added.slice(0, SHOWN)"
          :key="`add-${col.name}`"
          class="ai-diff-columns__row ai-diff-columns__row--add"
        >
          <span class="ai-diff-columns__name">+ {{ col.name }}</span>
          <span class="ai-diff-columns__type">{{ typeOf(col.data_type) }}</span>
        </div>
        <span v-if="more(change.added.length)" class="ai-diff-columns__note">{{
          more(change.added.length)
        }}</span>
      </div>
      <div v-if="change.removed.length > 0" class="ai-diff-columns__group">
        <span class="ai-diff-columns__label">Removes</span>
        <div
          v-for="col in change.removed.slice(0, SHOWN)"
          :key="`rem-${col.name}`"
          class="ai-diff-columns__row ai-diff-columns__row--remove"
        >
          <span class="ai-diff-columns__name">− {{ col.name }}</span>
          <span class="ai-diff-columns__type">{{ typeOf(col.data_type) }}</span>
        </div>
        <span v-if="more(change.removed.length)" class="ai-diff-columns__note">{{
          more(change.removed.length)
        }}</span>
      </div>
      <div v-if="change.retyped.length > 0" class="ai-diff-columns__group">
        <span class="ai-diff-columns__label">Changes type</span>
        <div
          v-for="col in change.retyped.slice(0, SHOWN)"
          :key="`type-${col.name}`"
          class="ai-diff-columns__row"
        >
          <span class="ai-diff-columns__name">{{ col.name }}</span>
          <span class="ai-diff-columns__type">{{ typeOf(col.from) }} → {{ typeOf(col.to) }}</span>
        </div>
        <span v-if="more(change.retyped.length)" class="ai-diff-columns__note">{{
          more(change.retyped.length)
        }}</span>
      </div>
      <span v-if="change.unchanged > 0" class="ai-diff-columns__note">
        {{ plural(change.unchanged, "column") }} unchanged
      </span>
    </template>

    <p v-else-if="change" class="ai-diff-columns__line">
      {{ plural(columns.length, "column") }} in, {{ columns.length }} out. No names or types change.
    </p>

    <template v-else>
      <p class="ai-diff-columns__line">{{ typeSummary(columns) }}</p>
      <p v-if="!showAll" class="ai-diff-columns__note">{{ namesPreview(columns) }}</p>
    </template>

    <template v-if="columns.length > 0">
      <button type="button" class="ai-diff-columns__toggle" @click="showAll = !showAll">
        {{ showAll ? "Hide columns" : "Show all columns" }}
      </button>
      <div v-if="showAll" class="ai-diff-columns__all" data-testid="ai-diff-all-columns">
        <div v-for="col in columns" :key="col.name" class="ai-diff-columns__row">
          <span class="ai-diff-columns__name">{{ col.name }}</span>
          <span class="ai-diff-columns__type">{{ typeOf(col.data_type) }}</span>
        </div>
      </div>
    </template>
  </div>
</template>

<style scoped>
.ai-diff-columns {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
  font-size: 11px;
}

.ai-diff-columns__group {
  display: flex;
  flex-direction: column;
  gap: 1px;
}

.ai-diff-columns__label {
  color: var(--color-text-muted, #6a737d);
  font-weight: 500;
}

.ai-diff-columns__row {
  display: flex;
  justify-content: space-between;
  gap: 12px;
  padding: 1px 0;
  font-family: var(--font-family-mono, monospace);
  color: var(--color-text-primary, #24292e);
}

.ai-diff-columns__row--add .ai-diff-columns__name {
  color: var(--color-success-dark, #047857);
}

.ai-diff-columns__row--remove .ai-diff-columns__name {
  color: var(--color-danger-dark, #b91c1c);
}

.ai-diff-columns__name {
  min-width: 0;
  overflow-wrap: anywhere;
}

.ai-diff-columns__type {
  flex-shrink: 0;
  color: var(--color-text-muted, #6a737d);
}

.ai-diff-columns__line,
.ai-diff-columns__note,
.ai-diff-columns__unknown {
  margin: 0;
  color: var(--color-text-secondary, #4a5560);
}

.ai-diff-columns__note {
  color: var(--color-text-muted, #6a737d);
}

.ai-diff-columns__unknown {
  font-style: italic;
  color: var(--color-text-muted, #6a737d);
}

.ai-diff-columns__toggle {
  align-self: flex-start;
  padding: 2px 0;
  border: none;
  background: none;
  font-size: 11px;
  color: var(--color-accent);
  cursor: pointer;
}

.ai-diff-columns__toggle:hover {
  text-decoration: underline;
}

.ai-diff-columns__all {
  max-height: 180px;
  overflow-y: auto;
  padding: 4px 8px;
  border-radius: 4px;
  background-color: var(--color-background-secondary, #f6f8fa);
}
</style>
