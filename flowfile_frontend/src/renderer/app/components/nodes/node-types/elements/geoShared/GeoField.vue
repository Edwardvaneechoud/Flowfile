<template>
  <div class="field">
    <label class="field-label" :for="id">
      {{ label }} <span v-if="optional" class="field-optional">optional</span>
    </label>
    <slot>
      <el-select
        :id="id"
        v-model="model"
        filterable
        :clearable="optional"
        :allow-create="allowCreate"
        :default-first-option="allowCreate"
        :placeholder="placeholder"
        size="small"
      >
        <el-option
          v-for="option in options"
          :key="option.value"
          :label="option.label ?? option.value"
          :value="option.value"
        >
          <span>{{ option.label ?? option.value }}</span>
          <span class="option-description">{{ option.description }}</span>
        </el-option>
      </el-select>
    </slot>
    <div v-if="emptyHint && !options.length" class="hint">{{ emptyHint }}</div>
    <div v-if="hint" class="hint">{{ hint }}</div>
  </div>
</template>

<script lang="ts" setup>
import type { GeoOption } from "./geo";

withDefaults(
  defineProps<{
    id: string;
    label: string;
    hint?: string;
    optional?: boolean;
    placeholder?: string;
    options?: readonly GeoOption[];
    /** Take a typed value that is not among the options. */
    allowCreate?: boolean;
    /** Shown when there is nothing to choose from. */
    emptyHint?: string;
  }>(),
  {
    hint: "",
    optional: false,
    placeholder: "Select a column",
    options: () => [],
    allowCreate: false,
    emptyHint: "",
  },
);

const model = defineModel<string | null>();
</script>

<style scoped>
.field {
  padding: var(--spacing-2) var(--spacing-2) 0;
}

.field:last-child {
  padding-bottom: var(--spacing-2);
}

.field-label {
  display: block;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  margin-bottom: var(--spacing-1);
}

.field-optional {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  margin-left: 4px;
}

.hint {
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
  line-height: 1.4;
  margin-top: 4px;
}

.option-description {
  font-size: 0.75rem;
  color: var(--color-text-tertiary);
  margin-left: 8px;
}
</style>
