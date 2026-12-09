<script setup lang="ts">
// One thing the assistant takes as context (a page item, a table, a file), with its remove button.
defineProps<{ label: string; icon?: string; title?: string }>();
const emit = defineEmits<{ (e: "remove"): void }>();
</script>

<template>
  <span class="context-chip">
    <i v-if="icon" :class="['fa-solid', icon, 'context-chip__icon']" aria-hidden="true"></i>
    <span class="context-chip__label" :title="title">{{ label }}</span>
    <button
      type="button"
      class="context-chip__remove"
      :aria-label="`Remove ${label}`"
      @click="emit('remove')"
    >
      <i class="fa-solid fa-xmark" aria-hidden="true"></i>
    </button>
  </span>
</template>

<style scoped>
.context-chip {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 100%;
  height: 20px;
  padding: 0 var(--spacing-1-5);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
}

.context-chip i {
  font-size: inherit;
  color: var(--color-text-tertiary);
}

.context-chip__label {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.context-chip__remove {
  display: inline-flex;
  align-items: center;
  padding: 0;
  border: none;
  background: transparent;
  color: inherit;
  font: inherit;
  cursor: pointer;
}

.context-chip__remove:hover i,
.context-chip__remove:focus-visible i {
  color: var(--color-text-primary);
}

.context-chip__remove:focus-visible {
  outline: none;
}
</style>
