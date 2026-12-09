<script setup lang="ts">
// One thing the assistant takes as context (a page item, a table, a file), with its remove button.
defineProps<{ label: string; icon?: string; title?: string }>();
const emit = defineEmits<{ (e: "remove"): void }>();
</script>

<template>
  <span class="context-chip">
    <span v-if="icon" class="material-icons context-chip__icon" aria-hidden="true">{{ icon }}</span>
    <span class="context-chip__label" :title="title">{{ label }}</span>
    <button
      type="button"
      class="context-chip__remove"
      :aria-label="`Remove ${label}`"
      @click="emit('remove')"
    >
      <span class="material-icons" aria-hidden="true">close</span>
    </button>
  </span>
</template>

<style scoped>
.context-chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  max-width: 100%;
  padding: 1px 2px 1px var(--spacing-1-5);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
}

.context-chip .material-icons {
  font-size: 14px;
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
  cursor: pointer;
}

.context-chip__remove:hover .material-icons,
.context-chip__remove:focus-visible .material-icons {
  color: var(--color-text-primary);
}

.context-chip__remove:focus-visible {
  outline: none;
}
</style>
