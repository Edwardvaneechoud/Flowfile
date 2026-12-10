<script setup lang="ts">
// One thing the assistant takes as context (a page item, a table, a file), removable above the box;
// the same pill, without the remove button, under a reply.
withDefaults(
  defineProps<{
    label: string;
    icon?: string;
    title?: string;
    removable?: boolean;
    /** A short word after the label, such as "chosen". */
    mark?: string | null;
    /** A column under a table: a smaller pill. */
    small?: boolean;
    /** Used only if the question calls for it: a dashed outline, no fill. */
    maybe?: boolean;
  }>(),
  { icon: undefined, title: undefined, removable: true, mark: null, small: false, maybe: false },
);
const emit = defineEmits<{ (e: "remove"): void }>();
</script>

<template>
  <span
    class="context-chip"
    :class="{ 'context-chip--small': small, 'context-chip--maybe': maybe }"
  >
    <i v-if="icon" :class="['fa-solid', icon, 'context-chip__icon']" aria-hidden="true"></i>
    <span class="context-chip__label" :title="title">{{ label }}</span>
    <span v-if="mark" class="context-chip__mark">{{ mark }}</span>
    <button
      v-if="removable"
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

.context-chip--small {
  height: 16px;
  padding: 0 var(--spacing-1);
  background: transparent;
  color: var(--color-text-secondary);
}

.context-chip--maybe {
  border-style: dashed;
  background: transparent;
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

.context-chip__mark {
  color: var(--color-text-tertiary);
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
