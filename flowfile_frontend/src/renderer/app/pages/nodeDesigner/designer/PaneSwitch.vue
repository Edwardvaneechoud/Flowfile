<template>
  <div class="pane-switch" role="tablist" aria-label="Editor" @keydown="onKey">
    <button
      v-for="pane in PANES"
      :id="`nd-tab-${pane.key}`"
      :key="pane.key"
      type="button"
      role="tab"
      class="switch-tab"
      :class="{ active: modelValue === pane.key }"
      :aria-selected="modelValue === pane.key"
      :tabindex="modelValue === pane.key ? 0 : -1"
      @click="emit('update:modelValue', pane.key)"
    >
      {{ pane.label }}
    </button>
  </div>
</template>

<script setup lang="ts">
import { nextTick } from "vue";

type Pane = "form" | "code";
const PANES: { key: Pane; label: string }[] = [
  { key: "form", label: "Form" },
  { key: "code", label: "Code" },
];

const props = defineProps<{ modelValue: Pane }>();
const emit = defineEmits<{ (e: "update:modelValue", pane: Pane): void }>();

// The pane that held the switch is replaced by the other, whose switch takes the focus.
function onKey(event: KeyboardEvent) {
  if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
  const next: Pane = props.modelValue === "form" ? "code" : "form";
  event.preventDefault();
  emit("update:modelValue", next);
  void nextTick(() => {
    const tabs = document.querySelectorAll<HTMLElement>(`#nd-tab-${next}`);
    Array.from(tabs)
      .find((tab) => tab.offsetWidth > 0)
      ?.focus();
  });
}
</script>

<style scoped>
.pane-switch {
  display: inline-flex;
  gap: var(--spacing-1);
  padding: 2px;
  border-radius: var(--border-radius-md);
  background: var(--color-background-tertiary);
}
.switch-tab {
  height: 26px;
  padding: 0 var(--spacing-3);
  border: none;
  border-radius: var(--border-radius-sm);
  background: transparent;
  color: var(--color-text-secondary);
  font: inherit;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
}
.switch-tab:hover {
  color: var(--color-text-primary);
}
.switch-tab.active {
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  box-shadow: var(--shadow-xs, var(--shadow-sm));
}
.switch-tab:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: 1px;
}
</style>
