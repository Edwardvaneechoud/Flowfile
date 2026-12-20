<script setup lang="ts">
// Toggles the dock, or focuses the AI window while it is out; Cmd+K is bound to the same toggle.

import { useAssistantEntry } from "../../composables/useAssistantEntry";

const { poppedOut, isOn, tooltip, activate } = useAssistantEntry("Ask AI");

const handleClick = (event: MouseEvent): void => {
  event.preventDefault();
  event.stopPropagation();
  activate();
};
</script>

<template>
  <button
    class="header-btn ai-trigger"
    :class="{ 'is-on': isOn }"
    type="button"
    :title="tooltip"
    :aria-label="poppedOut ? 'Focus AI Assistant' : 'Toggle AI assistant'"
    :aria-pressed="isOn"
    @click="handleClick"
  >
    <span class="material-icons" aria-hidden="true">auto_awesome</span>
    <span class="header-btn__label">Ask AI</span>
    <span
      v-if="poppedOut"
      class="ai-trigger__dot"
      data-testid="ai-trigger-out"
      aria-hidden="true"
    ></span>
  </button>
</template>

<style scoped>
.ai-trigger {
  position: relative;
}

/* The assistant has its own window: the button focuses it. */
.ai-trigger__dot {
  position: absolute;
  top: 4px;
  right: 4px;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--color-accent);
}
</style>
