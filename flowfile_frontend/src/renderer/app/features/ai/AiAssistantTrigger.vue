<script setup lang="ts">
// "Ask AI" toolbar button: toggles the assistant dock, or focuses the assistant's own window while it
// is popped out. Its tooltip names Cmd+K, bound to the same toggle in AppLayout.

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
