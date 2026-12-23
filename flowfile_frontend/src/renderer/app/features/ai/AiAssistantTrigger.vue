<script setup lang="ts">
// Toggles the dock, or focuses the AI window while it is out; Cmd+K is bound to the same toggle.

import { computed } from "vue";
import { useAssistantEntry } from "../../composables/useAssistantEntry";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { assistantHost } from "../assistant/host";

const { poppedOut, isOn, tooltip, activate } = useAssistantEntry("Ask AI");

// Made here so a proposal kept from before a reload is back before the assistant opens.
useAiAgentStore();
const diffStore = useAiDiffStore();
const context = assistantHost().context;
const waiting = computed(
  () =>
    !poppedOut.value &&
    diffStore.currentDiff !== null &&
    diffStore.currentDiff.flow_id === context.designerFlowId,
);
const title = computed(() =>
  waiting.value ? `${tooltip.value}\nA proposal waits for your review` : tooltip.value,
);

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
    :title="title"
    :aria-label="
      poppedOut
        ? 'Focus AI Assistant'
        : waiting
          ? 'Toggle AI assistant, a proposal waits for your review'
          : 'Toggle AI assistant'
    "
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
    <span
      v-else-if="waiting"
      class="ai-trigger__dot ai-trigger__dot--waiting"
      data-testid="ai-trigger-waiting"
      aria-hidden="true"
    ></span>
  </button>
</template>

<style scoped>
.ai-trigger {
  position: relative;
}

.ai-trigger.is-on,
.ai-trigger.is-on:hover {
  background: var(--color-ai-subtle-hover);
  color: var(--color-ai-text);
}

.ai-trigger .material-icons {
  color: var(--color-ai-text);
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

/* A proposal waits in the open flow. */
.ai-trigger__dot--waiting {
  background: var(--color-warning);
}
</style>
