<template>
  <div class="about-flow" data-testid="about-flow">
    <OpenFlowDescription />
    <p v-if="store.current" class="about-flow__where" data-testid="about-flow-where">
      {{ where }}
    </p>
  </div>
</template>

<script setup lang="ts">
/** "About this flow", docked beside Data actions. */
import { computed, watch } from "vue";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowDescriptionStore } from "../../stores/flow-description-store";
import { useFlowStore } from "../../stores/flow-store";
import OpenFlowDescription from "./OpenFlowDescription.vue";

const store = useFlowDescriptionStore();
const flowStore = useFlowStore();
const editorStore = useEditorStore();

const where = computed(() => {
  const about = store.current;
  if (about?.registrationId) return "Saved with the flow and shown in the catalog.";
  if (about && about.workingCopyNote !== null) {
    return `Saved with the flow. ${about.workingCopyNote}`.trim();
  }
  return "Saved in the flow's file. This flow is not in the catalog.";
});

// A first run can put the flow in the catalog.
watch(
  () => editorStore.isRunning,
  (running) => {
    if (!running) void store.refresh(flowStore.flowId);
  },
);
</script>

<style scoped>
.about-flow {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  min-height: 100%;
  cursor: default;
}

.about-flow__where {
  margin: 0;
  padding-top: var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
  line-height: 1.5;
  color: var(--color-text-tertiary);
}
</style>
