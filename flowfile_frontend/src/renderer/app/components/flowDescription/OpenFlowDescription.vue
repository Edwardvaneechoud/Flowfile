<template>
  <FlowDescriptionEditor
    v-if="flowStore.flowId > 0 && store.current"
    :key="flowStore.flowId"
    :edit-key="flowKey(flowStore.flowId)"
    :description="store.current.description"
    :draft-from="{ flowId: flowStore.flowId }"
    :save="saveTo(flowStore.flowId)"
  >
    <template v-if="$slots.heading" #heading><slot name="heading" /></template>
  </FlowDescriptionEditor>
</template>

<script setup lang="ts">
/** The description of the flow open in the designer; stored in the session, one undo step per change. */
import { watch } from "vue";
import { flowKey, useFlowDescriptionStore } from "../../stores/flow-description-store";
import { useFlowStore } from "../../stores/flow-store";
import FlowDescriptionEditor from "./FlowDescriptionEditor.vue";

const store = useFlowDescriptionStore();
const flowStore = useFlowStore();

const saveTo = (flowId: number) => (text: string) => store.saveToFlow(flowId, text);

// Shown before the designer has read this flow's settings.
watch(
  () => flowStore.flowId,
  (flowId) => {
    if (flowId > 0 && !store.flows[flowId]) void store.refresh(flowId);
  },
  { immediate: true },
);
</script>
