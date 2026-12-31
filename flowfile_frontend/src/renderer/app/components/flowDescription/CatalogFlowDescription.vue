<template>
  <FlowDescriptionEditor
    :key="flow.id"
    :edit-key="registrationKey(flow.id)"
    :description="flow.description ?? ''"
    :editable="editable"
    :flow-id="openFlowId"
    :save="save"
  />
</template>

<script setup lang="ts">
/**
 * The description on a flow's catalog page. Saving writes the registration and the flow's file.
 * The AI drafts from an open session only, so its button shows while the flow is open.
 */
import { ref, watch } from "vue";
import { CatalogApi } from "../../api/catalog.api";
import { FlowApi } from "../../api/flow.api";
import { useCatalogStore } from "../../stores/catalog-store";
import { registrationKey, useFlowDescriptionStore } from "../../stores/flow-description-store";
import type { FlowRegistration } from "../../types";
import FlowDescriptionEditor from "./FlowDescriptionEditor.vue";

const props = defineProps<{ flow: FlowRegistration; editable: boolean }>();

const catalogStore = useCatalogStore();
const descriptions = useFlowDescriptionStore();
const openFlowId = ref<number | null>(null);

watch(
  () => [props.flow.id, props.editable] as const,
  async ([id, editable]) => {
    openFlowId.value = null;
    if (!editable) return;
    const open = await FlowApi.getAllFlows().catch(() => []);
    if (id !== props.flow.id) return;
    openFlowId.value = open.find((f) => f.source_registration_id === id)?.flow_id ?? null;
  },
  { immediate: true },
);

async function save(text: string) {
  const id = props.flow.id;
  const updated = await CatalogApi.updateFlow(id, { description: text });
  catalogStore.applyFlowDescription(updated);
  // This window's own change never comes back over the change feed.
  descriptions.noteRegistration(id, updated.description);
}
</script>
