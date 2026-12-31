<template>
  <FlowDescriptionEditor
    :key="flow.id"
    :edit-key="registrationKey(flow.id)"
    :description="flow.description ?? ''"
    :editable="editable"
    :draft-from="flow.file_exists ? { registrationId: flow.id } : null"
    :save="save"
  />
</template>

<script setup lang="ts">
/**
 * The description on a flow's catalog page. Saving writes the registration and the flow's file, and the AI drafts
 * from that file, open in the designer or not.
 */
import { CatalogApi } from "../../api/catalog.api";
import { useCatalogStore } from "../../stores/catalog-store";
import { registrationKey, useFlowDescriptionStore } from "../../stores/flow-description-store";
import type { FlowRegistration } from "../../types";
import FlowDescriptionEditor from "./FlowDescriptionEditor.vue";

const props = defineProps<{ flow: FlowRegistration; editable: boolean }>();

const catalogStore = useCatalogStore();
const descriptions = useFlowDescriptionStore();

async function save(text: string) {
  const id = props.flow.id;
  const updated = await CatalogApi.updateFlow(id, { description: text });
  catalogStore.applyFlowDescription(updated);
  // This window's own change never comes back over the change feed.
  descriptions.noteRegistration(id, updated.description);
}
</script>
