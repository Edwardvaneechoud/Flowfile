<template>
  <div v-if="dataLoaded && nodeGeoSpatialMatch" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoSpatialMatch"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Match</div>
        <geo-field
          id="geo-spatial-match-target"
          v-model="settings.target_column"
          label="Target geometry"
          :options="targetColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="From the first input."
        />

        <geo-field
          id="geo-spatial-match-relation"
          v-model="settings.relation"
          label="Relation"
          placeholder="Select a relation"
          :options="RELATION_OPTIONS"
          :hint="relationHint"
        />

        <geo-field
          id="geo-spatial-match-universe"
          v-model="settings.universe_column"
          label="Universe geometry"
          :options="universeColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="From the second input. Both columns must be in the same coordinate system."
        />
      </div>

      <div class="info-banner">
        The first output holds the matched pairs: the target's columns, then the universe's, with
        <code>_right</code> added to a name the target already has. The second output holds the
        target rows without a match.
      </div>
    </generic-node-settings>
  </div>
  <CodeLoader v-else />
</template>

<script lang="ts" setup>
import { computed, ref } from "vue";
import { ElMessage } from "element-plus";
import { CodeLoader } from "vue-content-loader";
import { useNodeStore } from "../../../../../stores/node-store";
import { useNodeSettings } from "../../../../../composables/useNodeSettings";
import GenericNodeSettings from "../../../baseNode/genericNodeSettings.vue";
import type {
  GeoSpatialMatchInput,
  NodeData,
  NodeGeoSpatialMatch,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import {
  NO_GEOMETRY_HINT,
  RELATION_OPTIONS,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
} from "../geoShared/geo";

const createSettings = (): GeoSpatialMatchInput => ({
  target_column: "",
  universe_column: "",
  relation: "intersects",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoSpatialMatch = ref<NodeGeoSpatialMatch | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoSpatialMatchInput>(
  () => nodeGeoSpatialMatch.value?.geo_spatial_match_input ?? createSettings(),
);
const targetColumns = computed(() => geometryOptions(nodeData.value?.main_input));
const universeColumns = computed(() => geometryOptions(nodeData.value?.right_input));
const relationHint = computed(() => {
  const relation = RELATION_OPTIONS.find((option) => option.value === settings.value.relation);
  return relation ? `${relation.description}.` : "";
});

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoSpatialMatch,
  onBeforeSave: () => {
    if (!nodeGeoSpatialMatch.value) return false;
    const input = nodeGeoSpatialMatch.value.geo_spatial_match_input;
    const error = missingSettingsError("Spatial match", {
      "a target geometry": input.target_column,
      "a universe geometry": input.universe_column,
    });
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoSpatialMatch.value = nodeData.value.setting_input as NodeGeoSpatialMatch;
  } else {
    nodeGeoSpatialMatch.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_ids: [],
      geo_spatial_match_input: {
        ...createSettings(),
        target_column: onlyGeometryColumn(nodeData.value?.main_input),
        universe_column: onlyGeometryColumn(nodeData.value?.right_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>

<style scoped>
.info-banner {
  margin: var(--spacing-3) var(--spacing-1) 0;
  padding: var(--spacing-2) var(--spacing-3);
  background-color: var(--color-info-light);
  border-left: 3px solid var(--color-info, #1890ff);
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
}

code {
  background: var(--color-background-secondary, #f5f5f5);
  padding: 0 4px;
  border-radius: 3px;
  font-size: 0.9em;
}
</style>
