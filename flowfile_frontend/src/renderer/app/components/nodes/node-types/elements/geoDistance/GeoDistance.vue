<template>
  <div v-if="dataLoaded && nodeGeoDistance" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoDistance"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Geometries</div>
        <geo-field
          id="geo-distance-from"
          v-model="settings.from_column"
          label="From column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />

        <geo-field
          id="geo-distance-to"
          v-model="settings.to_column"
          label="To column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="Both columns must be in the same coordinate system."
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-unit-field id="geo-distance-unit" v-model="settings.unit" />

        <geo-field id="geo-distance-output" label="Output column">
          <el-input id="geo-distance-output" v-model="settings.output_column_name" size="small" />
        </geo-field>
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
import type { GeoDistanceInput, NodeData, NodeGeoDistance } from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import GeoUnitField from "../geoShared/GeoUnitField.vue";
import {
  DEFAULT_UNIT,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
} from "../geoShared/geo";

const createSettings = (): GeoDistanceInput => ({
  from_column: "",
  to_column: "",
  unit: DEFAULT_UNIT,
  output_column_name: "distance",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoDistance = ref<NodeGeoDistance | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoDistanceInput>(
  () => nodeGeoDistance.value?.geo_distance_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoDistance,
  onBeforeSave: () => {
    if (!nodeGeoDistance.value) return false;
    const input = nodeGeoDistance.value.geo_distance_input;
    const error = missingSettingsError("Distance", {
      "a from column": input.from_column,
      "a to column": input.to_column,
      "an output column name": input.output_column_name,
    });
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoDistance.value = nodeData.value.setting_input as NodeGeoDistance;
  } else {
    nodeGeoDistance.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_distance_input: {
        ...createSettings(),
        from_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
