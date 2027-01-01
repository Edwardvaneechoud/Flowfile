<template>
  <div v-if="dataLoaded && nodeGeoSpatialInfo" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoSpatialInfo"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Geometry</div>
        <geo-field
          id="geo-spatial-info-geometry"
          v-model="settings.geometry_column"
          label="Geometry column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Measures</div>
        <geo-field id="geo-spatial-info-measures" label="Add a column for">
          <el-checkbox-group
            id="geo-spatial-info-measures"
            v-model="settings.measures"
            size="small"
          >
            <el-checkbox
              v-for="option in MEASURE_OPTIONS"
              :key="option.value"
              :value="option.value"
            >
              {{ option.label }}
            </el-checkbox>
          </el-checkbox-group>
          <ul v-if="outputColumns.length" class="output-columns" aria-label="Output columns">
            <li v-for="col in outputColumns" :key="col.name" class="output-column">
              <code>{{ col.name }}</code>
              <span class="output-column-description">{{ col.description }}</span>
            </li>
          </ul>
        </geo-field>

        <geo-unit-field
          id="geo-spatial-info-unit"
          v-model="settings.unit"
          note="For length, and squared for area."
        />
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
  GeoSpatialInfoInput,
  NodeData,
  NodeGeoSpatialInfo,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import GeoUnitField from "../geoShared/GeoUnitField.vue";
import {
  DEFAULT_UNIT,
  MEASURE_OPTIONS,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  measureColumns,
  missingSettingsError,
  onlyGeometryColumn,
} from "../geoShared/geo";

const createSettings = (): GeoSpatialInfoInput => ({
  geometry_column: "",
  measures: ["area", "length", "centroid"],
  unit: DEFAULT_UNIT,
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoSpatialInfo = ref<NodeGeoSpatialInfo | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoSpatialInfoInput>(
  () => nodeGeoSpatialInfo.value?.geo_spatial_info_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));
const outputColumns = computed(() =>
  settings.value.geometry_column
    ? measureColumns(settings.value.geometry_column, settings.value.measures)
    : [],
);

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoSpatialInfo,
  onBeforeSave: () => {
    if (!nodeGeoSpatialInfo.value) return false;
    const input = nodeGeoSpatialInfo.value.geo_spatial_info_input;
    const error = missingSettingsError("Spatial info", {
      "a geometry column": input.geometry_column,
      "at least one measure": input.measures[0],
    });
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoSpatialInfo.value = nodeData.value.setting_input as NodeGeoSpatialInfo;
  } else {
    nodeGeoSpatialInfo.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_spatial_info_input: {
        ...createSettings(),
        geometry_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>

<style scoped>
.output-columns {
  list-style: none;
  margin: var(--spacing-2) 0 0;
  padding: 4px 0;
  border: 1px solid var(--color-border-light);
  border-radius: 3px;
}

.output-column {
  display: grid;
  grid-template-columns: 1fr 1fr;
  align-items: baseline;
  gap: 8px;
  padding: 2px 8px;
  font-size: var(--font-size-xs);
}

.output-column-description {
  color: var(--color-text-secondary);
}

code {
  justify-self: start;
  overflow-wrap: anywhere;
  background: var(--color-background-secondary, #f5f5f5);
  padding: 0 4px;
  border-radius: 3px;
  font-size: 0.9em;
}
</style>
