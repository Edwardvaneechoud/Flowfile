<template>
  <div v-if="dataLoaded && nodeGeoBuffer" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoBuffer"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Buffer</div>
        <geo-field
          id="geo-buffer-geometry"
          v-model="settings.geometry_column"
          label="Geometry column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />

        <geo-field id="geo-buffer-distance" label="Distance">
          <el-input-number
            id="geo-buffer-distance"
            v-model="settings.distance"
            size="small"
            controls-position="right"
          />
        </geo-field>

        <geo-unit-field
          id="geo-buffer-unit"
          v-model="settings.unit"
          crs-hint="Measured flat, in the units of the coordinate system: degrees for longitude and latitude."
        />

        <geo-field
          v-if="settings.unit === 'crs'"
          id="geo-buffer-crs"
          v-model="settings.calculation_crs"
          label="Measure in"
          optional
          allow-create
          placeholder="The column's own coordinate system"
          :options="CRS_OPTIONS"
          hint="The distance is in this system's units. The buffer comes back in the column's own system."
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field id="geo-buffer-output" label="Output column">
          <el-input id="geo-buffer-output" v-model="settings.output_column_name" size="small" />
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
import type { GeoBufferInput, NodeData, NodeGeoBuffer } from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import GeoUnitField from "../geoShared/GeoUnitField.vue";
import {
  CRS_OPTIONS,
  DEFAULT_UNIT,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  normalizeCrs,
  onlyGeometryColumn,
} from "../geoShared/geo";

const createSettings = (): GeoBufferInput => ({
  geometry_column: "",
  distance: 1,
  unit: DEFAULT_UNIT,
  calculation_crs: null,
  output_column_name: "buffer",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoBuffer = ref<NodeGeoBuffer | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoBufferInput>(
  () => nodeGeoBuffer.value?.geo_buffer_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoBuffer,
  onBeforeSave: () => {
    if (!nodeGeoBuffer.value) return false;
    const input = nodeGeoBuffer.value.geo_buffer_input;
    input.calculation_crs = input.unit === "crs" ? normalizeCrs(input.calculation_crs) : null;
    const error = missingSettingsError("Buffer", {
      "a geometry column": input.geometry_column,
      "a distance": input.distance,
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
    nodeGeoBuffer.value = nodeData.value.setting_input as NodeGeoBuffer;
  } else {
    nodeGeoBuffer.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_buffer_input: {
        ...createSettings(),
        geometry_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
