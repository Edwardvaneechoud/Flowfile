<template>
  <div v-if="dataLoaded && nodeGeoCreatePoints" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoCreatePoints"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Coordinates</div>
        <geo-field
          id="geo-create-points-x"
          v-model="settings.x_column"
          label="X column"
          :options="incomingColumns"
          hint="The longitude, or the easting in a projected system."
        />

        <geo-field
          id="geo-create-points-y"
          v-model="settings.y_column"
          label="Y column"
          :options="incomingColumns"
          hint="The latitude, or the northing in a projected system."
        />

        <geo-field
          id="geo-create-points-crs"
          v-model="settings.crs"
          label="Coordinate system"
          optional
          allow-create
          placeholder="None"
          :options="CRS_OPTIONS"
          hint="The system the two columns are in. Pick one or type another code."
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field id="geo-create-points-output" label="Output column">
          <el-input
            id="geo-create-points-output"
            v-model="settings.output_column_name"
            size="small"
          />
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
import type {
  GeoCreatePointsInput,
  NodeData,
  NodeGeoCreatePoints,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import {
  columnOptions,
  createNodeBase,
  CRS_OPTIONS,
  DEFAULT_CRS,
  missingSettingsError,
  normalizeCrs,
} from "../geoShared/geo";

const createSettings = (): GeoCreatePointsInput => ({
  x_column: "",
  y_column: "",
  crs: DEFAULT_CRS,
  output_column_name: "point",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoCreatePoints = ref<NodeGeoCreatePoints | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoCreatePointsInput>(
  () => nodeGeoCreatePoints.value?.geo_create_points_input ?? createSettings(),
);
const incomingColumns = computed(() => columnOptions(nodeData.value?.main_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoCreatePoints,
  onBeforeSave: () => {
    if (!nodeGeoCreatePoints.value) return false;
    const input = nodeGeoCreatePoints.value.geo_create_points_input;
    input.crs = normalizeCrs(input.crs);
    const error = missingSettingsError("Create points", {
      "an x column": input.x_column,
      "a y column": input.y_column,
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
    nodeGeoCreatePoints.value = nodeData.value.setting_input as NodeGeoCreatePoints;
  } else {
    nodeGeoCreatePoints.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_create_points_input: createSettings(),
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
