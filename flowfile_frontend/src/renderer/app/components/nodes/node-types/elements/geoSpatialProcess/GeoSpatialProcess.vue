<template>
  <div v-if="dataLoaded && nodeGeoSpatialProcess" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoSpatialProcess"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Polygons</div>
        <geo-field
          id="geo-spatial-process-first"
          v-model="settings.first_column"
          label="First column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />

        <geo-field
          id="geo-spatial-process-second"
          v-model="settings.second_column"
          label="Second column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="Both columns must hold polygons and be in the same coordinate system."
        />

        <geo-field
          id="geo-spatial-process-action"
          v-model="settings.action"
          label="Action"
          placeholder="Select an action"
          :options="ACTION_OPTIONS"
          :hint="optionHint(ACTION_OPTIONS, settings.action)"
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field
          id="geo-spatial-process-output"
          label="Output column"
          hint="Empty in a row where no area is left."
        >
          <el-input
            id="geo-spatial-process-output"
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
  GeoSpatialProcessInput,
  NodeData,
  NodeGeoSpatialProcess,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import {
  ACTION_OPTIONS,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
  optionHint,
} from "../geoShared/geo";

const createSettings = (): GeoSpatialProcessInput => ({
  first_column: "",
  second_column: "",
  action: "intersection",
  output_column_name: "processed",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoSpatialProcess = ref<NodeGeoSpatialProcess | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoSpatialProcessInput>(
  () => nodeGeoSpatialProcess.value?.geo_spatial_process_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoSpatialProcess,
  onBeforeSave: () => {
    if (!nodeGeoSpatialProcess.value) return false;
    const input = nodeGeoSpatialProcess.value.geo_spatial_process_input;
    const error = missingSettingsError("Spatial process", {
      "a first geometry column": input.first_column,
      "a second geometry column": input.second_column,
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
    nodeGeoSpatialProcess.value = nodeData.value.setting_input as NodeGeoSpatialProcess;
  } else {
    nodeGeoSpatialProcess.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_spatial_process_input: {
        ...createSettings(),
        first_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
