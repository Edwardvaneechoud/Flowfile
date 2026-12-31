<template>
  <div v-if="dataLoaded && nodeGeoGeneralize" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoGeneralize"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Generalize</div>
        <geo-field
          id="geo-generalize-geometry"
          v-model="settings.geometry_column"
          label="Geometry column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="Lines or polygons. Points come back unchanged."
        />

        <geo-field
          id="geo-generalize-distance"
          label="Distance"
          hint="How far the new outline may be from the points that are left out."
        >
          <el-input-number
            id="geo-generalize-distance"
            v-model="settings.distance"
            :min="0"
            size="small"
            controls-position="right"
          />
        </geo-field>

        <geo-unit-field
          id="geo-generalize-unit"
          v-model="settings.unit"
          :crs-hint="DEGREES_CRS_HINT"
        />

        <geo-field
          id="geo-generalize-keep"
          label="Small parts"
          hint="Without this, a polygon, part or hole up to about twice the distance across disappears."
        >
          <el-checkbox
            id="geo-generalize-keep"
            v-model="settings.keep_small_parts"
            label="Keep small parts"
            size="small"
          />
        </geo-field>
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field id="geo-generalize-output" label="Output column">
          <el-input id="geo-generalize-output" v-model="settings.output_column_name" size="small" />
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
  GeoGeneralizeInput,
  NodeData,
  NodeGeoGeneralize,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import GeoUnitField from "../geoShared/GeoUnitField.vue";
import {
  DEFAULT_UNIT,
  DEGREES_CRS_HINT,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
} from "../geoShared/geo";

const createSettings = (): GeoGeneralizeInput => ({
  geometry_column: "",
  distance: 100,
  unit: DEFAULT_UNIT,
  keep_small_parts: false,
  output_column_name: "generalized",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoGeneralize = ref<NodeGeoGeneralize | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoGeneralizeInput>(
  () => nodeGeoGeneralize.value?.geo_generalize_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoGeneralize,
  onBeforeSave: () => {
    if (!nodeGeoGeneralize.value) return false;
    const input = nodeGeoGeneralize.value.geo_generalize_input;
    const error =
      missingSettingsError("Generalize", {
        "a geometry column": input.geometry_column,
        "a distance": input.distance,
        "an output column name": input.output_column_name,
      }) ?? (input.distance > 0 ? null : "Generalize needs a distance above 0.");
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoGeneralize.value = nodeData.value.setting_input as NodeGeoGeneralize;
  } else {
    nodeGeoGeneralize.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_generalize_input: {
        ...createSettings(),
        geometry_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
