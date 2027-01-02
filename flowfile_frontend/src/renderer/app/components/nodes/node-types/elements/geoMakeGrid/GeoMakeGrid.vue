<template>
  <div v-if="dataLoaded && nodeGeoMakeGrid" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoMakeGrid"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Grid</div>
        <geo-field
          id="geo-make-grid-geometry"
          v-model="settings.geometry_column"
          label="Geometry column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />

        <geo-field
          id="geo-make-grid-size"
          label="Cell size"
          hint="The length of a side of the square cells. A run makes at most 1,000,000 cells."
        >
          <el-input-number
            id="geo-make-grid-size"
            v-model="settings.cell_size"
            :min="0"
            size="small"
            controls-position="right"
          />
        </geo-field>

        <geo-unit-field
          id="geo-make-grid-unit"
          v-model="settings.unit"
          :crs-hint="DEGREES_CRS_HINT"
        />

        <geo-field
          id="geo-make-grid-coverage"
          v-model="coverage"
          label="Coverage"
          placeholder="Select what a grid covers"
          :options="COVERAGE_OPTIONS"
          :hint="optionHint(COVERAGE_OPTIONS, coverage)"
        />

        <geo-field
          v-if="settings.per_shape"
          id="geo-make-grid-clip"
          label="Edges"
          hint="Cuts the cells along the edge of the shape. For polygons only."
        >
          <el-checkbox
            id="geo-make-grid-clip"
            v-model="settings.clip"
            label="Clip cells to the shape"
            size="small"
          />
        </geo-field>
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field
          id="geo-make-grid-name"
          label="Cell name column"
          hint="Names a cell by its column and row, counted from the north-west: Grid1_1."
        >
          <el-input id="geo-make-grid-name" v-model="settings.name_column_name" size="small" />
        </geo-field>

        <geo-field id="geo-make-grid-output" label="Cell column" :hint="rowsHint">
          <el-input id="geo-make-grid-output" v-model="settings.output_column_name" size="small" />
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
import type { GeoMakeGridInput, NodeData, NodeGeoMakeGrid } from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import GeoUnitField from "../geoShared/GeoUnitField.vue";
import {
  COVERAGE_OPTIONS,
  DEGREES_CRS_HINT,
  NO_GEOMETRY_HINT,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
  optionHint,
} from "../geoShared/geo";

const createSettings = (): GeoMakeGridInput => ({
  geometry_column: "",
  cell_size: 1,
  unit: "kilometers",
  per_shape: false,
  clip: false,
  name_column_name: "grid_name",
  output_column_name: "grid",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoMakeGrid = ref<NodeGeoMakeGrid | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoMakeGridInput>(
  () => nodeGeoMakeGrid.value?.geo_make_grid_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));
const coverage = computed({
  get: () => (settings.value.per_shape ? "each" : "all"),
  set: (value: string) => {
    settings.value.per_shape = value === "each";
  },
});
const rowsHint = computed(() =>
  settings.value.per_shape
    ? "The result repeats every input row once per cell."
    : "The result has one row per cell, with these two columns only.",
);

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoMakeGrid,
  onBeforeSave: () => {
    if (!nodeGeoMakeGrid.value) return false;
    const input = nodeGeoMakeGrid.value.geo_make_grid_input;
    input.clip = input.per_shape && input.clip;
    const error =
      missingSettingsError("Make grid", {
        "a geometry column": input.geometry_column,
        "a cell size": input.cell_size,
        "a cell name column": input.name_column_name,
        "a cell column": input.output_column_name,
      }) ??
      (input.cell_size > 0 ? null : "Make grid needs a cell size above 0.") ??
      (input.name_column_name === input.output_column_name
        ? "The cell name and cell columns need different names."
        : null);
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoMakeGrid.value = nodeData.value.setting_input as NodeGeoMakeGrid;
  } else {
    nodeGeoMakeGrid.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_make_grid_input: {
        ...createSettings(),
        geometry_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
