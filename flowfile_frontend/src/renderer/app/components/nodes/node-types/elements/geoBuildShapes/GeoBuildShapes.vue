<template>
  <div v-if="dataLoaded && nodeGeoBuildShapes" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoBuildShapes"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Shape</div>
        <geo-field
          id="geo-build-shapes-point"
          v-model="settings.point_column"
          label="Point column"
          :options="geometryColumns"
          :empty-hint="NO_GEOMETRY_HINT"
        />

        <geo-field
          id="geo-build-shapes-shape"
          v-model="settings.shape"
          label="Shape"
          placeholder="Select a shape"
          :options="SHAPE_OPTIONS"
          :hint="optionHint(SHAPE_OPTIONS, settings.shape)"
        />

        <geo-field
          v-if="needsOrder"
          id="geo-build-shapes-order"
          v-model="settings.order_column"
          label="Order column"
          :options="valueColumns"
          hint="The points are joined from its lowest value to its highest."
        />

        <geo-field
          id="geo-build-shapes-groups"
          label="Group columns"
          optional
          hint="One shape per combination of values. Without a group column, all rows make one shape."
        >
          <el-select
            id="geo-build-shapes-groups"
            v-model="settings.group_columns"
            multiple
            filterable
            clearable
            placeholder="Select columns"
            size="small"
          >
            <el-option
              v-for="option in valueColumns"
              :key="option.value"
              :label="option.value"
              :value="option.value"
            />
          </el-select>
        </geo-field>
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field
          id="geo-build-shapes-output"
          label="Output column"
          hint="The result has the group columns and this column only. A group with too few points for the shape gets no shape."
        >
          <el-input
            id="geo-build-shapes-output"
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
  GeoBuildShapesInput,
  NodeData,
  NodeGeoBuildShapes,
} from "../../../../../types/node.types";
import GeoField from "../geoShared/GeoField.vue";
import {
  NO_GEOMETRY_HINT,
  SHAPE_OPTIONS,
  createNodeBase,
  geometryOptions,
  missingSettingsError,
  onlyGeometryColumn,
  optionHint,
  valueOptions,
} from "../geoShared/geo";

const createSettings = (): GeoBuildShapesInput => ({
  point_column: "",
  shape: "convex_hull",
  group_columns: [],
  order_column: null,
  output_column_name: "shape",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoBuildShapes = ref<NodeGeoBuildShapes | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoBuildShapesInput>(
  () => nodeGeoBuildShapes.value?.geo_build_shapes_input ?? createSettings(),
);
const geometryColumns = computed(() => geometryOptions(nodeData.value?.main_input));
const valueColumns = computed(() => valueOptions(nodeData.value?.main_input));
const needsOrder = computed(() => settings.value.shape !== "convex_hull");

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoBuildShapes,
  onBeforeSave: () => {
    if (!nodeGeoBuildShapes.value) return false;
    const input = nodeGeoBuildShapes.value.geo_build_shapes_input;
    if (!needsOrder.value) input.order_column = null;
    const error =
      missingSettingsError("Build shapes", {
        "a point column": input.point_column,
        ...(needsOrder.value && { "an order column": input.order_column }),
        "an output column name": input.output_column_name,
      }) ??
      (input.group_columns.includes(input.output_column_name)
        ? `The output column needs another name: "${input.output_column_name}" is a group column.`
        : null);
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoBuildShapes.value = nodeData.value.setting_input as NodeGeoBuildShapes;
  } else {
    nodeGeoBuildShapes.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_id: nodeData.value?.main_input?.node_id,
      geo_build_shapes_input: {
        ...createSettings(),
        point_column: onlyGeometryColumn(nodeData.value?.main_input),
      },
    };
  }
  dataLoaded.value = true;
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>
