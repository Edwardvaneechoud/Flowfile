<template>
  <div v-if="dataLoaded && nodeGeoFindNearest" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeGeoFindNearest"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Geometries</div>
        <geo-field
          id="geo-find-nearest-target"
          v-model="settings.target_column"
          label="Target geometry"
          :options="targetColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="From the first input: the rows to find neighbours for."
        />

        <geo-field
          id="geo-find-nearest-universe"
          v-model="settings.universe_column"
          label="Universe geometry"
          :options="universeColumns"
          :empty-hint="NO_GEOMETRY_HINT"
          hint="From the second input. Both columns must be in the same coordinate system."
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Matches</div>
        <geo-field
          id="geo-find-nearest-matches"
          label="Number of matches"
          hint="How many of the nearest universe rows to keep per target row."
        >
          <el-input-number
            id="geo-find-nearest-matches"
            v-model="settings.number_of_matches"
            :min="1"
            :precision="0"
            :step="1"
            size="small"
            controls-position="right"
          />
        </geo-field>

        <geo-field
          id="geo-find-nearest-max-distance"
          label="Maximum distance"
          optional
          hint="Target rows with nothing in reach go to the second output."
        >
          <el-input-number
            id="geo-find-nearest-max-distance"
            v-model="settings.max_distance"
            :min="0"
            size="small"
            controls-position="right"
            placeholder="No limit"
          />
        </geo-field>

        <geo-unit-field
          id="geo-find-nearest-unit"
          v-model="settings.unit"
          note="For the maximum distance and the distance column."
        />
      </div>

      <div class="listbox-wrapper">
        <div class="listbox-subtitle">Output</div>
        <geo-field id="geo-find-nearest-distance-name" label="Distance column">
          <el-input
            id="geo-find-nearest-distance-name"
            v-model="settings.distance_column_name"
            size="small"
          />
        </geo-field>

        <geo-field id="geo-find-nearest-rank-name" label="Rank column" hint="1 is the nearest.">
          <el-input
            id="geo-find-nearest-rank-name"
            v-model="settings.rank_column_name"
            size="small"
          />
        </geo-field>
      </div>

      <div class="info-banner">
        The first output holds the matches: the target's columns, then the universe's, with
        <code>_right</code> added to a name the target already has, then the distance and the rank.
        The second output holds the target rows without a match.
      </div>

      <div class="info-banner">
        Every target row is compared with every universe row, which is slow for two large inputs.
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
  GeoFindNearestInput,
  NodeData,
  NodeGeoFindNearest,
} from "../../../../../types/node.types";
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

const createSettings = (): GeoFindNearestInput => ({
  target_column: "",
  universe_column: "",
  number_of_matches: 1,
  max_distance: null,
  unit: DEFAULT_UNIT,
  distance_column_name: "distance",
  rank_column_name: "nearest_rank",
});

const nodeStore = useNodeStore();
const dataLoaded = ref(false);
const nodeGeoFindNearest = ref<NodeGeoFindNearest | null>(null);
const nodeData = ref<NodeData | null>(null);

const settings = computed<GeoFindNearestInput>(
  () => nodeGeoFindNearest.value?.geo_find_nearest_input ?? createSettings(),
);
const targetColumns = computed(() => geometryOptions(nodeData.value?.main_input));
const universeColumns = computed(() => geometryOptions(nodeData.value?.right_input));

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeGeoFindNearest,
  onBeforeSave: () => {
    if (!nodeGeoFindNearest.value) return false;
    const input = nodeGeoFindNearest.value.geo_find_nearest_input;
    const error =
      missingSettingsError("Find nearest", {
        "a target geometry": input.target_column,
        "a universe geometry": input.universe_column,
        "a number of matches": input.number_of_matches,
        "a distance column name": input.distance_column_name,
        "a rank column name": input.rank_column_name,
      }) ??
      (input.distance_column_name === input.rank_column_name
        ? "The distance and rank columns need different names."
        : null);
    if (!error) return true;
    ElMessage.warning({ message: error, showClose: true });
    return false;
  },
});

const loadNodeData = async (nodeId: number) => {
  nodeData.value = await nodeStore.getNodeData(nodeId, false);
  if (nodeData.value?.setting_input?.is_setup) {
    nodeGeoFindNearest.value = nodeData.value.setting_input as NodeGeoFindNearest;
  } else {
    nodeGeoFindNearest.value = {
      ...createNodeBase(Number(nodeStore.flow_id), Number(nodeStore.node_id ?? nodeId)),
      depending_on_ids: [],
      geo_find_nearest_input: {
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
