<template>
  <geo-field
    :id="id"
    v-model="unit"
    label="Unit"
    placeholder="Select a unit"
    :options="UNIT_OPTIONS"
    :hint="hint"
  />
</template>

<script lang="ts" setup>
import { computed } from "vue";
import type { SpatialUnit } from "../../../../../types/node.types";
import GeoField from "./GeoField.vue";
import { UNIT_OPTIONS } from "./geo";

const props = withDefaults(
  defineProps<{
    id: string;
    /** What the unit applies to, when the node has more than one thing to measure. */
    note?: string;
    /** What coordinate system units mean for this node. */
    crsHint?: string;
  }>(),
  {
    note: "",
    crsHint:
      "Measured flat, in the units of the column's own system. Not for longitude and latitude.",
  },
);

const unit = defineModel<SpatialUnit>({ required: true });

const hint = computed(() => {
  const measured =
    unit.value === "crs"
      ? props.crsHint
      : "Measured over the ground. The column has to name its coordinate system.";
  return props.note ? `${props.note} ${measured}` : measured;
});
</script>
