<template>
  <img :src="url" alt="" :width="size" :height="size" class="node-icon" />
</template>

<script setup lang="ts">
import { useNodeIconUrl } from "@/composables/useCustomNodeIcon";

const props = defineProps<{ icon?: string | null; size: number }>();
const url = useNodeIconUrl(() => props.icon);
</script>

<style scoped>
/* Uploaded artwork keeps its own proportions inside the square slot. */
.node-icon {
  flex-shrink: 0;
  object-fit: contain;
}
</style>
