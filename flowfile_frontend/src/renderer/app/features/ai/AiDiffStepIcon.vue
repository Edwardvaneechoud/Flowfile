<script setup lang="ts">
// A step's icon in a review row: its node type's image, or a plain glyph for a row with none.
import { useNodeIconUrl } from "../../composables/useCustomNodeIcon";

const props = defineProps<{
  /** The node template's image name; null draws the glyph. */
  image?: string | null;
  /** A Font Awesome class for a row that is not a node, such as "fa-link". */
  glyph?: string;
}>();

const iconUrl = useNodeIconUrl(() => props.image);
</script>

<template>
  <span class="ai-diff-step-icon" aria-hidden="true">
    <img v-if="image" :src="iconUrl" alt="" class="ai-diff-step-icon__img" />
    <i v-else class="fa-solid" :class="glyph ?? 'fa-cube'"></i>
  </span>
</template>

<style scoped>
.ai-diff-step-icon {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 24px;
  height: 24px;
  border-radius: 6px;
  background-color: var(--color-background-secondary, #f6f8fa);
  color: var(--color-text-muted, #6a737d);
  font-size: 11px;
}

.ai-diff-step-icon__img {
  width: 18px;
  height: 18px;
  object-fit: contain;
}
</style>
