<script setup lang="ts">
// Right and Not right on an assistant task, the one control every card shows.
import type { Verdict } from "../../api/assistant.api";

defineProps<{ verdict: Verdict | null; testid: string }>();
const emit = defineEmits<{ (e: "judge", verdict: Verdict): void }>();

const THUMBS: { value: Verdict; label: string; icon: string; suffix: string }[] = [
  { value: "right", label: "Right", icon: "thumb_up", suffix: "right" },
  { value: "not_right", label: "Not right", icon: "thumb_down", suffix: "not-right" },
];
</script>

<template>
  <span class="verdict-thumbs">
    <button
      v-for="thumb in THUMBS"
      :key="thumb.value"
      type="button"
      class="btn btn-ghost btn-icon btn-sm verdict-thumbs__thumb"
      :class="{ 'is-on': verdict === thumb.value }"
      :aria-label="thumb.label"
      :title="thumb.label"
      :aria-pressed="verdict === thumb.value"
      :data-testid="`${testid}-${thumb.suffix}`"
      @click="emit('judge', thumb.value)"
    >
      <span class="material-icons" aria-hidden="true">{{ thumb.icon }}</span>
    </button>
  </span>
</template>

<style scoped>
.verdict-thumbs {
  display: inline-flex;
  gap: var(--spacing-1);
}

.verdict-thumbs__thumb .material-icons {
  font-size: 16px;
}

.verdict-thumbs__thumb.is-on {
  border-color: var(--color-border-primary);
  color: var(--color-accent);
}
</style>
