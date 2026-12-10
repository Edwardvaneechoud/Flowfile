<script setup lang="ts">
// What a reply was given, as the pills of the row above the box (without the remove button), each
// table's columns as smaller pills, then a few words on what of them went.
import { computed } from "vue";
import ContextChip from "../../assistant/ContextChip.vue";
import { sentPills, type Sent } from "./sentLine";

const props = defineProps<{ sent: Sent }>();

const shown = computed(() => sentPills(props.sent));
</script>

<template>
  <div class="sent-pills" data-testid="ai-frame-sent">
    <p v-if="shown.looked" class="sent-pills__line" data-testid="sent-looked">
      {{ shown.looked }}
    </p>
    <div v-if="shown.pills.length > 0" class="sent-pills__row">
      <template v-for="pill in shown.pills" :key="pill.key">
        <ContextChip
          :label="pill.label"
          :title="pill.title"
          :icon="pill.icon"
          :mark="pill.mark"
          :removable="false"
          data-testid="sent-pill"
        />
        <ContextChip
          v-for="column in pill.columns"
          :key="`${pill.key}:${column}`"
          :label="column"
          :removable="false"
          small
          data-testid="sent-column"
        />
        <span v-if="pill.more > 0" class="sent-pills__more" data-testid="sent-more"
          >+{{ pill.more }} more</span
        >
      </template>
    </div>
    <span v-if="shown.words" class="sent-pills__words" data-testid="sent-words">{{
      shown.words
    }}</span>
  </div>
</template>

<style scoped>
.sent-pills {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.sent-pills__row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
}

.sent-pills__line {
  margin: 0;
}

.sent-pills__more,
.sent-pills__words {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
</style>
