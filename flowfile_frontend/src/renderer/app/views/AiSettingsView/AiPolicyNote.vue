<template>
  <div
    class="info-box ai-policy-note"
    :class="{ 'ai-policy-note--warning': warns }"
    data-testid="ai-policy-note"
  >
    <i
      :class="warns ? 'fa-solid fa-triangle-exclamation' : 'fa-solid fa-circle-info'"
      aria-hidden="true"
    ></i>
    <div class="info-body">
      <p>
        <strong>{{ note?.title ?? `AI on this server is set by ${setBy}` }}</strong>
      </p>
      <p v-if="note">{{ note.note }}</p>
      <div v-if="note?.link || (warns && $slots.default)" class="info-actions">
        <a
          v-if="note?.link"
          class="btn btn-secondary"
          :href="note.link.url"
          target="_blank"
          rel="noopener"
          :aria-label="`${note.link.label} (opens in a new tab)`"
        >
          <i class="fa-solid fa-arrow-up-right-from-square" aria-hidden="true"></i>
          <span>{{ note.link.label }}</span>
        </a>
        <slot v-if="warns"></slot>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
// What the server's extension says about the policy it set; the slot leads to the step a warning asks for.
import { computed } from "vue";
import type { AiPolicyNote } from "./aiProviderTypes";

const props = defineProps<{ setBy: string; note: AiPolicyNote | null }>();

const warns = computed(() => props.note?.tone === "warning");
</script>

<style scoped>
.ai-policy-note strong {
  font-weight: var(--font-weight-semibold);
}

.ai-policy-note .info-actions {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-2);
  margin-bottom: 0;
}

/* The link is a button: the app's a:hover colour cannot be read on it. */
.ai-policy-note .btn {
  color: var(--color-text-primary);
  text-decoration: none;
}

/* A button's icon keeps the button's size and colour inside the box. */
.ai-policy-note .info-actions :deep(i) {
  margin-top: 0;
  color: inherit;
  font-size: inherit;
}

/* One class more than the Server tab's scoped .info-box, which loads later. */
.info-box.ai-policy-note.ai-policy-note--warning {
  border-left-color: var(--color-warning);
}

.info-box.ai-policy-note.ai-policy-note--warning > i {
  color: var(--color-warning);
}
</style>
