<script setup lang="ts">
// The one notice for "AI is not set up" (or turned off), with the way to Settings, AI and the on-device offer.
import { computed, defineAsyncComponent } from "vue";
import { useRouter } from "vue-router";
import { useAiSettingsStore } from "../../../stores/ai-settings-store";
import { AI_OFF_TEXT, NOT_SET_UP_TEXT } from "./aiError";

const props = defineProps<{
  /** Core said the on-device model can be installed here. */
  localAvailable?: boolean;
  /** One line and links, for a popover; no install card. */
  compact?: boolean;
}>();
const emit = defineEmits<{ (e: "installed"): void }>();

// Loaded only when offered, so a surface that imports the notice does not load the install code.
const LocalModelSetupCard = defineAsyncComponent(
  () => import("../../../components/ai/LocalModelSetupCard.vue"),
);

const settings = useAiSettingsStore();
const router = useRouter();

const offerLocal = computed(
  () => !settings.aiDisabled && (props.localAvailable === true || settings.canSetupLocal),
);

const openSettings = (): void => {
  void router?.push({ name: "ai", query: { tab: "providers" } });
};

const onInstalled = (): void => {
  void settings.loadProviders();
  emit("installed");
};
</script>

<template>
  <div class="ai-not-set-up" :class="{ 'is-compact': compact }" data-testid="ai-not-set-up">
    <p class="ai-not-set-up__text" role="status">
      {{ settings.aiDisabled ? AI_OFF_TEXT : NOT_SET_UP_TEXT }}
    </p>
    <p v-if="!settings.aiDisabled" class="ai-not-set-up__links">
      <button
        type="button"
        class="ai-not-set-up__link"
        data-testid="ai-not-set-up-settings"
        @click="openSettings"
      >
        Open AI settings
      </button>
      <template v-if="compact && offerLocal">
        <span aria-hidden="true">·</span>
        <button type="button" class="ai-not-set-up__link" @click="openSettings">
          Set up On-device AI
        </button>
      </template>
    </p>
    <LocalModelSetupCard
      v-if="!compact && offerLocal"
      title="Or run AI on this computer: nothing leaves it"
      @installed="onInstalled"
      @open-settings="openSettings"
    />
  </div>
</template>

<style scoped>
.ai-not-set-up {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.ai-not-set-up.is-compact {
  gap: var(--spacing-1);
  font-size: var(--font-size-xs);
}

.ai-not-set-up__text,
.ai-not-set-up__links {
  margin: 0;
}

.ai-not-set-up__links {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
}

.ai-not-set-up__link {
  padding: 0;
  border: none;
  background: none;
  color: var(--color-accent);
  font: inherit;
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.ai-not-set-up__link:hover,
.ai-not-set-up__link:focus-visible {
  text-decoration: underline;
  outline: none;
}
</style>
