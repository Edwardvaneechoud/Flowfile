<script setup lang="ts">
// What every holder of the assistant shows under its header: the Fix and Paste cards over the chat,
// whose sources row holds the page's chips; the holder passes dropped files to `addFiles`.
import { ref } from "vue";
import AiAssistant from "../ai/AiAssistant.vue";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import AskSources from "./AskSources.vue";
import FixRunCard from "./FixRunCard.vue";
import PasteCard from "./PasteCard.vue";
import { useAssistantChips } from "./useAssistantChips";

const props = defineProps<{
  /** Whether the assistant shows now; the page's references are checked only then. */
  open: boolean;
}>();

const aiStore = useAiStore();
const aiSettings = useAiSettingsStore();

const { chips, dropped, removeChip, fixFlowId } = useAssistantChips(() => props.open);

const sources = ref<InstanceType<typeof AskSources> | null>(null);
// The Paste card opens from its button in the sources row and shows with the other cards.
const pasteOpen = ref(false);

const addFiles = async (files: File[]): Promise<void> => {
  await sources.value?.addFiles(files);
};

defineExpose({ addFiles });
</script>

<template>
  <div class="assistant-body">
    <div class="assistant-body__cards" data-testid="assistant-dock-cards">
      <FixRunCard v-if="fixFlowId !== null" :flow-id="fixFlowId" />
      <PasteCard v-model:expanded="pasteOpen" />
    </div>
    <AiAssistant class="assistant-body__chat">
      <template #context="{ busy, profile }">
        <AskSources
          ref="sources"
          :chips="chips"
          :tables="aiStore.contextTables"
          :dropped="dropped"
          :busy="busy"
          can-add
          @remove-chip="removeChip"
          @profile="profile"
        >
          <template #links>
            <button
              v-if="!aiSettings.aiDisabled"
              type="button"
              class="assistant-link"
              :aria-expanded="pasteOpen"
              data-testid="paste-open"
              @click="pasteOpen = !pasteOpen"
            >
              Paste SQL or Python
            </button>
          </template>
        </AskSources>
      </template>
    </AiAssistant>
  </div>
</template>

<style scoped>
.assistant-body {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-height: 0;
}

.assistant-body__cards:empty {
  display: none;
}

.assistant-body__chat {
  flex: 1;
  min-height: 0;
}
</style>

<style scoped src="./assistant.css"></style>
