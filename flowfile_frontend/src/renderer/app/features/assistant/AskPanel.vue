<script setup lang="ts">
// The dock's "Ask your data" mode: a question over the catalog tables in context, the tables picked
// here and the files dropped or chosen here, or with none of them over a table the assistant finds,
// "What's in this table?" for the one source there, the answer card, a follow-up that changes the
// answer shown, the answer checked before when it is run again, and the person's earlier answers,
// each of which can be forgotten.
import { computed, onMounted, ref } from "vue";
import type { AskBody, ProfileBody } from "../../api/assistant.api";
import {
  followsAnswer,
  useAssistantAskStore,
  type AskTable,
} from "../../stores/assistant-ask-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import AiNotSetUp from "../ai/frame/AiNotSetUp.vue";
import AnswerCardHost from "./AnswerCardHost.vue";
import AskAnswersList from "./AskAnswersList.vue";
import AskSources from "./AskSources.vue";
import { sourcesOf } from "./answerCard";

const props = defineProps<{ tables: AskTable[]; dropped: string[] }>();
const emit = defineEmits<{
  (e: "remove-table", key: string): void;
  (e: "opened"): void;
}>();

const askStore = useAssistantAskStore();
const settings = useAiSettingsStore();

const question = ref("");
const listing = ref(false);

onMounted(() => {
  void settings.ensureLoaded();
});

const ready = computed(() => settings.aiUsable);
const sourceCount = computed(() => {
  const sources = askStore.sourcesWith(props.tables);
  return sources.files.length + sources.table_ids.length;
});

// A finished answer on the card: the next question changes it, over its own sources, while the
// sources chosen here are its own or none are.
const followed = computed(() => {
  const task = askStore.task;
  if (listing.value || !followsAnswer(task, askStore.sourcesWith(props.tables))) return null;
  return task;
});
const canAsk = computed(
  () =>
    ready.value &&
    question.value.trim().length > 0 &&
    !askStore.waiting &&
    askStore.uploading === 0,
);

// "What's in this table?" profiles the one file or table in the dock.
const profileSource = async (source: Pick<ProfileBody, "file" | "table_id">): Promise<void> => {
  const { provider, model } = settings.resolveSurface("assistant_ask");
  if (!provider) return;
  listing.value = false;
  await askStore.profile({
    file: source.file,
    table_id: source.table_id,
    send_values: settings.sendsData,
    provider,
    model,
  });
};

// A question a profile suggests, asked about that profile's own file or table.
const askNext = async (body: AskBody): Promise<void> => {
  if (!ready.value || askStore.waiting) return;
  listing.value = false;
  await askStore.ask(body);
};

const send = async (): Promise<void> => {
  if (!canAsk.value) return;
  const { provider, model } = settings.resolveSurface("assistant_ask");
  if (!provider) return;
  const text = question.value.trim();
  const earlier = followed.value;
  question.value = "";
  listing.value = false;
  const sources = earlier ? sourcesOf(earlier) : askStore.sourcesWith(props.tables);
  await askStore.ask({
    question: text,
    ...sources,
    send_values: settings.sendsData,
    provider,
    model,
    follows: earlier?.id ?? null,
    // With no file and no table chosen the assistant looks for the tables.
    find_tables: sources.files.length === 0 && sources.table_ids.length === 0,
  });
};

const onKeydown = (event: KeyboardEvent): void => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    void send();
  }
};

const showAnswer = (id: string): void => {
  listing.value = false;
  void askStore.show(id);
};
</script>

<template>
  <section class="ask-panel" data-testid="ask-panel">
    <AskSources
      :tables="tables"
      :dropped="dropped"
      :busy="askStore.waiting"
      @remove-table="(key) => emit('remove-table', key)"
      @profile="profileSource"
    />

    <div class="ask-panel__body">
      <AiNotSetUp v-if="!ready && !settings.providersLoading" />

      <AskAnswersList
        v-if="listing"
        @show="showAnswer"
        @forgot="askStore.forgot"
        @close="listing = false"
      />

      <template v-else>
        <p v-if="askStore.sending" class="assistant-status" data-testid="ask-status">Sending…</p>
        <AnswerCardHost
          v-else-if="askStore.task"
          v-model:checked="askStore.checked"
          :task="askStore.task"
          @changed="askStore.putTask"
          @forgot="askStore.forgot"
          @opened="emit('opened')"
          @ask="askNext"
        />
      </template>
      <p v-if="askStore.error" class="assistant-error" data-testid="ask-error">
        {{ askStore.error }}
      </p>
    </div>

    <div class="ask-panel__composer">
      <p v-if="followed" class="assistant-hint" data-testid="ask-follows">
        Your next question changes this answer.
        <button
          type="button"
          class="assistant-link"
          data-testid="ask-new-question"
          @click="askStore.clear()"
        >
          New question
        </button>
      </p>
      <p v-else-if="sourceCount === 0" class="assistant-hint" data-testid="ask-finds">
        No table chosen. The assistant will look for one.
      </p>
      <textarea
        v-model="question"
        class="assistant-field ask-panel__question"
        rows="2"
        maxlength="2000"
        :placeholder="
          followed
            ? 'Change the answer'
            : sourceCount === 0
              ? 'Ask about your data'
              : 'Ask about this data'
        "
        aria-label="Your question"
        data-testid="ask-question"
        @keydown="onKeydown"
      ></textarea>
      <div class="ask-panel__composer-row">
        <button
          type="button"
          class="assistant-link"
          :aria-pressed="listing"
          data-testid="ask-my-answers"
          @click="listing = !listing"
        >
          {{ listing ? "Back to the answer" : "My answers" }}
        </button>
        <button
          type="button"
          class="btn btn-sm btn-primary"
          :disabled="!canAsk"
          data-testid="ask-send"
          @click="send"
        >
          Ask
        </button>
      </div>
    </div>
  </section>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.ask-panel {
  display: flex;
  flex-direction: column;
  min-height: 0;
}

.ask-panel__body {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: var(--spacing-2);
  min-height: 0;
  padding: var(--spacing-3);
  overflow-y: auto;
}

.ask-panel__composer {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-2) var(--spacing-3) var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}

.ask-panel__question {
  resize: vertical;
}

.ask-panel__composer-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: var(--font-size-xs);
}
</style>
