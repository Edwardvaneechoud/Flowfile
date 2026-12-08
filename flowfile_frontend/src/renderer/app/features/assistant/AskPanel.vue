<script setup lang="ts">
// The dock's "Ask your data" mode: a question over the catalog tables in context and the files
// dropped or picked here, "What's in this table?" for the one source there, the answer card, a
// follow-up that changes the answer shown, and the person's earlier answers.
import { computed, onMounted, ref } from "vue";
import { useRouter } from "vue-router";
import {
  AssistantApi,
  refusalText,
  type AssistantTask,
  type TaskSummary,
} from "../../api/assistant.api";
import {
  ASK_SUFFIXES,
  useAssistantAskStore,
  type AskTable,
} from "../../stores/assistant-ask-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useFlowStore } from "../../stores/flow-store";
import AnswerCard from "./AnswerCard.vue";

const props = defineProps<{ tables: AskTable[]; dropped: string[] }>();
const emit = defineEmits<{
  (e: "remove-table", key: string): void;
  (e: "opened"): void;
}>();

const askStore = useAssistantAskStore();
const settings = useAiSettingsStore();
const flowStore = useFlowStore();
const router = useRouter();

const question = ref("");
const fileInput = ref<HTMLInputElement | null>(null);
const opening = ref(false);
const listing = ref(false);
const answers = ref<TaskSummary[] | null>(null);
const listError = ref<string | null>(null);

onMounted(() => {
  if (settings.providers.length === 0) void settings.loadProviders();
});

const ready = computed(() => !settings.aiDisabled && settings.hasConfiguredProvider);
const sourceCount = computed(() => props.tables.length + askStore.files.length);
// A finished answer on the card: the next question changes it, over its own sources.
const followed = computed(() => {
  const task = askStore.task;
  if (listing.value || !task || task.kind !== "ask" || task.status !== "done") return null;
  return task.tables.length > 0 ? task : null;
});
const canAsk = computed(
  () =>
    ready.value &&
    (sourceCount.value > 0 || followed.value !== null) &&
    question.value.trim().length > 0 &&
    !askStore.waiting &&
    askStore.uploading === 0,
);

const sourcesOf = (task: AssistantTask): { files: string[]; table_ids: number[] } => ({
  files: task.tables.flatMap((t) => (t.path ? [t.path] : [])),
  table_ids: task.tables.flatMap((t) => (typeof t.table_id === "number" ? [t.table_id] : [])),
});
const status = computed(() => {
  if (askStore.sending) return "Sending…";
  const task = askStore.task;
  if (task?.status === "queued") return "Waiting to start…";
  if (task?.status === "running" && task.kind === "profile") {
    return "Counting every column and writing a summary…";
  }
  if (task?.status === "running") return "Writing a flow and running it…";
  return "";
});

// "What's in this table?" profiles the one file or table in the dock.
const oneSource = computed(() => {
  if (sourceCount.value !== 1) return null;
  const [table] = props.tables;
  if (table) return { file: null, table_id: table.id, noun: "table" };
  return { file: askStore.files[0].path, table_id: null, noun: "file" };
});
const canProfile = computed(
  () => ready.value && oneSource.value !== null && !askStore.waiting && askStore.uploading === 0,
);

const profileSource = async (): Promise<void> => {
  const source = oneSource.value;
  if (!source || !canProfile.value) return;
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

// A question a profile suggests is asked about that profile's own file or table.
const askNext = async (text: string): Promise<void> => {
  const task = askStore.task;
  if (!task || !ready.value || askStore.waiting) return;
  const { provider, model } = settings.resolveSurface("assistant_ask");
  if (!provider) return;
  listing.value = false;
  await askStore.ask({
    question: text,
    ...sourcesOf(task),
    send_values: settings.sendsData,
    provider,
    model,
  });
};

const accept = ASK_SUFFIXES.join(",");

const send = async (): Promise<void> => {
  if (!canAsk.value) return;
  const { provider, model } = settings.resolveSurface("assistant_ask");
  if (!provider) return;
  const text = question.value.trim();
  const earlier = followed.value;
  question.value = "";
  listing.value = false;
  const sources = earlier
    ? sourcesOf(earlier)
    : { files: askStore.files.map((f) => f.path), table_ids: props.tables.map((t) => t.id) };
  await askStore.ask({
    question: text,
    ...sources,
    send_values: settings.sendsData,
    provider,
    model,
    follows: earlier?.id ?? null,
  });
};

const onKeydown = (event: KeyboardEvent): void => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    void send();
  }
};

const pickFile = (): void => fileInput.value?.click();

const onPicked = async (event: Event): Promise<void> => {
  const input = event.target as HTMLInputElement;
  const picked = Array.from(input.files ?? []);
  input.value = "";
  for (const file of picked) await askStore.upload(file);
};

const openFlow = async (): Promise<void> => {
  const task = askStore.task;
  if (!task) return;
  opening.value = true;
  try {
    const flowId = await AssistantApi.openFlow(task.id);
    flowStore.setFlowId(flowId);
    await router.push({ name: "designer" });
    emit("opened");
  } catch (err) {
    askStore.error = refusalText(err, "The flow could not be opened.");
  } finally {
    opening.value = false;
  }
};

const toggleAnswers = async (): Promise<void> => {
  listing.value = !listing.value;
  if (!listing.value) return;
  listError.value = null;
  try {
    answers.value = await AssistantApi.tasks();
  } catch (err) {
    listError.value = refusalText(err, "Your answers could not be read.");
  }
};

const showAnswer = (id: string): void => {
  listing.value = false;
  void askStore.show(id);
};

const summaryOf = (row: TaskSummary): string =>
  row.sentence ?? row.message ?? (row.status === "done" ? "No answer." : "Not finished.");

const openSettings = (): void => {
  void router.push({ name: "ai", query: { tab: "providers" } });
};
</script>

<template>
  <section class="ask-panel" data-testid="ask-panel">
    <div class="ask-panel__sources" data-testid="ask-sources">
      <span class="ask-panel__sources-title">Asking about</span>
      <span
        v-for="table in tables"
        :key="table.key"
        class="ask-panel__chip"
        data-testid="ask-source"
      >
        <span class="material-icons" aria-hidden="true">table_chart</span>
        <span class="ask-panel__chip-label">{{ table.label }}</span>
        <button
          type="button"
          class="ask-panel__chip-remove"
          :aria-label="`Remove ${table.label}`"
          @click="emit('remove-table', table.key)"
        >
          <span class="material-icons" aria-hidden="true">close</span>
        </button>
      </span>
      <span
        v-for="file in askStore.files"
        :key="file.path"
        class="ask-panel__chip"
        data-testid="ask-source"
      >
        <span class="material-icons" aria-hidden="true">description</span>
        <span class="ask-panel__chip-label" :title="file.path">{{ file.name }}</span>
        <button
          type="button"
          class="ask-panel__chip-remove"
          :aria-label="`Remove ${file.name}`"
          @click="askStore.removeFile(file.path)"
        >
          <span class="material-icons" aria-hidden="true">close</span>
        </button>
      </span>
      <span v-if="askStore.uploading > 0" class="ask-panel__hint">Uploading…</span>
      <button type="button" class="ask-panel__link" data-testid="ask-pick-file" @click="pickFile">
        {{ sourceCount === 0 ? "Choose a file" : "Add a file" }}
      </button>
      <input
        ref="fileInput"
        type="file"
        class="ask-panel__file-input"
        :accept="accept"
        multiple
        data-testid="ask-file-input"
        @change="onPicked"
      />
      <span v-if="oneSource" class="ask-panel__sep" aria-hidden="true">·</span>
      <button
        v-if="oneSource"
        type="button"
        class="ask-panel__link"
        :disabled="!canProfile"
        data-testid="ask-profile"
        @click="profileSource"
      >
        What's in this {{ oneSource.noun }}?
      </button>
      <p v-if="sourceCount === 0" class="ask-panel__hint ask-panel__hint--block">
        Drop a CSV, Excel or Parquet file on the assistant, or open a table in the catalog.
      </p>
      <p v-if="dropped.length > 0" class="ask-panel__hint ask-panel__hint--block">
        Left out {{ dropped.join(", ") }}: not found, or not yours to read.
      </p>
    </div>

    <div class="ask-panel__body">
      <p v-if="!ready && !settings.providersLoading" class="ask-panel__notice">
        <template v-if="settings.aiDisabled">AI is switched off on this server.</template>
        <template v-else>
          Set up a provider to ask questions.
          <button type="button" class="ask-panel__link" @click="openSettings">
            Open AI settings
          </button>
        </template>
      </p>

      <div v-if="listing" class="ask-panel__answers" data-testid="ask-answers">
        <p v-if="listError" class="ask-panel__error">{{ listError }}</p>
        <p v-else-if="answers === null" class="ask-panel__hint">Loading…</p>
        <p v-else-if="answers.length === 0" class="ask-panel__hint">No answers yet.</p>
        <button
          v-for="row in answers ?? []"
          :key="row.id"
          type="button"
          class="ask-panel__answer"
          data-testid="ask-answer-row"
          @click="showAnswer(row.id)"
        >
          <span class="ask-panel__answer-question">{{ row.question }}</span>
          <span class="ask-panel__answer-summary">{{ summaryOf(row) }}</span>
          <span
            v-if="row.verdict"
            class="material-icons ask-panel__answer-verdict"
            :aria-label="row.verdict.verdict === 'right' ? 'Marked right' : 'Marked not right'"
            >{{ row.verdict.verdict === "right" ? "thumb_up" : "thumb_down" }}</span
          >
        </button>
      </div>

      <template v-else>
        <p v-if="status" class="ask-panel__hint" data-testid="ask-status">{{ status }}</p>
        <AnswerCard
          v-if="askStore.task && !status"
          :task="askStore.task"
          :busy="opening || askStore.rerunning"
          @open="openFlow"
          @rerun="askStore.rerun"
          @judge="askStore.judge"
          @ask="askNext"
        />
      </template>
      <p v-if="askStore.error" class="ask-panel__error" data-testid="ask-error">
        {{ askStore.error }}
      </p>
    </div>

    <div class="ask-panel__composer">
      <p v-if="followed" class="ask-panel__hint" data-testid="ask-follows">
        Your next question changes the answer above.
        <button
          type="button"
          class="ask-panel__link"
          data-testid="ask-new-question"
          @click="askStore.clear()"
        >
          New question
        </button>
      </p>
      <textarea
        v-model="question"
        class="ask-panel__question"
        rows="2"
        maxlength="2000"
        :placeholder="
          followed ? 'Change the answer, such as “now by month”' : 'Ask a question about this data'
        "
        aria-label="Your question"
        data-testid="ask-question"
        @keydown="onKeydown"
      ></textarea>
      <div class="ask-panel__composer-row">
        <button
          type="button"
          class="ask-panel__link"
          :aria-pressed="listing"
          data-testid="ask-my-answers"
          @click="toggleAnswers"
        >
          {{ listing ? "Back to the answer" : "My answers" }}
        </button>
        <button
          type="button"
          class="ask-panel__send"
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

<style scoped>
.ask-panel {
  display: flex;
  flex-direction: column;
  min-height: 0;
}

.ask-panel__sources {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
}

.ask-panel__sources-title {
  color: var(--color-text-secondary);
}

.ask-panel__chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  max-width: 100%;
  padding: 1px 2px 1px var(--spacing-1);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
}

.ask-panel__chip .material-icons {
  font-size: 14px;
  color: var(--color-text-tertiary);
}

.ask-panel__chip-label {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ask-panel__chip-remove {
  display: inline-flex;
  align-items: center;
  padding: 0;
  border: none;
  background: transparent;
  cursor: pointer;
}

.ask-panel__chip-remove:hover .material-icons,
.ask-panel__chip-remove:focus-visible .material-icons {
  color: var(--color-text-primary);
}

.ask-panel__file-input {
  display: none;
}

.ask-panel__sep {
  padding: 0 var(--spacing-1);
  color: var(--color-text-tertiary);
}

.ask-panel__hint {
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.ask-panel__hint--block {
  flex-basis: 100%;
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

.ask-panel__notice {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.ask-panel__error {
  margin: 0;
  color: var(--color-danger);
  font-size: var(--font-size-sm);
}

.ask-panel__answers {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.ask-panel__answer {
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 2px var(--spacing-2);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.ask-panel__answer:hover,
.ask-panel__answer:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.ask-panel__answer-question {
  font-size: var(--font-size-sm);
}

.ask-panel__answer-summary {
  grid-column: 1;
  overflow: hidden;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ask-panel__answer-verdict {
  grid-column: 2;
  grid-row: 1 / span 2;
  align-self: center;
  font-size: 16px;
  color: var(--color-text-tertiary);
}

.ask-panel__composer {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-2) var(--spacing-3) var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}

.ask-panel__question {
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
  resize: vertical;
}

.ask-panel__composer-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.ask-panel__send {
  padding: var(--spacing-1) var(--spacing-3);
  border: none;
  border-radius: var(--border-radius-md);
  background: var(--color-accent);
  color: var(--color-text-inverse, #fff);
  font-size: var(--font-size-sm);
  cursor: pointer;
}

.ask-panel__send:disabled {
  opacity: 0.5;
  cursor: default;
}

.ask-panel__link {
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-accent);
  font: inherit;
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.ask-panel__link:disabled {
  color: var(--color-text-tertiary);
  cursor: default;
}
</style>
