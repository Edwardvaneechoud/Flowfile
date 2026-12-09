<script setup lang="ts">
// The dock's "Ask your data" mode: a question over the catalog tables in context, the tables picked
// here and the files dropped or chosen here, "What's in this table?" for the one source there, the
// answer card, a follow-up that changes the answer shown, the answer checked before when it is run
// again, and the person's earlier answers, each of which can be forgotten.
import { computed, onMounted, ref } from "vue";
import { useRouter } from "vue-router";
import { forgetRecord } from "../../api/ai.api";
import {
  AssistantApi,
  type AssistantTask,
  type TaskSummary,
  type Verdict,
} from "../../api/assistant.api";
import {
  ASK_MAX_SOURCES,
  ASK_SUFFIXES,
  askTablesWith,
  useAssistantAskStore,
  type AskTable,
} from "../../stores/assistant-ask-store";
import { failureLine } from "../../stores/assistant-requests";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useFlowStore } from "../../stores/flow-store";
import AiNotSetUp from "../ai/frame/AiNotSetUp.vue";
import AnswerCard from "./AnswerCard.vue";
import AskTablePicker from "./AskTablePicker.vue";
import ContextChip from "./ContextChip.vue";
import { droppedText } from "./contextCheck";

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
  void settings.ensureLoaded();
});

const ready = computed(() => settings.aiUsable);
// The page's own tables, then the ones picked here.
const tables = computed(() => askTablesWith(props.tables, askStore.pickedTables));
const sourceCount = computed(() => tables.value.length + askStore.files.length);
const picking = ref(false);

// The short name on the chip, the full path on hover; the full path where two chips share a name.
const shortName = (label: string): string => label.split(".").pop() || label;
const chipName = (table: AskTable): string =>
  tables.value.filter((t) => shortName(t.label) === shortName(table.label)).length > 1
    ? table.label
    : shortName(table.label);

const removeTable = (table: AskTable): void => {
  if (props.tables.some((t) => t.key === table.key)) emit("remove-table", table.key);
  else askStore.removeTable(table.key);
};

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
  const [table] = tables.value;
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
  const sources = earlier ? sourcesOf(earlier) : askStore.sourcesWith(props.tables);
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

const openFlow = async (task: AssistantTask): Promise<void> => {
  opening.value = true;
  try {
    const flowId = await AssistantApi.openFlow(task.id);
    flowStore.setFlowId(flowId);
    await router.push({ name: "designer" });
    emit("opened");
  } catch (err) {
    askStore.error = failureLine(err, "The flow could not be opened.");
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
    listError.value = failureLine(err, "Your answers could not be read.");
    if (listError.value === null) listing.value = false;
  }
};

const showAnswer = (id: string): void => {
  listing.value = false;
  void askStore.show(id);
};

const onJudged = (id: string, verdict: Verdict | null, note: string | null): void => {
  askStore.judged(id, verdict, note);
};

const forgetting = ref(false);

// Forgotten for good: the card or the row goes once core has deleted the answer.
const forget = async (id: string): Promise<void> => {
  forgetting.value = true;
  try {
    await forgetRecord(id);
    askStore.forgot(id);
    if (answers.value) answers.value = answers.value.filter((row) => row.id !== id);
  } catch (err) {
    askStore.error = failureLine(err, "The answer could not be forgotten.");
  } finally {
    forgetting.value = false;
  }
};

const summaryOf = (row: TaskSummary): string =>
  row.sentence ?? row.message ?? (row.status === "done" ? "No answer." : "Not finished.");
</script>

<template>
  <section class="ask-panel" data-testid="ask-panel">
    <div class="ask-panel__sources" data-testid="ask-sources">
      <span class="ask-panel__sources-title">Asking about</span>
      <ContextChip
        v-for="table in tables"
        :key="table.key"
        :label="chipName(table)"
        :title="table.label"
        icon="fa-table"
        data-testid="ask-source"
        @remove="removeTable(table)"
      />
      <ContextChip
        v-for="file in askStore.files"
        :key="file.path"
        :label="file.name"
        :title="file.path"
        icon="fa-file-lines"
        data-testid="ask-source"
        @remove="askStore.removeFile(file.path)"
      />
      <span v-if="askStore.uploading > 0" class="assistant-hint">Uploading…</span>
      <div class="ask-panel__links">
        <button type="button" class="assistant-link" data-testid="ask-pick-file" @click="pickFile">
          {{ sourceCount === 0 ? "Choose a file" : "Add a file" }}
        </button>
        <button
          type="button"
          class="assistant-link"
          :aria-expanded="picking"
          data-testid="ask-pick-table"
          @click="picking = !picking"
        >
          Add a table
        </button>
        <button
          v-if="oneSource"
          type="button"
          class="assistant-link"
          :disabled="!canProfile"
          data-testid="ask-profile"
          @click="profileSource"
        >
          What's in this {{ oneSource.noun }}?
        </button>
      </div>
      <input
        ref="fileInput"
        type="file"
        class="ask-panel__file-input"
        :accept="accept"
        multiple
        data-testid="ask-file-input"
        @change="onPicked"
      />
      <AskTablePicker
        v-if="picking"
        :taken-ids="tables.map((t) => t.id)"
        :full="sourceCount >= ASK_MAX_SOURCES"
        :max-sources="ASK_MAX_SOURCES"
        @pick="askStore.addTable"
        @close="picking = false"
      />
      <p v-if="sourceCount === 0 && !picking" class="assistant-hint ask-panel__block">
        Drop a CSV, Excel or Parquet file on the assistant, or add a catalog table.
      </p>
      <p v-if="dropped.length > 0" class="assistant-hint ask-panel__block">
        {{ droppedText(dropped) }}
      </p>
    </div>

    <div class="ask-panel__body">
      <AiNotSetUp v-if="!ready && !settings.providersLoading" />

      <div v-if="listing" class="ask-panel__answers" data-testid="ask-answers">
        <p v-if="listError" class="assistant-error">{{ listError }}</p>
        <p v-else-if="answers === null" class="assistant-status">Loading…</p>
        <p v-else-if="answers.length === 0" class="assistant-status">No answers yet.</p>
        <div v-for="row in answers ?? []" :key="row.id" class="ask-panel__answer-line">
          <button
            type="button"
            class="ask-panel__answer"
            data-testid="ask-answer-row"
            @click="showAnswer(row.id)"
          >
            <span class="ask-panel__answer-question">{{ row.question }}</span>
            <span class="ask-panel__answer-summary">{{ summaryOf(row) }}</span>
            <i
              v-if="row.verdict"
              :class="[
                'fa-solid',
                row.verdict.verdict === 'right' ? 'fa-thumbs-up' : 'fa-thumbs-down',
                'ask-panel__answer-verdict',
              ]"
              :aria-label="row.verdict.verdict === 'right' ? 'Marked right' : 'Marked not right'"
            ></i>
          </button>
          <button
            type="button"
            class="assistant-link ask-panel__forget"
            :disabled="forgetting"
            data-testid="ask-answer-forget"
            @click="forget(row.id)"
          >
            Forget this
          </button>
        </div>
      </div>

      <template v-else>
        <p v-if="status" class="assistant-status" data-testid="ask-status">{{ status }}</p>
        <AnswerCard
          v-if="askStore.task && !status"
          :task="askStore.task"
          :busy="opening || askStore.rerunning || forgetting"
          @open="askStore.task && openFlow(askStore.task)"
          @rerun="askStore.rerun"
          @judged="(verdict, note) => askStore.task && onJudged(askStore.task.id, verdict, note)"
          @ask="askNext"
          @rerun-checked="askStore.rerunChecked"
          @forget="askStore.task && forget(askStore.task.id)"
        />
        <AnswerCard
          v-if="askStore.checked && !status"
          :task="askStore.checked"
          :busy="opening || askStore.rerunning || forgetting"
          data-testid="ask-checked-card"
          @open="askStore.checked && openFlow(askStore.checked)"
          @rerun="askStore.checked && askStore.rerunChecked(askStore.checked.id)"
          @judged="
            (verdict, note) => askStore.checked && onJudged(askStore.checked.id, verdict, note)
          "
          @forget="askStore.checked && forget(askStore.checked.id)"
        />
      </template>
      <p v-if="askStore.error" class="assistant-error" data-testid="ask-error">
        {{ askStore.error }}
      </p>
    </div>

    <div class="ask-panel__composer">
      <p v-if="followed" class="assistant-hint" data-testid="ask-follows">
        Your next question changes the answer above.
        <button
          type="button"
          class="assistant-link"
          data-testid="ask-new-question"
          @click="askStore.clear()"
        >
          New question
        </button>
      </p>
      <textarea
        v-model="question"
        class="assistant-field ask-panel__question"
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
          class="assistant-link"
          :aria-pressed="listing"
          data-testid="ask-my-answers"
          @click="toggleAnswers"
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
  font-size: var(--font-size-xs);
}

.ask-panel__file-input {
  display: none;
}

.ask-panel__links {
  display: flex;
  flex-basis: 100%;
  flex-wrap: wrap;
  gap: var(--spacing-1) var(--spacing-3);
}

.ask-panel__block {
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

.ask-panel__answers {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.ask-panel__answer-line {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.ask-panel__forget {
  flex-shrink: 0;
  font-size: var(--font-size-xs);
  white-space: nowrap;
}

.ask-panel__answer {
  flex: 1;
  min-width: 0;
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
  font-size: var(--font-size-sm);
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
  resize: vertical;
}

.ask-panel__composer-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: var(--font-size-xs);
}
</style>
