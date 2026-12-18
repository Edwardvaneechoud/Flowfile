<script setup lang="ts">
// History, on the AI page: the person's answers, profiles and flow changes, newest first under day
// headings. A row opens inside History and leaves the chat as it was; only "Continue in the chat" or
// a new question from a card goes to the chat.
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from "vue";
import { listRecords, type AiVerdict, type RecordLine } from "../../api/ai.api";
import { AssistantApi, type AskBody, type AssistantTask } from "../../api/assistant.api";
import { ANSWER_GONE } from "../../stores/ai-store";
import { GIVE_UP_MS, TAKING_LONG, useAssistantAskStore } from "../../stores/assistant-ask-store";
import { failureLine } from "../../stores/assistant-requests";
import { useAssistantBusy } from "./assistantBusy";
import { deliverToAssistant } from "./assistantDelivery";
import AnswerCardHost from "./AnswerCardHost.vue";
import HistoryChange from "./HistoryChange.vue";
import {
  FILTER_LABELS,
  KEPT_LINE,
  byDay,
  filterInForce,
  filtersShown,
  isAnswerKind,
  kindOf,
  linesShown,
  secondLine,
  timeOf,
  withoutAskedAgain,
  type HistoryFilter,
} from "./history";

const emit = defineEmits<{
  // Something went to the chat.
  (e: "close"): void;
}>();

const PAGE = 50;
const POLL_MS = 1000;

const askStore = useAssistantAskStore();

const lines = ref<RecordLine[] | null>(null);
const more = ref(false);
const loadingMore = ref(false);
const error = ref<string | null>(null);

/** One page of records: the newest, or those older than `before`, after the ones already listed. */
const load = async (before: string | null): Promise<void> => {
  try {
    const page = await listRecords({ limit: PAGE, before });
    const kept = before ? (lines.value ?? []) : [];
    const known = new Set(kept.map((l) => l.id));
    lines.value = [...kept, ...page.records.filter((r) => !known.has(r.id))];
    more.value = page.more;
  } catch (err) {
    error.value = failureLine(err, "Your history could not be read.");
  }
};

onMounted(() => void load(null));

const showMore = async (): Promise<void> => {
  // A row forgotten in the chat is gone from core, so it cannot be the cursor.
  const last = kept.value.at(-1);
  if (!last || loadingMore.value) return;
  loadingMore.value = true;
  try {
    await load(last.id);
  } finally {
    loadingMore.value = false;
  }
};

// An answer forgotten from a card in the chat leaves the list too.
const kept = computed(() => (lines.value ?? []).filter((l) => !askStore.forgotten.includes(l.id)));
const listed = computed(() => withoutAskedAgain(kept.value));
const chosen = ref<HistoryFilter>("all");
const filters = computed(() => filtersShown(listed.value));
const filter = computed(() => filterInForce(chosen.value, filters.value));
const groups = computed(() => byDay(linesShown(listed.value, filter.value), new Date()));

const busy = useAssistantBusy();

// The row opened in place of the list; the way back shows that row again.
const opened = ref<RecordLine | null>(null);
const listEl = ref<HTMLElement | null>(null);

const taskLine = ref<string | null>(null);
// The opened answer is History's own: the chat's ask store mirrors a popped-out assistant and is
// replaced on each of its turns.
const task = ref<AssistantTask | null>(null);

const taskEnded = (t: AssistantTask | undefined): boolean =>
  !!t && (t.status === "done" || t.status === "failed");

let reading = 0;
onBeforeUnmount(() => {
  reading += 1;
});

/** Reads an answer by id, as a card in the chat reads it, until it ends. */
const readTask = async (id: string): Promise<void> => {
  const mine = ++reading;
  taskLine.value = null;
  task.value = askStore.tasks[id] ?? null;
  const startedAt = Date.now();
  while (mine === reading && !taskEnded(task.value ?? undefined)) {
    if (Date.now() - startedAt > GIVE_UP_MS) {
      taskLine.value = TAKING_LONG;
      return;
    }
    try {
      const read = await AssistantApi.task(id);
      if (mine !== reading) return;
      task.value = read;
    } catch (err) {
      if (mine !== reading) return;
      const notFound = (err as { response?: { status?: number } })?.response?.status === 404;
      taskLine.value = notFound ? ANSWER_GONE : failureLine(err, "The answer could not be read.");
      return;
    }
    if (!taskEnded(task.value ?? undefined)) await new Promise((r) => setTimeout(r, POLL_MS));
  }
};

const openRow = (line: RecordLine): void => {
  opened.value = line;
  if (isAnswerKind(line.kind)) void readTask(line.id);
};

/** Back to the list, with the row that was opened in view and focused. */
const back = async (): Promise<void> => {
  const id = opened.value?.id;
  reading += 1;
  opened.value = null;
  task.value = null;
  await nextTick();
  const row = listEl.value?.querySelector<HTMLElement>(`[data-row-id="${id}"]`);
  row?.scrollIntoView?.({ block: "center" });
  row?.focus({ preventScroll: true });
};

const setVerdict = (id: string, verdict: RecordLine["verdict"]): void => {
  const row = lines.value?.find((l) => l.id === id);
  if (row) row.verdict = verdict;
};

const dropLine = (id: string): void => {
  if (lines.value) lines.value = lines.value.filter((l) => l.id !== id);
};

// What a card does inside History stays there, except a new question, which goes to the chat.
const cardChanged = (next: AssistantTask): void => {
  task.value = next;
  askStore.putTask(next);
  setVerdict(next.id, next.verdict);
};

const cardForgot = (id: string): void => {
  void deliverToAssistant({ kind: "forgetAnswer", taskId: id });
  dropLine(id);
  void back();
};

const cardAsks = (body: AskBody, done?: (sent: boolean) => void): void => {
  emit("close");
  void deliverToAssistant({ kind: "askFromCard", body }).then((sent) => done?.(sent));
};

const changeJudged = (verdict: AiVerdict | null, note: string | null): void => {
  const id = opened.value?.id;
  if (id) setVerdict(id, verdict ? { verdict, note, at: new Date().toISOString() } : null);
};

const changeForgot = (id: string): void => {
  dropLine(id);
  void back();
};

/** The opened answer put into the chat as its last message. */
const continueInChat = (): void => {
  const id = opened.value?.id;
  if (!id) return;
  emit("close");
  void deliverToAssistant({ kind: "showAnswer", taskId: id });
};
</script>

<template>
  <div class="history" data-testid="history">
    <section v-show="!opened" class="history__pane">
      <div ref="listEl" class="history__scroll" data-testid="history-list">
        <p v-if="error" class="assistant-error">{{ error }}</p>
        <p v-else-if="lines === null" class="assistant-status">Loading…</p>
        <p v-else-if="listed.length === 0 && !more" class="assistant-status">
          Nothing yet. Answers and flow changes the assistant makes for you show here.
        </p>
        <div v-if="filters.length > 0" class="history__filters" role="group" aria-label="Show">
          <button
            v-for="option in filters"
            :key="option"
            type="button"
            class="history__filter"
            :class="{ 'is-on': filter === option }"
            :aria-pressed="filter === option"
            :data-testid="`history-filter-${option}`"
            @click="chosen = option"
          >
            {{ FILTER_LABELS[option] }}
          </button>
        </div>
        <section v-for="group in groups" :key="group.heading" class="history__day">
          <h4 class="history__day-head">{{ group.heading }}</h4>
          <button
            v-for="line in group.lines"
            :key="line.id"
            type="button"
            class="history__row"
            data-testid="history-row"
            :data-row-id="line.id"
            @click="openRow(line)"
          >
            <i
              :class="['fa-solid', kindOf(line.kind).icon, 'history__icon']"
              role="img"
              :aria-label="kindOf(line.kind).label"
              :title="kindOf(line.kind).label"
            ></i>
            <span class="history__question" :title="line.question ?? undefined">
              {{ line.question || kindOf(line.kind).label }}
            </span>
            <span class="history__time">{{ timeOf(line.created_at) }}</span>
            <span
              class="history__summary"
              data-testid="history-row-summary"
              :title="secondLine(line)"
            >
              {{ secondLine(line) }}
            </span>
            <i
              v-if="line.verdict"
              :class="[
                'fa-solid',
                line.verdict.verdict === 'right' ? 'fa-thumbs-up' : 'fa-thumbs-down',
                'history__verdict',
              ]"
              role="img"
              :aria-label="line.verdict.verdict === 'right' ? 'Marked right' : 'Marked not right'"
            ></i>
          </button>
        </section>
        <button
          v-if="more && !error"
          type="button"
          class="history__link history__more"
          :disabled="loadingMore"
          data-testid="history-more"
          @click="showMore"
        >
          {{ loadingMore ? "Loading…" : "Show more" }}
        </button>
        <p v-if="lines !== null && !error" class="assistant-hint history__kept">{{ KEPT_LINE }}</p>
      </div>
    </section>
    <section v-if="opened" class="history__pane" data-testid="history-detail">
      <header class="history__head">
        <button type="button" class="history__link" data-testid="history-back" @click="back">
          <i class="fa-solid fa-arrow-left" aria-hidden="true"></i>
          Back to History
        </button>
        <button
          v-if="isAnswerKind(opened.kind) && task && !taskLine"
          type="button"
          class="history__continue"
          data-testid="history-continue"
          title="Puts this card in the chat, so your next question can read its tables."
          @click="continueInChat"
        >
          Continue in the chat
        </button>
      </header>
      <div class="history__scroll">
        <template v-if="isAnswerKind(opened.kind)">
          <p v-if="taskLine" class="assistant-status" data-testid="history-answer-line">
            {{ taskLine }}
          </p>
          <p v-else-if="!task" class="assistant-status">Reading the answer…</p>
          <AnswerCardHost
            v-else
            :task="task"
            :last="false"
            :answering="busy"
            @changed="cardChanged"
            @forgot="cardForgot"
            @ask="cardAsks"
          />
        </template>
        <HistoryChange
          v-else
          :key="opened.id"
          :line="opened"
          @judged="changeJudged"
          @forgot="changeForgot"
        />
      </div>
    </section>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.history {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-height: 0;
}

.history__pane {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: var(--spacing-2);
  min-height: 0;
}

.history__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.history__link {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  padding: 0;
  border: none;
  background: none;
  color: var(--color-accent);
  font: inherit;
  cursor: pointer;
}

.history__link:hover:not(:disabled),
.history__link:focus-visible {
  text-decoration: underline;
  outline: none;
}

.history__scroll {
  display: flex;
  flex: 1;
  flex-direction: column;
  gap: var(--spacing-2);
  min-height: 0;
  padding: 2px;
  overflow-y: auto;
}

.history__filters {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-1);
}

.history__filter {
  padding: 2px var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: 999px;
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.history__filter.is-on {
  border-color: var(--color-accent);
  color: var(--color-accent);
  font-weight: var(--font-weight-medium);
}

.history__day {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.history__day-head {
  margin: var(--spacing-1) 0 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
}

.history__row {
  display: grid;
  grid-template-columns: auto 1fr auto;
  gap: 2px var(--spacing-2);
  align-items: center;
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.history__row:hover,
.history__row:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.history__row:focus-visible {
  box-shadow: 0 0 0 2px var(--color-accent);
}

.history__icon {
  grid-row: 1 / span 2;
  width: 16px;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-sm);
  text-align: center;
}

.history__question {
  min-width: 0;
  overflow: hidden;
  font-size: var(--font-size-sm);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.history__time {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  white-space: nowrap;
}

.history__summary {
  display: -webkit-box;
  grid-column: 2;
  min-width: 0;
  overflow: hidden;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
  line-clamp: 2;
}

.history__verdict {
  grid-column: 3;
  justify-self: end;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.history__more {
  align-self: flex-start;
  font-size: var(--font-size-xs);
}

.history__kept {
  margin-top: var(--spacing-1);
}

.history__continue {
  padding: 3px 10px;
  border: 1px solid var(--color-accent);
  border-radius: 6px;
  background: var(--color-background-primary);
  color: var(--color-accent);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
}

.history__continue:hover {
  background: var(--color-background-secondary);
}
</style>
