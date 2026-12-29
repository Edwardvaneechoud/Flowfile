<script setup lang="ts">
// One answer, profile or ask-back in the dock; what it shows is described in flowfile_frontend/CLAUDE.md.
import { computed, nextTick, ref, watch } from "vue";
import type { AssistantTask, Verdict } from "../../api/assistant.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { ASK_MAX_SOURCES, type AskTable } from "../../stores/assistant-ask-store";
import { useCatalogStore } from "../../stores/catalog-store";
import { LOCAL_PROVIDER_ID } from "../../views/AiSettingsView/localModelApi";
import AiResultFrame from "../ai/frame/AiResultFrame.vue";
import AnswerChart from "./AnswerChart.vue";
import AnswerKnowledge from "./AnswerKnowledge.vue";
import AskTablePicker from "./AskTablePicker.vue";
import {
  answeredFromNames,
  askBack,
  cellText,
  chartNote,
  chartOf,
  checkedBeforeText,
  checksLine,
  claimsText,
  couldNotAnswer,
  decidedByReply,
  emptyText,
  failedText,
  keptFlow,
  labelOf,
  listedTables,
  lookedAt,
  metricText,
  namesLine,
  noAnswerText,
  notesOf,
  numericColumns,
  rangeText,
  readingAskedLine,
  readingsMayGo,
  readingsOf,
  rowsShownText,
  schemasFirst,
  sentOf,
  sourcesOf,
  SHOWN_ROWS,
  suggestedTables,
  topText,
  usesText,
  VERDICT_HINT,
  waitingText,
} from "./answerCard";
import { useAnswerKnowledge } from "./answerKnowledge";
import { describeDataType } from "../../utils/geometry";

const props = defineProps<{
  task: AssistantTask;
  busy?: boolean;
  // Where the question is shown already, as in a chat's bubble.
  hideQuestion?: boolean;
  // Someone takes the question asked again with a picked table or one of the model's readings.
  canAskAgain?: boolean;
  canAddCalculation?: boolean;
  // Someone takes the question as a build in a flow.
  canBuildInstead?: boolean;
  // Whether anything in the chat is being answered.
  answering?: boolean;
  pageSchemaId?: number | null;
  // The short name of the table this card was asked again with.
  askedAgainWith?: string | null;
  // The reading of the question this card asked.
  askedReading?: string | null;
}>();
const emit = defineEmits<{
  (e: "open"): void;
  (e: "add"): void;
  (e: "rerun"): void;
  (e: "judged", verdict: Verdict | null, note: string | null): void;
  (e: "ask", question: string): void;
  (e: "ask-with", table: AskTable): void;
  (e: "ask-reading", option: string): void;
  (e: "rerun-checked", taskId: string): void;
  (e: "forget"): void;
  (e: "build-instead"): void;
}>();

const isProfile = computed(() => props.task.kind === "profile" && props.task.status === "done");
const flags = computed(() => props.task.flags ?? []);
const flagged = computed(() => new Set(flags.value.map((f) => f.column)));
const questions = computed(() => props.task.questions ?? []);

const label = computed(() => labelOf(props.task.label));
const chart = computed(() => (props.task.kind === "ask" ? chartOf(props.task) : null));
const checks = computed(() => (props.task.status === "done" ? checksLine(props.task) : ""));
const rows = computed(() => props.task.table?.rows.slice(0, SHOWN_ROWS) ?? []);
const numeric = computed(() => numericColumns(props.task.table));
const moreRows = computed(() => rowsShownText(props.task.table, rows.value.length));
const onlyBars = computed(() => chartNote(props.task, chart.value));
// The data at hand does not answer it, so the same words may be meant as steps to build.
const offersBuild = computed(
  () => props.canBuildInstead === true && couldNotAnswer(props.task) && props.task.kind === "ask",
);
const metric = computed(() => metricText(props.task.metric));
const output = computed(() => props.task.tables.find((source) => source.flow_id !== undefined));
const hasFlow = computed(() => keptFlow(props.task));
const rowsExpired = computed(
  () => props.task.outcome === "answer" && hasFlow.value && props.task.table === null,
);
const uses = computed(() => (metric.value ? "" : usesText(props.task.uses)));
const assumptions = computed(() => (metric.value ? [] : props.task.assumptions));
const claims = computed(() => (metric.value ? "" : claimsText(props.task.claims)));
const notes = computed(() => notesOf(props.task));
const failed = computed(() => props.task.status === "failed");
// Answered in words from the names and types alone: no rows, no flow, nothing to pick.
const fromNames = computed(() => answeredFromNames(props.task));
const pending = computed(() => waitingText(props.task));
const frameState = computed(() => (failed.value ? "error" : pending.value ? "waiting" : "done"));
const sent = computed(() => (props.task.status === "done" ? sentOf(props.task) : null));
const decided = computed(() => decidedByReply(props.task));
const model = computed(() =>
  decided.value ? { provider: props.task.provider, model: props.task.model } : null,
);
const checkedBefore = computed(() => checkedBeforeText(props.task.checked_before));
const hint = computed(() =>
  props.task.kind === "ask" && props.task.outcome === "answer" ? VERDICT_HINT : null,
);
const settings = useAiSettingsStore();
// The fact's wording is drafted on the model the dock's questions use.
const knowledge = useAnswerKnowledge(
  () => props.task,
  () => settings.resolveSurface("assistant_ask"),
  (verdict, note) => emit("judged", verdict, note),
);
// Where each assumption is kept already, shown in place of its Keep button.
const keptLines = computed(() => assumptions.value.map((a) => knowledge.keptLine(a.text)));

// The table list starts shrunk to a few suggestions; the toggle shows the whole list.
const asked = computed(() => (props.canAskAgain ? askBack(props.task, ASK_MAX_SOURCES) : null));
const tablesOpen = ref(false);
const tablesToggle = ref<HTMLButtonElement | null>(null);
const askBackBox = ref<HTMLElement | null>(null);
const askedAgainLine = ref<HTMLElement | null>(null);
const catalogStore = useCatalogStore();
const cardSources = computed(() => sourcesOf(props.task));
const firstSchemaIds = computed(() =>
  schemasFirst(cardSources.value.table_ids, catalogStore.allTables, props.pageSchemaId ?? null),
);
const suggestions = computed(() =>
  suggestedTables(
    listedTables(catalogStore.allTables, firstSchemaIds.value, catalogStore.tree),
    cardSources.value.table_ids,
    lookedAt(props.task),
  ),
);
const sourcesFull = computed(
  () => cardSources.value.files.length + cardSources.value.table_ids.length >= ASK_MAX_SOURCES,
);
watch(
  () => asked.value !== null,
  (asks) => {
    if (asks && catalogStore.allTables.length === 0) void catalogStore.loadAllTables();
    if (asks && !catalogStore.treeLoaded) void catalogStore.loadTree();
  },
  { immediate: true },
);
const shrinkTables = async (): Promise<void> => {
  tablesOpen.value = false;
  await nextTick();
  tablesToggle.value?.focus();
};
const onTablesEscape = (event: KeyboardEvent): void => {
  if (!tablesOpen.value) return;
  event.stopPropagation();
  void shrinkTables();
};
// The pick replaces the list with its line, so focus picked up in the list goes to that line.
const pickTable = async (table: AskTable): Promise<void> => {
  const hadFocus = askBackBox.value?.contains(document.activeElement) ?? false;
  emit("ask-with", table);
  await nextTick();
  if (hadFocus) askedAgainLine.value?.focus();
};

const readings = computed(() => {
  const offered = props.canAskAgain ? readingsOf(props.task) : null;
  if (!offered) return null;
  const pick = settings.requestFor("assistant_ask");
  const valuesMayGo =
    settings.sendDataAllowed && (pick.send_values || pick.provider === LOCAL_PROVIDER_ID);
  return readingsMayGo(props.task, valuesMayGo) ? offered : null;
});
const readingAsked = computed(() =>
  readings.value && props.askedReading
    ? readingAskedLine(readings.value.kind, props.askedReading)
    : "",
);
const readingsBox = ref<HTMLElement | null>(null);
const readingLine = ref<HTMLElement | null>(null);
// As with a picked table: focus on the buttons goes to the line that takes their place.
const pickReading = async (option: string): Promise<void> => {
  const hadFocus = readingsBox.value?.contains(document.activeElement) ?? false;
  emit("ask-reading", option);
  await nextTick();
  if (hadFocus) readingLine.value?.focus();
};
</script>

<template>
  <article
    class="answer-card"
    data-testid="answer-card"
    :data-outcome="failed ? 'failed' : (task.outcome ?? task.status)"
  >
    <p v-if="task.question && !hideQuestion" class="answer-card__question">{{ task.question }}</p>
    <AiResultFrame
      :state="frameState"
      :waiting-text="pending"
      :error="failed ? failedText(task) : null"
      :record-id="task.status === 'done' && decided ? task.id : null"
      :model="model"
      :sent="sent"
      :verdict="task.verdict?.verdict ?? null"
      :note="task.verdict?.note ?? null"
      :judged-before-rerun="task.judged_before_rerun === true"
      :verdict-hint="hint"
      testid="answer"
      @judged="(verdict, note) => emit('judged', verdict, note)"
    >
      <p v-if="failed" class="answer-card__next" data-testid="answer-next">Ask again.</p>
      <template v-else-if="task.sentence">
        <div class="answer-card__group">
          <span
            v-if="label"
            class="answer-card__label"
            :title="label.title"
            data-testid="answer-label"
            >{{ label.text }}</span
          >
          <p class="answer-card__sentence" data-testid="answer-sentence">{{ task.sentence }}</p>
          <p v-if="output" class="answer-card__uses" data-testid="answer-output">
            Calculated from {{ output.name }}
          </p>
          <p v-if="metric" class="answer-card__uses" data-testid="answer-metric">{{ metric }}</p>
          <ul v-if="notes.length > 0" class="answer-card__notes" data-testid="answer-notes">
            <li
              v-for="(note, i) in notes"
              :key="i"
              :class="{ 'is-warning': note.warning }"
              data-testid="answer-note"
              :data-warning="note.warning ? 'true' : null"
            >
              <i
                v-if="note.warning"
                class="fa-solid fa-triangle-exclamation answer-card__note-icon"
                role="img"
                aria-label="Warning"
              ></i>
              <span>{{ note.text }}</span>
            </li>
          </ul>
          <div
            v-if="assumptions.length > 0 || claims"
            class="answer-card__model answer-card__assumes"
            data-testid="answer-assumptions"
          >
            <span class="answer-card__model-tag">The model wrote</span>
            <p v-if="claims" data-testid="answer-claims">{{ claims }}</p>
            <p v-for="(assumption, i) in assumptions" :key="i" data-testid="answer-assumption">
              <strong>Assumes:</strong> {{ assumption.text }}
              <span v-if="task.status === 'done'" class="answer-card__assume-actions">
                <span
                  v-if="keptLines[i]"
                  class="answer-card__assume-kept"
                  data-testid="answer-assumption-kept"
                  >{{ keptLines[i] }}</span
                >
                <button
                  v-else-if="knowledge.canSave"
                  type="button"
                  class="assistant-link"
                  title="Save what the model assumed as a fact"
                  data-testid="answer-assumption-right"
                  @click="knowledge.confirmAssumption(assumption.text)"
                >
                  Keep this assumption
                </button>
                <button
                  type="button"
                  class="assistant-link"
                  title="Mark the answer not right, with this assumption as the reason"
                  data-testid="answer-assumption-no"
                  @click="knowledge.denyAssumption(assumption.text)"
                >
                  Not so: mark not right
                </button>
              </span>
            </p>
          </div>
          <template v-if="readings?.kind === 'another'">
            <p
              v-if="readingAsked"
              ref="readingLine"
              class="answer-card__next"
              tabindex="-1"
              data-testid="answer-option-asked"
            >
              {{ readingAsked }}
            </p>
            <div v-else ref="readingsBox" class="answer-card__readings">
              <p class="answer-card__ask-question">{{ readings.label }}</p>
              <div class="answer-card__asks answer-card__options">
                <button
                  v-for="(option, i) in readings.options"
                  :key="i"
                  type="button"
                  class="answer-card__ask"
                  :disabled="answering || busy"
                  data-testid="answer-option"
                  @click="pickReading(option)"
                >
                  {{ option }}
                </button>
              </div>
            </div>
          </template>
          <p v-if="uses" class="answer-card__uses" data-testid="answer-uses">{{ uses }}</p>
          <p v-if="task.changed" class="answer-card__changed" data-testid="answer-changed">
            {{ task.changed }}
          </p>
        </div>
        <AnswerChart v-if="chart" :chart="chart" />
        <p v-if="onlyBars" class="answer-card__more" data-testid="answer-only-bars">
          {{ onlyBars }}
        </p>
      </template>
      <template v-else-if="fromNames">
        <p class="answer-card__names" data-testid="answer-names">{{ namesLine(task) }}</p>
        <p v-if="task.model_said" class="answer-card__model" data-testid="answer-names-said">
          <span class="answer-card__model-tag">The model wrote</span>
          {{ task.model_said.text }}
        </p>
      </template>
      <template v-else-if="!pending">
        <p class="answer-card__message" data-testid="answer-message">
          {{ noAnswerText(task) }}
        </p>
        <p v-if="task.model_said" class="answer-card__model">
          <span class="answer-card__model-tag">The model wrote</span>
          {{ task.model_said.text }}
        </p>
        <template v-if="readings?.kind === 'which'">
          <p
            v-if="readingAsked"
            ref="readingLine"
            class="answer-card__next"
            tabindex="-1"
            data-testid="answer-option-asked"
          >
            {{ readingAsked }}
          </p>
          <div v-else ref="readingsBox" class="answer-card__readings">
            <p class="answer-card__ask-question">{{ readings.label }}</p>
            <div class="answer-card__asks answer-card__options">
              <button
                v-for="(option, i) in readings.options"
                :key="i"
                type="button"
                class="answer-card__ask"
                :disabled="answering || busy"
                data-testid="answer-option"
                @click="pickReading(option)"
              >
                {{ option }}
              </button>
            </div>
          </div>
        </template>
        <div
          v-if="asked"
          ref="askBackBox"
          class="answer-card__ask-back"
          @keydown.esc="onTablesEscape"
        >
          <p class="answer-card__ask-question" data-testid="answer-ask-back">{{ asked.text }}</p>
          <p
            v-if="askedAgainWith"
            ref="askedAgainLine"
            class="answer-card__next"
            tabindex="-1"
            data-testid="answer-asked-again"
          >
            Asked again with {{ askedAgainWith }}.
          </p>
          <template v-else>
            <div v-if="!tablesOpen && suggestions.length > 0" class="answer-card__suggestions">
              <button
                v-for="table in suggestions"
                :key="table.pick.id"
                type="button"
                class="answer-card__suggestion"
                :title="table.name"
                :disabled="answering || busy"
                data-testid="answer-table-suggestion"
                @click="pickTable(table.pick)"
              >
                <i class="fa-solid fa-table" aria-hidden="true"></i>
                <span class="answer-card__suggestion-name">{{ table.short }}</span>
              </button>
            </div>
            <button
              ref="tablesToggle"
              type="button"
              class="assistant-link"
              :aria-expanded="tablesOpen"
              data-testid="answer-tables-toggle"
              @click="tablesOpen = !tablesOpen"
            >
              {{ tablesOpen ? "Fewer tables" : "More tables" }}
            </button>
            <AskTablePicker
              v-if="tablesOpen"
              :taken-ids="cardSources.table_ids"
              :full="sourcesFull"
              :max-sources="ASK_MAX_SOURCES"
              :show-done="false"
              :disabled="answering || busy"
              :first-schema-ids="firstSchemaIds"
              label="Find a table for this question"
              @pick="pickTable"
              @close="shrinkTables"
            />
          </template>
          <p
            v-if="asked.otherwise && !askedAgainWith"
            class="answer-card__next"
            data-testid="answer-ask-otherwise"
          >
            {{ asked.otherwise }}
          </p>
        </div>
        <p v-else-if="task.next_step" class="answer-card__next" data-testid="answer-next">
          {{ task.next_step }}
        </p>
        <!-- With no table found the detail is a sentence of the app's own, not an error's text. -->
        <p
          v-if="task.detail && task.reason === 'no_table_found'"
          class="answer-card__next"
          data-testid="answer-kept-from-ai"
        >
          {{ task.detail }}
        </p>
        <pre v-else-if="task.detail" class="answer-card__detail">{{ task.detail }}</pre>
      </template>

      <template v-if="isProfile && task.sentence">
        <p v-if="task.summary" class="answer-card__model" data-testid="profile-summary">
          <span class="answer-card__model-tag">The model wrote</span>
          {{ task.summary.text }}
        </p>
        <p v-if="task.message" class="answer-card__next">{{ task.message }}</p>
        <div v-if="flags.length > 0" class="answer-card__flags" data-testid="profile-flags">
          <span class="answer-card__section">What looks off</span>
          <ul>
            <li v-for="(flag, i) in flags" :key="i" data-testid="profile-flag">{{ flag.text }}</li>
          </ul>
        </div>
        <div v-if="task.profile" class="answer-card__table-wrap">
          <table class="answer-card__table answer-card__table--profile" data-testid="profile-table">
            <thead>
              <tr>
                <th>Column</th>
                <th>Type</th>
                <th>Empty</th>
                <th>Different</th>
                <th>Range</th>
                <th>Commonest</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="column in task.profile.columns"
                :key="column.name"
                :class="{ 'is-flagged': flagged.has(column.name) }"
              >
                <td>
                  {{ column.name }}
                  <i
                    v-if="column.kept_back"
                    class="fa-solid fa-lock answer-card__kept"
                    title="Confidential: kept from AI"
                    aria-label="Kept from AI"
                  ></i>
                </td>
                <td>{{ describeDataType(column.type) }}</td>
                <td>{{ emptyText(column, task.profile.rows) }}</td>
                <td>{{ cellText(column.distinct) }}</td>
                <td>
                  <span class="answer-card__wrap">{{ rangeText(column) }}</span>
                </td>
                <td>
                  <span class="answer-card__wrap">{{ topText(column) }}</span>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="answer-card__more">
          Counts and values are kept for 24 hours. Ask again to see them.
        </p>
        <div v-if="questions.length > 0" class="answer-card__asks" data-testid="profile-questions">
          <span class="answer-card__section">The model suggests asking</span>
          <button
            v-for="(question, i) in questions"
            :key="i"
            type="button"
            class="answer-card__ask"
            :disabled="busy"
            data-testid="profile-question"
            @click="emit('ask', question.text)"
          >
            {{ question.text }}
          </button>
        </div>
      </template>

      <div v-if="rows.length > 0" class="answer-card__table-wrap">
        <table class="answer-card__table" data-testid="answer-table">
          <thead>
            <tr>
              <th
                v-for="(column, c) in task.table?.columns ?? []"
                :key="column"
                :class="{ 'is-number': numeric[c] }"
              >
                {{ column }}
              </th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(row, r) in rows" :key="r">
              <td v-for="(cell, c) in row" :key="c" :class="{ 'is-number': numeric[c] }">
                {{ cellText(cell) }}
              </td>
            </tr>
          </tbody>
        </table>
        <p v-if="moreRows" class="answer-card__more">{{ moreRows }}</p>
      </div>
      <p v-else-if="rowsExpired" class="answer-card__more">
        Rows are kept for 24 hours.
        <button type="button" class="assistant-link" :disabled="busy" @click="emit('rerun')">
          Run the flow again
        </button>
      </p>

      <p v-if="checkedBefore" class="answer-card__checked" data-testid="answer-checked-before">
        {{ checkedBefore }}
        <button
          type="button"
          class="assistant-link"
          :disabled="busy"
          data-testid="answer-checked-rerun"
          @click="emit('rerun-checked', task.checked_before!.task_id)"
        >
          Run that one again
        </button>
      </p>

      <div v-if="task.status === 'done' || failed" class="answer-card__actions">
        <template v-if="output && task.outcome === 'answer' && task.calculation_steps">
          <span v-if="task.added_node_ids?.length" data-testid="answer-added"
            >Calculation added</span
          >
          <button
            v-else-if="canAddCalculation"
            type="button"
            class="btn btn-sm btn-secondary assistant-btn"
            data-testid="answer-add-calculation"
            :disabled="busy || answering"
            @click="emit('add')"
          >
            <i class="fa-solid fa-plus" aria-hidden="true"></i>
            Add calculation to flow
          </button>
          <span v-else>Return to the original flow to add this calculation.</span>
        </template>
        <button
          v-if="offersBuild"
          type="button"
          class="btn btn-sm btn-secondary assistant-btn"
          title="Sends the same question as a build: the agent proposes steps to review."
          data-testid="answer-build-instead"
          :disabled="busy || answering"
          @click="emit('build-instead')"
        >
          <i class="fa-solid fa-wand-magic-sparkles" aria-hidden="true"></i>
          Build this instead
        </button>
        <button
          v-if="task.status === 'done' && hasFlow && !output"
          type="button"
          class="btn btn-sm btn-secondary assistant-btn"
          data-testid="answer-open-flow"
          :disabled="busy"
          @click="emit('open')"
        >
          <i class="fa-solid fa-diagram-project" aria-hidden="true"></i>
          Open the flow
        </button>
        <button
          type="button"
          class="assistant-link answer-card__forget"
          data-testid="answer-forget"
          :disabled="busy"
          @click="emit('forget')"
        >
          Forget this
        </button>
      </div>

      <template v-if="checks" #meta>
        <p class="answer-card__checks" data-testid="answer-checks">{{ checks }}</p>
      </template>
      <template #after>
        <AnswerKnowledge :k="knowledge" />
      </template>
    </AiResultFrame>
  </article>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.answer-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
  line-height: var(--line-height-normal);
}

.answer-card__group {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.answer-card__question,
.answer-card__names,
.answer-card__changed,
.answer-card__uses,
.answer-card__next,
.answer-card__notes {
  margin: 0;
  color: var(--color-text-secondary);
}

.answer-card__label {
  display: inline-flex;
  align-items: center;
  align-self: flex-start;
  height: 20px;
  padding: 0 var(--spacing-1-5);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.answer-card__sentence {
  margin: 0;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-medium);
}

.answer-card__message {
  margin: 0;
  font-weight: var(--font-weight-medium);
}

.answer-card__model {
  margin: 0;
  padding-left: var(--spacing-2);
  border-left: 2px solid var(--color-border-primary);
  color: var(--color-text-secondary);
  white-space: pre-wrap;
}

.answer-card__model-tag {
  display: block;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.answer-card__assumes {
  border-left-color: var(--color-warning);
  color: var(--color-text-primary);
}

.answer-card__assumes p {
  margin: 0;
}

.answer-card__assumes strong {
  font-weight: var(--font-weight-medium);
}

.answer-card__assume-actions {
  display: inline-flex;
  gap: var(--spacing-2);
  margin-left: var(--spacing-2);
}

.answer-card__assume-kept {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.answer-card__notes {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: 0;
  list-style: none;
}

.answer-card__notes li.is-warning {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-1);
}

.answer-card__note-icon {
  flex-shrink: 0;
  margin-top: 0.3em;
  color: var(--color-warning);
}

.answer-card__ask-back {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: var(--spacing-1);
}

.answer-card__ask-back > .ask-table-picker {
  align-self: stretch;
}

.answer-card__suggestions {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-1);
  max-width: 100%;
}

.answer-card__suggestion {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 100%;
  height: 24px;
  padding: 0 var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.answer-card__suggestion i {
  color: var(--color-text-tertiary);
}

.answer-card__suggestion-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.answer-card__suggestion:hover:not(:disabled),
.answer-card__suggestion:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.answer-card__suggestion:disabled {
  opacity: 0.5;
  cursor: default;
}

.answer-card__readings {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: var(--spacing-1);
}

/* The readings are the model's words, marked as its text is. */
.answer-card__options {
  padding-left: var(--spacing-2);
  border-left: 2px solid var(--color-border-primary);
}

.answer-card__ask-question {
  margin: 0;
  font-weight: var(--font-weight-medium);
}

.answer-card__detail {
  max-height: 120px;
  margin: 0;
  padding: var(--spacing-2);
  overflow: auto;
  border-radius: var(--border-radius-md);
  background: var(--color-background-soft);
  font-size: var(--font-size-sm);
  white-space: pre-wrap;
}

.answer-card__checks {
  margin: 0;
}

.answer-card__table-wrap {
  overflow-x: auto;
}

.answer-card__table {
  width: 100%;
  border-collapse: collapse;
  font-variant-numeric: tabular-nums;
}

.answer-card__table th,
.answer-card__table td {
  padding: var(--spacing-1) var(--spacing-2);
  border-bottom: 1px solid var(--color-border-light);
  text-align: left;
  white-space: nowrap;
}

.answer-card__table th {
  color: var(--color-text-secondary);
  font-weight: var(--font-weight-medium);
}

.answer-card__table .is-number {
  text-align: right;
}

.answer-card__table th:first-child,
.answer-card__table td:first-child {
  padding-left: 0;
}

.answer-card__table th:last-child,
.answer-card__table td:last-child {
  padding-right: 0;
}

/* Wide enough that a long value wraps into lines, never one word per line; the table scrolls. */
.answer-card__wrap {
  display: block;
  min-width: 14em;
  white-space: normal;
  overflow-wrap: break-word;
}

/* The column names stay in view while the rest of a profile scrolls sideways. */
.answer-card__table--profile th:first-child,
.answer-card__table--profile td:first-child {
  position: sticky;
  left: 0;
  z-index: 1;
  padding-right: var(--spacing-3);
  background: var(--color-background-secondary);
  box-shadow: inset -1px 0 0 var(--color-border-light);
}

.answer-card__more {
  margin: var(--spacing-1) 0 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.answer-card__section {
  display: block;
  margin-bottom: var(--spacing-1);
  color: var(--color-text-secondary);
  font-weight: var(--font-weight-medium);
}

.answer-card__flags ul {
  margin: 0;
  padding-left: var(--spacing-4);
}

.answer-card__table tr.is-flagged td:first-child {
  color: var(--color-danger);
}

.answer-card__kept {
  color: var(--color-text-tertiary);
}

.answer-card__asks {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: var(--spacing-1);
}

.answer-card__ask {
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.answer-card__ask:hover:not(:disabled),
.answer-card__ask:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.answer-card__ask:disabled {
  opacity: 0.5;
  cursor: default;
}

.answer-card__actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  font-size: var(--font-size-xs);
}

.answer-card__forget {
  margin-left: auto;
}

.answer-card__checked {
  margin: 0;
  color: var(--color-text-secondary);
}
</style>
