<script setup lang="ts">
// One answer in the dock: the sentence code wrote from the result, its label, what the model's code
// assumed, what a follow-up changed, a chart of its rows, the checks in a line, the first rows, the
// flow behind it and the person's verdict; or why there is no answer and what to do next. A profile
// shows one row per column, what looks off and three questions to ask next.
// Text a model wrote is shown as plain text, marked as the model's.
import { computed } from "vue";
import type { AssistantTask, Verdict } from "../../api/assistant.api";
import AiResultFrame from "../ai/frame/AiResultFrame.vue";
import AnswerChart from "./AnswerChart.vue";
import {
  cellText,
  chartOf,
  checksLine,
  emptyText,
  failedText,
  labelOf,
  noAnswerText,
  rangeText,
  SHOWN_ROWS,
  topText,
  usesText,
} from "./answerCard";

const props = defineProps<{ task: AssistantTask; busy?: boolean }>();
const emit = defineEmits<{
  (e: "open"): void;
  (e: "rerun"): void;
  (e: "judged", verdict: Verdict, note: string | null): void;
  (e: "ask", question: string): void;
}>();

const isProfile = computed(() => props.task.kind === "profile" && props.task.status === "done");
const flags = computed(() => props.task.flags ?? []);
const flagged = computed(() => new Set(flags.value.map((f) => f.column)));
const questions = computed(() => props.task.questions ?? []);

const label = computed(() => labelOf(props.task.label));
const chart = computed(() => (props.task.kind === "ask" ? chartOf(props.task) : null));
const checks = computed(() => (props.task.status === "done" ? checksLine(props.task) : ""));
const rows = computed(() => props.task.table?.rows.slice(0, SHOWN_ROWS) ?? []);
const moreRows = computed(() => {
  const table = props.task.table;
  if (!table) return "";
  const hidden = table.rows.length - rows.value.length;
  if (hidden > 0) return `${hidden} more ${hidden === 1 ? "row" : "rows"} not shown here.`;
  return table.truncated ? "The result has more rows than were read." : "";
});
const rowsExpired = computed(
  () => props.task.outcome === "answer" && props.task.code !== null && props.task.table === null,
);
const uses = computed(() => usesText(props.task.uses));
const failed = computed(() => props.task.status === "failed");
const model = computed(() => ({ provider: props.task.provider, model: props.task.model }));
</script>

<template>
  <article
    class="answer-card"
    data-testid="answer-card"
    :data-outcome="failed ? 'failed' : (task.outcome ?? task.status)"
  >
    <p v-if="task.question" class="answer-card__question">{{ task.question }}</p>
    <AiResultFrame
      :state="failed ? 'error' : 'done'"
      :error="failed ? failedText(task) : null"
      :record-id="task.status === 'done' ? task.id : null"
      :model="model"
      :verdict="task.verdict?.verdict ?? null"
      :note="task.verdict?.note ?? null"
      testid="answer"
      @judged="(verdict, note) => emit('judged', verdict, note)"
    >
      <p v-if="failed" class="answer-card__next" data-testid="answer-next">Ask again.</p>
      <template v-else-if="task.sentence">
        <span
          v-if="label"
          class="answer-card__label"
          :title="label.title"
          data-testid="answer-label"
          >{{ label.text }}</span
        >
        <p class="answer-card__sentence" data-testid="answer-sentence">{{ task.sentence }}</p>
        <div
          v-if="task.assumptions.length > 0"
          class="answer-card__model answer-card__assumes"
          data-testid="answer-assumptions"
        >
          <span class="answer-card__model-tag">The model wrote</span>
          <p v-for="(assumption, i) in task.assumptions" :key="i">
            <strong>Assumes:</strong> {{ assumption.text }}
          </p>
        </div>
        <p v-if="uses" class="answer-card__uses" data-testid="answer-uses">{{ uses }}</p>
        <p v-if="task.changed" class="answer-card__changed" data-testid="answer-changed">
          {{ task.changed }}
        </p>
        <AnswerChart v-if="chart" :chart="chart" />
      </template>
      <template v-else>
        <p class="answer-card__message" data-testid="answer-message">
          {{ noAnswerText(task) }}
        </p>
        <p v-if="task.model_said" class="answer-card__model">
          <span class="answer-card__model-tag">The model wrote</span>
          {{ task.model_said.text }}
        </p>
        <p v-if="task.next_step" class="answer-card__next" data-testid="answer-next">
          {{ task.next_step }}
        </p>
        <pre v-if="task.detail" class="answer-card__detail">{{ task.detail }}</pre>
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
          <table class="answer-card__table" data-testid="profile-table">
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
                  <span
                    v-if="column.kept_back"
                    class="material-icons answer-card__kept"
                    title="Kept from AI by its confidentiality"
                    aria-label="Kept from AI"
                    >lock</span
                  >
                </td>
                <td>{{ column.type }}</td>
                <td>{{ emptyText(column, task.profile.rows) }}</td>
                <td>{{ cellText(column.distinct) }}</td>
                <td class="answer-card__wrap">{{ rangeText(column) }}</td>
                <td class="answer-card__wrap">{{ topText(column) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="answer-card__more">
          A profile's counts and values are kept for 24 hours. Ask "What's in this table?" again to
          see them.
        </p>
        <div v-if="questions.length > 0" class="answer-card__asks" data-testid="profile-questions">
          <span class="answer-card__section">Ask next, as the model suggests</span>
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

      <p v-if="checks" class="answer-card__checks" data-testid="answer-checks">{{ checks }}</p>

      <div v-if="rows.length > 0" class="answer-card__table-wrap">
        <table class="answer-card__table" data-testid="answer-table">
          <thead>
            <tr>
              <th v-for="column in task.table?.columns ?? []" :key="column">{{ column }}</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(row, r) in rows" :key="r">
              <td v-for="(cell, c) in row" :key="c">{{ cellText(cell) }}</td>
            </tr>
          </tbody>
        </table>
        <p v-if="moreRows" class="answer-card__more">{{ moreRows }}</p>
      </div>
      <p v-else-if="rowsExpired" class="answer-card__more">
        The result rows are kept for 24 hours.
        <button type="button" class="assistant-link" :disabled="busy" @click="emit('rerun')">
          Run the flow again
        </button>
      </p>

      <div v-if="task.status === 'done' && task.code" class="answer-card__actions">
        <button
          type="button"
          class="btn btn-sm btn-secondary"
          data-testid="answer-open-flow"
          :disabled="busy"
          @click="emit('open')"
        >
          <span class="material-icons" aria-hidden="true">account_tree</span>
          Open the flow
        </button>
      </div>
    </AiResultFrame>
  </article>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.answer-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  padding: var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
}

.answer-card__question {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.answer-card__label {
  align-self: flex-start;
  padding: 0 var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.answer-card__sentence {
  margin: 0;
  font-size: var(--font-size-base);
  line-height: 1.45;
}

.answer-card__changed {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.answer-card__message {
  margin: 0;
  font-weight: var(--font-weight-semibold);
}

.answer-card__next {
  margin: 0;
  color: var(--color-text-secondary);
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

/* The model's assumptions decide what the sentence means, so they read at full strength. */
.answer-card__assumes {
  border-left-color: var(--color-warning);
  color: var(--color-text-primary);
}

.answer-card__assumes p {
  margin: 0;
}

.answer-card__uses {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.answer-card__detail {
  max-height: 120px;
  margin: 0;
  padding: var(--spacing-2);
  overflow: auto;
  border-radius: var(--border-radius-md);
  background: var(--color-background-soft);
  font-size: var(--font-size-xs);
  white-space: pre-wrap;
}

.answer-card__checks {
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.answer-card__table-wrap {
  overflow-x: auto;
}

.answer-card__table {
  width: 100%;
  border-collapse: collapse;
  font-size: var(--font-size-xs);
}

.answer-card__table th,
.answer-card__table td {
  padding: 2px var(--spacing-2);
  border-bottom: 1px solid var(--color-border-light);
  text-align: left;
  white-space: nowrap;
}

.answer-card__table th {
  color: var(--color-text-secondary);
  font-weight: var(--font-weight-semibold);
}

/* A profile's range and commonest values wrap inside the dock instead of running past its edge. */
.answer-card__table td.answer-card__wrap {
  white-space: normal;
  overflow-wrap: break-word;
}

.answer-card__more {
  margin: var(--spacing-1) 0 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.answer-card__section {
  display: block;
  margin-bottom: 2px;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
}

.answer-card__flags ul {
  margin: 0;
  padding-left: var(--spacing-4);
}

.answer-card__table tr.is-flagged td:first-child {
  color: var(--color-danger);
}

.answer-card__kept {
  font-size: 12px;
  vertical-align: middle;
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
}
</style>
