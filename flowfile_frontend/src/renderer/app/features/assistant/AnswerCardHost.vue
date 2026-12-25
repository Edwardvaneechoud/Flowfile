<script lang="ts">
import { reactive } from "vue";

// The table each card was asked again with, by id and short name, for the rest of the session.
const askedAgain = reactive<Record<string, { id: number; name: string }>>({});
// The reading of its question each card asked, for the rest of the session.
const askedReading = reactive<Record<string, string>>({});
</script>

<script setup lang="ts">
// One answer card and what it does; every change goes out as an event for whoever keeps the task.
import { computed, ref, watch } from "vue";
import { forgetRecord } from "../../api/ai.api";
import {
  AssistantApi,
  type AskBody,
  type AssistantTask,
  type Verdict,
} from "../../api/assistant.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import type { AskTable } from "../../stores/assistant-ask-store";
import { failureLine } from "../../stores/assistant-requests";
import { itemName } from "../ai/frame/sentLine";
import AnswerCard from "./AnswerCard.vue";
import { readingAsk, sourcesOf, withVerdict } from "./answerCard";
import { assistantHost } from "./host";

const props = defineProps<{
  task: AssistantTask;
  hideQuestion?: boolean;
  // The trail's last message, and whether anything in the chat is being answered.
  last?: boolean;
  answering?: boolean;
  // Whether the question can go to the agent as a build.
  canBuildInstead?: boolean;
}>();
// The answer checked before, run again from this card; kept here unless the parent binds it.
const checked = defineModel<AssistantTask | null>("checked", { default: null });
const emit = defineEmits<{
  // A newer state of the task shown: run again, or a verdict given.
  (e: "changed", task: AssistantTask): void;
  (e: "forgot", id: string): void;
  (e: "build-instead"): void;
  // A question a profile suggests, the card's own asked again with a picked table or a reading of
  // it, or another reading of an answer's question as its follow-up.
  (e: "ask", body: AskBody, done?: (sent: boolean) => void): void;
}>();

const settings = useAiSettingsStore();
const aiStore = useAiStore();
const host = assistantHost();

// The schema open on the page, which a card with no table of its own lists first in its picker.
const pageSchemaId = computed<number | null>(() => {
  for (const item of aiStore.pageContext) {
    if (item.kind === "ref" && item.refKind === "namespace" && /^-?\d+$/.test(item.id)) {
      return Number(item.id);
    }
  }
  return null;
});

const output = computed(() => props.task.tables.find((source) => source.flow_id !== undefined));
const canAddCalculation = computed(
  () =>
    aiStore.contextFlowId !== null &&
    output.value?.flow_id === aiStore.contextFlowId &&
    aiStore.contextFlowId === host.context.flowId,
);
const opening = ref(false);
const rerunning = ref(false);
const forgetting = ref(false);
const busy = computed(() => opening.value || rerunning.value || forgetting.value);
const error = ref<string | null>(null);

watch(
  () => props.task.id,
  () => {
    error.value = null;
    checked.value = null;
  },
);

const open = async (task: AssistantTask): Promise<void> => {
  opening.value = true;
  error.value = null;
  try {
    const flowId = await AssistantApi.openFlow(task.id);
    await host.run({ type: "openFlow", flowId });
  } catch (err) {
    error.value = failureLine(err, "The flow could not be opened.");
  } finally {
    opening.value = false;
  }
};

const addCalculation = async (): Promise<void> => {
  const task = props.task;
  const flowId = output.value?.flow_id;
  if (!flowId || !canAddCalculation.value || busy.value || task.added_node_ids?.length) return;
  opening.value = true;
  error.value = null;
  try {
    const { node_ids } = await AssistantApi.addCalculation(task.id, flowId);
    emit("changed", { ...task, added_node_ids: node_ids });
    void host.run({ type: "reloadFlow", flowId });
  } catch (err) {
    error.value = failureLine(err, "The calculation could not be added.");
  } finally {
    opening.value = false;
  }
};

const rerun = async (): Promise<void> => {
  const id = props.task.id;
  rerunning.value = true;
  error.value = null;
  try {
    emit("changed", await AssistantApi.rerun(id));
  } catch (err) {
    error.value = failureLine(err, "The flow could not be run again.");
  } finally {
    rerunning.value = false;
  }
};

/** The answer the person checked before, run again on today's data and shown as its own card. */
const rerunChecked = async (id: string): Promise<void> => {
  const shownWith = props.task.id;
  rerunning.value = true;
  error.value = null;
  try {
    const fresh = await AssistantApi.rerun(id);
    if (props.task.id === shownWith) checked.value = fresh;
  } catch (err) {
    error.value = failureLine(err, "The answer you checked could not be run again.");
  } finally {
    rerunning.value = false;
  }
};

const judged = (verdict: Verdict | null, note: string | null): void => {
  emit("changed", withVerdict(props.task, verdict, note));
};

const judgedChecked = (verdict: Verdict | null, note: string | null): void => {
  if (checked.value) checked.value = withVerdict(checked.value, verdict, note);
};

// Forgotten for good: the card goes once core has deleted the answer.
const forget = async (id: string): Promise<void> => {
  forgetting.value = true;
  error.value = null;
  try {
    await forgetRecord(id);
    if (checked.value?.id === id) checked.value = null;
    emit("forgot", id);
  } catch (err) {
    error.value = failureLine(err, "The answer could not be forgotten.");
  } finally {
    forgetting.value = false;
  }
};

const askNext = (question: string): void => {
  const { provider, model, send_values } = settings.requestFor("assistant_ask");
  if (!provider) return;
  emit("ask", { question, ...sourcesOf(props.task), send_values, provider, model });
};

/** The card's question asked again at once, as the reading asked from it if one was, over its own
 * files and tables plus the one picked. */
const askWith = (table: AskTable): void => {
  const reading = askedReading[props.task.id];
  const question = reading ? readingAsk(props.task, reading).question : props.task.question;
  const { provider, model, send_values } = settings.requestFor("assistant_ask");
  if (!question || !provider || props.answering) return;
  const { table_ids, ...own } = sourcesOf(props.task);
  const id = props.task.id;
  askedAgain[id] = { id: table.id, name: itemName("table", table.label) };
  const body = {
    question,
    ...own,
    table_ids: [...table_ids, table.id],
    send_values,
    provider,
    model,
  };
  // A question that did not go out leaves the card as it was, so the pick can be made again.
  emit("ask", body, (sent) => {
    if (!sent) delete askedAgain[id];
  });
};

/** One of the model's readings of the card's question, asked at once (`readingAsk`), with the table
 * picked on the card if one was. */
const askReading = (option: string): void => {
  const { provider, model, send_values } = settings.requestFor("assistant_ask");
  if (!provider || props.answering) return;
  const id = props.task.id;
  askedReading[id] = option;
  const picked = askedAgain[id]?.id ?? null;
  emit(
    "ask",
    { ...readingAsk(props.task, option, picked), send_values, provider, model },
    (sent) => {
      if (!sent) delete askedReading[id];
    },
  );
};
</script>

<template>
  <div class="answer-card-host">
    <AnswerCard
      :task="task"
      :busy="busy"
      :hide-question="hideQuestion"
      can-ask-again
      :answering="answering"
      :page-schema-id="pageSchemaId"
      :asked-again-with="askedAgain[task.id]?.name ?? null"
      :asked-reading="askedReading[task.id] ?? null"
      :can-add-calculation="canAddCalculation"
      :can-build-instead="canBuildInstead"
      @build-instead="emit('build-instead')"
      @add="addCalculation"
      @open="open(task)"
      @rerun="rerun"
      @judged="judged"
      @ask="askNext"
      @ask-with="askWith"
      @ask-reading="askReading"
      @rerun-checked="rerunChecked"
      @forget="forget(task.id)"
    />
    <AnswerCard
      v-if="checked"
      :task="checked"
      :busy="busy"
      :hide-question="hideQuestion"
      data-testid="ask-checked-card"
      @open="checked && open(checked)"
      @rerun="checked && rerunChecked(checked.id)"
      @judged="judgedChecked"
      @forget="checked && forget(checked.id)"
    />
    <p v-if="error" class="assistant-error" data-testid="answer-error">{{ error }}</p>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.answer-card-host {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}
</style>
