<script setup lang="ts">
// One answer card wherever it is shown, with what the card does: open the flow, run it again, run
// the answer checked before again as a card of its own, forget, keep a verdict, and start a question
// a profile suggests. It takes the task and reads no store's card; every change goes out as an event
// for whoever keeps the task.
import { computed, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { forgetRecord } from "../../api/ai.api";
import {
  AssistantApi,
  type AskBody,
  type AssistantTask,
  type Verdict,
} from "../../api/assistant.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { failureLine } from "../../stores/assistant-requests";
import { useFlowStore } from "../../stores/flow-store";
import AnswerCard from "./AnswerCard.vue";
import { sourcesOf, withVerdict } from "./answerCard";

const props = defineProps<{ task: AssistantTask; hideQuestion?: boolean }>();
// The answer checked before, run again from this card; kept here unless the parent binds it.
const checked = defineModel<AssistantTask | null>("checked", { default: null });
const emit = defineEmits<{
  // A newer state of the task shown: run again, or a verdict given.
  (e: "changed", task: AssistantTask): void;
  (e: "forgot", id: string): void;
  // The task's flow is made and about to open: the last moment a chat card is still mounted.
  (e: "opening", taskId: string, flowId: number): void;
  (e: "opened", flowId: number): void;
  // A question a profile suggests, over that profile's own file or table.
  (e: "ask", body: AskBody): void;
}>();

const settings = useAiSettingsStore();
const flowStore = useFlowStore();
const router = useRouter();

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
    emit("opening", task.id, flowId);
    flowStore.setFlowId(flowId);
    await router.push({ name: "designer" });
    emit("opened", flowId);
  } catch (err) {
    error.value = failureLine(err, "The flow could not be opened.");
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
</script>

<template>
  <div class="answer-card-host">
    <AnswerCard
      :task="task"
      :busy="busy"
      :hide-question="hideQuestion"
      @open="open(task)"
      @rerun="rerun"
      @judged="judged"
      @ask="askNext"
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
