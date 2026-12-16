<script setup lang="ts">
// A flow change opened in History: the person's words and the facts its record kept, in the frame every
// AI result sits in, with a way to the flow while it is open in the Designer.
import { computed, onMounted, ref } from "vue";
import { useRouter } from "vue-router";
import {
  forgetRecord,
  readRecord,
  type AiVerdict,
  type RecordDetail,
  type RecordLine,
} from "../../api/ai.api";
import { FlowApi } from "../../api/flow.api";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { failureLine } from "../../stores/assistant-requests";
import { useFlowStore } from "../../stores/flow-store";
import AiResultFrame from "../ai/frame/AiResultFrame.vue";
import { changeFacts, kindOf } from "./history";

const props = defineProps<{ line: RecordLine }>();
const emit = defineEmits<{
  (e: "judged", verdict: AiVerdict | null, note: string | null): void;
  (e: "forgot", id: string): void;
}>();

const flowStore = useFlowStore();
const diffStore = useAiDiffStore();
const router = useRouter();

const detail = ref<RecordDetail | null>(null);
const error = ref<string | null>(null);
const flowOpen = ref<boolean | null>(null);
const forgetting = ref(false);
const actionError = ref<string | null>(null);

// What the card says for a record core no longer keeps, or keeps for someone else.
const GONE = "This is no longer kept.";

const isNotFound = (err: unknown): boolean =>
  (err as { response?: { status?: number } } | null)?.response?.status === 404;

/** Whether the change's flow is open in the Designer now: its id, and its tab's name when kept. */
const checkFlowOpen = async (kept: RecordDetail): Promise<void> => {
  if (kept.flow_id === null) return;
  try {
    const open = await FlowApi.getAllFlows();
    flowOpen.value = open.some(
      (flow) =>
        flow.flow_id === kept.flow_id &&
        (kept.flow_name === null || (flow.display_name || flow.name) === kept.flow_name),
    );
  } catch {
    flowOpen.value = false;
  }
};

onMounted(async () => {
  try {
    detail.value = await readRecord(props.line.id);
  } catch (err) {
    error.value = isNotFound(err) ? GONE : failureLine(err, "This could not be read.");
    return;
  }
  void checkFlowOpen(detail.value);
});

const state = computed(() => (error.value ? "error" : detail.value ? "done" : "waiting"));
// Only the change waiting in this window can still be accepted or rejected.
const stagedNow = computed(
  () => !!detail.value?.diff_id && diffStore.currentDiff?.diff_id === detail.value.diff_id,
);
const facts = computed(() =>
  detail.value ? changeFacts(detail.value, new Date(), stagedNow.value) : [],
);
const model = computed(() =>
  detail.value ? { provider: detail.value.provider, model: detail.value.model } : null,
);
const kind = computed(() => kindOf(props.line.kind));

const judged = (verdict: AiVerdict | null, note: string | null): void => {
  if (detail.value) {
    detail.value.verdict = verdict ? { verdict, note, at: new Date().toISOString() } : null;
  }
  emit("judged", verdict, note);
};

const goToFlow = async (): Promise<void> => {
  const flowId = detail.value?.flow_id;
  if (flowId == null) return;
  flowStore.setFlowId(flowId);
  await router.push({ name: "designer" });
};

// Forgotten for good: History goes back to its list without this row.
const forget = async (): Promise<void> => {
  forgetting.value = true;
  actionError.value = null;
  try {
    await forgetRecord(props.line.id);
    emit("forgot", props.line.id);
  } catch (err) {
    actionError.value = failureLine(err, "This could not be forgotten.");
  } finally {
    forgetting.value = false;
  }
};
</script>

<template>
  <div class="history-change" data-testid="history-change">
    <AiResultFrame
      :state="state"
      :error="error"
      waiting-text="Reading…"
      :record-id="detail?.id ?? null"
      :model="model"
      :sent="detail?.sent ?? null"
      :verdict="detail?.verdict?.verdict ?? null"
      :note="detail?.verdict?.note ?? null"
      testid="history"
      @judged="judged"
    >
      <p class="history-change__kind">
        <i :class="['fa-solid', kind.icon]" aria-hidden="true"></i>
        {{ kind.label }}
      </p>
      <p v-if="line.question" class="history-change__asked" data-testid="history-change-asked">
        {{ line.question }}
      </p>
      <dl v-if="detail" class="history-change__facts">
        <template v-for="fact in facts" :key="fact.label">
          <dt>{{ fact.label }}</dt>
          <dd>{{ fact.value }}</dd>
        </template>
      </dl>
      <template #after>
        <div v-if="detail" class="history-change__actions">
          <button
            v-if="flowOpen === true"
            type="button"
            class="assistant-link"
            data-testid="history-go-to-flow"
            @click="goToFlow"
          >
            Go to the flow
          </button>
          <span
            v-else-if="flowOpen === false"
            class="history-change__closed"
            data-testid="history-flow-closed"
          >
            This flow is no longer open.
          </span>
          <button
            type="button"
            class="assistant-link"
            :disabled="forgetting"
            data-testid="history-forget"
            @click="forget"
          >
            Forget this
          </button>
        </div>
        <p v-if="actionError" class="assistant-error">{{ actionError }}</p>
      </template>
    </AiResultFrame>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.history-change {
  padding: var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  font-size: var(--font-size-sm);
}

.history-change__kind {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.history-change__asked {
  margin: 0;
  color: var(--color-text-primary);
  font-weight: var(--font-weight-medium);
  white-space: pre-wrap;
}

.history-change__facts {
  display: grid;
  grid-template-columns: auto 1fr;
  gap: var(--spacing-1) var(--spacing-3);
  margin: 0;
}

.history-change__facts dt {
  color: var(--color-text-tertiary);
}

.history-change__closed {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.history-change__facts dd {
  margin: 0;
  color: var(--color-text-primary);
}

.history-change__actions {
  display: flex;
  gap: var(--spacing-3);
  font-size: var(--font-size-xs);
}
</style>
