<script setup lang="ts">
// Group of consecutive planner events rendered as a single chat bubble
// with the role label "Agent" — visually parallel to AiMessage.vue's
// assistant bubble. Each event renders inside via the existing
// AiAgentEvent component (which knows how to format thinking events as
// markdown vs other kinds as mechanical summaries).
//
// AiAssistant.vue's `timelineItems` computed groups consecutive events
// between user/assistant messages into one of these bubbles, so the
// chat reads chronologically with each agent run's output collected at
// the position of its first event.

import { computed } from "vue";

import { useAiAgentStore, type AgentEvent } from "../../stores/ai-agent-store";
import { endingAskedBack, type ChatMessage } from "../../stores/ai-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import AiAgentEvent from "./AiAgentEvent.vue";
import AiAvatar from "./AiAvatar.vue";
import AiThinkingDots from "./AiThinkingDots.vue";
import type { GraphDiffPayload } from "./aiDiffTypes";
import { agentWords } from "./agentWords";
import type { ChangeOutcome } from "./changeOutcome";
import { isAgentEventHidden } from "./argSummary";
import { answerStep } from "./answerStep";
import { runProgress, workingLine } from "./agentProgress";
import AiResultFrame from "./frame/AiResultFrame.vue";
import { isSent } from "./frame/sentLine";

const props = withDefaults(
  defineProps<{
    events: AgentEvent[];
    /** The active run: the thinking dots render inside the card, not as a bubble below it. */
    isRunning?: boolean;
    /** The run's ending kept in the chat trail, for a run whose events are gone. */
    ending?: ChatMessage | null;
    /** The run's ending as the chat keeps it while its events are here too. */
    kept?: ChatMessage | null;
    /** The run adds the steps that work out a question about the data. */
    answersQuestion?: boolean;
    /** "Keep this as chat instead" took the run's change back. */
    withdrawn?: boolean;
    /** The flow the Designer shows. */
    designerFlowId?: number | null;
    /** The tab name of the flow this run worked on, when known. */
    flowName?: string | null;
    /** Whether the run's flow is currently open in core (`null` while unchecked). */
    flowOpen?: boolean | null;
    /** A run of the Designer's flow is going. */
    flowRunning?: boolean;
    /** The chat could answer the run's question from the tables now (a desktop, its last item, idle). */
    canAskTables?: boolean;
  }>(),
  {
    ending: null,
    kept: null,
    designerFlowId: null,
    flowName: null,
    flowOpen: null,
  },
);
const emit = defineEmits<{
  (e: "show-answer", nodeId: number): void;
  (e: "ask-tables"): void;
  (e: "open-flow", flowId: number): void;
}>();

const RUN_ENDS: ReadonlySet<string> = new Set(["complete", "awaiting_user_input"]);
// What the chat keeps of the run's ending, whether or not its events are here.
const keptEnd = computed(() => props.ending ?? props.kept ?? null);
const withdrawn = computed(() => props.withdrawn || keptEnd.value?.agentWithdrawn === true);
// The store's line between two runs; it opens a card that already shows where the run begins.
const isBoundary = ({ kind, payload }: AgentEvent): boolean =>
  kind === "info" && payload?.message === "── new agent run ──";
// `started` only opens the card; the path it names shows in the working line below. A run taken
// back says so in its own line instead of its ending.
const shownEvents = computed(() =>
  props.events.filter(
    (event, index) =>
      event.kind !== "started" &&
      !(index === 0 && isBoundary(event)) &&
      !(withdrawn.value && RUN_ENDS.has(event.kind)),
  ),
);
const progress = computed(() => runProgress(props.events));

// Per event, whether an earlier one already showed the words it carries, so they show once.
const wordsShownAt = computed<boolean[]>(() => {
  const seen = new Set<string>();
  return shownEvents.value.map((event) => {
    const words = agentWords(event);
    const shown = !!words && event.kind !== "thinking" && seen.has(words);
    if (words) seen.add(words);
    return shown;
  });
});
const working = computed(() => workingLine(progress.value));

// Show the fallback sentence at the bottom only when no shown event already carries those words.
const shownFallback = computed<string | null>(() => {
  const line = progress.value.fallback;
  if (!line) return null;
  const repeated = shownEvents.value.some((event) => {
    if (agentWords(event) === line) return true;
    if (event.kind !== "info" || isAgentEventHidden(event.kind, event.payload)) return false;
    const p = event.payload ?? {};
    return !("previous_status" in p) && typeof p.message === "string" && p.message.trim() === line;
  });
  return repeated ? null : line;
});

// Display HH:MM derived from the run's first event timestamp. Locale-
// aware via Intl.DateTimeFormat — ``hour: "numeric"`` + ``minute: "2-digit"``
// produces "10:23 AM" / "10:23" depending on the user's locale.
const startedAt = computed<number>(() => {
  if (props.events.length === 0) return props.ending?.createdAt ?? Date.now();
  return props.events[0].at;
});

const startedAtLabel = computed<string>(() => {
  try {
    return new Intl.DateTimeFormat(undefined, {
      hour: "numeric",
      minute: "2-digit",
    }).format(new Date(startedAt.value));
  } catch {
    return "";
  }
});

// The run's end (its change staged, or a question back): its AI record, the model it was started
// with, what it was given, and whether its change was accepted.
const diffStore = useAiDiffStore();
const completed = computed(() => {
  for (let i = props.events.length - 1; i >= 0; i -= 1) {
    const { kind, payload } = props.events[i];
    if (kind === "complete" || kind === "awaiting_user_input") return payload;
  }
  return null;
});
// A failed attempt is history once the proposal is ready. Keep the outcome and warnings visible.
const entries = computed(() => {
  const end = completed.value;
  const settled =
    !props.isRunning &&
    !withdrawn.value &&
    (Number(end?.op_count) > 0 || end?.stopped_early === true);
  const items = shownEvents.value.map((event, index) => ({
    event,
    key: event.kind + "-" + index + "-" + event.at,
    repeated: wordsShownAt.value[index],
    detail: settled && !RUN_ENDS.has(event.kind) && event.kind !== "tool_call_warned",
  }));
  return { main: items.filter((item) => !item.detail), log: items.filter((item) => item.detail) };
});

// What became of the run's change: the mark the chat keeps with its ending, else an accept this session.
const changeOf = (diffId: string | null): "accepted" | "rejected" | "undone" | null => {
  if (!diffId) return null;
  if (diffStore.undoneDiffIds?.includes(diffId)) return "undone";
  const kept = keptEnd.value;
  if (kept?.agentDiffId === diffId && kept.agentChange) return kept.agentChange;
  return diffStore.acceptedDiffIds.includes(diffId) ? "accepted" : null;
};
const accepted = (diffId: string | null) =>
  changeOf(diffId) === "accepted" ? ("accepted" as const) : null;
// The run's own change: decided, taken back, replaced, lost, or null while it waits for review.
const runDiffId = computed<string | null>(() => {
  const id = completed.value ? completed.value.diff_id : keptEnd.value?.agentDiffId;
  return typeof id === "string" ? id : null;
});
const outcome = computed<ChangeOutcome | null>(() => {
  const diffId = runDiffId.value;
  if (diffId === null) return null;
  const change = changeOf(diffId);
  if (change) return change;
  if (diffStore.replacedDiffIds?.includes(diffId)) return "replaced";
  const waiting = diffStore.waitingDiffs;
  return waiting && !waiting.some((diff) => diff.diff_id === diffId) ? "gone" : null;
});
// With its events gone a run shows no ending, so what differs from Accepted says so in a line.
const keptOutcomeLine = computed<string>(() => {
  if (props.events.length > 0 || withdrawn.value) return "";
  if (outcome.value === "undone") return "The change was undone.";
  return outcome.value === "replaced" ? "Replaced by a newer proposal" : "";
});

const agentStore = useAiAgentStore();
const isEnd = ({ kind }: AgentEvent): boolean =>
  RUN_ENDS.has(kind) || kind === "abort" || kind === "paused";
/** The run was stopped: no ending came for it, here or in a later card of the same run, before the
 * next run began; the newest run only when it was stopped, not when it failed or is cut off by a reload. */
const wasStopped = computed<boolean>(() => {
  if (props.isRunning || props.ending || withdrawn.value || props.events.length === 0) return false;
  if (props.events.slice(props.events.findLastIndex(isBoundary) + 1).some(isEnd)) return false;
  const last = props.events[props.events.length - 1]!;
  const all = agentStore.events;
  const at = all.findLastIndex((event) => event.at === last.at && event.kind === last.kind);
  if (at < 0) return false;
  const next = all.slice(at + 1).find((event) => isEnd(event) || isBoundary(event));
  return next ? isBoundary(next) : agentStore.status === "aborted";
});

// Where the answer to a question about the data shows: before the change is in the flow, and when
// the step it ends on cannot be told (a run kept from before its change was marked).
const ANSWER_PENDING = "Accept the change to see the answer.";
const ANSWER_UNTOLD =
  "If you accepted the change, right-click the last step it added, choose View Data and press Fetch Data.";
const WITHDRAWN = "Taken back: answered in the chat instead.";
const FLOW_CLOSED = "This flow is no longer open.";

const runFlowId = computed<number | null>(() => {
  const end = completed.value;
  const endDiff = end?.diff_payload as { flow_id?: unknown } | null | undefined;
  if (typeof endDiff?.flow_id === "number" && endDiff.flow_id > 0) return endDiff.flow_id;
  if (typeof end?.flow_id === "number" && end.flow_id > 0) return end.flow_id;
  for (let i = props.events.length - 1; i >= 0; i -= 1) {
    const fid = props.events[i].payload.flow_id;
    if (typeof fid === "number" && fid > 0) return fid;
  }
  const keptId = keptEnd.value?.agentFlowId;
  return typeof keptId === "number" && keptId > 0 ? keptId : null;
});

const runFlowLabel = computed<string>(() => {
  const explicit = props.flowName?.trim();
  if (explicit) return explicit;
  const kept = keptEnd.value?.agentFlowName?.trim();
  if (kept) return kept;
  const sentName = frame.value?.sent?.sources?.find((s) => s.kind === "flow" && s.name)?.name;
  if (sentName) return sentName;
  return runFlowId.value !== null ? `Flow ${runFlowId.value}` : "";
});

// Whether this run's flow is the one on screen in the Designer.
const onScreen = computed<boolean>(
  () =>
    props.designerFlowId != null &&
    (runFlowId.value === null || runFlowId.value === props.designerFlowId),
);
const notOnScreen = computed<boolean>(
  () => runFlowId.value !== null && props.designerFlowId !== runFlowId.value,
);
const canGoToFlow = computed<boolean>(
  () => notOnScreen.value && props.flowOpen === true && !props.isRunning && !withdrawn.value,
);
const flowClosed = computed<boolean>(
  () => notOnScreen.value && props.flowOpen === false && !props.isRunning && !withdrawn.value,
);
const goToFlow = (): void => {
  if (runFlowId.value !== null) emit("open-flow", runFlowId.value);
};

const frame = computed(() => {
  const kept = props.ending;
  if (kept) {
    return {
      recordId: kept.recordId ?? null,
      model: kept.answeredBy ?? null,
      sent: kept.sent ?? null,
      change: accepted(kept.agentDiffId ?? null),
    };
  }
  const end = completed.value;
  if (!end) return null;
  const by = end.answered_by as { provider?: string | null; model?: string | null } | undefined;
  return {
    recordId: typeof end.record_id === "string" ? end.record_id : null,
    model: by ? { provider: by.provider ?? null, model: by.model ?? null } : null,
    sent: isSent(end.sent) ? end.sent : null,
    change: accepted(typeof end.diff_id === "string" ? end.diff_id : null),
  };
});

/**
 * A question about the data whose steps the run staged: a line until its change is in the flow, then
 * the step that holds the answer, which the Designer on that flow opens; nothing once the change was
 * rejected. With its events gone the run reads its change and step from its kept ending, and a run
 * kept from before those were stored says nothing, as it did.
 */
const answer = computed<{ line: string } | { step: number } | null>(() => {
  if (!props.answersQuestion || withdrawn.value) return null;
  const end = completed.value;
  const kept = keptEnd.value;
  const diffId = end
    ? typeof end.diff_id === "string"
      ? end.diff_id
      : null
    : (kept?.agentDiffId ?? null);
  const staged = end ? typeof end.op_count === "number" && end.op_count > 0 : diffId !== null;
  if (!staged || diffId === null) return null;
  const isWaiting = diffStore.waitingDiffs?.some((waiting) => waiting.diff_id === diffId);
  if (isWaiting) return { line: ANSWER_PENDING };
  const change = changeOf(diffId);
  if (outcome.value === "replaced" || change === "undone") return null;
  if (change === "rejected" || (!end && change === null)) return null;
  const diff = end?.diff_payload as Partial<GraphDiffPayload> | null | undefined;
  const keptStep = kept?.agentDiffId === diffId ? kept.agentAnswerStep : undefined;
  const step =
    change === "accepted"
      ? (keptStep ?? answerStep(diff, diffStore.appliedNodeIds?.[diffId]))
      : null;
  if (step !== null && onScreen.value) return { step };
  if (notOnScreen.value && props.flowOpen !== null) return null;
  return { line: ANSWER_UNTOLD };
});
const answerLine = computed(() =>
  answer.value && "line" in answer.value ? answer.value.line : "",
);
const answerStepId = computed(() =>
  answer.value && "step" in answer.value ? answer.value.step : null,
);
const showAnswer = (): void => {
  if (answerStepId.value !== null && !props.flowRunning) emit("show-answer", answerStepId.value);
};

/** Whether the run ended having staged nothing and asked nothing back, from its events or its kept
 * ending. */
const stagedNothing = computed<boolean>(() => {
  if (props.isRunning || withdrawn.value) return false;
  for (let i = props.events.length - 1; i >= 0; i -= 1) {
    const { kind, payload } = props.events[i];
    if (kind === "awaiting_user_input") return false;
    if (kind !== "complete") continue;
    const ops = typeof payload.op_count === "number" ? payload.op_count : 0;
    const applied = Array.isArray(payload.applied) ? payload.applied.length : 0;
    return ops === 0 && applied === 0 && typeof payload.diff_id !== "string";
  }
  const kept = props.ending;
  return !!kept && !kept.agentDiffId && !endingAskedBack(kept);
});
// A question about the data whose run found no steps to add can still be answered from the tables.
const offersTables = computed(
  () => props.answersQuestion === true && props.canAskTables === true && stagedNothing.value,
);

const startedAtTooltip = computed<string>(() => {
  try {
    return new Date(startedAt.value).toLocaleString();
  } catch {
    return "";
  }
});
</script>

<template>
  <!-- Native <details> wraps the entire agent run so the user can
       collapse a verbose bubble (chain-of-thought + tool steps) to a
       single header line. Default open so new runs render expanded;
       <details> preserves expand state across re-renders without
       extra Vue ref plumbing. -->
  <details class="ai-agent-run" open>
    <summary class="ai-agent-run__header">
      <span class="ai-agent-run__chevron" aria-hidden="true">
        <span class="material-icons">expand_more</span>
      </span>
      <AiAvatar size="md" />
      <span class="ai-agent-run__role">Agent</span>
      <span
        v-if="notOnScreen && runFlowLabel"
        class="ai-agent-run__flow"
        data-testid="agent-run-flow"
      >
        on {{ runFlowLabel }}
      </span>
      <span v-if="startedAtLabel" class="ai-agent-run__sep" aria-hidden="true">·</span>
      <span v-if="startedAtLabel" class="ai-agent-run__time" :title="startedAtTooltip">
        {{ startedAtLabel }}
      </span>
    </summary>
    <AiResultFrame
      class="ai-agent-run__body"
      compact
      :details-label="entries.log.length ? 'Build details' : undefined"
      :state="frame ? 'done' : 'waiting'"
      waiting-text=""
      :record-id="frame?.recordId ?? null"
      :model="frame?.model ?? null"
      :sent="frame?.sent ?? null"
      :change="frame?.change ?? null"
      testid="agent-run"
    >
      <AiAgentEvent
        v-for="item in entries.main"
        :key="item.key"
        :event="item.event"
        :words-shown="item.repeated"
        :outcome="outcome"
      />
      <template v-if="entries.log.length" #meta>
        <AiAgentEvent
          v-for="item in entries.log"
          :key="item.key"
          :event="item.event"
          :words-shown="item.repeated"
        />
      </template>
      <div v-if="props.isRunning" class="ai-agent-run__thinking">
        <AiThinkingDots label="Agent is thinking" />
        <span class="ai-agent-run__working" data-testid="agent-run-working">{{ working }}</span>
      </div>
      <p v-else-if="shownFallback" class="ai-agent-run__fallback" data-testid="agent-run-fallback">
        {{ shownFallback }}
      </p>
      <p v-if="wasStopped" class="ai-agent-run__stopped" data-testid="agent-run-stopped">Stopped</p>
      <p v-if="keptOutcomeLine" class="ai-agent-run__hint" data-testid="agent-run-outcome">
        {{ keptOutcomeLine }}
      </p>
      <p v-if="withdrawn" class="ai-agent-run__hint" data-testid="agent-run-withdrawn">
        {{ WITHDRAWN }}
      </p>
      <p v-if="answerLine" class="ai-agent-run__hint" data-testid="agent-run-answer-hint">
        {{ answerLine }}
      </p>
      <button
        v-if="answerStepId !== null"
        type="button"
        class="ai-agent-run__answer"
        data-testid="agent-run-show-answer"
        :disabled="props.flowRunning"
        :title="
          props.flowRunning
            ? 'The flow is running. Try again when it is done.'
            : 'Opens the step that holds the answer and fetches its rows.'
        "
        @click="showAnswer"
      >
        Show the answer
      </button>
      <button
        v-if="canGoToFlow"
        type="button"
        class="ai-agent-run__answer"
        data-testid="agent-run-go-to-flow"
        @click="goToFlow"
      >
        Go to the flow
      </button>
      <p v-else-if="flowClosed" class="ai-agent-run__hint" data-testid="agent-run-flow-closed">
        {{ FLOW_CLOSED }}
      </p>
      <button
        v-if="offersTables"
        type="button"
        class="ai-agent-run__answer"
        data-testid="agent-run-ask-tables"
        title="Finds the tables that answer this question, this flow's first, and answers it in the chat."
        @click="emit('ask-tables')"
      >
        Answer from the tables instead
      </button>
    </AiResultFrame>
  </details>
</template>

<style scoped>
/* Refined card matching the assistant message bubble: white surface,
   1px border, soft elevation, 10px radius. The previous coloured left
   stripe competed with the inner-event accents, so we drop it. */
.ai-agent-run {
  padding: 10px 14px;
  border-radius: 10px;
  margin-bottom: 8px;
  background-color: var(--color-background-primary, #ffffff);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.04);
}

.ai-agent-run__header {
  display: flex;
  align-items: center;
  gap: 6px;
  cursor: pointer;
  user-select: none;
  list-style: none;
  padding: 0;
  border-radius: 4px;
  transition: background-color var(--transition-fast, 120ms ease);
}

/* Hide the default native disclosure triangle — we draw our own
   subtle inline chevron. */
.ai-agent-run__header::-webkit-details-marker {
  display: none;
}

/* Bigger, clearly clickable chevron — uses Material Icons expand_more
   so it visually matches the rest of the toolbar iconography. Rotates
   on [open]. */
.ai-agent-run__chevron {
  display: inline-flex;
  width: 22px;
  height: 22px;
  align-items: center;
  justify-content: center;
  border-radius: 4px;
  color: var(--color-text-secondary, #4a5568);
  background-color: transparent;
  transform: rotate(-90deg);
  transition:
    transform var(--transition-fast, 120ms ease),
    color var(--transition-fast, 120ms ease),
    background-color var(--transition-fast, 120ms ease);
}

.ai-agent-run__chevron .material-icons {
  font-size: 18px;
  line-height: 1;
}

.ai-agent-run[open] > .ai-agent-run__header > .ai-agent-run__chevron {
  transform: rotate(0deg);
}

.ai-agent-run__header:hover .ai-agent-run__chevron {
  color: var(--color-text-primary, #1a1a2e);
  background-color: var(--color-background-secondary, #f8f9fa);
}

.ai-agent-run__role {
  font-size: 11px;
  font-weight: 600;
  color: var(--color-text-secondary, #4a5568);
  line-height: 1;
}

.ai-agent-run__flow {
  font-size: 11px;
  color: var(--color-text-tertiary, #718096);
  line-height: 1;
  max-width: 180px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ai-agent-run__sep {
  color: var(--color-text-tertiary, #a0aec0);
  font-size: 11px;
  line-height: 1;
}

.ai-agent-run__time {
  font-size: 10px;
  color: var(--color-text-tertiary, #a0aec0);
  cursor: default;
  line-height: 1;
}

.ai-agent-run__body {
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin-top: 8px;
}

/* Inline thinking dots at the bottom of the active run's body. Sits
   slightly inset from the event-list so it reads as a footer of the
   card rather than another event row. */
.ai-agent-run__thinking {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 12px 2px;
  margin-top: 2px;
}

.ai-agent-run__working,
.ai-agent-run__fallback {
  font-size: 12px;
  color: var(--color-text-secondary, #4a5568);
}

.ai-agent-run__fallback {
  margin: 0;
}

.ai-agent-run__stopped {
  margin: 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary, #1a202c);
}

.ai-agent-run__hint {
  margin: 6px 0 0;
  font-size: 12px;
  color: var(--color-text-secondary, #4a5568);
}

.ai-agent-run__answer {
  align-self: flex-start;
  margin-top: 6px;
  padding: 4px 10px;
  border: 1px solid var(--color-accent, #7c3aed);
  border-radius: 6px;
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-accent, #7c3aed);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
}

.ai-agent-run__answer:hover:not(:disabled) {
  background-color: var(--color-background-secondary, #f8f9fa);
}

.ai-agent-run__answer:disabled {
  opacity: 0.5;
  cursor: default;
}
</style>
