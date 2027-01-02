<script setup lang="ts">
// Single message renderer for the chat surface.
//
// Assistant messages render through the restricted markdown renderer so
// headings, lists, code blocks, and tables format correctly during streaming.
// User messages stay as plain text — markdown chars the user typed (e.g. a
// literal `*` in their question) shouldn't be silently transformed into
// emphasis. The assistant placeholder streams content into `content` while
// `pending=true`; we render a blinking caret as the visible streaming
// indicator alongside the rendered markdown.

import { computed } from "vue";

import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore, type ChatMessage } from "../../stores/ai-store";
import { ASK_MAX_SOURCES, useAssistantAskStore } from "../../stores/assistant-ask-store";
import type { AiVerdict } from "../../api/ai.api";
import { MAX_AI_SOURCES } from "../../views/DashboardsView/aiSourceScope";
import AnswerCardHost from "../assistant/AnswerCardHost.vue";
import { assistantHost } from "../assistant/host";
import AiAvatar from "./AiAvatar.vue";
import AiThinkingDots from "./AiThinkingDots.vue";
import NodeDesignHost from "./nodeDesigner/NodeDesignHost.vue";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import {
  catalogFlows,
  catalogTables,
  dashboardPrompt,
  dashboardTables,
  offersNewFlow,
  type CatalogFlowRow,
  type CatalogTableRow,
} from "./catalogTables";
import AiResultFrame from "./frame/AiResultFrame.vue";
import type { Sent } from "./frame/sentLine";
import { renderSafeMarkdown } from "../../lib/markdown";

const props = defineProps<{
  message: ChatMessage;
  // The trail's last message, and whether anything in the chat is being answered.
  last?: boolean;
  answering?: boolean;
}>();
const emit = defineEmits<{
  (e: "add-build", messageId: number): void;
  (e: "hand-to-agent", messageId: number): void;
  (e: "hand-to-new-flow", messageId: number): void;
  (e: "build-instead", messageId: number): void;
  (e: "take-back", messageId: number): void;
  (e: "answer-run", messageId: number, answer: "deny" | "once" | "flow"): void;
}>();

const aiStore = useAiStore();
const askStore = useAssistantAskStore();
const aiSettings = useAiSettingsStore();
const host = assistantHost();
const nodeDesign = useAiNodeDesignerStore();
const diffStore = useAiDiffStore();

const isAssistant = computed(() => props.message.role === "assistant");

// A data answer's card, by task id; it goes along when its flow opens.
const isAsk = computed(() => props.message.askTaskId !== undefined);
const askLine = computed(() => (isAsk.value ? aiStore.askLineFor(props.message) : ""));
const askTask = computed(() => {
  const id = props.message.askTaskId;
  return id && !askLine.value ? (askStore.tasks[id] ?? null) : null;
});
const askState = computed(() => {
  if (props.message.error) return "error";
  return props.message.pending && !askLine.value ? "waiting" : "done";
});

// A node-building reply whose card is still in memory; without one it reads as a plain reply.
const nodeCard = computed(() =>
  props.message.nodeDesign ? (nodeDesign.cards[props.message.id] ?? null) : null,
);

// Simple-build result: show an inline "Add to canvas" button while the diff is
// pending; flip to a confirmation once applied.
const hasBuild = computed(() => isAssistant.value && !!props.message.buildDiffId);
const buildAdded = computed(() => props.message.buildAdded === true);
const buildLabel = computed(() => {
  const n = props.message.buildOpCount ?? 0;
  return n > 0 ? `Add to canvas (${n} node${n === 1 ? "" : "s"})` : "Add to canvas";
});
// Code-mode Simple build: the FlowFrame script behind the nodes, collapsed
// under the text; opened by default when a failure names a line in it.
const hasCode = computed(() => isAssistant.value && !!props.message.buildCode);
const codeLines = computed<string[]>(() =>
  hasCode.value ? (props.message.buildCode as string).split("\n") : [],
);
const flaggedLine = computed<number | null>(() => props.message.buildCodeLine ?? null);
const isUser = computed(() => props.message.role === "user");
// A reply written from the catalog: its tables were on the menu the chat was given.
const fromCatalog = computed(() => !!props.message.sent?.sources.some((s) => s.offered));
// "Build this instead": the same words as a build, where Auto may have picked the wrong way to answer.
const canBuildInstead = computed(
  () =>
    !!props.last &&
    !props.answering &&
    !props.message.pending &&
    aiStore.canBuildFrom(props.message),
);
const offersBuild = computed(
  () => canBuildInstead.value && !isAsk.value && props.message.mayBuild === true && settled.value,
);

// The app's offer to undo the flow's last change, or to reject its waiting proposal, while that flow
// is the one on screen and, for a reject, the proposal it was made for still waits.
const canTakeBack = computed(() => {
  const { undoOffer, undoOfferDone, undoFlowId, undoDiffId } = props.message;
  if (!undoOffer || undoOfferDone || props.answering) return false;
  if (undoFlowId !== aiStore.designerFlowId) return false;
  if (undoOffer === "undo") return true;
  return undoDiffId !== undefined && diffStore.currentDiff?.diff_id === undoDiffId;
});

// The app's question whether it may run a flow, while that flow is the one on screen.
const asksToRun = computed(() => {
  const { runOffer, runOfferDone, runFlowId } = props.message;
  if (!runOffer || runOfferDone || props.answering) return false;
  return runFlowId === aiStore.designerFlowId;
});

// "Do this in the flow": under the last reply the chat wrote for a typed message, while nothing runs.
const canHand = computed(
  () =>
    isAssistant.value &&
    props.message.typedReply === true &&
    !isAsk.value &&
    !hasBuild.value &&
    !fromCatalog.value &&
    !offersBuild.value &&
    !!props.last &&
    !props.answering &&
    !props.message.pending &&
    !props.message.error &&
    props.message.agentRunAt === undefined &&
    !!props.message.content.trim() &&
    aiStore.matchesReply(props.message) &&
    aiStore.handsToAgent,
);

const settled = computed(() => isAssistant.value && !props.message.pending && !props.message.error);

// "Build in a new flow": under the last reply, when it offered to build a new flow with no flow open,
// while nothing runs.
const canBuildNewFlow = computed(
  () =>
    settled.value &&
    !!props.last &&
    props.message.typedReply === true &&
    !isAsk.value &&
    !hasBuild.value &&
    !canHand.value &&
    !offersBuild.value &&
    !props.answering &&
    props.message.agentRunAt === undefined &&
    aiStore.matchesReply(props.message) &&
    aiStore.handsToNewFlow &&
    offersNewFlow(props.message.content),
);

// The tables a catalog reply named, each with Open and, where tables can be added, Add to next question.
const catalogRows = computed<CatalogTableRow[]>(() => {
  if (!settled.value) return [];
  const row = aiStore.chatSources;
  const full = row.files.length + row.table_ids.length >= ASK_MAX_SOURCES;
  return catalogTables(props.message.sent, row.table_ids, full);
});
const addTable = (table: CatalogTableRow): void => {
  if (table.state !== "add") return;
  askStore.addTable({ key: `picked:table:${table.id}`, id: table.id, label: table.name });
};
const openTable = (table: CatalogTableRow): void => {
  void host.run({ type: "openCatalogTable", tableId: table.id });
};
// The registered flows a catalog reply named, each with Open.
const flowRows = computed<CatalogFlowRow[]>(() =>
  settled.value ? catalogFlows(props.message.sent) : [],
);
const openCatalogFlow = (flow: CatalogFlowRow): void => {
  void host.run({ type: "openCatalogFlow", registrationId: flow.id });
};

// Under a reply to a message that asked for a dashboard, where the AI dashboard builder is offered.
const canBuildDashboard = computed(
  () => settled.value && props.message.dashboardReply === true && aiSettings.aiUsable,
);
// The builder opens on the row's tables, the reply's and the conversation's; the prompt goes in
// memory (the drafted prompt from the reply when present, else the person's message).
const buildDashboard = (): void => {
  const prompt = dashboardPrompt(props.message.content, aiStore.questionOf(props.message.id));
  const tableIds = dashboardTables(
    props.message.sent,
    aiStore.chatSources.table_ids,
    MAX_AI_SOURCES,
    aiStore.tablesOf(props.message.id),
  );
  void host.run({ type: "buildDashboard", question: prompt, tableIds });
};
// The app's question whether to build a custom node, until it is answered.
const canAnswerOffer = computed(
  () =>
    settled.value &&
    props.message.nodeOffer !== undefined &&
    !props.message.nodeOfferDone &&
    !props.answering,
);
const canBuildNode = canAnswerOffer;
// The written answer follows the trail's end, so it is offered only while the question ends it.
const canAnswerInChat = computed(() => canAnswerOffer.value && props.last === true);
const buildNode = (): void => {
  void aiStore.buildNodeFromOffer(props.message.id);
};
const answerInChat = (): void => {
  void aiStore.answerNodeOfferInChat(props.message.id);
};

// Streaming caret only renders once content has started arriving; the
// pre-content "thinking" state shows the dots animation instead.
const showCaret = computed(
  () => props.message.pending && isAssistant.value && !!props.message.content,
);
const showThinking = computed(
  () => props.message.pending && isAssistant.value && !props.message.content,
);
const showEmptyHint = computed(
  () => isAssistant.value && !props.message.content && !props.message.pending,
);

const frameState = computed(() => {
  if (props.message.pending) return "waiting";
  return props.message.error ? "error" : "done";
});

// What core's record says the reply was given; nothing is shown without one.
const sent = computed<Sent | null>(() => props.message.sent ?? null);

const judged = (verdict: AiVerdict | null, note: string | null): void => {
  aiStore.keepVerdict(props.message.id, verdict, note);
};

// Assistant content rendered as sanitised HTML via the shared helper —
// see `lib/markdown.ts`: no images, no raw HTML, links as text.
const renderedHtml = computed<string>(() => {
  if (!isAssistant.value || !props.message.content) return "";
  return renderSafeMarkdown(props.message.content);
});

// Compact HH:MM time label, locale-aware via Intl.DateTimeFormat.
// Tooltip shows the full date/time so the user can drill into when an
// older message came in. Falls back to empty if `createdAt` was missing
// from a legacy persisted entry (sanitiser should populate it from `id`,
// but be defensive).
const timeLabel = computed<string>(() => {
  const ts = props.message.createdAt;
  if (typeof ts !== "number" || ts <= 0) return "";
  try {
    return new Intl.DateTimeFormat(undefined, {
      hour: "numeric",
      minute: "2-digit",
    }).format(new Date(ts));
  } catch {
    return "";
  }
});

const timeTooltip = computed<string>(() => {
  const ts = props.message.createdAt;
  if (typeof ts !== "number" || ts <= 0) return "";
  try {
    return new Date(ts).toLocaleString();
  } catch {
    return "";
  }
});
</script>

<template>
  <div
    class="ai-message"
    :class="{ 'is-user': isUser, 'is-assistant': isAssistant, 'is-answer': isAsk || !!nodeCard }"
    :data-testid="isAsk ? 'chat-answer' : undefined"
  >
    <!-- Assistant header: gradient avatar + sentence-case "AI" label + timestamp.
         Hidden for user messages — right-alignment + soft tint already signals identity. -->
    <div v-if="isAssistant" class="ai-message__header">
      <AiAvatar size="md" />
      <span class="ai-message__role">AI</span>
      <span v-if="timeLabel" class="ai-message__sep" aria-hidden="true">·</span>
      <span v-if="timeLabel" class="ai-message__time" :title="timeTooltip">
        {{ timeLabel }}
      </span>
    </div>
    <template v-if="isAsk">
      <AnswerCardHost
        v-if="askTask"
        :task="askTask"
        :hide-question="!message.askShowsQuestion"
        :last="last"
        :answering="answering"
        :can-build-instead="canBuildInstead"
        @build-instead="emit('build-instead', message.id)"
        @changed="askStore.putTask"
        @forgot="aiStore.forgetAsk"
        @ask="(body, done) => aiStore.askFromCard(body).then((sent) => done?.(sent))"
      />
      <AiResultFrame
        v-else
        :state="askState"
        :error="message.error ?? null"
        :waiting-text="message.askTaskId ? 'Waiting to start…' : 'Sending…'"
        testid="chat"
      >
        <p v-if="askLine" class="ai-message__hint" data-testid="chat-answer-line">
          {{ askLine }}
        </p>
      </AiResultFrame>
    </template>
    <NodeDesignHost v-else-if="nodeCard" :entry="nodeCard" />
    <component
      :is="isAssistant ? AiResultFrame : 'div'"
      v-else
      class="ai-message__body"
      v-bind="
        isAssistant
          ? {
              state: frameState,
              compact: true,
              error: message.error ?? null,
              model: message.answeredBy ?? null,
              sent,
              recordId: message.recordId ?? null,
              verdict: message.verdict ?? null,
              note: message.verdictNote ?? null,
              change: message.buildAdded ? 'accepted' : null,
              testid: 'chat',
              waitingText: '',
              onJudged: judged,
            }
          : {}
      "
    >
      <!-- Assistant: rendered by renderSafeMarkdown before v-html. -->
      <!-- eslint-disable-next-line vue/no-v-html -->
      <div
        v-if="isAssistant && message.content"
        class="ai-message__markdown"
        v-html="renderedHtml"
      />
      <!-- User: plain text. white-space: pre-wrap preserves newlines. -->
      <span v-else-if="message.content" class="ai-message__text">{{ message.content }}</span>
      <AiThinkingDots v-if="showThinking" label="Thinking" />
      <span v-if="showEmptyHint" class="ai-message__hint">[no response]</span>
      <span v-if="showCaret" class="ai-message__caret" aria-hidden="true">▍</span>
      <div v-if="message.error && !isAssistant" class="ai-message__error">{{ message.error }}</div>
      <!-- Simple-build (code mode): the script the nodes came from, or the one
           that failed with its line flagged. A plain <pre>, not an editor:
           it is read-only and the bubble must stay light. -->
      <details v-if="hasCode" class="ai-message__code" :open="flaggedLine !== null">
        <summary class="ai-message__code-summary">
          <i class="fa-solid fa-code"></i>
          <span>{{ flaggedLine !== null ? "Generated code (failed)" : "Generated code" }}</span>
        </summary>
        <pre class="ai-message__code-pre"><code><span
            v-for="(line, index) in codeLines"
            :key="index"
            class="ai-message__code-line"
            :class="{ 'is-flagged': index + 1 === flaggedLine }"
            v-text="line + '\n'"
          /></code></pre>
      </details>
      <!-- Simple-build: inline apply button (no separate review panel). -->
      <div v-if="hasBuild" class="ai-message__build">
        <button
          v-if="!buildAdded"
          type="button"
          class="ai-message__build-btn"
          @click="emit('add-build', message.id)"
        >
          <i class="fa-solid fa-circle-plus"></i>
          <span>{{ buildLabel }}</span>
        </button>
        <span v-else class="ai-message__build-done">
          <i class="fa-solid fa-circle-check"></i>
          Added to canvas
        </span>
      </div>
      <div v-if="canHand" class="ai-message__hand">
        <button
          type="button"
          class="ai-message__hand-btn"
          title="The agent adds the steps to this flow for you to review; nothing changes until you accept."
          data-testid="chat-hand-to-agent"
          @click="emit('hand-to-agent', message.id)"
        >
          <i class="fa-solid fa-wand-magic-sparkles" aria-hidden="true"></i>
          <span>Do this in the flow</span>
        </button>
      </div>
      <div v-if="canBuildNewFlow" class="ai-message__hand">
        <button
          type="button"
          class="ai-message__hand-btn"
          title="Opens a new draft flow in the Designer and stages these steps for you to review."
          data-testid="chat-build-new-flow"
          @click="emit('hand-to-new-flow', message.id)"
        >
          <i class="fa-solid fa-wand-magic-sparkles" aria-hidden="true"></i>
          <span>Build in a new flow</span>
        </button>
      </div>
      <div v-if="offersBuild" class="ai-message__hand">
        <button
          type="button"
          class="ai-message__hand-btn"
          title="Sends the same message as a build: the agent proposes steps to review."
          data-testid="chat-build-instead"
          @click="emit('build-instead', message.id)"
        >
          <i class="fa-solid fa-wand-magic-sparkles" aria-hidden="true"></i>
          <span>Build this instead</span>
        </button>
      </div>
      <div v-if="canTakeBack" class="ai-message__hand">
        <button
          type="button"
          class="ai-message__hand-btn"
          :disabled="aiStore.undoing"
          data-testid="chat-take-back"
          @click="emit('take-back', message.id)"
        >
          <i
            :class="[
              'fa-solid',
              message.undoOffer === 'reject' ? 'fa-xmark' : 'fa-arrow-rotate-left',
            ]"
            aria-hidden="true"
          ></i>
          <span>{{ message.undoOffer === "reject" ? "Reject" : "Undo" }}</span>
        </button>
      </div>
      <div v-if="asksToRun" class="ai-message__hand ai-message__hand--row">
        <button
          type="button"
          class="ai-message__hand-btn"
          :disabled="aiStore.startingRun"
          data-testid="chat-run-deny"
          @click="emit('answer-run', message.id, 'deny')"
        >
          <i class="fa-solid fa-xmark" aria-hidden="true"></i>
          <span>Deny</span>
        </button>
        <button
          type="button"
          class="ai-message__hand-btn"
          :disabled="aiStore.startingRun"
          title="Runs the flow now and asks again next time"
          data-testid="chat-run-once"
          @click="emit('answer-run', message.id, 'once')"
        >
          <i class="fa-solid fa-play" aria-hidden="true"></i>
          <span>Allow once</span>
        </button>
        <button
          type="button"
          class="ai-message__hand-btn"
          :disabled="aiStore.startingRun"
          title="Runs the flow now, and a run you ask for in this flow starts without this question until you close this window or sign out"
          data-testid="chat-run-flow"
          @click="emit('answer-run', message.id, 'flow')"
        >
          <i class="fa-solid fa-check-double" aria-hidden="true"></i>
          <span>Always allow in this flow</span>
        </button>
      </div>
      <div v-if="canBuildDashboard" class="ai-message__hand">
        <button
          type="button"
          class="ai-message__hand-btn"
          title="Opens a new dashboard with the AI builder, your question filled in"
          data-testid="chat-build-dashboard"
          @click="buildDashboard"
        >
          <i class="fa-solid fa-chart-column" aria-hidden="true"></i>
          <span>Build a dashboard with AI</span>
        </button>
      </div>
      <div v-if="canBuildNode || canAnswerInChat" class="ai-message__hand ai-message__hand--row">
        <button
          v-if="canBuildNode"
          type="button"
          class="ai-message__hand-btn"
          title="Opens the Node Designer on a new node and builds it from your request"
          data-testid="chat-build-node"
          @click="buildNode"
        >
          <i class="fa-solid fa-puzzle-piece" aria-hidden="true"></i>
          <span>Build this node</span>
        </button>
        <button
          v-if="canAnswerInChat"
          type="button"
          class="ai-message__hand-btn"
          data-testid="chat-node-answer"
          @click="answerInChat"
        >
          <span>Answer in chat instead</span>
        </button>
      </div>
      <template v-if="catalogRows.length > 0 || flowRows.length > 0" #after>
        <ul v-if="flowRows.length > 0" class="ai-message__tables" data-testid="chat-catalog-flows">
          <li v-for="flow in flowRows" :key="flow.id" class="ai-message__table">
            <i class="fa-solid fa-diagram-project ai-message__table-icon" aria-hidden="true"></i>
            <span class="ai-message__table-name" :title="flow.name">{{ flow.name }}</span>
            <button
              type="button"
              class="ai-message__table-btn"
              data-testid="chat-catalog-flow-open"
              @click="openCatalogFlow(flow)"
            >
              Open
            </button>
          </li>
        </ul>
        <ul
          v-if="catalogRows.length > 0"
          class="ai-message__tables"
          data-testid="chat-catalog-tables"
        >
          <li v-for="table in catalogRows" :key="table.id" class="ai-message__table">
            <i class="fa-solid fa-table ai-message__table-icon" aria-hidden="true"></i>
            <span
              class="ai-message__table-name"
              :title="table.virtual ? `${table.name} (a virtual table)` : table.name"
              >{{ table.label }}{{ table.virtual ? " (virtual)" : "" }}</span
            >
            <button
              type="button"
              class="ai-message__table-btn"
              :disabled="table.state !== 'add'"
              :title="table.state === 'full' ? 'The sources row holds six already' : undefined"
              data-testid="chat-catalog-add"
              @click="addTable(table)"
            >
              {{ table.state === "added" ? "Added" : "Add to next question" }}
            </button>
            <button
              type="button"
              class="ai-message__table-btn"
              data-testid="chat-catalog-open"
              @click="openTable(table)"
            >
              Open
            </button>
          </li>
        </ul>
      </template>
    </component>
    <!-- User footer: tiny inline timestamp, right-aligned inside the bubble. -->
    <div v-if="isUser && timeLabel" class="ai-message__user-time" :title="timeTooltip">
      {{ timeLabel }}
    </div>
  </div>
</template>

<style scoped>
.ai-message {
  display: flex;
  flex-direction: column;
  gap: 6px;
  margin-bottom: 8px;
}

/* User: right-aligned bubble, max 85% width, soft tint, asymmetric
   corners (sharper bottom-right toward "you"), no border. The right
   alignment + tint signals identity, so the role label is dropped. */
.ai-message.is-user {
  align-self: flex-end;
  max-width: 85%;
  margin-left: auto;
  padding: 8px 12px;
  border-radius: 10px 10px 4px 10px;
  background-color: var(--color-ai-subtle-hover);
  gap: 2px;
}

/* Assistant: full-width refined card. White surface, subtle border,
   gentle elevation, 10px radius. Roomier padding because the body
   often contains rich markdown (lists, code, tables). */
.ai-message.is-assistant {
  align-self: stretch;
  padding: 10px 14px;
  border-radius: 10px;
  background-color: var(--color-background-primary, #ffffff);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.04);
}

/* An answer card brings its own frame. */
.ai-message.is-answer {
  padding: 0;
  border: none;
  background-color: transparent;
  box-shadow: none;
}

.ai-message__header {
  display: flex;
  align-items: center;
  gap: 6px;
}

/* Sentence-case "AI" — modern apps have moved away from
   uppercase-shouting role labels. */
.ai-message__role {
  font-size: 11px;
  font-weight: 600;
  color: var(--color-text-secondary, #4a5568);
  line-height: 1;
}

.ai-message__sep {
  color: var(--color-text-tertiary, #a0aec0);
  font-size: 11px;
  line-height: 1;
}

.ai-message__time {
  font-size: 10px;
  color: var(--color-text-tertiary, #a0aec0);
  cursor: default;
  line-height: 1;
}

.ai-message__user-time {
  font-size: 10px;
  color: var(--color-text-tertiary, #a0aec0);
  text-align: right;
  cursor: default;
  line-height: 1;
}

.ai-message.is-user .ai-message__body {
  font-size: 13px;
  color: var(--color-text-primary, #24292e);
}

.ai-message.is-assistant .ai-message__body {
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
}

.ai-message__body {
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-word;
}

.ai-message__hint {
  font-style: italic;
  color: var(--color-text-muted, #6a737d);
}

.ai-message__caret {
  display: inline-block;
  margin-left: 2px;
  animation: ai-caret-blink 1s steps(1, end) infinite;
}

.ai-message__error {
  margin-top: 6px;
  padding: 6px 8px;
  border-radius: 6px;
  background-color: var(--color-danger-light, #ffe5e5);
  color: var(--color-danger, #c53030);
  font-size: 12px;
}

.ai-message__build {
  margin-top: 8px;
}

.ai-message__code {
  margin-top: 8px;
  font-size: 12px;
}

.ai-message__code-summary {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  cursor: pointer;
  color: var(--color-text-secondary, #6b7280);
  user-select: none;
}

.ai-message__code-pre {
  margin: 6px 0 0;
  padding: 8px 10px;
  border-radius: 6px;
  background-color: var(--color-background-soft, #f6f6f9);
  font-family: var(--font-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  font-size: 11.5px;
  line-height: 1.5;
  white-space: pre;
  overflow-x: auto;
}

.ai-message__code-line.is-flagged {
  display: inline-block;
  width: 100%;
  background-color: rgba(220, 38, 38, 0.12);
  box-shadow: inset 2px 0 0 var(--color-danger, #dc2626);
}

.ai-message__build-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 12px;
  border: none;
  border-radius: 6px;
  background-color: var(--color-accent, #6b4eff);
  color: #fff;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.ai-message__build-btn:hover {
  filter: brightness(1.05);
}

.ai-message__hand {
  margin-top: 8px;
}

.ai-message__hand--row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.ai-message__hand-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  border: 1px solid var(--color-accent, #6b4eff);
  border-radius: 6px;
  background-color: transparent;
  color: var(--color-accent, #6b4eff);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.ai-message__hand-btn:hover {
  background-color: var(--color-ai-subtle);
}

.ai-message__tables {
  container-type: inline-size;
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin: 0;
  padding: 0;
  list-style: none;
  white-space: normal;
}

.ai-message__table {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 12px;
}

@container (max-width: 330px) {
  .ai-message__table {
    display: grid;
    grid-template-columns: auto auto minmax(0, 1fr);
    justify-items: start;
  }

  .ai-message__table .ai-message__table-name {
    grid-column: 2 / -1;
    max-width: 100%;
  }

  .ai-message__table-btn:first-of-type {
    grid-column: 2;
  }
}

.ai-message__table-icon {
  color: var(--color-text-tertiary, #a0aec0);
}

.ai-message__table-name {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-weight: 600;
}

.ai-message__table-btn {
  padding: 2px 8px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  border-radius: 6px;
  background-color: transparent;
  color: var(--color-accent, #6b4eff);
  font-size: 12px;
  cursor: pointer;
}

.ai-message__table-btn:hover:enabled {
  background-color: var(--color-ai-subtle);
}

.ai-message__table-btn:disabled {
  color: var(--color-text-tertiary, #a0aec0);
  cursor: default;
}

.ai-message__build-done {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  font-weight: 600;
  color: var(--color-success, #16a34a);
}

/* ------------------------------------------------------------------ */
/* Markdown rendering for assistant messages.                          */
/* `:deep(...)` reaches into the v-html content from scoped CSS.       */
/* `white-space: normal` overrides the body's pre-wrap so paragraphs   */
/* don't keep stray indentation from the source markdown.              */
/* ------------------------------------------------------------------ */

.ai-message__markdown {
  white-space: normal;
}

.ai-message__markdown :deep(p) {
  margin: 0 0 8px;
}
.ai-message__markdown :deep(p:last-child) {
  margin-bottom: 0;
}

.ai-message__markdown :deep(h1),
.ai-message__markdown :deep(h2),
.ai-message__markdown :deep(h3),
.ai-message__markdown :deep(h4),
.ai-message__markdown :deep(h5),
.ai-message__markdown :deep(h6) {
  margin: 12px 0 6px;
  font-weight: 600;
  line-height: 1.25;
}
.ai-message__markdown :deep(h1) {
  font-size: 16px;
}
.ai-message__markdown :deep(h2) {
  font-size: 15px;
}
.ai-message__markdown :deep(h3) {
  font-size: 14px;
}
.ai-message__markdown :deep(h4),
.ai-message__markdown :deep(h5),
.ai-message__markdown :deep(h6) {
  font-size: 13px;
}

.ai-message__markdown :deep(ul),
.ai-message__markdown :deep(ol) {
  margin: 4px 0 8px;
  padding-left: 20px;
}
.ai-message__markdown :deep(li) {
  margin: 2px 0;
}
.ai-message__markdown :deep(li > p) {
  margin: 0;
}

.ai-message__markdown :deep(code) {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  background-color: var(--color-background-tertiary, #f1f3f5);
  color: var(--color-text-primary, #24292e);
}

.ai-message__markdown :deep(pre) {
  margin: 8px 0;
  padding: 8px 10px;
  border-radius: 6px;
  background-color: var(--color-background-tertiary, #f0f1f3);
  overflow-x: auto;
}
.ai-message__markdown :deep(pre code) {
  padding: 0;
  background: transparent;
  font-size: 12px;
  line-height: 1.45;
  white-space: pre;
}

.ai-message__markdown :deep(blockquote) {
  margin: 8px 0;
  padding: 4px 12px;
  border-left: 3px solid var(--color-border-primary, #d0d7de);
  color: var(--color-text-muted, #6a737d);
}

.ai-message__markdown :deep(a) {
  color: var(--color-accent-dark);
  text-decoration: underline;
}

.ai-message__markdown :deep(strong) {
  font-weight: 600;
}
.ai-message__markdown :deep(em) {
  font-style: italic;
}

.ai-message__markdown :deep(table) {
  border-collapse: collapse;
  margin: 8px 0;
  font-size: 12px;
}
.ai-message__markdown :deep(th),
.ai-message__markdown :deep(td) {
  border: 1px solid var(--color-border-primary, #d0d7de);
  padding: 4px 8px;
  text-align: left;
}
.ai-message__markdown :deep(th) {
  background-color: var(--color-background-tertiary, rgba(175, 184, 193, 0.15));
  font-weight: 600;
}

.ai-message__markdown :deep(hr) {
  border: 0;
  border-top: 1px solid var(--color-border-primary, #d0d7de);
  margin: 12px 0;
}

@keyframes ai-caret-blink {
  0%,
  50% {
    opacity: 1;
  }
  51%,
  100% {
    opacity: 0;
  }
}
</style>
