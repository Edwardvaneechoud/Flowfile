<script setup lang="ts">
// The assistant's chat: picker, messages, composer; the dock fills `context` with the sources row.

import { computed, nextTick, onMounted, onBeforeUnmount, ref, watch } from "vue";
import { ElMessage } from "element-plus";
import { useRoute, useRouter } from "vue-router";
import { useAiAgentStore, type AgentEvent } from "../../stores/ai-agent-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { isDecisionLine, useAiStore, type AiMode, type ChatMessage } from "../../stores/ai-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useDrawerStore } from "../../stores/drawer-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import { useFlowSyncStore } from "../../stores/flow-sync-store";
import { useAssistantAskStore } from "../../stores/assistant-ask-store";
import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useNodeDesignerStore } from "../../stores/node-designer-store";
import { useFlowExecution } from "../../composables/useFlowExecution";
import type { ProfileBody } from "../../api/assistant.api";
import { LOCAL_PROVIDER_ID, LOCAL_PROVIDER_LABEL } from "../../views/AiSettingsView/localModelApi";
import type { AiSettingsTabKey } from "../../views/AiSettingsView/aiSettingsTabs";
import AiAgentRun from "./AiAgentRun.vue";
import AiAvatar from "./AiAvatar.vue";
import AiDiffPanel from "./AiDiffPanel.vue";
import AiMessage from "./AiMessage.vue";
import AiMentionAutocomplete from "./AiMentionAutocomplete.vue";
import AiThinkingDots from "./AiThinkingDots.vue";
import { runProgress } from "./agentProgress";
import { chatTimeline, type TimelineItem } from "./chatTimeline";
import AiNotSetUp from "./frame/AiNotSetUp.vue";
import AiResultFrame from "./frame/AiResultFrame.vue";
import { useMentionAutocomplete } from "./useMentionAutocomplete";
import { promptPlaceholder } from "./nodeDesigner/nodeDesign";

const aiStore = useAiStore();
const aiSettings = useAiSettingsStore();
const flowStore = useFlowStore();
const flowSync = useFlowSyncStore();
const agentStore = useAiAgentStore();
const askStore = useAssistantAskStore();
const drawerStore = useDrawerStore();
const editorStore = useEditorStore();
const route = useRoute();
const router = useRouter();
const nodeDesign = useAiNodeDesignerStore();
const nodeDesigner = useNodeDesignerStore();

// The Node Designer's node chip: while it is in the row, every message builds that node.
const nodeChip = computed(() => aiStore.pageContext.find((c) => c.kind === "customNode") ?? null);
const nodeBusy = computed(() => nodeChip.value !== null && nodeDesign.busy);

type ProfileSource = Pick<ProfileBody, "file" | "table_id">;
defineSlots<{
  // Above the box; `busy` while the chat or the agent runs, `profile` puts a profile's card in the trail.
  context?(props: { busy: boolean; profile: (source: ProfileSource) => void }): unknown;
}>();

// "What's in this table?": its card goes into the trail.
const profile = (source: ProfileSource): void => {
  void aiStore.profileFromChat(source);
};

// Model popover anchored to the gear button in the header: a quick
// switcher for the device-wide provider / model (the same value
// Settings → AI → Assistant edits) plus a link to the full page. Agent
// behaviour lives on that page, not here. Closed by default; opens on
// gear click, closes on outside click or Esc.
const settingsOpen = ref(false);
const settingsAnchorRef = ref<HTMLElement | null>(null);

// Info popover — shows AI use cases / tips. Mutually exclusive with
// the settings popover (opening one closes the other). Same dismiss
// rules: outside-click + Esc.
const infoOpen = ref(false);
const infoAnchorRef = ref<HTMLElement | null>(null);

const composerText = ref("");
const composerTextarea = ref<HTMLTextAreaElement | null>(null);
const messageContainerRef = ref<HTMLElement | null>(null);
// Single disabled flag, set by the store when GET /ai/providers answers the
// router's 503 "AI features are disabled" contract.
const isDisabledByFlag = computed(() => aiSettings.aiDisabled);

// `@`-mention autocomplete. Source the candidate node list from the
// live VueFlow graph (populated once the Designer has shown a flow). When
// the instance isn't ready yet, surface only the bare kinds
// (`@flow`, `@selection`).
const mention = useMentionAutocomplete(composerTextarea, composerText, () => {
  const instance = flowStore.vueFlowInstance;
  if (!instance || aiStore.contextFlowId === null) return [];
  const liveNodes = instance.getNodes?.value ?? [];
  type LiveNode = { id: string; data?: { id?: number | string; label?: string | null } };
  return (liveNodes as LiveNode[]).map((node) => ({
    id: node.data?.id ?? node.id,
    name: node.data?.label ?? null,
  }));
});

// User-facing provider label: the wire id stays "local"; users see "On-device AI".
const providerLabel = (id: string): string =>
  id === LOCAL_PROVIDER_ID ? LOCAL_PROVIDER_LABEL : id;

// Model picker source: the same list Settings → AI and ⌘K offer.
const availableModels = computed<string[]>(() =>
  aiSettings.modelsForProvider(aiSettings.selectedProvider),
);

const showModelPicker = computed(() => availableModels.value.length >= 1);

const isAgentRunning = computed(
  () => agentStore.status === "running" || agentStore.status === "paused_drift",
);

// Agent_staged stage badge labels. The state machine has 4 stages
// for an "add" intent (classify → pick_type → pick_upstream →
// fill_settings) and 2 stages for a non-add intent (classify →
// single_stage_op). The numerator counts up through stages so the
// user sees concrete progress; the denominator reflects the path:
// 4 if op_kind is "add" (or unknown), 2 otherwise.
const STAGE_ORDER_ADD: Record<string, number> = {
  classify: 1,
  pick_type: 2,
  pick_upstream: 3,
  fill_settings: 4,
};
const STAGE_ORDER_OTHER: Record<string, number> = {
  classify: 1,
  single_stage_op: 2,
};

const STAGE_HUMAN_LABELS: Record<string, string> = {
  classify: "classifying intent",
  pick_type: "picking node type",
  pick_upstream: "picking upstream",
  fill_settings: "filling settings",
  single_stage_op: "applying operation",
};

const stageStepLabel = computed<string>(() => {
  const isAdd = agentStore.pickedOpKind === "add" || agentStore.pickedOpKind === null;
  const total = isAdd ? 4 : 2;
  const order = isAdd ? STAGE_ORDER_ADD : STAGE_ORDER_OTHER;
  const idx = order[agentStore.stage] ?? 1;
  return `Step ${idx}/${total}`;
});

const stageReadableLabel = computed<string>(
  () => STAGE_HUMAN_LABELS[agentStore.stage] ?? agentStore.stage,
);

// A file still uploading is not yet among the sources, so Send waits for it.
const uploading = computed(() => askStore.uploading > 0);

const canSend = computed(() =>
  nodeChip.value !== null
    ? !nodeDesign.busy &&
      !aiStore.isStreaming &&
      !isAgentRunning.value &&
      aiSettings.hasConfiguredProvider &&
      composerText.value.trim().length > 0
    : !aiStore.isStreaming &&
      !isAgentRunning.value &&
      !uploading.value &&
      !currentMode.value.disabled &&
      aiSettings.hasConfiguredProvider &&
      composerText.value.trim().length > 0 &&
      aiSettings.selectedProvider !== null,
);

// Whether the trail follows its end; scrolling up to read lets go, scrolling back down picks it up.
const STICK_DISTANCE_PX = 48;
let stuckToBottom = true;

const pinToBottom = (): void => {
  const el = messageContainerRef.value;
  if (el) el.scrollTop = el.scrollHeight;
};

const scrollToBottom = (): void => {
  stuckToBottom = true;
  void nextTick(() => {
    requestAnimationFrame(pinToBottom);
  });
};

const onMessagesScroll = (): void => {
  const el = messageContainerRef.value;
  if (!el) return;
  stuckToBottom = el.scrollHeight - el.scrollTop - el.clientHeight <= STICK_DISTANCE_PX;
};

// Content that grows after it is drawn (a card's answer, a chart, an image) moves no store value.
let trailResize: ResizeObserver | null = null;
let trailChildren: MutationObserver | null = null;

const stopObservingTrail = (): void => {
  trailResize?.disconnect();
  trailChildren?.disconnect();
  trailResize = null;
  trailChildren = null;
};

watch(
  messageContainerRef,
  (el, previous) => {
    previous?.removeEventListener("scroll", onMessagesScroll);
    stopObservingTrail();
    if (!el || typeof ResizeObserver === "undefined") return;
    el.addEventListener("scroll", onMessagesScroll, { passive: true });
    const resize = new ResizeObserver(() => {
      if (stuckToBottom) pinToBottom();
    });
    resize.observe(el);
    for (const child of Array.from(el.children)) resize.observe(child);
    const children = new MutationObserver((records) => {
      for (const record of records) {
        record.addedNodes.forEach((node) => {
          if (node instanceof Element) resize.observe(node);
        });
        record.removedNodes.forEach((node) => {
          if (node instanceof Element) resize.unobserve(node);
        });
      }
      if (stuckToBottom) pinToBottom();
    });
    children.observe(el, { childList: true });
    trailResize = resize;
    trailChildren = children;
  },
  { flush: "post" },
);

watch(
  () => aiStore.messages.length,
  () => scrollToBottom(),
);

watch(
  () => aiStore.messages.map((m) => m.content).join("\n"),
  () => scrollToBottom(),
);

// A settled reply gains its pills, thumbs and table row, which changes no message's content.
watch(
  () => aiStore.isStreaming,
  () => scrollToBottom(),
);

// A card grows when its answer lands, which changes no message's content.
watch(
  () =>
    aiStore.messages
      .map((m) =>
        m.askTaskId ? `${m.askTaskId}:${askStore.tasks[m.askTaskId]?.status ?? ""}` : "",
      )
      .join("\n"),
  () => scrollToBottom(),
);

// Agent-side scroll triggers. Agent events stream into agentStore.events
// (separate from aiStore.messages), so the watchers above never fire
// during an agent run. Track count + status here, plus a deep watch for
// streaming payload updates within an event (e.g., a thinking event's
// text accumulating tokens).
watch(
  () => agentStore.events.length,
  () => scrollToBottom(),
);

watch(
  () => agentStore.events,
  () => scrollToBottom(),
  { deep: true },
);

// Status flips drive the thinking placeholder bubble (visible while
// running). Both its appearance and disappearance change scrollHeight,
// so re-anchor to bottom on either edge.
watch(
  () => isAgentRunning.value,
  () => scrollToBottom(),
);

// A node card grows when its reply lands or it is applied, which changes no message's content.
watch(
  () =>
    Object.values(nodeDesign.cards)
      .map((c) => `${c.id}:${c.state}:${c.applied}:${c.undone}:${c.inert}`)
      .join(","),
  () => scrollToBottom(),
);

// A request carried over to the Node Designer is answered there once the node chip is in the row.
watch(
  () => nodeChip.value?.key ?? null,
  (key) => {
    if (key === null) return;
    const request = nodeDesign.take();
    if (request) void nodeDesign.send(request, { shown: null });
  },
  { immediate: true },
);

// The proposed change sits under the trail, so the trail's last line stays in view above it.
const diffStore = useAiDiffStore();
watch(
  () => [diffStore.currentDiff?.diff_id, diffStore.lastApplyResult],
  () => scrollToBottom(),
);

watch(
  () => [
    flowStore.flowId,
    route.fullPath,
    flowSync.closeCount,
    flowSync.rekeyedTo,
    agentStore.runFlowId,
    agentStore.status,
    diffStore.currentDiff?.diff_id,
  ],
  () => {
    void aiStore.refreshOpenFlows();
  },
);

onMounted(async () => {
  // A kept trail opens at its end, where the last answer and its buttons are.
  scrollToBottom();
  void aiStore.refreshOpenFlows();
  // Another part of the page may already be loading them.
  if (!aiSettings.providersLoading) await aiSettings.loadProviders();
  // Outside-click + Esc dismiss for the settings popover. The handlers
  // early-out when ``settingsOpen`` is false so they're cheap when idle.
  document.addEventListener("click", handleDocumentClick);
  document.addEventListener("keydown", handleDocumentKeydown);
});

onBeforeUnmount(() => {
  messageContainerRef.value?.removeEventListener("scroll", onMessagesScroll);
  stopObservingTrail();
  document.removeEventListener("click", handleDocumentClick);
  document.removeEventListener("keydown", handleDocumentKeydown);
});

const handleProviderChange = (event: Event): void => {
  const target = event.target as HTMLSelectElement;
  aiSettings.setSelectedProvider(target.value);
};

const handleModelChange = (event: Event): void => {
  const target = event.target as HTMLSelectElement;
  aiSettings.setSelectedModel(target.value || null);
};

const isLocalSelected = computed(() => aiSettings.isLocalSelected);

// Apply a Simple-build result onto the canvas (inline "Add to canvas" button).
const handleAddBuild = (messageId: number): void => {
  void aiStore.addBuiltFlow(messageId);
};

// "Do this in the flow" under a written reply: the message it answered goes to the agent.
const handleHandToAgent = (messageId: number): void => {
  void aiStore.handToAgent(messageId);
};
const handleHandToNewFlow = (messageId: number): void => {
  void aiStore.handToNewFlow(messageId);
};

let sending: { text: string; ranAgent: boolean } | null = null;
watch(
  isAgentRunning,
  (running) => {
    if (sending && running) sending.ranAgent = true;
  },
  { flush: "sync" },
);

const restoreDraft = (): void => {
  if (sending && !composerText.value) composerText.value = sending.text;
  sending = null;
};

const handleSend = async (): Promise<void> => {
  if (!canSend.value) return;
  const text = composerText.value.trim();
  aiStore.streamError = null;
  if (!aiStore.validateComposer(text)) return;
  const draft = { text: composerText.value, ranAgent: false };
  sending = draft;
  composerText.value = "";
  exitRecallMode();
  const picked = [...askStore.pickedTables];
  const before = aiStore.messages.length;
  let completed = false;
  try {
    await dispatchSend(text);
    const last = aiStore.messages.at(-1);
    const card = last?.askTaskId ? askStore.tasks[last.askTaskId] : undefined;
    completed =
      !aiStore.streamError &&
      !last?.error &&
      (!last?.askTaskId || (card?.status === "done" && !aiStore.askLines[last.askTaskId])) &&
      !(draft.ranAgent && (agentStore.status === "failed" || agentStore.status === "aborted"));
  } finally {
    if (sending === draft && !completed) restoreDraft();
  }
  if (sending !== draft) return;
  sending = null;
  if (aiStore.messages.length > before) {
    for (const table of picked) {
      if (askStore.pickedTables.includes(table)) askStore.removeTable(table.key);
    }
  }
};

const dispatchSend = async (text: string): Promise<void> => {
  // On the Node Designer with the node chip in the row: no router, no mode.
  if (nodeChip.value !== null) {
    await nodeDesign.send(text);
    return;
  }

  // Simple build is a universal mode (local or cloud): generate a whole flow
  // in one response, surfaced with an inline "Add to canvas" button.
  if (aiStore.mode === "simple") {
    await aiStore.generateFlowFromComposer(text);
    return;
  }

  // The local model can't drive the tool-calling agent, so its only other mode
  // is plain chat (the mode dropdown hides auto/agent for local).
  if (isLocalSelected.value) {
    await aiStore.sendMessage(text);
    return;
  }

  if (aiStore.mode === "agent") {
    // a banner belongs to a run the chat started, not to this one
    aiStore.dismissPromotionBanner();
    const flowId = aiStore.contextFlowId;
    if (flowId === null) {
      // Build without the page's flow (outside the Designer, or its chip
      // removed) — surface the gap as a chat-side error rather than silently no-op'ing.
      aiStore.streamError = "Open a flow in the Designer first.";
      return;
    }
    const promptWithHistory = aiStore.agentPrompt(text);
    const heldValues = aiStore.agentPromptHoldsValues(text);
    aiStore.appendMessages({ role: "user", content: `[Agent] ${text}` });

    // the tables attached now, then those the last run on this flow started from
    const tableIds = aiStore.agentTables(flowId);
    aiStore.noteAgentSources(flowId, tableIds);
    const sid = agentStore.sessionForFollowup(flowId, aiSettings.selectedAgentSurface);
    if (sid !== null) {
      await agentStore.resumeAfterMessage(sid, aiStore.agentPrompt(text, undefined, false), {
        selected_node_ids: [...aiStore.contextNodeIds],
        table_ids: tableIds,
      });
      return;
    }

    // The agent's own model (Settings, AI), else the main pick; a null model lets the
    // backend pick a tool-capable one from ``Provider.surface_models[surface]``.
    const agentPick = aiSettings.requestFor("agent");
    await agentStore.start(
      {
        flow_id: flowId,
        prompt: promptWithHistory,
        asked: text.trim(),
        // Surface is user-selectable under Settings → AI → Assistant.
        // Default is ``agent_staged`` (multi-stage planner with batched diff).
        // ``agent_live`` (REPL-style; applies each step live) and
        // ``agent_complex`` (single-shot full catalog) are opt-ins.
        surface: aiSettings.selectedAgentSurface,
        provider: agentPick.provider ?? "anthropic",
        model: agentPick.model,
        send_values: agentPick.send_values,
        // Opt-in verify-completion gate. Default off; toggled on the same
        // settings page so a multi-step plan that ends prematurely gets one
        // auto-correction round.
        verify_plan_completion: aiSettings.verifyPlanCompletion,
        selected_node_ids: aiStore.contextNodeIds.length ? aiStore.contextNodeIds : null,
        table_ids: tableIds,
      },
      { heldValues },
    );
    return;
  }

  await aiStore.sendMessage(text);
};

const handleAbort = (): void => {
  if (nodeBusy.value) {
    nodeDesign.cancel();
    return;
  }
  restoreDraft();
  if (agentStore.status === "running" || agentStore.status === "paused_drift") {
    void agentStore.abort();
    return;
  }
  aiStore.abortStream();
};

const handleAgentResumeContinue = async (): Promise<void> => {
  const sid = agentStore.currentSessionId;
  if (!sid) return;
  await agentStore.resumeContinue(sid);
};

// "Keep this as chat instead": the run stops and that one message is answered as chat.
const handleUndoPromotion = async (): Promise<void> => {
  await aiStore.undoPromotion();
};

const handleAcceptPromotion = (): void => {
  aiStore.acceptPromotion();
};

const keepAsChatTitle = computed<string>(() =>
  aiStore.promotionBanner?.handed
    ? "Stops the agent and takes back what it staged; the written reply stays as it is."
    : "Stops the agent, takes back what it staged and answers this message in the chat instead.",
);

// Unified mode dropdown next to Send. Persisted via the store's
// sessionStorage `mode` key so refresh keeps the user's choice
// within the same tab.
const handleModeChange = (event: Event): void => {
  const target = event.target as HTMLSelectElement;
  aiStore.setMode(target.value as AiMode);
};

// The menu, keyboard shortcut, help and send guard use the same available actions.
interface ModeOption {
  value: AiMode;
  label: string;
  hint: string;
  disabled?: boolean;
}

const simpleBuild = computed(() => isLocalSelected.value || aiSettings.simpleBuildPreferred);
const liveBuild = computed(
  () => !simpleBuild.value && aiSettings.selectedAgentSurface === "agent_live",
);
const modes = computed<ModeOption[]>(() => {
  const options: ModeOption[] = [];
  if (!isLocalSelected.value) {
    options.push({
      value: "auto",
      label: "Auto",
      hint: "Ask a question or describe a change to review.",
    });
  }
  options.push({
    value: "chat",
    label: "Ask",
    hint: "Get an explanation or a data answer without changing the flow.",
  });
  const disabled = aiStore.contextFlowId === null;
  options.push({
    value: simpleBuild.value ? "simple" : "agent",
    label: disabled ? "Build · open a flow" : liveBuild.value ? "Build · Live" : "Build",
    hint: disabled
      ? "Open a flow in the Designer and include it in the sources to use Build."
      : simpleBuild.value
        ? "Generate a whole flow, then choose whether to add it to the canvas."
        : liveBuild.value
          ? "Live applies changes to the canvas immediately, without review."
          : "Describe the changes you want to review before applying them.",
    disabled,
  });
  return options;
});

// A provider change must never turn a Simple build into a Live edit.
watch(
  [isLocalSelected, simpleBuild],
  ([local, simple]) => {
    if (
      (local && aiStore.mode === "auto") ||
      (!simple && aiStore.mode === "simple" && liveBuild.value)
    ) {
      aiStore.setMode("chat");
    } else if (aiStore.mode === "simple" || aiStore.mode === "agent") {
      aiStore.setMode(simple ? "simple" : "agent");
    }
  },
  { immediate: true },
);

const currentMode = computed(
  () => modes.value.find((m) => m.value === aiStore.mode) ?? modes.value[0],
);
const appliesLive = computed(
  () =>
    nodeChip.value === null &&
    aiStore.mode === "agent" &&
    liveBuild.value &&
    !currentMode.value.disabled,
);
const placeholder = computed(() => {
  if (nodeChip.value !== null) {
    const controls = nodeDesigner.sections.reduce((n, s) => n + s.components.length, 0);
    return promptPlaceholder(nodeDesigner.sourceFile, controls);
  }
  if (currentMode.value.disabled) return "Open a flow or switch modes…";
  if (aiStore.mode === "simple") return "Describe a flow to generate…";
  if (aiStore.mode === "agent") return "Describe a change to this flow…";
  if (aiStore.mode === "auto") return "Ask a question or describe a change…";
  return "Ask about Flowfile or your data…";
});

const toggleSettings = (): void => {
  settingsOpen.value = !settingsOpen.value;
  if (settingsOpen.value) infoOpen.value = false;
};

const toggleInfo = (): void => {
  infoOpen.value = !infoOpen.value;
  if (infoOpen.value) settingsOpen.value = false;
};

// Outside-click + Esc dismiss for both popovers. Each branch checks
// containment against its own anchor wrapper so a click on the gear
// button doesn't immediately close the settings popover it just opened.
const handleDocumentClick = (event: MouseEvent): void => {
  const target = event.target as Node | null;
  if (target === null) return;
  if (settingsOpen.value) {
    const wrapper = settingsAnchorRef.value;
    if (!wrapper || !wrapper.contains(target)) {
      settingsOpen.value = false;
    }
  }
  if (infoOpen.value) {
    const wrapper = infoAnchorRef.value;
    if (!wrapper || !wrapper.contains(target)) {
      infoOpen.value = false;
    }
  }
};

const handleDocumentKeydown = (event: KeyboardEvent): void => {
  if (event.key !== "Escape") return;
  if (settingsOpen.value) settingsOpen.value = false;
  if (infoOpen.value) infoOpen.value = false;
};

const handleAgentResumeDiscard = async (): Promise<void> => {
  const sid = agentStore.currentSessionId;
  if (!sid) return;
  await agentStore.resumeDiscard(sid);
};

const handleClear = (): void => {
  aiStore.clearMessages();
  // Wipe the agent event trail + persisted state so the conversation is
  // genuinely empty after clicking Clear, from any page.
  agentStore.clear();
};

// Empty-state suggestions for what is in view; a click fills the box, it does not send.
const SUGGESTIONS = {
  data: ["How many rows are there?", "Which columns have empty values?", "Show the first 10 rows"],
  flow: [
    "What does this flow do?",
    "Add a step that removes duplicate rows",
    "Rename the columns to lower case",
  ],
  none: [
    "How do I read a CSV file?",
    "How do I connect to a database?",
    "How do I run a flow every day?",
  ],
} as const;

const suggestionChips = computed<readonly string[]>(() => {
  if (nodeChip.value !== null || currentMode.value.disabled) return [];
  if (aiStore.mode === "simple")
    return ["Build a flow that reads a CSV and removes duplicate rows"];
  if (aiStore.mode === "agent") return SUGGESTIONS.flow.slice(1);
  const shown = aiStore.contextTables.length + askStore.pickedTables.length + askStore.files.length;
  if (shown > 0) return SUGGESTIONS.data;
  if (aiStore.contextFlowId === null) return SUGGESTIONS.none;
  return aiStore.mode === "chat"
    ? [SUGGESTIONS.flow[0], ...SUGGESTIONS.data.slice(0, 2)]
    : SUGGESTIONS.flow;
});

const handleSuggestionPick = (text: string): void => {
  composerText.value = text;
  void nextTick(() => {
    composerTextarea.value?.focus();
  });
};

// Navigate to Settings → AI (providers, assistant defaults, on-device AI).
// Closes the popover first to avoid a flash of the open menu during the
// route transition.
const openAiSettings = (tab: AiSettingsTabKey): void => {
  settingsOpen.value = false;
  void router.push({ name: "ai", query: { tab } });
};

// Terminal-style ↑/↓ prompt-history recall. Reads from the persisted
// chat (already capped at 200 messages per flow in localStorage); no
// new persistence layer. Recall mode is entered when the composer is
// empty and the user presses ↑; any real keystroke exits it.
const recallIndex = ref<number | null>(null);
const recallAnchor = ref<string>("");

const userPromptHistory = computed<string[]>(() => {
  const out: string[] = [];
  for (let i = aiStore.messages.length - 1; i >= 0; i--) {
    const m = aiStore.messages[i];
    if (m.role !== "user") continue;
    // Strip [Agent] / [Lineage] prefixes — handleSend re-adds the
    // appropriate one based on the current mode.
    out.push(m.content.replace(/^\[(Agent|Lineage)\]\s*/, ""));
  }
  return out;
});

const hasHistory = computed(() => userPromptHistory.value.length > 0);

const moveCursorToEnd = (): void => {
  void nextTick(() => {
    const el = composerTextarea.value;
    if (!el) return;
    const len = el.value.length;
    el.setSelectionRange(len, len);
  });
};

const exitRecallMode = (): void => {
  recallIndex.value = null;
  recallAnchor.value = "";
};

// direction: +1 = older, -1 = newer. Returns true if the keystroke was
// handled (caller should preventDefault).
const tryRecall = (direction: 1 | -1): boolean => {
  const history = userPromptHistory.value;
  if (history.length === 0) return false;

  if (recallIndex.value === null) {
    // Entering recall mode — only when going back (↑) and composer is empty.
    if (direction !== 1 || composerText.value !== "") return false;
    recallAnchor.value = composerText.value;
    recallIndex.value = 0;
    composerText.value = history[0];
    moveCursorToEnd();
    return true;
  }

  const next = recallIndex.value + direction;
  if (next < 0) {
    // ↓ past the most recent — exit recall mode, restore anchor.
    recallIndex.value = null;
    composerText.value = recallAnchor.value;
    moveCursorToEnd();
    return true;
  }
  if (next >= history.length) {
    // ↑ past the oldest — stay put, but consume the keystroke.
    return true;
  }
  recallIndex.value = next;
  composerText.value = history[next];
  moveCursorToEnd();
  return true;
};

const cycleMode = (): void => {
  if (aiStore.isStreaming || isAgentRunning.value) return;
  const cycle = modes.value.filter((m) => !m.disabled).map((m) => m.value);
  const idx = cycle.indexOf(aiStore.mode);
  const next = cycle[(idx + 1) % cycle.length];
  aiStore.setMode(next);
};

// Platform-aware modifier label for the keyboard hints. ⌘ on Mac, Ctrl
// elsewhere. `event.metaKey` covers ⌘ on Mac and the Windows key on
// other platforms; we also accept `ctrlKey` so the binding works for
// the user community that habitually reaches for Ctrl regardless.
const isMacPlatform =
  typeof navigator !== "undefined" && /Mac|iPhone|iPad|iPod/.test(navigator.platform);
const modKeyLabel = isMacPlatform ? "⌘" : "Ctrl";

const handleComposerKeydown = (event: KeyboardEvent): void => {
  // Let the mention autocomplete intercept Up/Down/Enter/Tab/Escape
  // before the composer's own Enter-to-send guard fires.
  if (mention.onKeyDown(event)) return;

  // ⌘/Ctrl + Shift + M — cycle the available modes.
  // `event.code === "KeyM"` is layout-independent so the binding works on
  // non-QWERTY keyboards too.
  if ((event.metaKey || event.ctrlKey) && event.shiftKey && event.code === "KeyM") {
    event.preventDefault();
    cycleMode();
    return;
  }

  // ↑/↓ — terminal-style prompt history. Skip when modifier keys are held
  // so OS / text-selection shortcuts (Shift+↑, Cmd+↑, Alt+↑) still work.
  if (event.key === "ArrowUp" && !event.shiftKey && !event.altKey && !event.metaKey) {
    if (tryRecall(1)) {
      event.preventDefault();
      return;
    }
  }
  if (event.key === "ArrowDown" && !event.shiftKey && !event.altKey && !event.metaKey) {
    if (tryRecall(-1)) {
      event.preventDefault();
      return;
    }
  }

  // Enter sends, Shift+Enter inserts a newline. Mirrors most chat UIs.
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    void handleSend();
  }
};

const handleComposerInput = (): void => {
  mention.onInput();
  // Real user input exits recall mode. Programmatic updates from
  // tryRecall() don't fire input events, so this only flips on actual
  // typing/editing.
  if (recallIndex.value !== null) {
    exitRecallMode();
  }
};

const kbdHint = computed<string>(() => {
  if (aiStore.isStreaming || isAgentRunning.value || nodeBusy.value) return "";
  if (composerText.value.length > 0)
    return appliesLive.value ? "↵ applies live" : "↵ to send · ⇧↵ for newline";
  if (hasHistory.value) return appliesLive.value ? "↑ to recall" : "↑ to recall · ↵ to send";
  return "";
});

const handleMentionPick = (candidate: Parameters<typeof mention.pick>[0]): void => {
  mention.pick(candidate);
};

const handleMentionDismiss = (): void => {
  mention.close();
};

const handleMentionHover = (index: number): void => {
  mention.setActiveIndex(index);
};

// Render the drift banner's per-id rows with typed labels:
// "Filter node 6 was deleted" / "Manual-input node 3 was added
// externally". Falls back to "Node {id}" when the snapshot didn't
// capture a type.
const _formatNodeType = (nodeType: string): string => {
  if (!nodeType) return "Node";
  const pretty = nodeType.replace(/_/g, "-");
  return pretty.charAt(0).toUpperCase() + pretty.slice(1) + " node";
};
const formatDriftRemoval = (id: number): string => {
  const nt = agentStore.driftDetail?.nodeTypes?.[id];
  return `${_formatNodeType(nt ?? "")} ${id} was deleted`;
};
const formatDriftExternalAdd = (id: number): string => {
  const nt = agentStore.driftDetail?.nodeTypes?.[id];
  return `${_formatNodeType(nt ?? "")} ${id} was added externally`;
};

// Runs belong to the conversation and show on every page.
const trailEvents = computed<AgentEvent[]>(() => agentStore.events);

// Messages and agent runs in time order (`chatTimeline.ts`).
const timelineItems = computed<TimelineItem[]>(() =>
  chatTimeline(aiStore.messages, trailEvents.value),
);

// A run's ending as the chat keeps it while its events are here too, by the `at` of its last ending.
const keptEnding = (item: TimelineItem): ChatMessage | null => {
  if (item.kind !== "agent_run" || item.ending) return null;
  for (let i = item.events.length - 1; i >= 0; i -= 1) {
    const { kind, at } = item.events[i];
    if (kind === "complete" || kind === "awaiting_user_input") {
      return aiStore.messages.find((m) => m.agentRunAt === at) ?? null;
    }
  }
  return null;
};

// The flow an agent run worked on, from its events or kept ending.
const runFlowIdOf = (item: TimelineItem): number | null => {
  if (item.kind !== "agent_run") return null;
  for (let i = item.events.length - 1; i >= 0; i -= 1) {
    const payload = item.events[i].payload;
    const diff = payload.diff_payload as { flow_id?: unknown } | null | undefined;
    if (typeof diff?.flow_id === "number" && diff.flow_id > 0) return diff.flow_id;
    if (typeof payload.flow_id === "number" && payload.flow_id > 0) return payload.flow_id;
  }
  const kept = item.ending ?? keptEnding(item);
  return typeof kept?.agentFlowId === "number" && kept.agentFlowId > 0 ? kept.agentFlowId : null;
};

const runFlowName = (item: TimelineItem): string | null => {
  if (item.kind !== "agent_run") return null;
  const kept = item.ending ?? keptEnding(item);
  return aiStore.flowNameOf(runFlowIdOf(item), kept?.agentFlowName);
};

const runFlowOpen = (item: TimelineItem): boolean | null => aiStore.isFlowOpen(runFlowIdOf(item));

const openFlow = async (flowId: number): Promise<void> => {
  flowStore.setFlowId(flowId);
  await router.push({ name: "designer" });
};

// A run right after a question about the data that went to the agent works out its answer.
const followsDataQuestion = (idx: number): boolean => {
  const before = timelineItems.value[idx - 1];
  return before?.kind === "message" && before.data.dataQuestion === true;
};

// Nothing after the item but the app's own accept and reject lines.
const isLastTurn = (idx: number): boolean =>
  timelineItems.value
    .slice(idx + 1)
    .every((item) => item.kind === "message" && isDecisionLine(item.data));

// "Answer from the tables instead" under such a run: as the chat's last turn, while idle.
const canAskTables = (idx: number): boolean =>
  isLastTurn(idx) &&
  !aiStore.isStreaming &&
  !isAgentRunning.value &&
  aiSettings.requestFor("assistant_ask").provider !== null;

// The question the run worked on, answered from the tables, the run's flow's first; the run stays.
const askTables = (idx: number): void => {
  const asked = timelineItems.value[idx - 1];
  if (asked?.kind !== "message" || asked.data.dataQuestion !== true) return;
  const flowId = runFlowIdOf(timelineItems.value[idx]) ?? aiStore.designerFlowId;
  void aiStore.answerFromTables(asked.data.id, flowId);
};

// A run "Keep this as chat instead" took back, told by when it started.
const runWithdrawn = (item: TimelineItem): boolean => {
  if (item.kind !== "agent_run") return false;
  const at = item.events[0]?.at ?? item.ending?.agentRunAt;
  return at !== undefined && aiStore.wasWithdrawn(at);
};

// "Show the answer": the Data view opens on the step and fetches its rows, as its Fetch Data does.
const { triggerNodeFetch } = useFlowExecution(
  () => flowStore.flowId,
  { interval: 2000, enabled: true },
  { persistPolling: true },
);
const showAnswerStep = (nodeId: number): void => {
  const flowId = flowStore.flowId;
  if (editorStore.isRunning || aiStore.designerFlowId !== flowId) return;
  // an undo can take the step away again, and the fetch fails on a step that is gone
  if (!flowStore.vueFlowInstance?.findNode?.(String(nodeId))) {
    ElMessage.info("That step is no longer in the flow.");
    return;
  }
  drawerStore.selectNodeForPreview(nodeId);
  triggerNodeFetch(nodeId, {
    focusResultPanels: false,
    onComplete: () => {
      // read the rows again, unless the person moved the Data view to another step meanwhile
      const stillShown =
        drawerStore.previewNodeId === nodeId || editorStore.isPoppedOut("table", flowId);
      if (flowStore.flowId === flowId && stillShown) drawerStore.setPreviewNode(nodeId);
    },
  }).catch((err: unknown) => console.warn("ai-assistant: the answer's step was not fetched", err));
};

// Show the standalone thinking placeholder only when the agent is
// running AND the most recent timeline item is not yet an agent_run —
// i.e. the user just sent the prompt but no events have arrived. Once
// the first event lands, AiAgentRun gets `is-running` and renders the
// dots inside its own card, so we hide this one to avoid two indicators.
const showStandaloneThinking = computed<boolean>(() => {
  if (!isAgentRunning.value) return false;
  const items = timelineItems.value;
  const last = items[items.length - 1];
  return !last || last.kind !== "agent_run";
});
</script>

<template>
  <div class="ai-assistant">
    <header class="ai-assistant__header">
      <!-- Info popover — surfaces use-case examples and keyboard tips.
           Anchored to the circle-info button on the left of the
           toolbar; mutually exclusive with the settings popover. -->
      <div ref="infoAnchorRef" class="ai-assistant__info-wrapper">
        <button
          v-if="!isDisabledByFlag"
          type="button"
          class="ai-assistant__info-btn"
          :class="{ 'is-open': infoOpen }"
          aria-haspopup="dialog"
          :aria-expanded="infoOpen"
          aria-label="About the AI assistant"
          title="About the AI assistant"
          @click.stop="toggleInfo"
        >
          <i class="fa-solid fa-circle-info" aria-hidden="true"></i>
        </button>
        <div
          v-if="infoOpen"
          class="ai-assistant__info-popover"
          role="dialog"
          aria-label="AI assistant use cases"
        >
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">About</h4>
            <p class="ai-assistant__info-paragraph">
              Ask about your data and flow, or describe a change to review.
            </p>
          </div>
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">Modes</h4>
            <ul class="ai-assistant__info-list">
              <li v-for="mode in modes" :key="mode.value">
                <strong>{{ mode.label }}</strong> — {{ mode.hint }}
              </li>
            </ul>
            <p class="ai-assistant__info-note">
              Choose how Build works in <strong>Settings → AI → Assistant</strong>.
            </p>
          </div>
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">On-device AI</h4>
            <p class="ai-assistant__info-paragraph">
              Runs on this computer. Good for questions, explanations and simple builds. No Agent,
              and more wrong column names than a cloud model. For bigger flows, add a provider in
              <strong>Settings → AI</strong>.
            </p>
          </div>
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">Mention with @</h4>
            <ul class="ai-assistant__info-list">
              <li><code>@flow</code>: the whole flow</li>
              <li><code>@name</code> or <code>@id</code>: one node</li>
            </ul>
          </div>
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">Try asking</h4>
            <ul class="ai-assistant__info-list">
              <li>"Group by city, count unique customers"</li>
              <li>"Filter to the last 30 days"</li>
              <li>"Why is this filter dropping all rows?"</li>
            </ul>
          </div>
          <div class="ai-assistant__info-section">
            <h4 class="ai-assistant__info-heading">Tips</h4>
            <ul class="ai-assistant__info-list">
              <li><kbd>↑</kbd> recalls your last prompt.</li>
              <li>
                <kbd>{{ modKeyLabel }}</kbd> + <kbd>⇧</kbd> + <kbd>M</kbd> cycles available modes.
              </li>
              <li>Your conversation stays open across pages, flows and reloads.</li>
              <li><strong>Clear</strong> empties the conversation; use it when you change task.</li>
            </ul>
          </div>
        </div>
      </div>
      <!-- Quick provider / model switcher behind the gear button so the
           header stays compact. It edits the same device-wide selection
           as Settings → AI → Assistant; everything else (agent variant,
           verification, on-device setup) lives on that page. The popover
           anchors to the wrapper below and dismisses on outside click + Esc. -->
      <div ref="settingsAnchorRef" class="ai-assistant__settings-wrapper">
        <button
          v-if="!isDisabledByFlag"
          type="button"
          class="ai-assistant__settings-btn"
          :class="{ 'is-open': settingsOpen }"
          :disabled="aiStore.isStreaming || isAgentRunning"
          aria-haspopup="dialog"
          :aria-expanded="settingsOpen"
          aria-label="Model and AI settings"
          title="Model and AI settings"
          @click.stop="toggleSettings"
        >
          <i class="fa-solid fa-gear" aria-hidden="true"></i>
        </button>
        <div
          v-if="settingsOpen"
          class="ai-assistant__settings-popover"
          role="dialog"
          aria-label="Model and AI settings"
        >
          <div v-if="aiSettings.providers.length > 0" class="ai-assistant__settings-section">
            <label class="ai-assistant__settings-label" for="ai-settings-provider">
              Provider
            </label>
            <select
              id="ai-settings-provider"
              class="ai-assistant__select"
              :value="aiSettings.selectedProvider ?? ''"
              :disabled="aiStore.isStreaming || isAgentRunning"
              @change="handleProviderChange"
            >
              <option value="" disabled>Pick a provider</option>
              <option
                v-for="provider in aiSettings.providers"
                :key="provider.provider"
                :value="provider.provider"
                :disabled="provider.status === 'unconfigured' || provider.allowed === false"
              >
                {{ providerLabel(provider.provider) }}
                <template v-if="provider.allowed === false"> (not allowed here)</template>
                <template v-else-if="provider.status === 'env_fallback'"> (env)</template>
                <template v-else-if="provider.status === 'server'"> (this server's)</template>
                <template v-else-if="provider.status === 'unconfigured'">
                  (not configured)
                </template>
              </option>
            </select>
          </div>
          <div v-if="showModelPicker" class="ai-assistant__settings-section">
            <label class="ai-assistant__settings-label" for="ai-settings-model">Model</label>
            <select
              id="ai-settings-model"
              class="ai-assistant__select"
              :value="aiSettings.selectedModel ?? ''"
              :disabled="aiStore.isStreaming || isAgentRunning"
              :title="aiSettings.selectedModel ?? 'Pick a model'"
              @change="handleModelChange"
            >
              <option v-for="model in availableModels" :key="model" :value="model">
                {{ model }}
              </option>
            </select>
            <p v-if="isLocalSelected" class="ai-assistant__settings-hint">
              Best for simple tasks; a cloud provider or Ollama does more.
            </p>
          </div>
          <p class="ai-assistant__settings-hint">Used by every AI feature without its own model.</p>
          <!-- Footer link: the full settings page — API keys, per-task
               models, agent variant and verification, on-device AI. -->
          <div class="ai-assistant__settings-footer">
            <button
              type="button"
              class="ai-assistant__settings-link"
              @click="openAiSettings('assistant')"
            >
              All AI settings
              <i class="fa-solid fa-arrow-right" aria-hidden="true"></i>
            </button>
          </div>
        </div>
      </div>
      <button
        v-if="aiSettings.hasConfiguredProvider && !isDisabledByFlag"
        type="button"
        class="ai-assistant__clear"
        aria-label="History"
        title="History, on the AI page"
        data-testid="chat-history"
        @click="openAiSettings('history')"
      >
        <i class="fa-solid fa-clock-rotate-left" aria-hidden="true"></i>
      </button>
      <button
        v-if="aiStore.messages.length > 0 || trailEvents.length > 0"
        type="button"
        class="ai-assistant__clear"
        :disabled="aiStore.isStreaming || isAgentRunning"
        aria-label="Clear conversation"
        title="Clear conversation"
        @click="handleClear"
      >
        <i class="fa-regular fa-trash-can" aria-hidden="true"></i>
      </button>
    </header>

    <div v-if="aiSettings.providersLoading && !isDisabledByFlag" class="ai-assistant__notice">
      Loading providers…
    </div>

    <div
      v-else-if="isDisabledByFlag || !aiSettings.hasConfiguredProvider"
      class="ai-assistant__notice"
    >
      <AiNotSetUp />
    </div>

    <div v-else class="ai-assistant__chat">
      <div
        v-if="aiSettings.liveResetNotice"
        class="ai-assistant__layout-prompt"
        role="status"
        data-testid="ai-live-reset-notice"
      >
        <span class="ai-assistant__layout-prompt-text">
          Live was switched off: the agent stages its changes now. Pick Live in Settings → AI →
          Assistant.
        </span>
        <div class="ai-assistant__layout-prompt-actions">
          <button
            class="ai-assistant__layout-prompt-btn"
            @click="aiSettings.dismissLiveResetNotice"
          >
            Dismiss
          </button>
        </div>
      </div>
      <div v-if="aiStore.promotionBanner" class="ai-assistant__promotion">
        <details :key="aiStore.promotionBanner.since">
          <summary title="Why Auto chose to build">
            <i class="fa-solid fa-code-branch" aria-hidden="true"></i>
            Build for review
            <i class="fa-solid fa-chevron-down" aria-hidden="true"></i>
          </summary>
          <p>
            {{ aiStore.promotionBanner.reason }}
            <span>({{ aiStore.promotionBanner.variant }})</span>
          </p>
        </details>
        <button
          type="button"
          class="ai-assistant__redirect"
          :title="keepAsChatTitle"
          @click="handleUndoPromotion"
        >
          {{ aiStore.promotionBanner.handed ? "Cancel build" : "Answer instead" }}
        </button>
        <button
          type="button"
          class="ai-assistant__dismiss"
          title="Hide build notices for this conversation"
          aria-label="Hide build notices for this conversation"
          @click="handleAcceptPromotion"
        >
          <i class="fa-solid fa-xmark" aria-hidden="true"></i>
        </button>
      </div>
      <!-- Post-agent_live layout-reorganize prompt. agent_live
           commits each step to the canvas live; on a multi-step run
           the new nodes can land in less-than-tidy positions, so the
           banner offers a one-click route to the existing "Reset
           layout graph" routine. Only renders when the just-finished
           run was agent_live AND at least one node was applied.
           Lives ABOVE the messages container (not inside it) so the
           auto-scroll-to-bottom in ``.ai-assistant__messages``
           doesn't push it off-screen. -->
      <div
        v-if="
          agentStore.liveLayoutPromptVisible &&
          agentStore.runFlowId !== null &&
          agentStore.runFlowId === aiStore.designerFlowId
        "
        class="ai-assistant__layout-prompt"
        role="status"
      >
        <span class="ai-assistant__layout-prompt-text"> Reorganize the canvas layout? </span>
        <div class="ai-assistant__layout-prompt-actions">
          <button
            class="ai-assistant__layout-prompt-btn ai-assistant__layout-prompt-btn--accept"
            @click="agentStore.acceptLayoutReorganize"
          >
            Reorganize
          </button>
          <button
            class="ai-assistant__layout-prompt-btn"
            @click="agentStore.dismissLayoutReorganize"
          >
            Dismiss
          </button>
        </div>
      </div>
      <!-- Agent_staged stage badge. Renders for both staged and live
           surfaces (they share the same 4-stage state machine through
           fill_settings); ``agent_complex`` shows nothing — the
           badge has no meaning there. -->
      <div
        v-if="
          agentStore.status === 'running' &&
          runProgress(agentStore.events).path !== 'one_call' &&
          (agentStore.currentSurface === 'agent_staged' ||
            agentStore.currentSurface === 'agent_live')
        "
        class="ai-assistant__stage-badge"
        role="status"
        aria-live="polite"
      >
        <span class="ai-assistant__stage-step">{{ stageStepLabel }}</span>
        <span class="ai-assistant__stage-name">{{ stageReadableLabel }}</span>
        <span v-if="agentStore.pickedNodeType" class="ai-assistant__stage-detail">
          ({{ agentStore.pickedNodeType }})
        </span>
        <span
          v-else-if="agentStore.pickedOpKind && agentStore.pickedOpKind !== 'add'"
          class="ai-assistant__stage-detail"
        >
          ({{ agentStore.pickedOpKind }})
        </span>
      </div>
      <div
        v-if="agentStore.status === 'paused_drift' && agentStore.driftDetail"
        class="ai-assistant__drift-banner"
      >
        <p class="ai-assistant__drift-title">⚠ Graph changed since the agent started</p>
        <ul class="ai-assistant__drift-list">
          <li v-for="id in agentStore.driftDetail.missingNodeIds" :key="`missing-${id}`">
            {{ formatDriftRemoval(id) }}
          </li>
          <li v-for="id in agentStore.driftDetail.externalAddedNodeIds" :key="`added-${id}`">
            {{ formatDriftExternalAdd(id) }}
          </li>
        </ul>
        <div class="ai-assistant__drift-actions">
          <button
            type="button"
            class="ai-assistant__btn ai-assistant__btn--danger"
            @click="handleAgentResumeDiscard"
          >
            Discard
          </button>
          <button
            type="button"
            class="ai-assistant__btn ai-assistant__btn--primary"
            @click="handleAgentResumeContinue"
          >
            {{
              agentStore.currentSurface === "agent_live"
                ? "Continue live"
                : "Continue against new state"
            }}
          </button>
        </div>
      </div>
      <div ref="messageContainerRef" class="ai-assistant__messages">
        <div
          v-if="aiStore.messages.length === 0 && timelineItems.length === 0"
          class="ai-assistant__empty"
        >
          <AiAvatar size="lg" />
          <h3 class="ai-assistant__empty-heading">What can I help you with?</h3>
          <p class="ai-assistant__empty-subtitle">
            {{
              nodeChip
                ? "Describe the node, or what to change. Each answer is checked and shown for review; nothing changes until you apply it, and nothing is saved until you press Save."
                : currentMode.hint
            }}
          </p>
          <div class="ai-assistant__suggestions">
            <button
              v-for="chip in suggestionChips"
              :key="chip"
              type="button"
              class="ai-assistant__suggestion-chip"
              @click="handleSuggestionPick(chip)"
            >
              {{ chip }}
            </button>
          </div>
        </div>
        <template v-for="(item, idx) in timelineItems" :key="`${item.kind}-${item.at}-${idx}`">
          <AiMessage
            v-if="item.kind === 'message'"
            :message="item.data"
            :last="idx === timelineItems.length - 1"
            :answering="aiStore.isStreaming || isAgentRunning || nodeBusy"
            @add-build="handleAddBuild"
            @hand-to-agent="handleHandToAgent"
            @hand-to-new-flow="handleHandToNewFlow"
          />
          <AiAgentRun
            v-else
            :events="item.events"
            :ending="item.ending ?? null"
            :kept="keptEnding(item)"
            :is-running="!item.ending && isAgentRunning && idx === timelineItems.length - 1"
            :answers-question="followsDataQuestion(idx)"
            :withdrawn="runWithdrawn(item)"
            :designer-flow-id="aiStore.designerFlowId"
            :flow-name="runFlowName(item)"
            :flow-open="runFlowOpen(item)"
            :flow-running="editorStore.isRunning"
            :can-ask-tables="canAskTables(idx)"
            @show-answer="showAnswerStep"
            @ask-tables="askTables(idx)"
            @open-flow="openFlow"
          />
        </template>
        <!-- Standalone thinking bubble — shown only while the agent is
             running AND no agent_run card has appeared yet (i.e. before
             the first event arrives). Once events stream in, the
             dots move *inside* the active run's card so the user
             doesn't see two separate "the agent is busy" indicators. -->
        <AiResultFrame
          v-if="agentStore.status === 'failed' && agentStore.error"
          state="error"
          :error="agentStore.error"
          data-testid="agent-refused"
        />
        <div v-if="showStandaloneThinking" class="ai-assistant__thinking">
          <AiAvatar size="md" />
          <span class="ai-assistant__thinking-role">Agent</span>
          <AiThinkingDots label="Agent is thinking" />
        </div>
      </div>
      <AiDiffPanel />
    </div>

    <div v-if="aiStore.streamError" class="ai-assistant__error">
      {{ aiStore.streamError }}
    </div>

    <footer v-if="!isDisabledByFlag" class="ai-assistant__composer">
      <slot
        name="context"
        :busy="aiStore.isStreaming || isAgentRunning || nodeBusy"
        :profile="profile"
      />
      <div class="ai-assistant__textarea-wrapper">
        <textarea
          ref="composerTextarea"
          v-model="composerText"
          class="ai-assistant__textarea"
          rows="3"
          :placeholder="placeholder"
          :disabled="!aiSettings.hasConfiguredProvider"
          @keydown="handleComposerKeydown"
          @input="handleComposerInput"
          @click="handleComposerInput"
          @keyup="handleComposerInput"
        ></textarea>
        <AiMentionAutocomplete
          :candidates="mention.candidates.value"
          :active-index="mention.activeIndex.value"
          :position="mention.caretPosition.value"
          @pick="handleMentionPick"
          @dismiss="handleMentionDismiss"
          @hover="handleMentionHover"
        />
      </div>
      <div
        v-if="!nodeChip && (appliesLive || currentMode.disabled)"
        role="status"
        class="ai-assistant__mode-notice"
      >
        <i class="fa-solid fa-circle-info" aria-hidden="true"></i> {{ currentMode.hint }}
      </div>
      <div class="ai-assistant__actions">
        <select
          v-if="!nodeChip"
          class="ai-assistant__mode-select"
          aria-label="Assistant mode"
          :value="aiStore.mode"
          :disabled="isAgentRunning || aiStore.isStreaming"
          :title="currentMode.hint"
          @change="handleModeChange"
        >
          <option
            v-for="mode in modes"
            :key="mode.value"
            :value="mode.value"
            :disabled="mode.disabled"
          >
            {{ mode.label }}
          </option>
        </select>
        <span
          v-if="isLocalSelected"
          class="ai-assistant__local-chip"
          title="Build generates a whole flow on this device."
        >
          <i class="fa-solid fa-microchip" aria-hidden="true"></i> On-device
        </span>
        <span v-if="kbdHint" class="ai-assistant__kbd-hint" aria-hidden="true">
          {{ kbdHint }}
        </span>
        <button
          v-if="aiStore.isStreaming || isAgentRunning || nodeBusy"
          type="button"
          class="ai-assistant__btn ai-assistant__btn--danger"
          @click="handleAbort"
        >
          Stop
        </button>
        <button
          v-else
          type="button"
          class="ai-assistant__btn ai-assistant__btn--primary"
          :disabled="!canSend"
          :title="uploading ? 'Waiting for the file to upload' : undefined"
          @click="handleSend"
        >
          {{
            nodeChip
              ? "Send"
              : appliesLive
                ? "Apply live"
                : aiStore.mode === "simple"
                  ? "Build"
                  : "Send"
          }}
        </button>
      </div>
    </footer>
  </div>
</template>

<style scoped>
/* Positioned, so the header's pop-ups are placed and sized inside the chat (a floating panel clips). */
.ai-assistant {
  position: relative;
  display: flex;
  flex-direction: column;
  height: 100%;
  gap: 8px;
  padding: 10px;
  font-family: var(--font-family-base, system-ui);
  background-color: var(--color-background-primary, #ffffff);
}

/* Toolbar — the parent DraggableItem already provides the title/minimize
   bar, so this row is purely a settings + clear toolbar. Right-aligned
   icons that fade in on hover keep the chrome quiet. */
.ai-assistant__header {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 4px;
  padding-bottom: 4px;
  min-width: 0;
}

.ai-assistant__select {
  flex: 1 1 0;
  min-width: 0;
  padding: 4px 6px;
  border-radius: 4px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-size: 11px;
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
}

.ai-assistant__select:disabled {
  opacity: 0.6;
  cursor: not-allowed;
}

/* Icon-only toolbar buttons (Clear, Settings). Transparent until hover
   so the chrome doesn't compete with chat content. */
.ai-assistant__clear {
  display: flex;
  flex-shrink: 0;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  padding: 0;
  border-radius: 6px;
  border: 1px solid transparent;
  background-color: transparent;
  color: var(--color-text-tertiary, #a0aec0);
  cursor: pointer;
  transition:
    background-color var(--transition-fast, 120ms ease),
    border-color var(--transition-fast, 120ms ease),
    color var(--transition-fast, 120ms ease);
}

.ai-assistant__clear:hover:enabled {
  background-color: var(--color-background-secondary, #f8f9fa);
  border-color: var(--color-border-primary, #e2e8f0);
  color: var(--color-text-primary, #1a1a2e);
}

.ai-assistant__clear:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.ai-assistant__clear i {
  font-size: var(--font-size-sm);
  line-height: 1;
}

.ai-assistant__chat {
  flex: 1;
  display: flex;
  flex-direction: column;
  min-height: 0;
}

.ai-assistant__messages {
  flex: 1;
  overflow-y: auto;
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 4px 2px;
}

.ai-assistant__empty {
  display: flex;
  flex-direction: column;
  align-items: center;
  text-align: center;
  padding: 32px 8px 16px;
  gap: 10px;
}

.ai-assistant__clear.is-on {
  border-color: var(--color-border-primary, #e2e8f0);
  color: var(--color-text-primary, #1a1a2e);
}

.ai-assistant__empty-heading {
  margin: 4px 0 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary, #1a1a2e);
  line-height: 1.3;
}

.ai-assistant__empty-subtitle {
  margin: 0 0 8px;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary, #4a5568);
  line-height: 1.5;
  max-width: 320px;
}

.ai-assistant__suggestions {
  display: flex;
  flex-direction: column;
  gap: 6px;
  width: 100%;
  max-width: 360px;
  margin-top: 4px;
}

.ai-assistant__suggestion-chip {
  padding: 8px 12px;
  border-radius: 8px;
  border: 1px solid var(--color-border-primary, #e2e8f0);
  background-color: var(--color-background-primary, #ffffff);
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary, #4a5568);
  text-align: left;
  cursor: pointer;
  transition:
    background-color var(--transition-fast, 120ms ease),
    border-color var(--transition-fast, 120ms ease),
    color var(--transition-fast, 120ms ease);
  font-family: inherit;
  line-height: 1.4;
}

.ai-assistant__suggestion-chip:hover {
  border-color: var(--color-accent);
  background-color: var(--color-background-hover, #f0f7ff);
  color: var(--color-text-primary, #1a1a2e);
}

/* Agent thinking placeholder — minimal bubble at the end of the
   message list. Matches the agent-card surface but doesn't carry the
   full padding / shadow weight, so it reads as "transient state". */
.ai-assistant__thinking {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 10px 14px;
  margin-top: 4px;
  border-radius: 10px;
  background-color: var(--color-background-primary, #ffffff);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.04);
}

.ai-assistant__thinking-role {
  font-size: 11px;
  font-weight: 600;
  color: var(--color-text-secondary, #4a5568);
  line-height: 1;
  margin-right: 2px;
}

/* agent_live post-run layout-reorganize prompt. Sticks to the top of
   the chat trail so the user sees it the moment the run completes;
   auto-clears on the next session start (handled in the store) or
   on dismiss / accept. */
.ai-assistant__layout-prompt {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 12px;
  margin-bottom: 8px;
  border-radius: 8px;
  background-color: var(--color-accent-soft, rgba(124, 58, 237, 0.08));
  border: 1px solid var(--color-accent, #7c3aed);
  font-size: 13px;
  color: var(--color-text-primary, #24292e);
}

.ai-assistant__layout-prompt-text {
  flex: 1 1 auto;
}

.ai-assistant__layout-prompt-actions {
  display: flex;
  gap: 6px;
  flex: 0 0 auto;
}

.ai-assistant__layout-prompt-btn {
  padding: 4px 10px;
  border-radius: 6px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background, #ffffff);
  color: var(--color-text-primary, #24292e);
  font-size: 12px;
  cursor: pointer;
}

.ai-assistant__layout-prompt-btn:hover {
  background-color: var(--color-background-secondary, #f6f8fa);
}

.ai-assistant__layout-prompt-btn--accept {
  background-color: var(--color-accent, #7c3aed);
  color: #ffffff;
  border-color: var(--color-accent, #7c3aed);
}

.ai-assistant__layout-prompt-btn--accept:hover {
  filter: brightness(0.95);
}

.ai-assistant__notice {
  flex: 1;
  padding: 16px;
  border-radius: 8px;
  background-color: var(--color-background-secondary, #f6f8fa);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-size: 13px;
  color: var(--color-text-primary, #24292e);
}

.ai-assistant__error {
  padding: 8px 10px;
  border-radius: 6px;
  background-color: var(--color-danger-light, #ffe5e5);
  color: var(--color-danger, #c53030);
  font-size: 12px;
}

.ai-assistant__composer {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding-top: 8px;
  border-top: 1px solid var(--color-border-primary, #e1e4e8);
}

.ai-assistant__textarea-wrapper {
  position: relative;
}

.ai-assistant__textarea {
  resize: vertical;
  min-height: 60px;
  width: 100%;
  padding: var(--spacing-1-5) var(--spacing-2);
  border-radius: var(--border-radius-md);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-family: inherit;
  font-size: var(--font-size-sm);
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
  box-sizing: border-box;
  transition:
    border-color var(--transition-fast, 120ms ease),
    box-shadow var(--transition-fast, 120ms ease);
}

/* One accent border on focus, as in the dock's other fields. */
.ai-assistant__textarea:focus {
  outline: none;
  border-color: var(--color-accent);
  box-shadow: none;
}

.ai-assistant__textarea:disabled {
  background-color: var(--color-background-secondary, #f6f8fa);
  cursor: not-allowed;
}

.ai-assistant__actions {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
}

.ai-assistant__mode-select {
  flex-shrink: 0;
  height: 28px;
  padding: 0 var(--spacing-1-5);
  border-radius: var(--border-radius-md);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
  min-width: 100px;
}

.ai-assistant__mode-select:disabled {
  opacity: 0.6;
  cursor: not-allowed;
}

/* Conditional teaching cue — only shown when there's text to send.
   Sits between the mode dropdown and Send so it reads as "press this
   to do that". */
.ai-assistant__mode-notice {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  font-weight: var(--font-weight-medium);
}

.ai-assistant__local-chip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 2px 8px;
  border-radius: 999px;
  border: 1px solid var(--color-border-primary, #e2e8f0);
  background-color: var(--color-background-secondary, #f8f9fa);
  color: var(--color-text-secondary, #4a5568);
  font-size: var(--font-size-xs);
  white-space: nowrap;
  cursor: help;
}

.ai-assistant__local-chip i {
  font-size: inherit;
  color: var(--color-accent, #6b4eff);
}

.ai-assistant__kbd-hint {
  flex: 1 1 auto;
  text-align: right;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary, #a0aec0);
  user-select: none;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.ai-assistant__btn {
  height: 28px;
  padding: 0 var(--spacing-3);
  border-radius: var(--border-radius-lg);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
  border: 1px solid transparent;
  transition:
    background var(--transition-fast, 120ms ease),
    box-shadow var(--transition-fast, 120ms ease),
    filter var(--transition-fast, 120ms ease);
}

.ai-assistant__btn--primary {
  background: var(--color-accent);
  border-color: var(--color-accent);
  color: var(--color-text-inverse, #ffffff);
}

.ai-assistant__btn--primary:hover:enabled {
  background: var(--color-accent-hover);
  border-color: var(--color-accent-hover);
}

.ai-assistant__btn--primary:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.ai-assistant__btn--danger {
  background-color: var(--color-danger, #c53030);
  color: var(--color-text-inverse, #ffffff);
}

/* Info popover (use cases + tips), placed against `.ai-assistant` like the settings popover. */
.ai-assistant__info-wrapper {
  flex-shrink: 0;
}

.ai-assistant__info-btn {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  padding: 0;
  border-radius: 6px;
  border: 1px solid transparent;
  background-color: transparent;
  color: var(--color-text-tertiary, #a0aec0);
  cursor: pointer;
  font-size: 14px;
  line-height: 1;
  transition:
    background-color var(--transition-fast, 120ms ease),
    color var(--transition-fast, 120ms ease),
    border-color var(--transition-fast, 120ms ease);
}

.ai-assistant__info-btn:hover {
  background-color: var(--color-background-secondary, #f8f9fa);
  border-color: var(--color-border-primary, #e2e8f0);
  color: var(--color-text-primary, #1a1a2e);
}

.ai-assistant__info-btn.is-open {
  border-color: var(--color-accent-purple, #667eea);
  color: var(--color-accent-purple, #667eea);
  background-color: var(--color-background-primary, #ffffff);
}

.ai-assistant__info-popover {
  position: absolute;
  top: 42px;
  right: 10px;
  z-index: 50;
  min-width: min(360px, calc(100% - 20px));
  max-width: min(420px, calc(100% - 20px));
  max-height: calc(100% - 52px);
  overflow-y: auto;
  padding: 14px;
  border-radius: 8px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
  box-shadow: var(--shadow-md, 0 4px 12px rgba(0, 0, 0, 0.12));
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.ai-assistant__info-section {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.ai-assistant__info-heading {
  margin: 0;
  font-size: 10px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  color: var(--color-text-tertiary, #6b7280);
}

.ai-assistant__info-paragraph {
  margin: 0;
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  line-height: 1.5;
}

.ai-assistant__info-note {
  margin: 4px 0 0;
  font-size: 11px;
  color: var(--color-text-tertiary, #a0aec0);
  line-height: 1.4;
  font-style: italic;
}

.ai-assistant__info-list {
  margin: 0;
  padding: 0;
  list-style: none;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.ai-assistant__info-list li {
  font-size: 12px;
  color: var(--color-text-secondary, #4a5568);
  line-height: 1.5;
}

.ai-assistant__info-list code {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  background-color: var(--color-background-tertiary, #f1f3f5);
  color: var(--color-text-primary, #24292e);
}

.ai-assistant__info-list kbd {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  border: 1px solid var(--color-border-primary, #e2e8f0);
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
  box-shadow: 0 1px 0 var(--color-border-primary, #e2e8f0);
}

/* Model popover (provider / model + link to Settings → AI), below the header at the chat's right. */
.ai-assistant__settings-wrapper {
  flex-shrink: 0;
}

.ai-assistant__settings-btn {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  padding: 0;
  border-radius: 6px;
  border: 1px solid transparent;
  background-color: transparent;
  color: var(--color-text-tertiary, #a0aec0);
  cursor: pointer;
  transition:
    background-color var(--transition-fast, 120ms ease),
    color var(--transition-fast, 120ms ease),
    border-color var(--transition-fast, 120ms ease);
}

.ai-assistant__settings-btn:hover:enabled {
  background-color: var(--color-background-secondary, #f8f9fa);
  border-color: var(--color-border-primary, #e2e8f0);
  color: var(--color-text-primary, #1a1a2e);
}

.ai-assistant__settings-btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.ai-assistant__settings-btn.is-open {
  border-color: var(--color-accent-purple, #667eea);
  color: var(--color-accent-purple, #667eea);
  background-color: var(--color-background-primary, #ffffff);
}

.ai-assistant__settings-btn i {
  font-size: var(--font-size-sm);
  line-height: 1;
}

/* 42px is the chat's top padding and header row; the width and height stay inside the chat. */
.ai-assistant__settings-popover {
  position: absolute;
  top: 42px;
  right: 10px;
  z-index: 50;
  min-width: min(300px, calc(100% - 20px));
  max-width: min(360px, calc(100% - 20px));
  max-height: calc(100% - 52px);
  overflow-y: auto;
  padding: 14px;
  border-radius: 8px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
  box-shadow: var(--shadow-md, 0 4px 12px rgba(0, 0, 0, 0.12));
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.ai-assistant__settings-section {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.ai-assistant__settings-label {
  font-size: 10px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  color: var(--color-text-tertiary, #6b7280);
}

.ai-assistant__settings-hint {
  margin: 0 0 2px;
  font-size: 11px;
  color: var(--color-text-tertiary, #6b7280);
  line-height: 1.4;
}

/* Footer link to the full Settings → AI page. Looks like a quiet link,
   not a button — discoverable but not competing with the inline controls
   above. */
.ai-assistant__settings-footer {
  display: flex;
  flex-direction: column;
  padding-top: 4px;
  margin-top: 2px;
  border-top: 1px solid var(--color-border-primary, #e2e8f0);
}

.ai-assistant__settings-link {
  display: inline-flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  padding: 8px 6px 4px;
  border: none;
  background: transparent;
  color: var(--color-accent-purple, #667eea);
  font-size: 12px;
  font-weight: 500;
  font-family: inherit;
  cursor: pointer;
  text-align: left;
  transition: color var(--transition-fast, 120ms ease);
}

.ai-assistant__settings-link:hover {
  color: var(--color-accent-purple-hover, #4f5fcc);
}

.ai-assistant__settings-link i {
  font-size: inherit;
  line-height: 1;
}

/* Drift banner + event list classes follow below. */

/* Staged-agent stage badge. Compact pill that lives between the
   awaiting banner and the drift banner; only renders when the active
   run is on the agent_staged surface. Visual posture matches the
   rest of the agent surface (accent border, soft secondary
   background). */
.ai-assistant__stage-badge {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  margin: 0 0 8px 0;
  align-self: flex-start;
  background-color: var(--color-accent-soft, rgba(111, 66, 193, 0.08));
  border: 1px solid var(--color-accent, #6f42c1);
  border-radius: 12px;
  font-size: 11px;
  font-weight: 500;
  color: var(--color-accent, #6f42c1);
  width: fit-content;
}

.ai-assistant__stage-step {
  font-weight: 700;
  letter-spacing: 0.3px;
  text-transform: uppercase;
  font-size: 10px;
}

.ai-assistant__stage-name {
  font-style: italic;
}

.ai-assistant__stage-detail {
  color: var(--color-text-secondary, #57606a);
  font-size: 10px;
}

.ai-assistant__drift-banner {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 10px 12px;
  margin: 0 0 8px 0;
  background-color: var(--color-warning-light);
  border: 1px solid var(--color-warning, #d4a72c);
  border-radius: 4px;
  font-size: 12px;
}

.ai-assistant__drift-title {
  margin: 0;
  font-weight: 600;
  color: var(--color-warning-dark);
}

.ai-assistant__drift-list {
  margin: 0;
  padding-left: 18px;
  list-style: disc;
}

.ai-assistant__drift-actions {
  display: flex;
  gap: 8px;
  justify-content: flex-end;
}

/* Old `.ai-assistant__agent-events` / `.ai-assistant__agent-event` styles
   moved into the `AiAgentEvent` component's scoped block — the timeline
   now renders each item as its own component, not a `<li>` in a `<ul>`. */

.ai-assistant__promotion {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto auto;
  align-items: flex-start;
  gap: var(--spacing-1);
  padding: var(--spacing-1);
  border-radius: var(--border-radius-lg);
  background: var(--color-background-secondary);
  margin-bottom: var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.ai-assistant__promotion details {
  grid-area: 1 / 1 / 2 / -1;
}

.ai-assistant__promotion .ai-assistant__redirect {
  grid-area: 1 / 2;
  color: var(--color-accent-hover);
}

.ai-assistant__dismiss {
  grid-area: 1 / 3;
}

.ai-assistant__promotion summary,
.ai-assistant__promotion button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: var(--spacing-2);
  min-height: 28px;
  padding: 0 var(--spacing-2);
  font: inherit;
  font-weight: var(--font-weight-medium);
  line-height: 1.3;
  color: inherit;
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  cursor: pointer;
}

.ai-assistant__promotion summary {
  list-style: none;
  color: var(--color-text-primary);
  text-align: left;
}

.ai-assistant__promotion summary::-webkit-details-marker {
  display: none;
}

.ai-assistant__promotion .fa-code-branch {
  color: var(--color-accent);
}

.ai-assistant__promotion .fa-chevron-down {
  color: var(--color-text-secondary);
  font-size: 0.75em;
}

.ai-assistant__promotion details[open] .fa-chevron-down {
  transform: rotate(180deg);
}

.ai-assistant__promotion p {
  margin: var(--spacing-1) var(--spacing-2);
  line-height: 1.5;
  overflow-wrap: anywhere;
  max-height: 7em;
  overflow: auto;
}

.ai-assistant__promotion button:hover,
.ai-assistant__promotion summary:hover {
  background: var(--color-background-primary);
}
</style>
