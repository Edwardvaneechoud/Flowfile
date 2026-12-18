// The assistant's single conversation across every page and flow; AI settings live in `ai-settings-store.ts`.

import { defineStore } from "pinia";
import { computed, hasInjectionContext, inject, nextTick, ref, watch } from "vue";
import {
  isNavigationFailure,
  NavigationFailureType,
  routeLocationKey,
  routerKey,
} from "vue-router";

import {
  routeMessage,
  streamChat,
  streamInlineAction,
  type ChatMessageBody,
  type AiVerdict,
  type RouteHistoryEntry,
} from "../api/ai.api";
import {
  AssistantApi,
  type AskBody,
  type AssistantTask,
  type ProfileBody,
} from "../api/assistant.api";
import type { PageBody, PageRefKind, StreamDone } from "../services/aiStreamClient";
import authService from "../services/auth.service";
import { aiErrorText, aiFailure } from "../features/ai/frame/aiError";
import { isSent, itemName } from "../features/ai/frame/sentLine";
import type { PageContextItem } from "../features/assistant/pageContext";
import { sourcesOf } from "../features/assistant/answerCard";
import { parseMentions } from "../features/ai/mentionVocabulary";
import { createChatSurfaces, type StreamedSurfaceOptions } from "../features/ai/chatSurfaces";
import { dashboardTables, offersNewFlow } from "../features/ai/catalogTables";
import {
  generateFlow,
  isGenerateFlowFailure,
  LOCAL_PROVIDER_ID,
} from "../views/AiSettingsView/localModelApi";
import { acceptDiff, rejectDiff } from "../services/aiDiffClient";
import { FlowApi } from "../api/flow.api";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiSettingsStore } from "./ai-settings-store";
import {
  highestPersistedMessageId,
  loadPersistedAiState,
  persistAiState,
} from "./ai-store-persistence";
import { aiStorageOwner } from "./aiStorageOwner";
import { onSessionEnd } from "./sessionScoped";
import {
  ASK_MAX_SOURCES,
  followsAnswer,
  useAssistantAskStore,
  type AskSources,
  type AskTable,
} from "./assistant-ask-store";
import { useEditorStore } from "./editor-store";
import { useFlowStore } from "./flow-store";
import { useFlowSyncStore } from "./flow-sync-store";
import { useNodeStore } from "./node-store";
import {
  ANSWER_GONE,
  ANSWER_STOPPED,
  ANSWER_READING,
  DATA_QUESTION_NOTE,
  DATA_QUESTION_REASON,
  HANDED_NOTE,
  HANDED_REASON,
  NEW_FLOW_NOT_OPENED,
  NODE_OFFER_LINE,
  NODE_OFFER_TEXT,
  asksRouterForNode,
  PROMOTED_VARIANT_NAMES,
  MODE_MARK,
  DECISION_LINE,
  ASK_QUESTION_MAX,
  ASK_TURNS,
  REPLY_TABLES_WITHIN,
  agentEndingLine,
  PAGE_REF_KINDS,
  PAGE_REF_ID,
  MAX_PAGE_REFS,
  taskEnded,
  SOURCES_COULD_NOT_ANSWER,
  isAnswer,
  isNotFound,
  endedWithoutAnswer,
  askTurnText,
  type ChatRole,
  type ChatMessage,
  type RoutedAsk,
  type PromotionBanner,
  type ReplyTable,
  type FollowChip,
  type StreamingState,
  type AiMode,
} from "../features/ai/chatTrail";

export {
  ANSWER_GONE,
  ANSWER_STOPPED,
  DATA_QUESTION_NOTE,
  HANDED_NOTE,
  NEW_FLOW_NOT_OPENED,
  asksRouterForNode,
  isDecisionLine,
  agentEndingLine,
  endingAskedBack,
  askTurnText,
} from "../features/ai/chatTrail";
export type {
  ChatRole,
  ChatMessage,
  FollowChip,
  StreamingState,
  AiMode,
} from "../features/ai/chatTrail";

const _AI_MODES: ReadonlyArray<AiMode> = ["chat", "auto", "agent", "simple"];

/** What a request that follows the chat was about when it was sent: the reply's tables, the
 * conversation's tables and the trail's last item before the message. */
type FollowedSources = { replyTables: number[]; aboutTables: number[]; previous?: ChatMessage };

/** Per-tab sessionStorage key for the user's send-mode preference.
 * Survives page refresh; resets fresh on tab close. Mirrors
 * ``flow-store.ts``'s sessionStorage idiom. */
const MODE_STORAGE_KEY = "flowfile.ai.mode";

const _readPersistedMode = (): AiMode | null => {
  if (typeof window === "undefined") return null;
  try {
    const raw = window.sessionStorage.getItem(MODE_STORAGE_KEY);
    if (raw !== null && (_AI_MODES as ReadonlyArray<string>).includes(raw)) {
      return raw as AiMode;
    }
  } catch {
    // sessionStorage disabled / private mode — fall through to default.
  }
  return null;
};

const _writePersistedMode = (value: AiMode): void => {
  if (typeof window === "undefined") return;
  try {
    window.sessionStorage.setItem(MODE_STORAGE_KEY, value);
  } catch {
    // Ignore — quota exceeded / storage disabled. The mode still works
    // in-memory; the user just loses refresh-survival.
  }
};

/** Resolve the initial mode at store-init time. Priority: sessionStorage
 * (fresh per tab), then legacy ``autoPromote`` migration shim from
 * localStorage (true / null → "auto", false → "chat"), then default. */
const _seedMode = (legacyAutoPromote: boolean | null | undefined): AiMode => {
  const persisted = _readPersistedMode();
  if (persisted !== null) return persisted;
  if (legacyAutoPromote === false) return "chat";
  return "auto";
};

let _messageCounter = 0;
const nextMessageId = (): number => {
  _messageCounter += 1;
  return _messageCounter;
};

// Browser-side persistence. Throttled writes coalesce streaming chunk
// deltas into ~4 saves/sec instead of one per token. One conversation
// lives in `localStorage` across every page, flow and Electron restart.
const PERSIST_THROTTLE_MS = 250;
// How many cards of a restored trail are read at once.
const TRAIL_READS_AT_ONCE = 4;

export const useAiStore = defineStore("ai", () => {
  const editorStore = useEditorStore();
  const flowStore = useFlowStore();
  const flowSync = useFlowSyncStore();
  // The page the app shows; none without a router (unit tests).
  const route = hasInjectionContext() ? inject(routeLocationKey, null) : null;
  const router = hasInjectionContext() ? inject(routerKey, null) : null;

  // Device-wide settings (providers, model picks, the one `aiDisabled` flag).
  const settings = useAiSettingsStore();
  // The asks' tasks, followed by id; a card in the trail shows one of them.
  const asks = useAssistantAskStore();

  // ----- messages -----
  const messages = ref<ChatMessage[]>([]);

  // The dock's chips (features/assistant/pageContext.ts); a send reads its flow, nodes and tables here.
  const pageContext = ref<PageContextItem[]>([]);
  const setPageContext = (items: PageContextItem[]): void => {
    pageContext.value = items;
  };
  // The flow a send may read or build on: the page's flow chip, so none outside the Designer.
  const contextFlowId = computed<number | null>(() => {
    for (const item of pageContext.value) if (item.kind === "flow") return item.flowId;
    return null;
  });
  // The flow currently open in the Designer, or null on any other page; chips do not change it.
  const designerFlowId = computed<number | null>(() =>
    route?.name === "designer" && flowStore.flowId > 0 ? flowStore.flowId : null,
  );
  // Open flows known from core (`FlowApi.getAllFlows()`), by id -> tab display name.
  const openFlows = ref<Record<number, string>>({});
  const openFlowsLoaded = ref(false);
  const refreshOpenFlows = async (): Promise<void> => {
    if (typeof FlowApi.getAllFlows !== "function") return;
    try {
      const list = await FlowApi.getAllFlows();
      const next: Record<number, string> = {};
      for (const flow of list) {
        const label = (flow.display_name || flow.name || "").trim();
        next[flow.flow_id] = label || `Flow ${flow.flow_id}`;
      }
      openFlows.value = next;
      openFlowsLoaded.value = true;
      for (const m of messages.value) {
        if (m.agentFlowId !== undefined && next[m.agentFlowId]) {
          m.agentFlowName = next[m.agentFlowId];
        }
      }
    } catch {
      // Transient fetch failure: leave the last known state intact.
    }
  };
  /** Tab display name of a flow: the live listing first, then any name kept on the run's ending. */
  const flowNameOf = (
    flowId: number | null | undefined,
    fallback?: string | null,
  ): string | null => {
    if (typeof flowId === "number" && openFlows.value[flowId]) return openFlows.value[flowId];
    if (typeof fallback === "string" && fallback.trim()) return fallback.trim();
    if (typeof flowId === "number") {
      for (let i = messages.value.length - 1; i >= 0; i -= 1) {
        const m = messages.value[i];
        if (m.agentFlowId === flowId && m.agentFlowName) return m.agentFlowName;
      }
    }
    return null;
  };
  /** Whether `flowId` is open in core now; `null` while the open-flow list has not loaded yet. */
  const isFlowOpen = (flowId: number | null | undefined): boolean | null => {
    if (typeof flowId !== "number") return null;
    if (designerFlowId.value === flowId) return true;
    if (!openFlowsLoaded.value) return null;
    return Object.prototype.hasOwnProperty.call(openFlows.value, flowId);
  };
  const contextNodeIds = computed<number[]>(() => {
    for (const item of pageContext.value) if (item.kind === "nodes") return item.nodeIds;
    return [];
  });
  // The catalog tables in the chips, as an ask names them.
  const contextTables = computed<AskTable[]>(() =>
    pageContext.value.flatMap((item) =>
      item.kind === "ref" && item.refKind === "table" && /^\d+$/.test(item.id)
        ? [{ key: item.key, id: Number(item.id), label: item.label }]
        : [],
    ),
  );
  const contextTableIds = computed<number[]>(() => contextTables.value.map((t) => t.id));
  // What an ask from the chat reads: the files, the chips' tables and those picked by hand.
  const chatSources = computed<AskSources>(() => asks.sourcesWith(contextTables.value));
  const sourceKey = () => JSON.stringify([page.value, chatSources.value.files]);
  const target = () => ({
    sourceKey: sourceKey(),
    flowId: contextFlowId.value,
    nodes: [...contextNodeIds.value],
    tables: [...chatSources.value.table_ids],
  });
  const contextKey = () =>
    JSON.stringify([
      target(),
      designerFlowId.value,
      followOff.value,
      findOff.value,
      mode.value,
      settings.isLocalSelected,
    ]);
  const matchesReply = (reply: ChatMessage): boolean => {
    const origin = reply.replyTarget;
    return (
      !origin ||
      (origin.flowId === contextFlowId.value &&
        origin.sourceKey === sourceKey() &&
        // A successful send consumes manually picked tables, but a new pick changes the target.
        chatSources.value.table_ids.every((id) => origin.tables.includes(id)) &&
        origin.nodes.length === contextNodeIds.value.length &&
        origin.nodes.every((id) => contextNodeIds.value.includes(id)))
    );
  };
  const noSources = computed(
    () => chatSources.value.files.length + chatSources.value.table_ids.length === 0,
  );
  // The chips a send may read without a source in the row, each removable: a follow-up's tables, and
  // the tables the assistant would find itself.
  const followOff = ref(false);
  const findOff = ref(false);
  // Files and tables added by hand go when the page changes, as removed chips come back then.
  watch(
    () => route?.fullPath,
    () => {
      asks.clearAdded();
      followOff.value = false;
      findOff.value = false;
    },
  );
  // The page a router request names: the route and its chips by kind and id, never a label.
  const page = computed<PageBody>(() => ({
    name: typeof route?.name === "string" ? route.name : null,
    refs: pageContext.value
      .flatMap((item) =>
        item.kind === "ref" && PAGE_REF_KINDS.has(item.refKind) && PAGE_REF_ID.test(item.id)
          ? [{ kind: item.refKind as PageRefKind, id: Number(item.id) }]
          : [],
      )
      .slice(0, MAX_PAGE_REFS),
  }));
  // What a written reply reads: the page, then the catalog tables added to the row by hand, at most eight.
  const chatPage = computed<PageBody>(() => {
    const refs = [...page.value.refs];
    for (const table of asks.pickedTables) {
      const taken = refs.some((r) => r.kind === "table" && r.id === table.id);
      if (!taken && Number.isInteger(table.id) && table.id > 0) {
        refs.push({ kind: "table", id: table.id });
      }
    }
    return { ...page.value, refs: refs.slice(0, MAX_PAGE_REFS) };
  });
  // Where an ask that finds its own tables looks first: the page's schema, dashboard or open flow.
  const nearOnPage = (): NonNullable<AskBody["near"]> | null => {
    const idOf = (kind: PageRefKind): number | null =>
      page.value.refs.find((r) => r.kind === kind)?.id ?? null;
    const near = { namespace_id: idOf("namespace"), dashboard_id: idOf("dashboard") };
    if (contextFlowId.value !== null) return { ...near, flow_id: contextFlowId.value };
    return near.namespace_id === null && near.dashboard_id === null ? null : near;
  };

  const sameOutput = (task: AssistantTask): boolean => {
    const source = task.tables[0];
    return (
      source?.flow_id === undefined ||
      (source.flow_id === contextFlowId.value &&
        (!contextNodeIds.value.length ||
          (contextNodeIds.value.length === 1 && contextNodeIds.value[0] === source.node_id)))
    );
  };

  // The trail's last card, when a question could follow it and read its tables again.
  const followable = computed<AssistantTask | null>(() => {
    const last = messages.value[messages.value.length - 1];
    const task = last?.askTaskId ? asks.tasks[last.askTaskId] : undefined;
    return isAnswer(task) && task.tables.length > 0 && sameOutput(task) ? task : null;
  });
  // a new card brings its chips back; the send that follows a card leaves the choice as it was
  watch(
    () => followable.value?.id,
    (id) => {
      if (id) followOff.value = false;
    },
  );
  // Only Auto and Ask send a question to the data, and only with a model for it.
  const asksData = computed(
    () =>
      (mode.value === "auto" || mode.value === "chat") &&
      settings.requestFor("assistant_ask").provider !== null,
  );
  /** The catalog tables a card holds for the chat: those it read or was asked over, each with a name;
   * none when its own sources could not answer it, since a follow-up finds its tables again. */
  const cardTables = (m: ChatMessage): ReplyTable[] => {
    const task = m.askTaskId ? asks.tasks[m.askTaskId] : undefined;
    if (!task?.tables || SOURCES_COULD_NOT_ANSWER.has(task.reason ?? "")) return [];
    return task.tables.flatMap((t) =>
      typeof t.table_id === "number" && t.name ? [{ id: t.table_id, name: t.name }] : [],
    );
  };
  /** The latest written reply among the trail's last messages that names tables of its own: those it
   * chose or read, never the menu it only looked through nor a table it was given as one the chat was
   * about and did not name; each once, at most six. A card after it, a failed one included, ends its
   * hold; a card with a message after it holds its own tables (`card`), so a reply that named none of
   * them reads as that card. */
  const latestReply = computed<{ id: number; tables: ReplyTable[]; card: boolean } | null>(() => {
    const recent = messages.value.slice(-REPLY_TABLES_WITHIN).reverse();
    for (const [at, m] of recent.entries()) {
      if (m.askTaskId !== undefined) {
        // the trail's last card shows its own chips
        const tables = at > 0 ? cardTables(m) : [];
        return tables.length > 0
          ? { id: m.id, tables: tables.slice(0, ASK_MAX_SOURCES), card: true }
          : null;
      }
      if (m.role !== "assistant" || m.pending || m.agentRunAt !== undefined) continue;
      const tables: ReplyTable[] = [];
      for (const s of m.sent?.sources ?? []) {
        const id = s.id;
        if (s.kind !== "table" || typeof id !== "number" || !Number.isInteger(id)) continue;
        if (id <= 0 || (s.offered && !s.chosen) || (s.followed && !s.named && !s.chosen)) continue;
        if (!tables.some((t) => t.id === id))
          tables.push({ id, name: s.name, ...(s.virtual ? { virtual: true } : {}) });
      }
      if (tables.length > 0)
        return { id: m.id, tables: tables.slice(0, ASK_MAX_SOURCES), card: false };
    }
    return null;
  });
  // The page's table chips removed by hand on this page (the dock's), never offered again as a reply's.
  const removedPageTables = ref<number[]>([]);
  const setRemovedPageTables = (ids: number[]): void => {
    removedPageTables.value = ids;
  };
  /** The tables of `latestReply` a follow-up ask reads, as its chips show them: no card to follow, no
   * source and no flow chip in the row; a table whose page chip was removed stays out. A virtual
   * table stays in, so the card says it cannot read one instead of looking for another table. */
  const replyFollowTables = computed<ReplyTable[]>(() =>
    followable.value === null &&
    !followOff.value &&
    noSources.value &&
    asksData.value &&
    contextFlowId.value === null
      ? (latestReply.value?.tables ?? []).filter((t) => !removedPageTables.value.includes(t.id))
      : [],
  );
  /**
   * The catalog tables the chat was just about, which a written reply reads, wherever it is written:
   * the latest reply's tables (`latestReply`), else those of the trail's last card. None once the
   * follow chips were removed, nor while the flow chip is in the row, whose chat is about the flow; a
   * table whose page chip was removed stays out, as does one the page or the row names already. At
   * most six, and each shows as a follow chip, the one way to stop it.
   */
  const aboutTables = computed<ReplyTable[]>(() => {
    if (followOff.value || contextFlowId.value !== null) return [];
    const last = messages.value[messages.value.length - 1];
    const tables = latestReply.value?.tables ?? (last?.askTaskId ? cardTables(last) : []);
    const named = chatPage.value.refs.flatMap((r) => (r.kind === "table" ? [r.id] : []));
    return tables
      .filter(
        (t, at) =>
          Number.isInteger(t.id) &&
          t.id > 0 &&
          tables.findIndex((o) => o.id === t.id) === at &&
          !removedPageTables.value.includes(t.id) &&
          !named.includes(t.id),
      )
      .slice(0, ASK_MAX_SOURCES);
  });
  const followTables = computed<number[]>(() => aboutTables.value.map((t) => t.id));
  // a new reply naming tables brings its chips back, as a new card does; a card held again does not
  let replySeen: number | null = null;
  watch(
    () => (latestReply.value?.card ? null : (latestReply.value?.id ?? null)),
    (id) => {
      if (id === null || id === replySeen) return;
      replySeen = id;
      followOff.value = false;
    },
    { flush: "sync" },
  );
  /** The files and tables a follow-up would read again, as chips: while the row holds no source, the
   * last card's, answered or asked over them without an answer; else the tables the chat is about
   * (`aboutTables`), wherever they go. */
  const followChips = computed<FollowChip[]>(() => {
    const task = followable.value ?? retryable.value;
    if (!task || followOff.value || !noSources.value || !asksData.value) {
      const tables = aboutTables.value;
      const names = tables.map((t) => t.name);
      return tables.map((t) => ({
        key: `follow:table:${t.id}`,
        label: itemName("table", t.name, names),
        title: t.name,
        kind: "table",
      }));
    }
    const output = task.tables[0];
    if (output?.flow_id !== undefined) {
      if (contextNodeIds.value.length) return [];
      const label = output.name ?? `Step #${output.node_id}`;
      return [{ key: `follow:output:${task.id}`, label, title: label, kind: "node" }];
    }
    type Shown = AssistantTask["tables"][number];
    const kindOf = (t: Shown): FollowChip["kind"] => (t.path ? "file" : "table");
    const nameOf = (t: Shown): string => t.name ?? t.path ?? "";
    return task.tables.flatMap((t) => {
      const name = nameOf(t);
      if (!name) return [];
      const kind = kindOf(t);
      const names = task.tables.filter((o) => kindOf(o) === kind).map(nameOf);
      const key = t.path ? `follow:file:${t.path}` : `follow:table:${t.table_id}`;
      return [{ key, label: itemName(kind, name, names), title: name, kind }];
    });
  });
  /** What a follow chip's hover says under its name. */
  const followHint = computed(() =>
    followable.value || retryable.value
      ? "Read again if you ask a follow-up"
      : "Read again if your question is about them",
  );
  /** Whether a question with no source in the row has the assistant find its own tables; the flow chip
   * stands for its own tables, so not while it is in the row. */
  const findsTables = computed(
    () => noSources.value && !findOff.value && asksData.value && contextFlowId.value === null,
  );
  // removing the flow chip brings "Any table" back
  watch(
    contextFlowId,
    (now, before) => {
      if (before !== null && now === null) findOff.value = false;
    },
    { flush: "sync" },
  );
  const stopFollowing = (): void => {
    followOff.value = true;
  };
  const stopFinding = (): void => {
    findOff.value = true;
  };

  // The line a card shows in place of a task that cannot be shown, by task id; never stored.
  const askLines = ref<Record<string, string>>({});
  const setAskLine = (taskId: string, line: string): void => {
    askLines.value = { ...askLines.value, [taskId]: line };
  };

  /** The one line a card in the trail shows instead of its answer; "" while the card shows. */
  const askLineFor = (message: ChatMessage): string => {
    const id = message.askTaskId;
    if (!id) return message.pending || message.error ? "" : ANSWER_STOPPED;
    const task = asks.tasks[id];
    const line = askLines.value[id];
    if (task && (!line || taskEnded(task))) return "";
    return line ?? (message.pending ? "" : ANSWER_READING);
  };

  // Moves when the signed-in user changes, so a read started for the one before lands nowhere.
  let session = 0;

  /** Reads a card's task once by id; true while it still runs. A task core no longer has is gone. */
  const _readTaskOnce = async (taskId: string): Promise<boolean> => {
    const rest = { ...askLines.value };
    delete rest[taskId];
    askLines.value = rest;
    const known = asks.tasks[taskId];
    if (known && taskEnded(known)) return false;
    const mine = session;
    let task: AssistantTask;
    try {
      task = await AssistantApi.task(taskId);
    } catch (err) {
      if (mine !== session) return false;
      setAskLine(
        taskId,
        isNotFound(err) ? ANSWER_GONE : aiErrorText(err, "The answer could not be read."),
      );
      return false;
    }
    if (mine !== session) return false;
    asks.putTask(task);
    return !taskEnded(task);
  };

  const _followAsk = async (taskId: string): Promise<void> => {
    const failed = await asks.followTask(taskId);
    if (failed) setAskLine(taskId, failed);
  };

  /** Reads a card's task again by id, following it until it ends. */
  const readAskAgain = async (taskId: string): Promise<void> => {
    if (await _readTaskOnce(taskId)) await _followAsk(taskId);
  };

  /** Reads a restored trail's cards a few at a time; a task still running is then followed. */
  const readTrailAgain = (list: ChatMessage[]): void => {
    const ids = list.flatMap((m) => (typeof m.askTaskId === "string" ? [m.askTaskId] : []));
    const mine = session;
    let next = 0;
    const reader = async (): Promise<void> => {
      while (next < ids.length && mine === session) {
        const id = ids[next++];
        if (await _readTaskOnce(id)) void _followAsk(id);
      }
    };
    for (let i = 0; i < Math.min(TRAIL_READS_AT_ONCE, ids.length); i++) void reader();
  };

  /** A card's answer forgotten for good: the card says so in its place. */
  const forgetAsk = (taskId: string): void => {
    asks.forgot(taskId);
    setAskLine(taskId, ANSWER_GONE);
  };

  /** Keep a reply's record and what was sent, from its stream's last event. */
  const keepRecord = (message: ChatMessage, done: StreamDone): void => {
    if (done.recordId) message.recordId = done.recordId;
    if (done.sent) message.sent = done.sent;
  };

  /** Keep the verdict core accepted on a reply, so it shows again after a reload. */
  const keepVerdict = (messageId: number, verdict: AiVerdict | null, note: string | null): void => {
    const message = messages.value.find((m) => m.id === messageId);
    if (!message) return;
    message.verdict = verdict;
    message.verdictNote = note;
  };

  /** Add turns to the chat trail from outside the store; ids come from the store's own counter. A
   * reply may name who answered and what was sent, which decides whether a later request carries it. */
  const appendMessages = (
    ...turns: (Pick<ChatMessage, "role" | "content"> &
      Partial<Pick<ChatMessage, "answeredBy" | "sent" | "pending" | "nodeDesign">>)[]
  ): ChatMessage[] => {
    for (const turn of turns) {
      messages.value.push({ ...turn, id: nextMessageId(), createdAt: Date.now() });
    }
    // The list's own (reactive) messages, so a caller's later writes reach the view.
    return turns.length ? messages.value.slice(-turns.length) : [];
  };

  // ----- stream lifecycle -----
  const streamingState = ref<StreamingState>("idle");
  const streamError = ref<string | null>(null);
  let activeAbort: AbortController | null = null;
  const refuseSend = (message: string): void => {
    streamError.value = message;
    streamingState.value = "error";
  };
  const contextChanged = () =>
    refuseSend("The flow, selection or sources changed. Check them and send again.");
  const tooLong = (text: string, limit: number, kind: string, optimisticText?: string): boolean => {
    if (Array.from(text).length <= limit) return false;
    // The composer restores rejected requests. Keep them out of the next turn's history.
    const last = messages.value.at(-1);
    if (last?.role === "user" && last.content === optimisticText) messages.value.pop();
    refuseSend(`Shorten your ${kind} to ${limit} characters or fewer and send again.`);
    return true;
  };
  // The ask the chat is waiting on; Stop ends the wait, the task runs on in core.
  let activeAsk: { taskId: string | null; stopped: boolean } | null = null;
  // The waiting bubble while the router is asked; Stop takes it out of the trail.
  let routingId: number | null = null;

  // Track the IMMEDIATELY previous interaction kind so
  // ``_dispatchPromotedAgent`` can decide whether to skip the plan
  // stage. The naive "any assistant message in history" check is too
  // coarse — old chat replies remain in history after subsequent agent
  // runs, so the skip-plan path would fire even when the agent had
  // been the most recent activity. The required behaviour: previous
  // action was a chat reply → skip plan (chat already produced
  // reasoning); previous action was an agent run → run plan (no fresh
  // chat reasoning since). This ref captures that ordering directly.
  // Set to ``"chat"`` when the streaming chat reply finishes; set to
  // ``"agent"`` when the agent run completes (via the status-watcher
  // in ``ai-agent-store.ts``); ``null`` only at session start before
  // either has fired.
  const lastInteractionKind = ref<"chat" | "agent" | null>(null);

  // ----- Unified send-mode -----
  // ``mode`` is the single source of truth for "what does Send do?".
  // See ``AiMode`` for semantics. Persisted to sessionStorage (per-tab,
  // survives refresh, resets on tab close). Migrated from any legacy
  // ``autoPromote`` value found in the localStorage chat blob on first
  // hydrate.
  // Initialised to the default; the actual seed runs in the hydration
  // block below once ``_hydrated`` is available. Declaring it here
  // (rather than after `_hydrated`) so it stays grouped with the other
  // top-level state refs.
  const mode = ref<AiMode>("auto");
  // "Hide this notice" was pressed: later promotions in this chat show no banner.
  const agentModeAccepted = ref<boolean>(false);
  const promotionBanner = ref<PromotionBanner | null>(null);

  /** The agent's session and staged change now, read only once the banner's run has ended. */
  const _bannerRunNow = (): { session: string | null; diff: string | null } | null => {
    const banner = promotionBanner.value;
    if (banner === null || banner.sessionId === undefined) return null;
    try {
      return {
        session: useAiAgentStore().currentSessionId ?? null,
        diff: useAiDiffStore().currentDiff?.diff_id ?? null,
      };
    } catch {
      return null;
    }
  };
  // The banner goes once its run's change is accepted or rejected, or another run starts.
  watch(
    _bannerRunNow,
    (now) => {
      const banner = promotionBanner.value;
      if (now === null || banner === null) return;
      const diffMoved = banner.diffId !== undefined && now.diff !== banner.diffId;
      if (now.session !== banner.sessionId || diffMoved) promotionBanner.value = null;
    },
    { flush: "sync" },
  );
  /** The agent's status while a banner shows; null without one. */
  const _bannerRunStatus = (): string | null => {
    if (promotionBanner.value === null) return null;
    try {
      return useAiAgentStore().status ?? null;
    } catch {
      return null;
    }
  };
  // A run stopped while its banner shows leaves nothing to keep as chat.
  watch(
    _bannerRunStatus,
    (now, before) => {
      if (now === "aborted" && before !== null && before !== "aborted") {
        promotionBanner.value = null;
      }
    },
    { flush: "sync" },
  );

  // When "Keep this as chat instead" took a run back: from its start to the press, for this session.
  const withdrawals = ref<Array<{ from: number; to: number }>>([]);
  /** Whether a run that started at `at` was taken back by "Keep this as chat instead". */
  const wasWithdrawn = (at: number): boolean =>
    withdrawals.value.some(({ from, to }) => at >= from && at <= to);

  // ----- Hydrate from localStorage -----
  // Order matters: hydrate refs BEFORE wiring the watch so the initial
  // assignment doesn't trigger a redundant write of what we just read.
  // Whose conversation is kept: the device's on the desktop, else the signed-in user's.
  let storageOwner = aiStorageOwner();
  const _hydrate = (state: ReturnType<typeof loadPersistedAiState>): void => {
    if (state.messages.length === 0) return;
    messages.value = state.messages;
    // Bump the module-scoped counter past any persisted ids so the next
    // `nextMessageId()` call doesn't collide with a hydrated message.
    const persistedMax = highestPersistedMessageId(state.messages);
    if (persistedMax > _messageCounter) {
      _messageCounter = persistedMax;
    }
    readTrailAgain(state.messages);
  };
  const _hydrated = loadPersistedAiState(undefined, undefined, storageOwner);
  _hydrate(_hydrated);
  // Seed ``mode`` from sessionStorage (per-tab, fresh on tab close);
  // fall back to the legacy ``autoPromote`` from the localStorage blob
  // when no sessionStorage value is present (migration shim).
  mode.value = _seedMode(_hydrated.autoPromote);
  if (_hydrated.agentModeAccepted !== null && _hydrated.agentModeAccepted !== undefined) {
    agentModeAccepted.value = _hydrated.agentModeAccepted;
  }

  // Throttled save. localStorage writes are sync + main-thread; coalescing
  // streaming chunk deltas into ~4 writes/sec keeps the cost negligible
  // during a long response. User-driven changes (Send, Clear, provider pick)
  // get a 0 ms delay so the next tick captures them — durable for any
  // refresh past one event-loop turn (~milliseconds).
  let saveTimer: ReturnType<typeof setTimeout> | null = null;
  const queuePersist = (): void => {
    const isStreaming = streamingState.value === "streaming";
    if (saveTimer !== null) {
      if (isStreaming) return;
      // Stream just settled — cancel the long throttle and flush asap so
      // the final state is durable on the next tick rather than ≤ 250 ms
      // later.
      clearTimeout(saveTimer);
      saveTimer = null;
    }
    saveTimer = setTimeout(
      () => {
        saveTimer = null;
        persistAiState(
          {
            messages: messages.value,
            agentModeAccepted: agentModeAccepted.value,
          },
          undefined,
          undefined,
          storageOwner,
        );
      },
      isStreaming ? PERSIST_THROTTLE_MS : 0,
    );
  };

  // `mode` lives in sessionStorage, not the localStorage chat blob,
  // so it gets its own writer. ``immediate: true`` writes the seeded
  // value once at store init so subsequent reads (other tabs / dev
  // tools) see the live value.
  watch(mode, (value) => _writePersistedMode(value), { immediate: true });

  // `flush: "sync"` so each mutation is evaluated against the current
  // `streamingState` value, not the post-flush value. This matters because
  // sendMessage pushes the user message *and* flips streamingState in the
  // same sync block: a deferred-flush watcher would see the post-flush
  // "streaming" state and route the user-message push through the slow
  // throttle path.
  watch(messages, queuePersist, { deep: true, flush: "sync" });
  watch(streamingState, queuePersist, { flush: "sync" });
  watch(agentModeAccepted, queuePersist, { flush: "sync" });

  /** Move the flow id kept on run endings, Simple builds, the agent session and any staged diff
   * when Save As gives an open flow a new id. */
  const rekeyFlow = (from: number, to: number, flowName?: string | null): void => {
    if (!from || !to || from === to || to <= 0) return;
    const label =
      (typeof flowName === "string" && flowName.trim() ? flowName.trim() : null) ??
      openFlows.value[to] ??
      openFlows.value[from] ??
      null;
    if (Object.prototype.hasOwnProperty.call(openFlows.value, from)) {
      const next = { ...openFlows.value };
      delete next[from];
      if (label) next[to] = label;
      openFlows.value = next;
    }
    if (agentSources.value?.flowId === from) agentSources.value.flowId = to;
    for (const m of messages.value) {
      if (m.replyTarget?.flowId === from) m.replyTarget.flowId = to;
      if (m.agentFlowId === from) {
        m.agentFlowId = to;
        if (label) m.agentFlowName = label;
      }
      if (m.buildFlowId === from) {
        m.buildFlowId = to;
      }
    }
    try {
      useAiDiffStore().rekeyFlow(from, to);
    } catch {
      /* diff store unavailable in isolated contexts */
    }
    try {
      useAiAgentStore().rekeyFlow(from, to);
    } catch {
      /* agent store unavailable in isolated contexts */
    }
    void refreshOpenFlows();
  };

  watch(
    () => flowSync.rekeyedTo,
    (moved) => {
      if (moved) rekeyFlow(moved.from, moved.to);
    },
    { flush: "sync" },
  );

  // ----- derived -----
  const isStreaming = computed(() => streamingState.value === "streaming");

  // ----- actions -----

  const openAiDrawer = (): void => {
    editorStore.isAiOpen = true;
  };

  // Moves on every Clear, so what is kept beside the trail (node cards) goes with it.
  const chatCleared = ref(0);

  const clearMessages = (): void => {
    abortStream();
    messages.value = [];
    chatCleared.value++;
    promotionBanner.value = null;
    withdrawals.value = [];
    agentSources.value = null;
    // Clearing the chat resets the conversation-scoped accept; a fresh chat
    // shouldn't inherit the prior conversation's mode commitment.
    agentModeAccepted.value = false;
  };

  /** The user changed: drop the chat in memory and show the next user's own, if they kept one. */
  const _resetForSession = (): void => {
    session++;
    if (saveTimer !== null) {
      clearTimeout(saveTimer);
      saveTimer = null;
    }
    storageOwner = aiStorageOwner();
    clearMessages();
    streamingState.value = "idle";
    streamError.value = null;
    lastInteractionKind.value = null;
    askLines.value = {};
    followOff.value = false;
    findOff.value = false;
    removedPageTables.value = [];
    openFlows.value = {};
    openFlowsLoaded.value = false;
    const next = loadPersistedAiState(undefined, undefined, storageOwner);
    _hydrate(next);
    if (next.agentModeAccepted) agentModeAccepted.value = true;
  };
  onSessionEnd(_resetForSession);

  const abortStream = (): void => {
    if (activeAbort !== null) {
      activeAbort.abort();
      activeAbort = null;
    }
    if (routingId !== null) {
      const waiting = routingId;
      routingId = null;
      messages.value = messages.value.filter((m) => m.id !== waiting);
    }
    if (activeAsk !== null) {
      const taskId = activeAsk.taskId;
      activeAsk.stopped = true;
      activeAsk = null;
      if (taskId) {
        asks.unfollow(taskId);
        const task = asks.tasks[taskId];
        if (!task || !taskEnded(task)) setAskLine(taskId, ANSWER_STOPPED);
      }
    }
    if (streamingState.value === "streaming") {
      streamingState.value = "idle";
      // Mark any pending placeholder as cancelled so the user sees something; a card says it itself.
      const pending = messages.value.find((m) => m.pending);
      if (pending && !pending.content && pending.askTaskId === undefined) {
        pending.content = "[cancelled]";
      }
      if (pending) {
        pending.pending = false;
        pending.typedReply = false;
      }
    }
  };

  // Shared streaming pipeline for the read-only chat surfaces
  // (run-failure, docgen, inline action, lineage). Each surface follows
  // the same pattern: open drawer, push synthetic user + assistant
  // placeholder, set streaming/abort state, dispatch the surface's SSE
  // call, drain into the placeholder, settle on done/error/abort.
  // Surface-specific bits flow in through ``streamFn`` (which body to
  // POST + which endpoint) and ``onSuccess`` (post-stream side effect,
  // e.g. write back to nodeStore for ``add_description``).
  //
  // Why a helper instead of separate composables: each surface needs
  // access to closure-private state (``activeAbort``, ``nextMessageId``)
  // that is intentionally not part of the store's public surface.
  // Pulling the pattern up here keeps a single source of truth for the
  // streaming/abort lifecycle.

  type StreamHandlers = {
    onChunk: (delta: string) => void;
    onDone: (finishReason: string, done: StreamDone) => void;
    onError: (message: string) => void;
  };

  /**
   * Streams one reply into `placeholder` (a message already in the trail, read through the reactive
   * proxy): the chunks, the record on `done`, an error event's message, and a failure of the request
   * itself, which never replaces an error event already shown. A cancel leaves the chat idle.
   */
  const _streamInto = async (
    placeholder: ChatMessage,
    run: (handlers: StreamHandlers, signal: AbortSignal) => Promise<void>,
    onDone?: (content: string) => void,
  ): Promise<void> => {
    streamingState.value = "streaming";
    streamError.value = null;
    const controller = new AbortController();
    activeAbort = controller;
    let sawErrorEvent = false;
    try {
      await run(
        {
          onChunk: (delta) => {
            if (controller.signal.aborted) return;
            placeholder.content += delta;
          },
          onDone: (_finish, done) => {
            if (controller.signal.aborted) return;
            placeholder.pending = false;
            keepRecord(placeholder, done);
            streamingState.value = "idle";
            onDone?.(placeholder.content);
          },
          onError: (message) => {
            if (controller.signal.aborted) return;
            sawErrorEvent = true;
            placeholder.error = message;
            placeholder.pending = false;
            streamingState.value = "error";
            streamError.value = message;
          },
        },
        controller.signal,
      );
      if (controller.signal.aborted || activeAbort !== controller) return;
      // The stream closed without a `done` (a cut connection): the chat is usable again.
      placeholder.pending = false;
      if (streamingState.value === "streaming") streamingState.value = "idle";
    } catch (err) {
      if (controller.signal.aborted) return;
      placeholder.pending = false;
      const failure = aiFailure(err);
      if (failure.kind === "abort") {
        streamingState.value = "idle";
      } else if (!sawErrorEvent) {
        if (failure.kind === "off") settings.aiDisabled = true;
        placeholder.error = failure.text;
        streamingState.value = "error";
        streamError.value = failure.text;
      }
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  const _runStreamedChatSurface = async (opts: StreamedSurfaceOptions): Promise<void> => {
    openAiDrawer();

    if (streamingState.value === "streaming") {
      // Don't trample an in-flight stream. The button click counts as
      // user intent to open the drawer; the streaming guard mirrors
      // ``sendMessage``.
      return;
    }
    const { provider, model, send_values } = settings.requestFor(opts.surface);
    if (provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return;
    }

    const userMessage: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "user",
      content: opts.userVisibleText,
      ...(opts.wireText !== undefined ? { wireContent: opts.wireText } : {}),
    };
    const assistantPlaceholder: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "assistant",
      content: "",
      pending: true,
      answeredBy: { provider, model },
      ...(opts.handable ? { typedReply: true, replyTarget: target() } : {}),
    };
    messages.value.push(userMessage, assistantPlaceholder);
    // Re-read through the reactive Proxy so per-chunk mutations re-render.
    const reactivePlaceholder = messages.value[messages.value.length - 1];
    await _streamInto(
      reactivePlaceholder,
      (handlers, signal) => opts.streamFn(handlers, signal, { provider, model, send_values }),
      (content) => {
        // A streamed surface reply is a chat turn, so a promoted follow-up like "Fix it" skips planning.
        lastInteractionKind.value = "chat";
        opts.onSuccess?.(content);
      },
    );
  };

  /** A reply that may hold data values: written with them, or from a request that carried one that
   * was (`fromValues`). A reply kept from before replies carried a record counts as holding them. */
  const _holdsValues = (m: ChatMessage): boolean =>
    !m.sent || m.sent.level === "values" || m.fromValues === true;

  /** The earlier turns a request may carry, as it sends them, of the trail before position `end`:
   * settled, non-empty ones; of the replies, one written with values only when values may go to that
   * model (core's `may_send_values`: the server allows them, and the switch is on or the model is the
   * on-device one); any other reply only if written with no values. A card goes as `askTurnText` says,
   * and to the router (`forRouter`) without a name. */
  const _mayCarryValues = (sendValues: boolean, provider: string | null): boolean =>
    settings.sendDataAllowed && (sendValues || provider === LOCAL_PROVIDER_ID);
  const _trailFor = (
    sendValues: boolean,
    provider: string | null,
    forRouter = false,
    end = messages.value.length,
  ): { role: ChatRole; content: string }[] =>
    _trailTurns(sendValues, provider, forRouter, end).map(({ role, content }) => ({
      role,
      content,
    }));

  /** `_trailFor`'s turns, each marked when it may carry data values. */
  const _trailTurns = (
    sendValues: boolean,
    provider: string | null,
    forRouter = false,
    end = messages.value.length,
  ): { role: ChatRole; content: string; values: boolean }[] => {
    const mayCarryValues = _mayCarryValues(sendValues, provider);
    const turns: { role: ChatRole; content: string; values: boolean }[] = [];
    for (const m of messages.value.slice(0, end)) {
      if (m.pending) continue;
      const isCard = m.askTaskId !== undefined;
      // The app's offer to build a node goes as its fixed line, which holds no values.
      if (m.nodeOffer !== undefined) {
        const line = m.wireContent ?? NODE_OFFER_LINE;
        if (line.trim()) turns.push({ role: m.role, content: line, values: false });
        continue;
      }
      const holds = !isCard && m.role === "assistant" && _holdsValues(m);
      if (holds && !mayCarryValues) continue;
      const task = m.askTaskId ? asks.tasks[m.askTaskId] : undefined;
      const content = isCard
        ? askTurnText(task, mayCarryValues, forRouter, _waitStopped(m))
        : _wireText(m);
      const values = isCard
        ? content !== askTurnText(task, false, forRouter, _waitStopped(m))
        : holds;
      if (content.trim().length > 0) turns.push({ role: m.role, content, values });
    }
    return turns;
  };

  /** The chat's last turns for a node-building request, as the node task's model may get them. */
  const nodeTurns = (limit: number): { role: ChatRole; content: string }[] => {
    const { send_values, provider } = settings.requestFor("node_code");
    return _trailFor(send_values, provider).slice(-limit);
  };

  /** What an ask reads of the chat: the last turns the chat would send that model, before position
   * `end`, so never the message it asks. Where values may not go a card goes as the router's line,
   * the only card line core lets through then. */
  const _askTurns = (
    end: number,
    sendValues: boolean,
    provider: string,
  ): { role: ChatRole; content: string }[] =>
    _trailFor(sendValues, provider, !_mayCarryValues(sendValues, provider), end).slice(-ASK_TURNS);

  /** What a request sends for a turn: the app's short text where it showed more. */
  const _wireText = (m: ChatMessage): string => m.wireContent ?? m.content;

  /** Whether the person stopped waiting for a card's task. */
  const _waitStopped = (m: ChatMessage): boolean =>
    !!m.askTaskId && askLines.value[m.askTaskId] === ANSWER_STOPPED;

  /** Whether a message is a card whose task ended without an answer. */
  const _cardUnanswered = (m: ChatMessage | undefined): boolean => {
    if (!m?.askTaskId) return false;
    const task = asks.tasks[m.askTaskId];
    return !!task && endedWithoutAnswer(task, _waitStopped(m));
  };

  /** The files and tables a card was asked over; null for a message that is no card, for a card asked
   * over none, such as one that found no table, and for one its own sources could not answer
   * (`SOURCES_COULD_NOT_ANSWER`), whose follow-up has the assistant find its tables again. */
  const _askedOver = (m: ChatMessage | undefined): AskSources | null => {
    const task = m?.askTaskId ? asks.tasks[m.askTaskId] : undefined;
    if (!task?.tables || SOURCES_COULD_NOT_ANSWER.has(task.reason ?? "")) return null;
    const own = sourcesOf(task);
    return own.files.length + own.table_ids.length > 0 ? own : null;
  };

  /** The trail's last card when it ended without an answer over sources of its own, which a follow-up
   * asks over again. Unlike `followable`, no ask follows it: the question is asked again. */
  const retryable = computed<AssistantTask | null>(() => {
    const last = messages.value[messages.value.length - 1];
    const task = last?.askTaskId ? asks.tasks[last.askTaskId] : undefined;
    return task && _cardUnanswered(last) && _askedOver(last) ? task : null;
  });
  // such a card brings its chips back too
  watch(
    () => retryable.value?.id,
    (id) => {
      if (id) followOff.value = false;
    },
  );

  // Open a chat stream for the *current* tail of `messages` (no extra
  // user message push). Used by both ``sendMessage`` (after pushing
  // the user message itself) and ``undoPromotion`` (where the user
  // message is already in history from the original promoted send).
  // `catalog` left out lets core decide whether the chat reads the catalog.
  // `followTables` as they were when the message was sent, else as they are now.
  const _openChatStream = async (
    opts: { catalog?: boolean; dashboard?: boolean; followTables?: number[] } = {},
  ): Promise<void> => {
    const { provider, model, send_values } = settings.requestFor("chat");
    if (provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return;
    }
    const aboutTables = opts.followTables ?? followTables.value;
    const assistantPlaceholder: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "assistant",
      content: "",
      pending: true,
      answeredBy: { provider, model },
      typedReply: true,
      replyTarget: target(),
      ...(opts.dashboard ? { dashboardReply: true } : {}),
    };
    messages.value.push(assistantPlaceholder);
    // Re-read through the reactive Proxy so per-chunk mutations re-render.
    const reactivePlaceholder = messages.value[messages.value.length - 1];

    // Filter out:
    //   - pending placeholders (stream still open)
    //   - empty-content messages (an assistant placeholder that failed
    //     mid-stream / aborted before any chunks arrived stays in history
    //     with content="" and pending=false; sending it triggers the
    //     backend's `min_length=1` validator and 422s the whole request).
    // Empty-content user messages can't happen (the composer trims + early
    // returns) but the same filter catches them defensively.
    const trail = _trailTurns(send_values, provider);
    const wireMessages: ChatMessageBody[] = trail.map(({ role, content }) => ({ role, content }));
    if (trail.some((t) => t.values)) reactivePlaceholder.fromValues = true;

    // Pass the page's flow so the backend can build a rich
    // PromptContext (subgraph + schemas). Null outside the Designer or
    // once its chip is removed → backend falls back to the identity-only prompt.
    const activeFlowId = contextFlowId.value;

    // Forward the user's `@`-mentions and the page's node chip so the
    // backend's `render_prompt_context` pins the right subgraph
    // instead of silently defaulting to `@flow`.
    let lastUserText = "";
    for (let i = messages.value.length - 1; i >= 0; i -= 1) {
      if (messages.value[i].role === "user") {
        lastUserText = messages.value[i].content;
        break;
      }
    }
    const parsedMentions = activeFlowId === null ? [] : parseMentions(lastUserText);
    const selectedNodeIds = activeFlowId === null ? [] : contextNodeIds.value;

    // The on-device model rides the same stream as every provider, so it gets the flow context too.
    await _streamInto(
      reactivePlaceholder,
      (handlers, signal) =>
        streamChat(
          {
            provider,
            model,
            send_values,
            messages: wireMessages,
            flow_id: activeFlowId,
            selected_node_ids: selectedNodeIds.length > 0 ? selectedNodeIds : null,
            mentions: parsedMentions.length > 0 ? parsedMentions : null,
            chat_mode: mode.value === "chat" ? "chat" : "auto_agent",
            page: chatPage.value,
            ...(opts.catalog !== undefined ? { catalog: opts.catalog } : {}),
            ...(aboutTables.length > 0 ? { follow_tables: aboutTables } : {}),
          },
          handlers,
          signal,
        ),
      // A chat reply was the latest turn, so a promoted agent run that follows may skip its plan.
      () => {
        lastInteractionKind.value = "chat";
      },
    );
  };

  // The tables the conversation's last agent run started from and the flow it ran on: a later request
  // on that flow starts from them too, so a draft opened for a build keeps its source.
  const agentSources = ref<{ flowId: number; tables: number[] } | null>(null);

  const noteAgentSources = (flowId: number, tables: number[]): void => {
    agentSources.value = { flowId, tables: [...tables] };
  };

  /** The catalog tables an agent run on `flowId` starts from, resolved in one place for an open flow
   * and for a draft still to be made (`null`): the tables attached to the request (`explicit`, else
   * the sources row), then, when the request follows the chat, the tables of the reply, of the
   * conversation and of a virtual-table card just above (a flow can read a virtual table even though
   * an answer card cannot), then the tables the last run on this flow started from. */
  const agentTables = (
    flowId: number | null,
    opts: { explicit?: number[]; follow?: FollowedSources } = {},
  ): number[] => {
    const { follow } = opts;
    const card = follow?.previous?.askTaskId ? asks.tasks[follow.previous.askTaskId] : undefined;
    const virtualTables =
      card?.reason === "virtual_table"
        ? (card.tables ?? []).flatMap((t) =>
            typeof t.table_id === "number" && t.table_id > 0 ? [t.table_id] : [],
          )
        : [];
    const carried =
      flowId !== null && agentSources.value?.flowId === flowId ? agentSources.value.tables : [];
    const raw = [
      ...(opts.explicit ?? chatSources.value.table_ids),
      ...(follow ? [...follow.replyTables, ...follow.aboutTables, ...virtualTables] : []),
      ...carried,
    ];
    const ids: number[] = [];
    for (const id of raw) {
      if (Number.isInteger(id) && id > 0 && !ids.includes(id)) ids.push(id);
    }
    return ids.slice(0, ASK_MAX_SOURCES);
  };

  /** Starts the chat's agent run on `flowId`, an open flow or a draft just made: the one place for
   * its surface, its banner, its request and the tables it starts from. A run whose prompt carried
   * data values has its ending marked as holding them. */
  const _runAgent = async (
    flowId: number,
    text: string,
    reason: string,
    run: {
      prompt: string;
      heldValues: boolean;
      tableIds: number[];
      skipPlan: boolean;
      selected: number[] | null;
      dataQuestion?: boolean;
      handed?: boolean;
    },
  ): Promise<void> => {
    // Auto-promotion always stages; Live runs only from the explicit Build mode.
    const surface =
      settings.selectedAgentSurface === "agent_live"
        ? "agent_staged"
        : settings.selectedAgentSurface;
    // After "Hide this notice" the banner does not ask again in that chat.
    promotionBanner.value = agentModeAccepted.value
      ? null
      : {
          reason,
          message: text,
          variant: PROMOTED_VARIANT_NAMES[surface] ?? PROMOTED_VARIANT_NAMES.agent_staged,
          since: Date.now(),
          ...(run.handed ? { handed: true } : {}),
        };
    noteAgentSources(flowId, run.tableIds);
    const body = {
      flow_id: flowId,
      prompt: run.prompt,
      asked: text,
      surface,
      ...agentPick(),
      skip_plan: run.skipPlan,
      verify_plan_completion: settings.verifyPlanCompletion,
      selected_node_ids: run.selected,
      ...(run.tableIds.length ? { table_ids: run.tableIds } : {}),
      // a question about the data adds steps and keeps every step there is
      ...(run.dataQuestion ? { adds_only: true } : {}),
    };
    const agentStore = useAiAgentStore();
    await (run.heldValues ? agentStore.start(body, { heldValues: true }) : agentStore.start(body));
  };

  /** An agent run on the page's flow for a message the chat already shows. Its prompt carries the
   * recent chat turns, so the planner knows what "can you implement?" refers to. */
  const _dispatchPromotedAgent = async (
    text: string,
    reason: string,
    opts: {
      dataQuestion?: boolean;
      handed?: boolean;
      tableIds?: number[];
      follow?: FollowedSources;
    } = {},
  ): Promise<void> => {
    const flowId = contextFlowId.value;
    if (flowId === null) {
      // sendMessage gates on the page's flow before classifying; undoPromotion relies on this too.
      streamError.value = "Open a flow in the Designer first.";
      streamingState.value = "error";
      return;
    }

    const note = opts.dataQuestion ? DATA_QUESTION_NOTE : opts.handed ? HANDED_NOTE : undefined;
    const { prompt, heldValues } = _agentPrompt(text, note);
    if (
      tooLong(
        prompt,
        _AGENT_PROMPT_CAP,
        "build request including context",
        opts.handed ? undefined : text,
      )
    )
      return;
    await _runAgent(flowId, text, reason, {
      prompt,
      heldValues,
      tableIds: agentTables(flowId, { explicit: opts.tableIds, follow: opts.follow }),
      // The plan stage is skipped only right after a chat reply, whose reasoning the run leans on.
      skipPlan: lastInteractionKind.value === "chat",
      selected: contextNodeIds.value.length ? contextNodeIds.value : null,
      dataQuestion: opts.dataQuestion,
      handed: opts.handed,
    });
  };

  // Assemble the enriched agent prompt. Returns ``text`` verbatim when
  // there's no prior chat history (first message of a session — the
  // agent doesn't need a transcript header for a single turn). When
  // there is prior chat, frames it as an explicit transcript followed
  // by the current confirmation so the planner reads it as
  // *"context, then instruction"* rather than as a continuous user
  // message.
  //
  // The latest user message has been pushed optimistically by
  // ``sendMessage`` before classification, so the trailing entry in
  // ``messages`` is *the same* as ``text``. Strip it from the
  // transcript so the prompt doesn't render *"User: Can you implement?"*
  // in the body *and* repeat it in the *"User's latest message"* tail.
  /** The agent's provider, model and the data switch (Settings, AI: Agent). */
  const agentPick = (): { provider: string; model: string | null; send_values: boolean } => {
    const { provider, model, send_values } = settings.requestFor("agent");
    return { provider: provider ?? "anthropic", model, send_values };
  };

  const _PROMOTED_AGENT_TURN_CAP = 2_000;
  const _PROMOTED_AGENT_HISTORY_TURNS = 4;
  // Core refuses a longer prompt (AgentStartRequest.prompt).
  const _AGENT_PROMPT_CAP = 5_000;
  const ROUTE_MESSAGE_MAX = 10_000;
  // A turn cut shorter than this says too little to keep.
  const _PROMOTED_AGENT_MIN_CUT = 100;
  const validateComposer = (text: string): boolean => {
    if (mode.value === "simple" || mode.value === "agent") {
      if (contextFlowId.value === null) {
        refuseSend("Open a flow in the Designer and include it in the sources.");
        return false;
      }
      if (mode.value === "simple" && chatSources.value.table_ids.length) {
        refuseSend(
          settings.isLocalSelected
            ? "Remove the catalog table or select Ask for table questions."
            : "Switch to Auto to build with catalog tables.",
        );
        return false;
      }
      return (
        mode.value === "simple" ||
        !tooLong(
          agentPrompt(text, undefined, false),
          _AGENT_PROMPT_CAP,
          "build request including context",
        )
      );
    }
    return !tooLong(text, ROUTE_MESSAGE_MAX, "message");
  };
  const _cutTurn = (turn: string, room: number): string =>
    turn.length > room ? turn.slice(0, room - 3).trimEnd() + "..." : turn;
  /** The agent's prompt: the chat's last turns, the person's latest message and the app's `note`,
   * within core's cap. The oldest turns go first, then the oldest left is cut; the message and the
   * note stay whole. */
  const _buildPromotedAgentPrompt = (
    text: string,
    note?: string,
  ): { prompt: string; heldValues: boolean } => {
    const ending = note ? `\n\n${note}` : "";
    const { provider, send_values } = agentPick();
    const visible = _trailTurns(send_values, provider);
    const trailing = visible[visible.length - 1];
    const transcriptSource =
      trailing !== undefined && trailing.role === "user" && trailing.content === text
        ? visible.slice(0, -1)
        : visible;
    const recent = transcriptSource.slice(-_PROMOTED_AGENT_HISTORY_TURNS);
    const turns = recent.map(
      (m) =>
        `${m.role === "user" ? "User" : "Assistant"}: ${_cutTurn(m.content, _PROMOTED_AGENT_TURN_CAP)}`,
    );
    const framed = (kept: string[]): string =>
      kept.length === 0
        ? text + ending
        : [
            "The user previously had this chat conversation in the AI drawer (the chat",
            "assistant operates read-only and only suggests; you are the agent that",
            "actually applies changes):",
            "",
            kept.join("\n\n"),
            "",
            "---",
            "",
            `User's latest message: ${text}`,
            "",
            "Use the conversation above as the context for what to build.",
          ].join("\n") + ending;
    let kept = turns;
    while (kept.length > 1 && framed(kept.slice(1)).length > _AGENT_PROMPT_CAP) {
      kept = kept.slice(1);
    }
    const over = framed(kept).length - _AGENT_PROMPT_CAP;
    if (over > 0 && kept.length > 0) {
      const room = kept[0].length - over;
      kept =
        room >= _PROMOTED_AGENT_MIN_CUT
          ? [_cutTurn(kept[0], room), ...kept.slice(1)]
          : kept.slice(1);
    }
    const heldValues = recent.slice(recent.length - kept.length).some((t) => t.values);
    return { prompt: framed(kept), heldValues };
  };

  /** The agent's prompt, and whether the chat turns it carries hold data values. */
  const _agentPrompt = (
    text: string,
    note?: string,
    history = true,
  ): { prompt: string; heldValues: boolean } => {
    const files = chatSources.value.files.filter((file) => !text.includes(file));
    const extra = [note, files.length ? `Files in context: ${files.join(", ")}` : ""]
      .filter(Boolean)
      .join("\n\n");
    if (history) return _buildPromotedAgentPrompt(text, extra);
    return { prompt: extra ? `${text}\n\n${extra}` : text, heldValues: false };
  };
  const agentPrompt = (text: string, note?: string, history = true): string =>
    _agentPrompt(text, note, history).prompt;
  /** Whether `agentPrompt(text)` carries a chat turn that holds data values. */
  const agentPromptHoldsValues = (text: string): boolean => _agentPrompt(text).heldValues;

  /** Makes a fresh unregistered draft flow and opens it in the Designer; `null` when it was stopped,
   * the page changed meanwhile or the Designer did not open it, each already said in the chat. Send
   * and the hand-off buttons wait while it runs. */
  const _openDraft = async (): Promise<number | null> => {
    const controller = new AbortController();
    const { signal } = controller;
    activeAbort = controller;
    const origin = contextKey();
    streamError.value = null;
    streamingState.value = "streaming";
    let flowId: number | undefined;
    try {
      flowId = await FlowApi.createFlow(null, null, null, false, false);
      if (signal.aborted || contextKey() !== origin) {
        if (!signal.aborted) contextChanged();
        // This unpublished draft has never been displayed.
        if (designerFlowId.value !== flowId) await FlowApi.closeFlow(flowId).catch(() => undefined);
        return null;
      }
      flowStore.setFlowId(flowId);
      if (router !== null) {
        const failure = await router.push({ name: "designer" });
        if (signal.aborted) return null;
        if (
          isNavigationFailure(
            failure,
            NavigationFailureType.aborted | NavigationFailureType.cancelled,
          )
        ) {
          refuseSend(NEW_FLOW_NOT_OPENED);
          return null;
        }
      }
      await nextTick();
      if (signal.aborted) return null;
      if (router && designerFlowId.value !== flowId) {
        contextChanged();
        return null;
      }
    } catch (error) {
      if (!signal.aborted) {
        const fallback =
          flowId === undefined ? "Could not create a new flow." : NEW_FLOW_NOT_OPENED;
        refuseSend(aiErrorText(error, fallback));
      }
      return null;
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
    void refreshOpenFlows();
    streamingState.value = "idle";
    return flowId;
  };

  /**
   * With no flow open in the Designer, a build request opens a fresh unregistered draft flow in
   * the Designer and runs the staged agent there in the same conversation so every node type
   * (catalog readers, Formula, Polars Code, etc.) is available and staged for review instead of
   * hitting the read-only ask sandbox. The plan stage runs, so a multi-step build stays tracked
   * step by step when the run falls back from the one-call path.
   */
  const _dispatchNewFlowAgent = async (
    text: string,
    reason: string,
    opts: { follow: boolean; tableIds: number[]; handed?: boolean },
  ): Promise<void> => {
    if (isStreaming.value) return;
    const { prompt, heldValues } = _agentPrompt(text, undefined, opts.follow);
    if (
      tooLong(
        prompt,
        _AGENT_PROMPT_CAP,
        "build request including context",
        opts.handed ? undefined : text,
      )
    )
      return;
    const flowId = await _openDraft();
    if (flowId === null) return;
    await _runAgent(flowId, text, reason, {
      prompt,
      heldValues,
      tableIds: opts.tableIds,
      skipPlan: false,
      selected: null,
      handed: opts.handed,
    });
  };

  /**
   * Puts a card in the trail and follows the task `start` begins until it ends. A call that fails,
   * a 404 included, shows its sentence on the card.
   */
  const _cardFrom = async (
    start: () => Promise<{ id: string }>,
    failure: string,
    opts: { showsQuestion?: boolean } = {},
  ): Promise<boolean> => {
    messages.value.push({
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "assistant",
      content: "",
      pending: true,
      askTaskId: null,
      ...(opts.showsQuestion ? { askShowsQuestion: true } : {}),
    });
    const card = messages.value[messages.value.length - 1];
    streamingState.value = "streaming";
    streamError.value = null;
    const mine: { taskId: string | null; stopped: boolean } = { taskId: null, stopped: false };
    activeAsk = mine;

    let started: { id: string };
    try {
      started = await start();
    } catch (err) {
      if (mine.stopped) return true;
      activeAsk = null;
      const message = aiErrorText(err, failure);
      card.pending = false;
      card.error = message;
      streamingState.value = "error";
      streamError.value = message;
      return true;
    }
    card.askTaskId = started.id;
    if (mine.stopped) {
      setAskLine(started.id, ANSWER_STOPPED);
      return true;
    }
    mine.taskId = started.id;
    const failed = await asks.followTask(started.id);
    if (mine.stopped) return true;
    activeAsk = null;
    card.pending = false;
    if (failed) setAskLine(started.id, failed);
    streamingState.value = "idle";
    return true;
  };

  /** The card a message follows: the trail's last one, when the router says the message changes that
   * answer and every source shown is one that answer read, or none is; null otherwise. */
  const _followedCard = (
    follow: boolean,
    previous: ChatMessage | undefined,
  ): AssistantTask | null => {
    const earlier = previous?.askTaskId ? asks.tasks[previous.askTaskId] : undefined;
    // A source added since the answer makes it a new question, as in the Ask tab.
    return follow &&
      !followOff.value &&
      isAnswer(earlier) &&
      sameOutput(earlier) &&
      followsAnswer(earlier, chatSources.value)
      ? earlier
      : null;
  };

  /** What a follow right after a card that ended without an answer reads again with no source in the
   * row while its chips stay: that card's own sources (`_askedOver`); null otherwise. */
  const _retriedOver = (follow: boolean, previous: ChatMessage | undefined): AskSources | null =>
    follow &&
    _followedCard(follow, previous) === null &&
    _cardUnanswered(previous) &&
    noSources.value &&
    !followOff.value
      ? _askedOver(previous)
      : null;

  /**
   * Asks the data for the message just sent, as a card in the trail whose task is followed by id, with
   * the chat before that message as its turns (`_askTurns`). It follows the card before it
   * (`_followedCard`), else reads the files and tables in the sources, else, with the flow chip in the
   * row, the selected step or the flow's final output, else, for a follow-up, the tables of the
   * reply above shown as chips, else lets the assistant find a table, first near the page's schema,
   * dashboard or open flow. A follow-up of a card names no source: core takes the followed answer's. A
   * follow right after a card that ended without an answer asks that card's question again, as it was
   * asked, with this message (`_withEarlierQuestion`), so the question itself says what it is about;
   * for a card with no question of its own, the person's message above it, unless no bubble above
   * shows its question. With no source in the row such a retry reads what that card was asked over
   * (`_askedOver`), while its chips stay. False when there is no model for the ask, or when "Any
   * table" was removed outside a flow with no reply's tables to read, so the chat answers instead.
   */
  const _askFromChat = async (text: string, ask: RoutedAsk): Promise<boolean> => {
    const { provider, model, send_values } = settings.requestFor("assistant_ask");
    if (provider === null) return false;
    const { follow, previous } = ask;
    const end = previous ? messages.value.findIndex((m) => m.id === previous.id) + 1 : 0;
    const turns = _askTurns(end, send_values, provider);
    const sources = chatSources.value;
    const followed = _followedCard(follow, previous);
    const retried = follow && followed === null && _cardUnanswered(previous);
    const question = retried
      ? _withEarlierQuestion(
          text,
          previous?.askShowsQuestion ? -1 : messages.value.findIndex((m) => m.id === previous?.id),
          previous?.askTaskId ? asks.tasks[previous.askTaskId]?.question : null,
        )
      : text;
    if (tooLong(question, ASK_QUESTION_MAX, "data question", text)) return true;
    // a retry with nothing in the row asks over what that card was asked over
    const askedOver = _retriedOver(follow, previous);
    const noneNamed =
      followed === null &&
      askedOver === null &&
      sources.files.length === 0 &&
      sources.table_ids.length === 0;
    const flowChip = contextFlowId.value;
    // a follow-up about the reply above reads the tables its chips show
    const replyTables = noneNamed && flowChip === null && follow ? (ask.replyTables ?? []) : [];
    if (noneNamed && findOff.value && flowChip === null && replyTables.length === 0) return false;
    const output = noneNamed && flowChip !== null;
    if (output && contextNodeIds.value.length > 1) {
      const last = messages.value.at(-1);
      if (last?.role === "user" && last.content === text) messages.value.pop();
      refuseSend("Select one step in the Designer to ask about its output.");
      return true;
    }
    const findTables = noneNamed && !output && replyTables.length === 0;
    const near = findTables ? nearOnPage() : null;
    const body: AskBody = {
      question,
      ...(followed ? { files: [], table_ids: [] } : (askedOver ?? sources)),
      ...(replyTables.length > 0 ? { files: [], table_ids: replyTables } : {}),
      ...(output ? { flow_output: { flow_id: flowChip, node_id: contextNodeIds.value[0] } } : {}),
      send_values,
      provider,
      model,
      follows: followed?.id ?? null,
      find_tables: findTables,
      ...(near ? { near } : {}),
      ...(turns.length > 0 ? { turns } : {}),
    };
    return _cardFrom(() => AssistantApi.ask(body), "The question could not be sent.");
  };

  // The one file or table in the sources, as a profile names it; null for none or several.
  const _oneSource = (): Pick<ProfileBody, "file" | "table_id"> | null => {
    const { files, table_ids } = chatSources.value;
    if (files.length + table_ids.length !== 1) return null;
    return table_ids.length === 1
      ? { file: null, table_id: table_ids[0] }
      : { file: files[0], table_id: null };
  };

  /** The profile's card in the trail, on the ask's model; false when there is no model for it. */
  const _profileCard = async (
    source: Pick<ProfileBody, "file" | "table_id">,
    opts: { showsQuestion?: boolean } = {},
  ): Promise<boolean> => {
    const { provider, model, send_values } = settings.requestFor("assistant_ask");
    if (provider === null) return false;
    return _cardFrom(
      () => AssistantApi.profile({ ...source, send_values, provider, model }),
      "The profile could not be started.",
      opts,
    );
  };

  /** The card for a message the router sorted as an ask: "what does it hold?" over one source is its
   * profile, else the ask. False when there is no model for it, so the chat answers instead. */
  const _routedCard = async (text: string, ask: RoutedAsk): Promise<boolean> => {
    const one = ask.profile ? _oneSource() : null;
    return one ? _profileCard(one) : _askFromChat(text, ask);
  };

  /** "What's in this table?" from the chat: the profile's card in the trail, without the router. */
  const profileFromChat = async (source: Pick<ProfileBody, "file" | "table_id">): Promise<void> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return;
    await _profileCard(source, { showsQuestion: true });
  };

  /** A question a profile suggests, asked over that profile's own source, without the router. */
  const askFromCard = async (body: AskBody): Promise<boolean> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return false;
    if (tooLong(body.question, ASK_QUESTION_MAX, "data question")) return false;
    let sent = false;
    const start = async (): Promise<{ id: string }> => {
      const started = await AssistantApi.ask(body);
      sent = true;
      return started;
    };
    await _cardFrom(start, "The question could not be sent.", { showsQuestion: true });
    return sent;
  };

  /** The person's words in a message, without a mode's mark. */
  const _personWords = (m: ChatMessage): string => _wireText(m).replace(MODE_MARK, "").trim();

  /**
   * A question for an ask: `asked` (a card's own question, as it was asked), else the person's message
   * before position `at` in the trail (none for a negative `at`), then `question`, so a follow-up such
   * as "But I mean in the input?" or "Can you try again?" still says what it is about. The app's
   * accept and reject lines are not the person's. The words alone when nothing comes before them, when
   * that says the same, or when the two do not fit in one question.
   */
  const _withEarlierQuestion = (
    question: string,
    at: number,
    asked: string | null = null,
  ): string => {
    const before =
      at < 0
        ? undefined
        : messages.value
            .slice(0, at)
            .reverse()
            .find(
              (m) =>
                m.role === "user" && _personWords(m) !== "" && !DECISION_LINE.test(_personWords(m)),
            );
    const earlier = asked?.trim() || (before ? _personWords(before) : "");
    if (
      !earlier ||
      earlier.toLowerCase() === question.toLowerCase() ||
      earlier.length + question.length + 1 > ASK_QUESTION_MAX
    ) {
      return question;
    }
    return `${earlier}\n${question}`;
  };

  /** The question a run for a question about the data worked on: its message's words after the
   * person's message before them (`_withEarlierQuestion`), which the run was given too. */
  const _tablesQuestion = (messageId: number): string => {
    const at = messages.value.findIndex((m) => m.id === messageId);
    if (at < 0) return "";
    return _withEarlierQuestion(_personWords(messages.value[at]), at);
  };

  /**
   * "Answer from the tables instead" under a run for a question about the data that staged nothing: the
   * answer card for the question the run worked on (`_tablesQuestion` of the person's message), with
   * the chat before that message as its turns, the assistant finding its own tables, the flow's first,
   * without the router.
   */
  const answerFromTables = async (messageId: number, flowId: number | null): Promise<void> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return;
    const { provider, model, send_values } = settings.requestFor("assistant_ask");
    const question = _tablesQuestion(messageId);
    if (provider === null || !question || tooLong(question, ASK_QUESTION_MAX, "data question"))
      return;
    const turns = _askTurns(
      messages.value.findIndex((m) => m.id === messageId),
      send_values,
      provider,
    );
    const near = {
      ...(nearOnPage() ?? { namespace_id: null, dashboard_id: null }),
      ...(flowId !== null ? { flow_id: flowId } : {}),
    };
    const body: AskBody = {
      question,
      files: [],
      table_ids: [],
      send_values,
      provider,
      model,
      find_tables: true,
      near,
      ...(turns.length > 0 ? { turns } : {}),
    };
    await _cardFrom(() => AssistantApi.ask(body), "The question could not be sent.", {
      showsQuestion: true,
    });
  };

  const _shownCard = (taskId: string): ChatMessage => ({
    id: nextMessageId(),
    createdAt: Date.now(),
    role: "assistant",
    content: "",
    askTaskId: taskId,
    askShowsQuestion: true,
  });

  /** An earlier answer from History, put in the trail as its last message and read by id. */
  const showAnswer = (taskId: string): void => {
    if (!authService.isInDesktopMode()) return;
    messages.value.push(_shownCard(taskId));
    void readAskAgain(taskId);
  };

  /** An agent run's ending kept in the conversation: its flow id and tab name, record, model, what
   * it was given and its change, so its pills read the same once the run's events are gone. It shows
   * no text; later requests carry what the run did (`agentEndingLine`), naming its flow so a later
   * turn on another flow is not read as about this one. */
  const keepAgentEnding = (
    flowId: number,
    at: number,
    end: {
      record_id?: unknown;
      sent?: unknown;
      diff_id?: unknown;
      flow_name?: unknown;
      answered_by?: { provider?: string | null; model?: string | null } | null;
      [key: string]: unknown;
    },
    flowName?: string | null,
  ): void => {
    const banner = promotionBanner.value;
    if (
      banner &&
      banner.sessionId === undefined &&
      banner.since !== undefined &&
      at >= banner.since
    ) {
      // a run that staged nothing leaves nothing to take back
      if (typeof end.diff_id !== "string") {
        promotionBanner.value = null;
      } else {
        banner.diffId = end.diff_id;
        if (typeof end.session_id === "string") banner.sessionId = end.session_id;
      }
    }
    if (messages.value.some((m) => m.agentRunAt === at)) return;
    const sent = isSent(end.sent) ? end.sent : null;
    const sentFlowName = sent?.sources?.find((s) => s.kind === "flow" && s.name)?.name ?? null;
    const endFlowName =
      typeof end.flow_name === "string" && end.flow_name.trim() ? end.flow_name.trim() : null;
    const explicitName = typeof flowName === "string" && flowName.trim() ? flowName.trim() : null;
    const resolvedName = explicitName ?? openFlows.value[flowId] ?? endFlowName ?? sentFlowName;
    const ending: ChatMessage = {
      id: nextMessageId(),
      createdAt: at,
      role: "assistant",
      content: "",
      wireContent: agentEndingLine(end, resolvedName),
      agentRunAt: at,
      agentDiffId: typeof end.diff_id === "string" ? end.diff_id : null,
      agentFlowId: flowId,
      ...(resolvedName ? { agentFlowName: resolvedName } : {}),
      recordId: typeof end.record_id === "string" ? end.record_id : null,
      sent,
      answeredBy: end.answered_by
        ? { provider: end.answered_by.provider ?? null, model: end.answered_by.model ?? null }
        : null,
      ...(end.from_values === true ? { fromValues: true } : {}),
    };
    messages.value.push(ending);
    if (!resolvedName) {
      void refreshOpenFlows().then(() => {
        const found = openFlows.value[flowId];
        if (!found) return;
        const kept = messages.value.find((m) => m.id === ending.id);
        if (!kept) return;
        kept.agentFlowName = found;
        if (!kept.agentWithdrawn) kept.wireContent = agentEndingLine(end, found);
      });
    }
  };

  /** Marks what became of a run's change on its ending in the conversation, with the step whose
   * rows answer when the accept told it, so the run reads the same after a reload or a restart. */
  const noteRunChange = (
    diffId: string,
    change: "accepted" | "rejected",
    step: number | null,
  ): void => {
    const ending = messages.value.find(
      (m) => m.agentRunAt !== undefined && m.agentDiffId === diffId,
    );
    if (!ending) return;
    ending.agentChange = change;
    if (step !== null) ending.agentAnswerStep = step;
    else delete ending.agentAnswerStep;
  };

  const sendMessage = async (rawText: string): Promise<void> => {
    const text = rawText.trim();
    if (!text) return;
    if (streamingState.value === "streaming") return;
    if (tooLong(text, ROUTE_MESSAGE_MAX, "message")) return;
    const chatPick = settings.requestFor("chat");
    if (chatPick.provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return;
    }
    // Each new send wipes any leftover promotion banner from a prior turn
    // — the banner is contextual to the in-flight run, not the chat.
    promotionBanner.value = null;

    // Capture the chat history for the classifier *before* we push
    // the new user message so the classifier sees only the prior
    // turns. Then push the message *immediately* so it appears in the
    // chat trail while the classifier round-trip is in flight (~800 ms
    // p50 / ~1500 ms p95). Without optimistic push the user sees their
    // input vanish during the routing await — feels like a UI glitch.
    // The router is asked only where its answer can change what happens: an ask, or the agent.
    const hasFlow = contextFlowId.value !== null;
    const agentPossible = mode.value === "auto" && hasFlow && !settings.isLocalSelected;
    const sorted = mode.value === "auto" || mode.value === "chat";
    const wantsClassification = sorted && (authService.isInDesktopMode() || agentPossible);
    // The trail's last item before this message: a card a follow-up changes.
    const previous = messages.value[messages.value.length - 1];
    // elsewhere the router is asked only whether this is a custom node, and only when it may be
    const nodeOnly = sorted && !wantsClassification && asksRouterForNode(text, previous);
    // The routing question runs on its own task's model (Settings, AI), else the main pick.
    const routePick = settings.requestFor("intent_classifier");
    const classifierHistory: RouteHistoryEntry[] =
      wantsClassification || nodeOnly
        ? _trailFor(routePick.send_values, routePick.provider, true).slice(-4)
        : [];
    // The reply's tables shown as chips and the tables the chat was about, as they were when the
    // message was sent.
    const replyTables = replyFollowTables.value.map((t) => t.id);
    const aboutTables = followTables.value;
    // a flow open in the Designer, its chip removed or not, is never swapped for a built one
    const designerFlowOpen = designerFlowId.value !== null;

    const userMessage: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "user",
      content: text,
    };
    messages.value.push(userMessage);

    let routed: Awaited<ReturnType<typeof routeMessage>> | null = null;
    if (wantsClassification || nodeOnly) {
      // While the router is asked the chat shows it is working; Stop or a trail swap ends the wait.
      const waiting: ChatMessage = {
        id: nextMessageId(),
        createdAt: Date.now(),
        role: "assistant",
        content: "",
        pending: true,
      };
      messages.value.push(waiting);
      routingId = waiting.id;
      streamingState.value = "streaming";
      streamError.value = null;
      const origin = contextKey();
      const routing = new AbortController();
      activeAbort = routing;
      let result: Awaited<ReturnType<typeof routeMessage>> | null = null;
      try {
        result = await routeMessage(
          {
            message: text,
            provider: routePick.provider ?? chatPick.provider,
            model: routePick.provider ? routePick.model : chatPick.model,
            send_values: routePick.send_values,
            history: classifierHistory.length > 0 ? classifierHistory : undefined,
            has_flow: hasFlow,
            sources_in_context: chatSources.value.files.length + chatSources.value.table_ids.length,
            ...(chatSources.value.files.length
              ? { files_in_context: chatSources.value.files.length }
              : {}),
            page: page.value,
            selected_nodes: contextNodeIds.value.length,
            // where steps can be added a data question adds them, so no card reads the output
            ...(hasFlow && noSources.value && authService.isInDesktopMode() && !agentPossible
              ? { flow_output_available: true }
              : {}),
            ...(hasFlow ? { steps_addable: agentPossible && noSources.value } : {}),
          },
          routing.signal,
        );
      } catch (err) {
        // Explicit sources need the read-only data path even when classification fails.
        if (!routing.signal.aborted) {
          console.warn("ai-store: /ai/route failed", err);
        }
      }
      if (routing.signal.aborted) return;
      activeAbort = null;
      routingId = null;
      messages.value = messages.value.filter((m) => m.id !== waiting.id);
      streamingState.value = "idle";
      if (origin !== contextKey()) {
        messages.value = messages.value.filter((m) => m.id !== userMessage.id);
        return contextChanged();
      }
      // asked for a custom node alone, any other answer goes as if the router had not been asked
      if (nodeOnly && !result?.node) result = null;
      routed = result;
      // A failed classifier cannot tell whether ordinary chat would drop an attachment.
      if (
        (result === null || (result.kind === "chat" && result.confidence === 0)) &&
        authService.isInDesktopMode() &&
        (asks.files.length || asks.pickedTables.length)
      ) {
        if (await _askFromChat(text, { follow: false, profile: false, previous })) return;
        return refuseSend("Select a model for data questions and send again.");
      }
      // A request for a custom node is asked about first; a "yes" right after that question builds it.
      if (result?.node) {
        if (previous?.nodeOffer !== undefined && !previous.nodeOfferDone) {
          await buildNodeFromOffer(previous.id);
          return;
        }
        messages.value.push({
          id: nextMessageId(),
          createdAt: Date.now(),
          role: "assistant",
          content: NODE_OFFER_TEXT,
          nodeOffer: text,
        });
        return;
      }
      if (mode.value === "auto" && result?.verdict === "agent") {
        // a request that follows the chat starts from the tables the chat was about
        const follow = result.follow ? { replyTables, aboutTables, previous } : undefined;
        if (agentPossible) {
          await _dispatchPromotedAgent(text, result.reason, { follow });
          return;
        }
        // on the Node Designer a build leaves the page only as the yes to a reply's new-flow offer
        const staysOnPage =
          route?.name === "nodeDesigner" &&
          !(result.follow && previous?.role === "assistant" && offersNewFlow(previous.content));
        if (!hasFlow && authService.isInDesktopMode() && !staysOnPage) {
          if (!designerFlowOpen && !settings.isLocalSelected) {
            await _dispatchNewFlowAgent(text, result.reason, {
              follow: result.follow,
              tableIds: agentTables(null, { follow }),
            });
            return;
          }
          // With a removed flow chip or an on-device model, offer the flow as a card.
          const answered = await _routedCard(text, {
            follow: result.follow,
            profile: false,
            previous,
            replyTables,
          });
          if (answered) return;
        }
      }
      // in a flow a data question adds steps, unless it follows or retries a card or names a source
      if (
        result?.dataQuestion &&
        agentPossible &&
        noSources.value &&
        _followedCard(result.follow, previous) === null &&
        _retriedOver(result.follow, previous) === null
      ) {
        const asked = messages.value.find((m) => m.id === userMessage.id);
        if (asked) asked.dataQuestion = true;
        await _dispatchPromotedAgent(text, DATA_QUESTION_REASON, { dataQuestion: true });
        return;
      }
      // Core answers asks on a desktop only.
      if (result?.verdict === "ask" && authService.isInDesktopMode()) {
        const answered = await _routedCard(text, {
          follow: result.follow,
          profile: result.profile,
          previous,
          replyTables,
        });
        if (answered) return;
        if (hasFlow) return refuseSend("Select a model for data questions and send again.");
      }
    }

    // With no flow and nothing on the page core reads the catalog by default, so no false goes there;
    // tables the chat was just about make it more than that.
    const bare =
      contextFlowId.value === null && page.value.refs.length === 0 && aboutTables.length === 0;
    const catalog = routed === null ? undefined : routed.catalog ? true : bare ? undefined : false;
    await _openChatStream({
      catalog,
      dashboard: routed?.dashboard === true,
      followTables: aboutTables,
    });
  };

  /** The offer's own message, while it waits for an answer. */
  const _openOffer = (id: number): ChatMessage | null => {
    const offer = messages.value.find((m) => m.id === id);
    return offer && offer.nodeOffer !== undefined && !offer.nodeOfferDone ? offer : null;
  };

  /** Marks the offer to build a custom node answered. */
  const noteNodeOffer = (id: number): void => {
    const offer = messages.value.find((m) => m.id === id);
    if (offer?.nodeOffer !== undefined) offer.nodeOfferDone = true;
  };

  /** "Build this node", or a typed yes: the Node Designer opens on a new node with the request. */
  const buildNodeFromOffer = async (id: number): Promise<boolean> => {
    const offer = _openOffer(id);
    if (!offer) return false;
    const { startNodeBuild } = await import("../pages/nodeDesigner/startNode");
    return startNodeBuild(offer.nodeOffer ?? null, { ai: true, offerId: id });
  };

  /** "Answer in chat instead": the request the offer was for is answered in writing. */
  const answerNodeOfferInChat = async (id: number): Promise<void> => {
    const offer = _openOffer(id);
    if (!offer || streamingState.value === "streaming") return;
    offer.nodeOfferDone = true;
    // The reply follows the person's request, so the offer's line goes in no request.
    offer.wireContent = "";
    await _openChatStream();
  };

  const setMode = (value: AiMode): void => {
    if (!(_AI_MODES as ReadonlyArray<string>).includes(value)) return;
    mode.value = value;
  };

  const dismissPromotionBanner = (): void => {
    promotionBanner.value = null;
  };

  /** Takes back what a run "Keep this as chat" stopped had left: the change it staged, rejected so
   * nothing stays pinned to accept, and its ending's line, which later requests no longer carry; the
   * ending is marked taken back, so the run still says so after a reload or a restart. */
  const _withdrawRun = async (
    sessionId: string | null,
    since: number | undefined,
  ): Promise<void> => {
    if (since !== undefined) {
      for (const m of messages.value) {
        if (m.agentRunAt === undefined || m.agentRunAt < since) continue;
        delete m.wireContent;
        m.agentWithdrawn = true;
      }
    }
    if (sessionId === null) return;
    try {
      const diffStore = useAiDiffStore();
      const staged = diffStore.currentDiff;
      if (staged === null || staged.session_id !== sessionId) return;
      await rejectDiff(staged.diff_id).catch((err: unknown) => {
        console.warn("ai-store: the staged change could not be withdrawn in core", err);
      });
      diffStore.clear();
      useAiAgentStore().clearLastResultDiffPayload();
    } catch (err) {
      console.warn("ai-store: failed to withdraw the staged change", err);
    }
  };

  const undoPromotion = async (): Promise<void> => {
    // "Keep this as chat instead": that one message is answered in writing and the mode stays.
    const banner = promotionBanner.value;
    if (banner === null) return;
    promotionBanner.value = null;
    agentModeAccepted.value = false;
    if (banner.since !== undefined) {
      withdrawals.value = [...withdrawals.value, { from: banner.since, to: Date.now() }];
    }

    let sessionId: string | null = null;
    try {
      const agentStore = useAiAgentStore();
      sessionId = agentStore.currentSessionId ?? null;
      await agentStore.abort();
    } catch (err) {
      console.warn("ai-store: failed to abort agent during undoPromotion", err);
    }
    await _withdrawRun(sessionId, banner.since);

    // a reply handed to the agent already has its written answer
    if (banner.handed) return;
    await _openChatStream();
  };

  const acceptPromotion = (): void => {
    // "Hide this notice": the run keeps going and the banner does not ask again in this chat.
    if (promotionBanner.value === null) return;
    agentModeAccepted.value = true;
    promotionBanner.value = null;
  };

  /** Whether a written reply can be handed to the agent: Auto, the page's flow, not on-device. */
  const handsToAgent = computed(
    () => mode.value === "auto" && contextFlowId.value !== null && !settings.isLocalSelected,
  );

  /** Whether a no-flow reply offering to build a new flow can open one via the staged agent. */
  const handsToNewFlow = computed(
    () =>
      mode.value === "auto" &&
      designerFlowId.value === null &&
      contextFlowId.value === null &&
      !settings.isLocalSelected &&
      authService.isInDesktopMode(),
  );

  /** "Do this in the flow" under a reply the chat wrote for a typed message: that message goes to the
   * agent, staged. */
  const handToAgent = async (replyId: number): Promise<void> => {
    if (!handsToAgent.value || streamingState.value === "streaming") return;
    const agentStore = useAiAgentStore();
    if (agentStore.status === "running" || agentStore.status === "paused_drift") return;
    const at = messages.value.findIndex((m) => m.id === replyId);
    if (at < 0 || messages.value[at].typedReply !== true || !matchesReply(messages.value[at]))
      return;
    const text = questionOf(replyId);
    if (!text) return;
    await _dispatchPromotedAgent(text, HANDED_REASON, {
      handed: true,
      dataQuestion: messages.value[at - 1]?.dataQuestion === true,
      tableIds: messages.value[at].replyTarget?.tables,
    });
  };

  /** "Build in a new flow" under a no-flow reply that offered to build a new flow: opens a fresh
   * draft flow in the Designer and starts the staged agent over its tables in the same conversation. */
  const handToNewFlow = async (replyId: number): Promise<void> => {
    if (!handsToNewFlow.value || streamingState.value === "streaming") return;
    const agentStore = useAiAgentStore();
    if (agentStore.status === "running" || agentStore.status === "paused_drift") return;
    const at = messages.value.findIndex((m) => m.id === replyId);
    if (at < 0 || messages.value[at].typedReply !== true || !matchesReply(messages.value[at]))
      return;
    const reply = messages.value[at];
    const text = questionOf(replyId) || "Build this as a new flow";
    const tableIds = dashboardTables(
      reply.sent,
      reply.replyTarget?.tables ?? chatSources.value.table_ids,
      ASK_MAX_SOURCES,
      tablesOf(replyId),
    );
    await _dispatchNewFlowAgent(text, HANDED_REASON, { follow: true, tableIds, handed: true });
  };

  /** The person's message a reply answered, without a mode mark; "" when there is none. */
  const questionOf = (replyId: number): string => {
    const at = messages.value.findIndex((m) => m.id === replyId);
    if (at < 0) return "";
    const asked = messages.value
      .slice(0, at)
      .reverse()
      .find((m) => m.role === "user" && _wireText(m).trim());
    return asked ? _wireText(asked).replace(MODE_MARK, "").trim() : "";
  };

  /** The catalog tables the conversation up to a reply was about: the latest card before it, else the
   * latest written reply before it that names tables of its own, within the trail's last messages;
   * a card whose own sources could not answer holds none. Also while the flow chip is in the row. */
  const tablesOf = (replyId: number): number[] => {
    const at = messages.value.findIndex((m) => m.id === replyId);
    if (at < 0) return [];
    const before = messages.value.slice(Math.max(0, at + 1 - REPLY_TABLES_WITHIN), at).reverse();
    const usable = (id: number): boolean =>
      Number.isInteger(id) && id > 0 && !removedPageTables.value.includes(id);
    for (const m of before) {
      if (m.askTaskId !== undefined) {
        return [...new Set(cardTables(m).map((t) => t.id))].filter(usable);
      }
      if (m.role !== "assistant" || m.pending || m.agentRunAt !== undefined) continue;
      const ids: number[] = [];
      for (const s of m.sent?.sources ?? []) {
        const id = s.id;
        if (s.kind !== "table" || typeof id !== "number" || !usable(id)) continue;
        if ((s.offered && !s.chosen) || (s.followed && !s.named && !s.chosen)) continue;
        if (!ids.includes(id)) ids.push(id);
      }
      if (ids.length > 0) return ids;
    }
    return [];
  };

  const { explainRunFailure, generateDocumentation, runInlineAction, askLineageQuestion } =
    createChatSurfaces({
      runStreamed: _runStreamedChatSurface,
      refuse: (message) => {
        streamError.value = message;
        streamingState.value = "error";
      },
    });

  const runBulkAddDescriptions = async (
    flowId: number,
    nodeIds: readonly number[],
  ): Promise<{ succeeded: number; failed: number; aborted: boolean }> => {
    // Canvas right-click "Add description to all nodes" entry point.
    // Quiet bulk variant of runInlineAction: streams the add_description
    // action sequentially per node WITHOUT pushing synthetic user/assistant
    // pairs into the chat drawer (would flood it with N message pairs for
    // N nodes). Each completed stream is written to the node's description
    // field via nodeStore.setNodeDescription, the same path the per-node
    // ✨ menu uses.
    let succeeded = 0;
    let failed = 0;
    let aborted = false;

    const { provider, model, send_values } = settings.requestFor("explain");
    if (provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return { succeeded, failed: nodeIds.length, aborted: false };
    }

    const nodeStoreRef = useNodeStore();

    for (const nodeId of nodeIds) {
      if (streamingState.value === "streaming") {
        // Defensive: another stream slipped in. Bail rather than trample.
        break;
      }

      let buffer = "";
      let stopped = false;
      let iterationAborted = false;

      activeAbort = new AbortController();
      streamingState.value = "streaming";
      streamError.value = null;

      try {
        await streamInlineAction(
          {
            flow_id: flowId,
            node_id: nodeId,
            action: "add_description",
            provider,
            model,
            send_values,
          },
          {
            onChunk: (delta) => {
              buffer += delta;
            },
            onError: () => {
              stopped = true;
            },
          },
          activeAbort.signal,
        );
      } catch (err) {
        stopped = true;
        if (err instanceof DOMException && err.name === "AbortError") {
          iterationAborted = true;
        }
      } finally {
        activeAbort = null;
        streamingState.value = "idle";
      }

      if (stopped) {
        failed += 1;
        if (iterationAborted) {
          // User explicitly aborted via abortStream(); honour it across
          // the remaining queued nodes rather than silently grinding on.
          aborted = true;
          break;
        }
        continue;
      }

      const generated = buffer.trim();
      if (!generated) {
        failed += 1;
        continue;
      }

      try {
        await nodeStoreRef.setNodeDescription(nodeId, generated);
        succeeded += 1;
      } catch {
        failed += 1;
      }
    }

    return { succeeded, failed, aborted };
  };

  // Simple-build mode (universal — local or cloud). The model emits a whole
  // flow in one response; the backend registers it as a GraphDiff. We do NOT
  // open the diff-review panel — instead the assistant bubble carries the diff
  // id so it can render an inline "Add to canvas" button (``addBuiltFlow``).
  // Non-streaming, so we push a synthetic user/assistant pair and settle the
  // assistant message on done/error.
  const generateFlowFromComposer = async (rawText: string): Promise<void> => {
    const text = rawText.trim();
    if (!text) return;
    if (streamingState.value === "streaming") return;
    const { provider, model, send_values } = settings.requestFor("simple_build");
    if (provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return;
    }
    const flowId = contextFlowId.value;
    if (flowId === null) {
      streamError.value = "Open a flow in the Designer first.";
      streamingState.value = "error";
      return;
    }
    openAiDrawer();

    const userMessage: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "user",
      content: `[Build] ${text}`,
    };
    const assistantPlaceholder: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "assistant",
      content: "",
      pending: true,
      answeredBy: { provider, model },
    };
    messages.value.push(userMessage, assistantPlaceholder);
    const reactivePlaceholder = messages.value[messages.value.length - 1];

    streamingState.value = "streaming";
    streamError.value = null;
    const controller = new AbortController();
    activeAbort = controller;
    try {
      const result = await generateFlow(
        flowId,
        agentPrompt(text, undefined, false),
        provider,
        model,
        settings.simpleBuildOutput === "json" ? "simple" : "code",
        send_values,
        undefined,
        controller.signal,
      );
      if (controller.signal.aborted) return;
      reactivePlaceholder.pending = false;
      reactivePlaceholder.recordId = result.recordId;
      if (result.sent) reactivePlaceholder.sent = result.sent;
      streamingState.value = "idle";
      if (result.answer !== null || result.diffId === null) {
        // Not a pipeline description — the model replied instead of building.
        reactivePlaceholder.content =
          result.answer ??
          "That is not a flow to build. Describe the steps, or use Chat to ask about the flow.";
        return;
      }
      reactivePlaceholder.buildDiffId = result.diffId;
      reactivePlaceholder.buildOpCount = result.opCount;
      reactivePlaceholder.buildFlowId = flowId;
      reactivePlaceholder.buildCode = result.code;
      const lines = [`Built a flow with ${result.opCount} node(s).`];
      if (result.warnings.length > 0) {
        lines.push("", "Notes:", ...result.warnings.map((w) => `• ${w}`));
      }
      reactivePlaceholder.content = lines.join("\n");
    } catch (err) {
      if (controller.signal.aborted) return;
      reactivePlaceholder.pending = false;
      const rawDetail = (err as { response?: { data?: { detail?: unknown } } })?.response?.data
        ?.detail;
      let detail: string;
      if (isGenerateFlowFailure(rawDetail)) {
        // Code mode: the script still failed after its repair round. Keep the
        // script and the line so the bubble can show where.
        reactivePlaceholder.buildCode = rawDetail.code;
        reactivePlaceholder.buildCodeLine = rawDetail.line;
        detail = rawDetail.line
          ? `line ${rawDetail.line}: ${rawDetail.message}`
          : rawDetail.message;
      } else if (typeof rawDetail === "string") {
        detail = rawDetail;
      } else {
        detail = err instanceof Error ? err.message : String(err);
      }
      reactivePlaceholder.error = detail;
      reactivePlaceholder.content = `Generation failed: ${detail}`;
      streamingState.value = "error";
      streamError.value = detail;
    } finally {
      if (activeAbort === controller) activeAbort = null;
    }
  };

  // Apply a Simple-build result onto the canvas. Called by the inline
  // "Add to canvas" button; applies the staged diff via the existing accept
  // route, then signals the canvas to re-fetch. Idempotent-ish: marks the
  // message ``buildAdded`` so the button can't double-fire.
  const addBuiltFlow = async (messageId: number): Promise<void> => {
    const msg = messages.value.find((m) => m.id === messageId);
    if (!msg || !msg.buildDiffId || msg.buildAdded) return;
    const flowStore = useFlowStore();
    const targetFlowId = msg.buildFlowId ?? (flowStore.flowId > 0 ? flowStore.flowId : null);
    if (targetFlowId === null) return;
    try {
      await acceptDiff(msg.buildDiffId, { flow_id: targetFlowId });
      msg.buildAdded = true;
      if (flowStore.flowId === targetFlowId) {
        try {
          flowStore.requestReload();
        } catch (reloadErr) {
          console.warn("ai-store: requestReload after addBuiltFlow failed", reloadErr);
        }
      }
    } catch (err) {
      const detail =
        (err as { detail?: string })?.detail ?? (err instanceof Error ? err.message : String(err));
      streamError.value = `Couldn't add the flow: ${detail}`;
      streamingState.value = "error";
    }
  };

  return {
    // state
    messages,
    streamingState,
    streamError,
    mode,
    agentModeAccepted,
    promotionBanner,
    pageContext,
    askLines,
    // computed
    isStreaming,
    contextFlowId,
    contextNodeIds,
    contextTables,
    contextTableIds,
    chatSources,
    designerFlowId,
    openFlows,
    openFlowsLoaded,
    followChips,
    followHint,
    findsTables,
    stopFollowing,
    stopFinding,
    // actions
    refreshOpenFlows,
    flowNameOf,
    isFlowOpen,
    rekeyFlow,
    askLineFor,
    forgetAsk,
    profileFromChat,
    askFromCard,
    answerFromTables,
    showAnswer,
    keepAgentEnding,
    noteRunChange,
    generateFlowFromComposer,
    addBuiltFlow,
    openAiDrawer,
    clearMessages,
    chatCleared,
    appendMessages,
    nodeTurns,
    noteNodeOffer,
    buildNodeFromOffer,
    answerNodeOfferInChat,
    keepVerdict,
    setPageContext,
    setRemovedPageTables,
    // Exposed so ai-agent-store's status watcher can flip it to
    // "agent" when a run terminates.
    lastInteractionKind,
    abortStream,
    sendMessage,
    explainRunFailure,
    generateDocumentation,
    runInlineAction,
    runBulkAddDescriptions,
    askLineageQuestion,
    setMode,
    dismissPromotionBanner,
    undoPromotion,
    wasWithdrawn,
    acceptPromotion,
    matchesReply,
    agentPrompt,
    agentPromptHoldsValues,
    validateComposer,
    handsToAgent,
    handToAgent,
    agentTables,
    noteAgentSources,
    handsToNewFlow,
    handToNewFlow,
    questionOf,
    tablesOf,
    // Public re-export of ``_buildPromotedAgentPrompt`` so
    // ``AiAssistant.vue``'s manual-Agent-toggle path can fold in chat
    // history the same way auto-promotion does. Without this, flipping
    // the explicit Agent toggle and typing *"Implement the plan"*
    // sends a context-less prompt to the planner, which then asks
    // *"I'm not sure which specific plan you'd like me to implement?"*
    // — the prior chat assistant has laid out the plan but the agent
    // never saw it.
    buildAgentPromptWithHistory: (text: string, note?: string): string =>
      _buildPromotedAgentPrompt(text, note).prompt,
  };
});
