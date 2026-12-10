// The assistant's chat, kept per flow; the AI settings live in `ai-settings-store.ts`.

import { defineStore } from "pinia";
import { computed, hasInjectionContext, inject, ref, watch } from "vue";
import { routeLocationKey } from "vue-router";

import {
  AiStreamHttpError,
  routeMessage,
  streamChat,
  streamGenerateDocumentation,
  streamInlineAction,
  streamLineageQuestion,
  streamRunFailureExplanation,
  type ChatMessageBody,
  type AiVerdict,
  type InlineActionType,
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
import { aiErrorText } from "../features/ai/frame/aiError";
import { isSent, itemName, type Sent } from "../features/ai/frame/sentLine";
import type { PageContextItem } from "../features/assistant/pageContext";
import { parseMentions } from "../features/ai/mentionVocabulary";
import {
  generateFlow,
  isGenerateFlowFailure,
  LOCAL_PROVIDER_ID,
} from "../views/AiSettingsView/localModelApi";
import { acceptDiff } from "../services/aiDiffClient";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiSettingsStore } from "./ai-settings-store";
import {
  highestPersistedMessageId,
  loadPersistedAiState,
  persistAiState,
} from "./ai-store-persistence";
import {
  followsAnswer,
  useAssistantAskStore,
  type AskSources,
  type AskTable,
} from "./assistant-ask-store";
import { useEditorStore } from "./editor-store";
import { useFlowStore } from "./flow-store";
import { useNodeStore } from "./node-store";

export type ChatRole = "user" | "assistant";

export interface ChatMessage {
  id: number;
  role: ChatRole;
  content: string;
  /** What a later request sends for this turn when the app wrote more on screen than a model may get,
   * such as a failed run's whole error. Absent → ``content``. */
  wireContent?: string;
  /** ``Date.now()`` at push time. The chat timeline (AiAssistant.vue
   * ``timelineItems``) sorts by this — ``id`` is a monotonic counter, not
   * a wall-clock timestamp, so it can't be used to interleave messages
   * with agent events (which carry ``Date.now()`` in their ``at`` field). */
  createdAt: number;
  /** Set on the assistant placeholder while the stream is open. */
  pending?: boolean;
  /** Reason why a message is in an error state, if any. */
  error?: string | null;
  /** Simple-build result: a registered GraphDiff awaiting the user's
   * "Add to canvas" click. Carries the diff id + node count so the chat
   * bubble can render the inline Add button. ``buildAdded`` flips true once
   * applied so the button becomes a confirmation. */
  buildDiffId?: string | null;
  buildOpCount?: number;
  buildAdded?: boolean;
  /** Simple build in code mode: the FlowFrame script the nodes came from
   * (shown collapsed in the bubble), or the script that failed, with
   * ``buildCodeLine`` the 1-based line the failure names. */
  buildCode?: string | null;
  buildCodeLine?: number | null;
  /** The provider and model asked for this reply, shown under it. */
  answeredBy?: { provider: string | null; model: string | null } | null;
  /** The reply's AI record, when core keeps one, and what it says was sent. */
  recordId?: string | null;
  sent?: Sent | null;
  verdict?: AiVerdict | null;
  verdictNote?: string | null;
  /** A question the data answered: the ask's task, read by id and never kept on the message; null
   * until the ask has started. Such a message holds no content. */
  askTaskId?: string | null;
  /** A card with no question of the chat above it (a profile, My answers, a card carried along): it
   * shows its task's own question. */
  askShowsQuestion?: boolean;
  /** An agent run's ending, kept in the trail so its pills outlive the run's events: the `at` of the
   * event that ended it, and its staged change. Such a message holds no content and is never sent. */
  agentRunAt?: number;
  agentDiffId?: string | null;
}

// What a card in the trail says in place of an answer it cannot show.
export const ANSWER_GONE = "This answer is no longer kept.";
export const ANSWER_STOPPED = "Stopped waiting for this answer.";
const ANSWER_READING = "Reading the answer…";
// What the router reads for an answer or a profile: never a table, a column or a value.
const ANSWERED_FROM_DATA = "I answered that from the data.";
const PROFILED_DATA = "I showed what the data holds.";

// What a page may name, as core reads it: these kinds, a positive id, at most eight.
const PAGE_REF_KINDS: ReadonlySet<string> = new Set<PageRefKind>([
  "table",
  "namespace",
  "flow",
  "schedule",
  "artifact",
  "dashboard",
]);
const PAGE_REF_ID = /^[1-9]\d{0,8}$/;
const MAX_PAGE_REFS = 8;

const taskEnded = (task: AssistantTask): boolean =>
  task.status === "done" || task.status === "failed";

const isAnswer = (task: AssistantTask | undefined): task is AssistantTask =>
  !!task && task.kind === "ask" && task.status === "done" && task.outcome === "answer";

const isNotFound = (err: unknown): boolean =>
  (err as { response?: { status?: number } } | null)?.response?.status === 404;

/** Whether a task's sources kept no column back; a task that does not say counts as one that did. */
const keptNoColumnBack = (task: AssistantTask): boolean => {
  const sources = task.sent?.sources;
  if (!sources) return false;
  return (task.sent?.columns_kept_back ?? 0) === 0 && sources.every((s) => !s.columns_kept_back);
};

/**
 * What a later request sends for a card: one value-free line naming the tables it read, and the
 * answer's sentence or the profile's summary instead of it only when values may go to that model and
 * no source kept a column back; to the router a line with no name. Nothing for a card without one.
 */
export function askTurnText(
  task: AssistantTask | undefined,
  mayCarryValues: boolean,
  forRouter: boolean,
): string {
  if (!task || task.status !== "done" || task.outcome !== "answer") return "";
  if (task.kind !== "ask" && task.kind !== "profile") return "";
  const answer = task.kind === "ask";
  if (forRouter) return answer ? ANSWERED_FROM_DATA : PROFILED_DATA;
  const withValues = mayCarryValues && keptNoColumnBack(task);
  const names = task.tables.flatMap((t) => (t.name ? [t.name] : [])).join(", ");
  if (answer) {
    if (withValues && task.sentence) return task.sentence;
    return names ? `I answered that from ${names}.` : ANSWERED_FROM_DATA;
  }
  const line = names ? `I showed what ${names} holds.` : PROFILED_DATA;
  const summary = withValues ? task.summary?.text : undefined;
  return summary ? `${line} ${summary}` : line;
}

/** A chip for a file or table a follow-up would read again. */
export interface FollowChip {
  key: string;
  label: string;
  title: string;
  kind: "table" | "file";
}

export type StreamingState = "idle" | "streaming" | "error";

/** Unified send-mode enum that drives the drawer's Send dropdown.
 *   - ``"chat"`` — read-only chat. Send dispatches the chat path; the
 *     classifier never auto-promotes regardless of intent.
 *   - ``"auto"`` (default) — Send dispatches chat by default; the
 *     classifier auto-promotes to agent when an editing intent is
 *     detected.
 *   - ``"agent"`` — Send always dispatches the agent path with the
 *     configured surface. Sticky across sends instead of per-send.
 *   - ``"simple"`` — Send generates a whole flow in one model response
 *     (no validation/dry-run); the reply carries an inline "Add to canvas"
 *     button. Universal: works for local and cloud providers. */
export type AiMode = "chat" | "auto" | "agent" | "simple";

const _AI_MODES: ReadonlyArray<AiMode> = ["chat", "auto", "agent", "simple"];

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
// deltas into ~4 saves/sec instead of one per token. Persistence is
// per-flow (`localStorage` keyed by flow_id) so switching flows shows
// the right conversation and chat survives Electron restart.
const PERSIST_THROTTLE_MS = 250;

export const useAiStore = defineStore("ai", () => {
  const editorStore = useEditorStore();
  const flowStore = useFlowStore();
  // The page the app shows; none without a router (unit tests).
  const route = hasInjectionContext() ? inject(routeLocationKey, null) : null;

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
  // The trail shown and saved: the Designer's flow, else the unscoped one; chips do not move it.
  const trailFlowId = computed<number | null>(() =>
    route?.name === "designer" && flowStore.flowId > 0 ? flowStore.flowId : null,
  );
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
  // The page a chat or router request names: the route and its chips by kind and id, never a label.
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
  // Where an ask that finds its own tables looks first: the page's schema, dashboard or open flow.
  const nearOnPage = (): NonNullable<AskBody["near"]> | null => {
    const idOf = (kind: PageRefKind): number | null =>
      page.value.refs.find((r) => r.kind === kind)?.id ?? null;
    const near = { namespace_id: idOf("namespace"), dashboard_id: idOf("dashboard") };
    if (contextFlowId.value !== null) return { ...near, flow_id: contextFlowId.value };
    return near.namespace_id === null && near.dashboard_id === null ? null : near;
  };

  // The trail's last card, when a question could follow it and read its tables again.
  const followable = computed<AssistantTask | null>(() => {
    const last = messages.value[messages.value.length - 1];
    const task = last?.askTaskId ? asks.tasks[last.askTaskId] : undefined;
    return isAnswer(task) && task.tables.length > 0 ? task : null;
  });
  // a new card brings its chips back; the send that follows a card leaves the choice as it was
  watch(
    () => followable.value?.id,
    (id) => {
      if (id) followOff.value = false;
    },
  );
  // Only Auto-agent and Chat send a question to the data, and only with a model for it.
  const asksData = computed(
    () =>
      (mode.value === "auto" || mode.value === "chat") &&
      settings.requestFor("assistant_ask").provider !== null,
  );
  /** The files and tables a follow-up would read again, as chips while the row holds no source. */
  const followChips = computed<FollowChip[]>(() => {
    const task = followable.value;
    if (!task || followOff.value || !noSources.value || !asksData.value) return [];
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
  /** Whether a question with no source in the row has the assistant find its own tables. */
  const findsTables = computed(() => noSources.value && !findOff.value && asksData.value);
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

  /** Reads a card's task again by id, following it until it ends; a task core no longer has is gone. */
  const readAskAgain = async (taskId: string): Promise<void> => {
    const rest = { ...askLines.value };
    delete rest[taskId];
    askLines.value = rest;
    const known = asks.tasks[taskId];
    if (known && taskEnded(known)) return;
    let task: AssistantTask;
    try {
      task = await AssistantApi.task(taskId);
    } catch (err) {
      setAskLine(
        taskId,
        isNotFound(err) ? ANSWER_GONE : aiErrorText(err, "The answer could not be read."),
      );
      return;
    }
    asks.putTask(task);
    if (taskEnded(task)) return;
    const failed = await asks.followTask(taskId);
    if (failed) setAskLine(taskId, failed);
  };

  const readTrailAgain = (list: ChatMessage[]): void => {
    for (const m of list) if (typeof m.askTaskId === "string") void readAskAgain(m.askTaskId);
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
      Partial<Pick<ChatMessage, "answeredBy" | "sent">>)[]
  ): void => {
    for (const turn of turns) {
      messages.value.push({ ...turn, id: nextMessageId(), createdAt: Date.now() });
    }
  };

  // ----- stream lifecycle -----
  const streamingState = ref<StreamingState>("idle");
  const streamError = ref<string | null>(null);
  let activeAbort: AbortController | null = null;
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
  //
  // ``agentModeAccepted`` is the post-promotion accept flag: when the
  // promotion banner's "Continue as agent" button
  // is clicked, this flips to ``true`` and short-circuits
  // classification on subsequent sends so every future message goes
  // straight to the agent. Cleared by ``undoPromotion`` and
  // ``clearMessages``.
  // Initialised to the default; the actual seed runs in the hydration
  // block below once ``_hydrated`` is available. Declaring it here
  // (rather than after `_hydrated`) so it stays grouped with the other
  // top-level state refs.
  const mode = ref<AiMode>("auto");
  const agentModeAccepted = ref<boolean>(false);
  const promotionBanner = ref<{ reason: string; message: string } | null>(null);

  // ----- Hydrate from localStorage under the active flow's key -----
  // Order matters: hydrate refs BEFORE wiring the watch so the initial
  // assignment doesn't trigger a redundant write of what we just read.
  // The Designer's flow names the bucket; any other page loads the `unscoped` one.
  const _hydrated = loadPersistedAiState(undefined, trailFlowId.value);
  if (_hydrated.messages.length > 0) {
    messages.value = _hydrated.messages;
    // Bump the module-scoped counter past any persisted ids so the next
    // `nextMessageId()` call doesn't collide with a hydrated message.
    const persistedMax = highestPersistedMessageId(_hydrated.messages);
    if (persistedMax > _messageCounter) {
      _messageCounter = persistedMax;
    }
    readTrailAgain(_hydrated.messages);
  }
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
  // refresh past one event-loop turn (~milliseconds). The flow_id is
  // resolved at write time (not at schedule time) so a swap that lands
  // between the schedule and the timer still writes under the right key —
  // and the swap watcher itself does its own atomic save so this path
  // doesn't need to coordinate with it.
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
          trailFlowId.value,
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

  // Flow switch handler. Persist the *outgoing* flow's chat under its
  // own key BEFORE clearing `messages.value`, then load the *incoming*
  // flow's persisted state (or fresh defaults if none). `flush: "sync"`
  // mirrors the queuePersist watchers so the save lands before any
  // reactive consumer sees the swapped message array — round-tripping
  // A → B → A preserves A's history.
  //
  // Streaming consideration: an in-flight stream's `reactivePlaceholder`
  // is captured from the *outgoing* `messages.value` array. Reassigning
  // `messages.value` would orphan that proxy, and `streamingState` would
  // later flip to "idle" globally — clobbering any stream the user kicks
  // off on the incoming flow. `abortStream()` cuts the stream cleanly
  // before the swap so the outgoing snapshot includes the partial
  // assistant response (frozen at swap time, no spinner on rehydrate
  // because `sanitizeMessage` strips `pending`).
  // The trail follows the page: the Designer's flow, else the unscoped trail.
  watch(
    () => trailFlowId.value,
    (incoming, outgoing) => {
      if (outgoing === incoming) return;

      abortStream();

      persistAiState(
        {
          messages: messages.value,
          agentModeAccepted: agentModeAccepted.value,
        },
        undefined,
        outgoing,
      );

      const loaded = loadPersistedAiState(undefined, incoming);
      messages.value = loaded.messages;
      // Provider/model, the simple tier and the agent toggles are
      // device-wide settings — a flow switch never touches them. ``mode``
      // is session-global (sessionStorage), also untouched. Only
      // ``agentModeAccepted`` resets per-flow ("Continue as agent" is a
      // conversation-scoped commitment, not a session-scoped one).
      agentModeAccepted.value = loaded.agentModeAccepted ?? false;
      promotionBanner.value = null;
      streamError.value = null;

      // Bump the module-scoped counter past any persisted ids on the
      // incoming flow's bucket so the next `nextMessageId()` call doesn't
      // collide with a hydrated message. Counter is monotonic across the
      // whole session — never reset — so messages from the outgoing flow
      // and the incoming flow can't share an id even briefly.
      const persistedMax = highestPersistedMessageId(loaded.messages);
      if (persistedMax > _messageCounter) {
        _messageCounter = persistedMax;
      }
      readTrailAgain(loaded.messages);
    },
    { flush: "sync" },
  );

  // ----- derived -----
  const isStreaming = computed(() => streamingState.value === "streaming");

  // ----- actions -----

  const openAiDrawer = (): void => {
    editorStore.isAiOpen = true;
  };

  const clearMessages = (): void => {
    abortStream();
    messages.value = [];
    promotionBanner.value = null;
    // Clearing the chat resets the session-scoped accept; a fresh chat
    // shouldn't inherit the prior session's mode commitment.
    agentModeAccepted.value = false;
  };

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
  interface StreamedSurfaceOptions {
    userVisibleText: string;
    /** What later requests send for the turn in place of ``userVisibleText``. */
    wireText?: string;
    /** The task whose model the request takes (Settings, AI). */
    surface: string;
    streamFn: (
      handlers: {
        onChunk: (delta: string) => void;
        onDone: (finishReason: string, done: StreamDone) => void;
        onError: (message: string) => void;
      },
      signal: AbortSignal,
      pick: { provider: string; model: string | null; send_values: boolean },
    ) => Promise<void>;
    /** Optional post-success side effect; receives the final assistant text. */
    onSuccess?: (finalContent: string) => void;
  }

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
    };
    messages.value.push(userMessage, assistantPlaceholder);
    // Re-read through the reactive Proxy so per-chunk mutations re-render.
    const reactivePlaceholder = messages.value[messages.value.length - 1];

    streamingState.value = "streaming";
    streamError.value = null;

    activeAbort = new AbortController();
    let sawErrorEvent = false;
    try {
      await opts.streamFn(
        {
          onChunk: (delta) => {
            reactivePlaceholder.content += delta;
          },
          onDone: (_finish, done) => {
            reactivePlaceholder.pending = false;
            keepRecord(reactivePlaceholder, done);
            streamingState.value = "idle";
            if (opts.onSuccess) {
              opts.onSuccess(reactivePlaceholder.content);
            }
          },
          onError: (message) => {
            sawErrorEvent = true;
            reactivePlaceholder.error = message;
            reactivePlaceholder.pending = false;
            streamingState.value = "error";
            streamError.value = message;
          },
        },
        activeAbort.signal,
        { provider, model, send_values },
      );
      reactivePlaceholder.pending = false;
      if (streamingState.value === "streaming") {
        streamingState.value = "idle";
      }
    } catch (err) {
      reactivePlaceholder.pending = false;
      const message =
        err instanceof AiStreamHttpError
          ? aiErrorText(err)
          : err instanceof Error
            ? err.message
            : String(err);
      const isAbort = err instanceof DOMException && err.name === "AbortError";
      if (isAbort) {
        streamingState.value = "idle";
      } else if (!sawErrorEvent) {
        reactivePlaceholder.error = message;
        streamingState.value = "error";
        streamError.value = message;
      }
    } finally {
      activeAbort = null;
    }
  };

  /** A reply whose own record says no data values went, whichever model wrote it. A trail kept from
   * before replies carried a record has none, so it stays out. */
  const _writtenWithoutValues = (m: ChatMessage): boolean => !!m.sent && m.sent.level !== "values";

  /** The earlier turns a request may carry, as it sends them: settled, non-empty ones; of the replies,
   * one written with values only when values may go to that model (core's `may_send_values`: the
   * server allows them, and the switch is on or the model is the on-device one); any other reply only
   * if written with no values. A card goes as `askTurnText` says, and to the router (`forRouter`)
   * without a name. */
  const _trailFor = (
    sendValues: boolean,
    provider: string | null,
    forRouter = false,
  ): { role: ChatRole; content: string }[] => {
    const mayCarryValues =
      settings.sendDataAllowed && (sendValues || provider === LOCAL_PROVIDER_ID);
    const turns: { role: ChatRole; content: string }[] = [];
    for (const m of messages.value) {
      if (m.pending) continue;
      const isCard = m.askTaskId !== undefined;
      if (!isCard && !mayCarryValues && m.role === "assistant" && !_writtenWithoutValues(m)) {
        continue;
      }
      const content = isCard
        ? askTurnText(m.askTaskId ? asks.tasks[m.askTaskId] : undefined, mayCarryValues, forRouter)
        : _wireText(m);
      if (content.trim().length > 0) turns.push({ role: m.role, content });
    }
    return turns;
  };

  /** What a request sends for a turn: the app's short text where it showed more. */
  const _wireText = (m: ChatMessage): string => m.wireContent ?? m.content;

  // Open a chat stream for the *current* tail of `messages` (no extra
  // user message push). Used by both ``sendMessage`` (after pushing
  // the user message itself) and ``undoPromotion`` (where the user
  // message is already in history from the original promoted send).
  const _openChatStream = async (): Promise<void> => {
    const { provider, model, send_values } = settings.requestFor("chat");
    if (provider === null) {
      streamError.value = "Pick a provider first.";
      streamingState.value = "error";
      return;
    }
    const assistantPlaceholder: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "assistant",
      content: "",
      pending: true,
      answeredBy: { provider, model },
    };
    messages.value.push(assistantPlaceholder);
    // Re-read through the reactive Proxy so per-chunk mutations re-render.
    const reactivePlaceholder = messages.value[messages.value.length - 1];

    streamingState.value = "streaming";
    streamError.value = null;

    // Filter out:
    //   - pending placeholders (stream still open)
    //   - empty-content messages (an assistant placeholder that failed
    //     mid-stream / aborted before any chunks arrived stays in history
    //     with content="" and pending=false; sending it triggers the
    //     backend's `min_length=1` validator and 422s the whole request).
    // Empty-content user messages can't happen (the composer trims + early
    // returns) but the same filter catches them defensively.
    const wireMessages: ChatMessageBody[] = _trailFor(send_values, provider);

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

    activeAbort = new AbortController();
    let sawErrorEvent = false;
    // The local model is a resolvable provider (id "local") on the backend, so
    // it rides the SAME streamChat path as cloud providers — and therefore gets
    // the flow context (flow_id / selection / mentions) the backend builds via
    // render_prompt_context. No local-specific branch here.
    try {
      await streamChat(
        {
          provider,
          model,
          send_values,
          messages: wireMessages,
          flow_id: activeFlowId,
          selected_node_ids: selectedNodeIds.length > 0 ? selectedNodeIds : null,
          mentions: parsedMentions.length > 0 ? parsedMentions : null,
          chat_mode: mode.value === "chat" ? "chat" : "auto_agent",
          page: page.value,
        },
        {
          onChunk: (delta) => {
            reactivePlaceholder.content += delta;
          },
          onDone: (_finish, done) => {
            reactivePlaceholder.pending = false;
            keepRecord(reactivePlaceholder, done);
            streamingState.value = "idle";
            // Chat reply finished. Mark this as the most-recent
            // interaction so the next ``_dispatchPromotedAgent`` call
            // can skip the plan stage (the chat reply IS the
            // plan-equivalent). The status-watcher in ai-agent-store
            // flips this back to ``"agent"`` whenever an agent run
            // completes — which is what makes the per-turn ordering
            // work correctly across mixed chat/agent sessions.
            lastInteractionKind.value = "chat";
          },
          onError: (message) => {
            sawErrorEvent = true;
            reactivePlaceholder.error = message;
            reactivePlaceholder.pending = false;
            streamingState.value = "error";
            streamError.value = message;
          },
        },
        activeAbort.signal,
      );
      // streamChat resolves on stream close. If we never saw a `done` event
      // (e.g. server cut the connection mid-flight), still flip the state
      // back so the UI is interactable.
      reactivePlaceholder.pending = false;
      if (streamingState.value === "streaming") {
        streamingState.value = "idle";
      }
    } catch (err) {
      reactivePlaceholder.pending = false;
      const message =
        err instanceof AiStreamHttpError
          ? aiErrorText(err)
          : err instanceof Error
            ? err.message
            : String(err);
      // A user-triggered abort surfaces as DOMException("AbortError"); that's
      // not a streaming error, just a cancellation.
      const isAbort = err instanceof DOMException && err.name === "AbortError";
      if (isAbort) {
        streamingState.value = "idle";
      } else if (!sawErrorEvent) {
        // If the server already delivered a structured `event: error` payload,
        // keep that message — a follow-up fetch reader failure (e.g. an
        // abrupt connection close after the error frame) would otherwise
        // clobber it with a generic "network error".
        reactivePlaceholder.error = message;
        streamingState.value = "error";
        streamError.value = message;
      }
    } finally {
      activeAbort = null;
    }
  };

  // Dispatch a freshly-promoted agent run. The caller
  // (``sendMessage``) is responsible for pushing the user message into
  // ``messages`` *before* invoking this helper — that's how the
  // optimistic-push UX works, and skipping the push here also means
  // the message can't accidentally duplicate when the caller already
  // did it.
  //
  // The agent's ``prompt`` is *enriched* with the recent chat
  // transcript (so the planner knows what to implement, e.g. when the
  // user says *"Can you implement?"* after a chat turn that proposed
  // concrete nodes). Per-turn payload is capped at 2 K chars to bound
  // the first-call token cost.
  const _dispatchPromotedAgent = async (text: string, reason: string): Promise<void> => {
    const flowId = contextFlowId.value;
    if (flowId === null) {
      // Defensive — sendMessage gates on the page's flow before classifying, but we
      // double-check so undoPromotion's fall-through logic is sound.
      streamError.value = "Open a flow in the Designer first.";
      streamingState.value = "error";
      return;
    }

    const enrichedPrompt = _buildPromotedAgentPrompt(text);
    promotionBanner.value = { reason, message: text };

    // Skip the plan stage ONLY when the IMMEDIATELY-PREVIOUS
    // interaction was a chat reply (i.e. there's fresh chat-mode
    // reasoning the agent can lean on). A coarse "any assistant
    // message in history" check would misfire in the common pattern:
    // chat → "yes implement" → agent runs → user types follow-up.
    // The old chat reply is still in messages, so the coarse check
    // would return true and skip_plan would fire even though the most
    // recent activity was the AGENT run (which leaves no chat
    // reasoning in its wake) — making the agent jump straight to
    // modify ops on a follow-up without re-planning.
    //
    // ``lastInteractionKind`` is the per-turn signal:
    //   - ``"chat"``  → chat assistant reply just landed (skip plan)
    //   - ``"agent"`` → agent run just completed (run plan)
    //   - ``null``    → first message of session (run plan)
    const skipPlan = lastInteractionKind.value === "chat";

    const agentStore = useAiAgentStore();
    await agentStore.start({
      flow_id: flowId,
      prompt: enrichedPrompt,
      // Auto-promotion always stages; Live runs only from the explicit Agent mode.
      surface:
        settings.selectedAgentSurface === "agent_live"
          ? "agent_staged"
          : settings.selectedAgentSurface,
      ...agentPick(),
      skip_plan: skipPlan,
      verify_plan_completion: settings.verifyPlanCompletion,
      selected_node_ids: contextNodeIds.value.length ? contextNodeIds.value : null,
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
  const _buildPromotedAgentPrompt = (text: string): string => {
    const { provider, send_values } = agentPick();
    const visible = _trailFor(send_values, provider);
    const trailing = visible[visible.length - 1];
    const transcriptSource =
      trailing !== undefined && trailing.role === "user" && trailing.content === text
        ? visible.slice(0, -1)
        : visible;
    const recent = transcriptSource.slice(-_PROMOTED_AGENT_HISTORY_TURNS);
    if (recent.length === 0) return text;
    const transcript = recent
      .map((m) => {
        const content = m.content;
        const trimmed =
          content.length > _PROMOTED_AGENT_TURN_CAP
            ? content.slice(0, _PROMOTED_AGENT_TURN_CAP - 3).trimEnd() + "..."
            : content;
        const label = m.role === "user" ? "User" : "Assistant";
        return `${label}: ${trimmed}`;
      })
      .join("\n\n");
    return [
      "The user previously had this chat conversation in the AI drawer (the chat",
      "assistant operates read-only and only suggests; you are the agent that",
      "actually applies changes):",
      "",
      transcript,
      "",
      "---",
      "",
      `User's latest message: ${text}`,
      "",
      "Use the conversation above as the context for what to build.",
    ].join("\n");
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

  /**
   * Asks the data for the message just sent, as a card in the trail whose task is followed by id. It
   * follows the card before it when the router says the message changes that answer and every source
   * shown is one that answer read, or none is, else reads the files and tables in the sources, else
   * lets the assistant find a table, first near the page's schema, dashboard or open flow. A
   * follow-up names no source: core takes the followed answer's. False when there is no model for
   * the ask, so the chat answers instead.
   */
  const _askFromChat = async (
    text: string,
    follow: boolean,
    previous: ChatMessage | undefined,
  ): Promise<boolean> => {
    const { provider, model, send_values } = settings.requestFor("assistant_ask");
    if (provider === null) return false;
    const earlier = previous?.askTaskId ? asks.tasks[previous.askTaskId] : undefined;
    const sources = chatSources.value;
    // A source added since the answer makes it a new question, as in the Ask tab.
    const followed =
      follow && !followOff.value && isAnswer(earlier) && followsAnswer(earlier, sources)
        ? earlier
        : null;
    const findTables =
      followed === null && sources.files.length === 0 && sources.table_ids.length === 0;
    // its chip removed, the chat answers instead
    if (findTables && findOff.value) return false;
    const near = findTables ? nearOnPage() : null;
    const body: AskBody = {
      question: text,
      ...(followed ? { files: [], table_ids: [] } : sources),
      send_values,
      provider,
      model,
      follows: followed?.id ?? null,
      find_tables: findTables,
      ...(near ? { near } : {}),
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

  /** "What's in this table?" from the chat: the profile's card in the trail, without the router. */
  const profileFromChat = async (source: Pick<ProfileBody, "file" | "table_id">): Promise<void> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return;
    await _profileCard(source, { showsQuestion: true });
  };

  /** A question a profile suggests, asked over that profile's own source, without the router. */
  const askFromCard = async (body: AskBody): Promise<void> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return;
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

  /** An earlier answer chosen in My answers, put in the trail as its card and read by id. */
  const showAnswer = (taskId: string): void => {
    if (!authService.isInDesktopMode()) return;
    messages.value.push(_shownCard(taskId));
    void readAskAgain(taskId);
  };

  /** Adds a message to a flow's trail: the one shown, else where that trail is kept, unless one there
   * already matches. */
  const _addToFlowTrail = (
    flowId: number,
    make: () => ChatMessage,
    has: (m: ChatMessage) => boolean,
  ): void => {
    if (trailFlowId.value === flowId) {
      if (!messages.value.some(has)) messages.value.push(make());
      return;
    }
    const kept = loadPersistedAiState(undefined, flowId);
    if (kept.messages.some(has)) return;
    const persistedMax = highestPersistedMessageId(kept.messages);
    if (persistedMax > _messageCounter) _messageCounter = persistedMax;
    persistAiState(
      {
        messages: [...kept.messages, make()],
        agentModeAccepted: kept.agentModeAccepted ?? null,
      },
      undefined,
      flowId,
    );
  };

  /**
   * A chat card whose flow opens goes along: the opened flow's trail gets the card, by task id, so
   * the answer stays in view in the Designer. A trail not shown yet is written where it is kept.
   */
  const carryToFlow = (taskId: string, flowId: number): void => {
    _addToFlowTrail(
      flowId,
      () => _shownCard(taskId),
      (m) => m.askTaskId === taskId,
    );
  };

  /** An agent run's ending kept in its flow's trail: its record, model, what it was given and its
   * change, so its pills read the same once the run's events are gone. */
  const keepAgentEnding = (
    flowId: number,
    at: number,
    end: {
      record_id?: unknown;
      sent?: unknown;
      diff_id?: unknown;
      answered_by?: { provider?: string | null; model?: string | null } | null;
    },
  ): void => {
    _addToFlowTrail(
      flowId,
      () => ({
        id: nextMessageId(),
        createdAt: at,
        role: "assistant",
        content: "",
        agentRunAt: at,
        agentDiffId: typeof end.diff_id === "string" ? end.diff_id : null,
        recordId: typeof end.record_id === "string" ? end.record_id : null,
        sent: isSent(end.sent) ? end.sent : null,
        answeredBy: end.answered_by
          ? { provider: end.answered_by.provider ?? null, model: end.answered_by.model ?? null }
          : null,
      }),
      (m) => m.agentRunAt === at,
    );
  };

  const sendMessage = async (rawText: string): Promise<void> => {
    const text = rawText.trim();
    if (!text) return;
    if (streamingState.value === "streaming") return;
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
    const goesToAgent = agentModeAccepted.value && hasFlow && !settings.isLocalSelected;
    const agentPossible = mode.value === "auto" && hasFlow && !settings.isLocalSelected;
    const wantsClassification =
      !goesToAgent &&
      (mode.value === "auto" || mode.value === "chat") &&
      (authService.isInDesktopMode() || agentPossible);
    // The routing question runs on its own task's model (Settings, AI), else the main pick.
    const routePick = settings.requestFor("intent_classifier");
    const classifierHistory: RouteHistoryEntry[] = wantsClassification
      ? _trailFor(routePick.send_values, routePick.provider, true).slice(-4)
      : [];
    // The trail's last item before this message: a card a follow-up changes.
    const previous = messages.value[messages.value.length - 1];

    const userMessage: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "user",
      content: text,
    };
    messages.value.push(userMessage);

    // Once accepted, every send goes straight to the agent without
    // re-classifying. We still gate on a flow being loaded; otherwise
    // dispatching the agent would surface a confusing "Open a flow
    // first" error from ``_dispatchPromotedAgent`` for what looks
    // like a normal chat. Never fires for the local model — it can't
    // drive the agent, so a leftover accept from a prior cloud session
    // must not hijack a local chat send.
    if (goesToAgent) {
      await _dispatchPromotedAgent(text, "session set to continue as agent");
      return;
    }

    if (wantsClassification) {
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
            page: page.value,
            selected_nodes: contextNodeIds.value.length,
          },
          routing.signal,
        );
      } catch (err) {
        // A failed call (network, 401, 503) is answered as chat, as core does with its own failures.
        if (!routing.signal.aborted) {
          console.warn("ai-store: /ai/route failed, falling back to chat", err);
        }
      }
      if (routing.signal.aborted) return;
      activeAbort = null;
      routingId = null;
      messages.value = messages.value.filter((m) => m.id !== waiting.id);
      streamingState.value = "idle";
      if (
        result?.verdict === "agent" &&
        mode.value === "auto" &&
        hasFlow &&
        !settings.isLocalSelected
      ) {
        await _dispatchPromotedAgent(text, result.reason);
        return;
      }
      // Core answers asks on a desktop only. "What does it hold?" over one source is its profile.
      if (result?.verdict === "ask" && authService.isInDesktopMode()) {
        const one = result.profile ? _oneSource() : null;
        const answered = one
          ? await _profileCard(one)
          : await _askFromChat(text, result.follow, previous);
        if (answered) return;
      }
    }

    await _openChatStream();
  };

  const setMode = (value: AiMode): void => {
    if (!(_AI_MODES as ReadonlyArray<string>).includes(value)) return;
    mode.value = value;
  };

  const dismissPromotionBanner = (): void => {
    promotionBanner.value = null;
  };

  const undoPromotion = async (): Promise<void> => {
    // Banner "Click here to keep this as chat instead" affordance.
    // Aborts the in-flight agent run, flips the session mode to
    // ``"chat"`` (so a follow-up Send doesn't re-classify the same
    // way), then re-dispatches the saved message as a regular chat.
    // The user message is already in ``messages`` from the original
    // promoted send — we skip pushing it again to keep the chat trail
    // readable.
    //
    // Also reset ``agentModeAccepted`` since "back to chat" and
    // "continue as agent" are mutually exclusive — leaving the accept
    // on would force the next send back to agent and erase the undo.
    const banner = promotionBanner.value;
    if (banner === null) return;
    promotionBanner.value = null;
    mode.value = "chat";
    agentModeAccepted.value = false;

    try {
      const agentStore = useAiAgentStore();
      await agentStore.abort();
    } catch (err) {
      console.warn("ai-store: failed to abort agent during undoPromotion", err);
    }

    await _openChatStream();
  };

  const acceptPromotion = (): void => {
    // Banner "Continue as agent" affordance. The user has confirmed
    // they want subsequent sends to go directly to the agent. Flip
    // the session-scoped flag so ``sendMessage`` skips ``routeMessage``
    // going forward; clear the banner since its job is done. We do NOT
    // abort the in-flight agent run — accepting means *"keep going"*,
    // not *"start over"*.
    if (promotionBanner.value === null) return;
    agentModeAccepted.value = true;
    promotionBanner.value = null;
  };

  const explainRunFailure = async (
    flowId: number,
    nodeId: number,
    errorMessage: string,
    nodeName?: string,
  ): Promise<void> => {
    // "Fix with AI" entry point. Drops a synthetic user/assistant pair
    // into the chat then streams the server-built failure explanation
    // into the assistant placeholder. The wire-level user message is
    // composed by the backend via ``render_prompt_context``. The chat
    // shows the whole error; a later request carries only the short
    // sentence, since core decides how much of the error a model gets.
    const trimmedError = errorMessage.trim();
    const headline = nodeName ? `node "${nodeName}"` : `node ${nodeId}`;
    const asked = `Help me fix this error in ${headline}.`;
    const userVisibleText = trimmedError
      ? `Help me fix this error in ${headline}:\n\n${trimmedError}`
      : asked;

    await _runStreamedChatSurface({
      userVisibleText,
      wireText: asked,
      surface: "assistant_fix",
      streamFn: (handlers, signal, pick) =>
        streamRunFailureExplanation(
          {
            flow_id: flowId,
            node_id: nodeId,
            ...pick,
            error_message: trimmedError || null,
          },
          handlers,
          signal,
        ),
    });
  };

  const generateDocumentation = async (flowId: number, flowName?: string): Promise<void> => {
    // "Generate documentation" entry point. The wire-level user
    // message is composed by the backend via ``render_prompt_context``
    // (surface="docgen") + the ``## Documentation request`` block; the
    // chat-visible synthetic turn is purely cosmetic.
    const trimmedName = flowName?.trim();
    const headline = trimmedName ? `\`${trimmedName}\`` : `flow ${flowId}`;
    const userVisibleText = `Generate documentation for ${headline}.`;

    await _runStreamedChatSurface({
      userVisibleText,
      surface: "docgen",
      streamFn: (handlers, signal, pick) =>
        streamGenerateDocumentation(
          {
            flow_id: flowId,
            ...pick,
          },
          handlers,
          signal,
        ),
    });
  };

  const runInlineAction = async (
    flowId: number,
    nodeId: number,
    action: InlineActionType,
    nodeName?: string,
  ): Promise<void> => {
    // Inline ✨ menu entry point. The wire-level user message is composed
    // by the backend via ``render_prompt_context`` (surface="explain") +
    // the ``## Action`` block; the chat-visible synthetic turn is purely
    // cosmetic. ``add_description`` action additionally writes the
    // generated text back to the node's description field via nodeStore
    // — handled in the ``onSuccess`` post-stream hook.
    const headline = nodeName ? `\`${nodeName}\`` : `node ${nodeId}`;
    const userVisibleText = inlineActionUserPrompt(action, headline);

    await _runStreamedChatSurface({
      userVisibleText,
      surface: "explain",
      streamFn: (handlers, signal, pick) =>
        streamInlineAction(
          {
            flow_id: flowId,
            node_id: nodeId,
            action,
            ...pick,
          },
          handlers,
          signal,
        ),
      onSuccess: (finalContent) => {
        if (action === "add_description") {
          const generated = finalContent.trim();
          if (generated) {
            useNodeStore()
              .setNodeDescription(nodeId, generated)
              .catch(() => {
                // node-store already logs; the streamed text remains
                // visible in the chat so the user can copy-paste as a fallback.
              });
          }
        }
      },
    });
  };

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

  const askLineageQuestion = async (
    flowId: number,
    question: string,
    focusNodeId?: number,
  ): Promise<void> => {
    // "Ask about lineage" entry point. The wire-level user message is
    // composed by the backend via ``render_prompt_context``
    // (surface="lineage") + the ``## Run history`` + ``## Question``
    // blocks; the chat-visible synthetic turn is purely cosmetic. The
    // empty-question guard runs BEFORE ``_runStreamedChatSurface`` so
    // we don't open the drawer + push a placeholder for an obviously
    // bad call.
    const trimmedQuestion = question.trim();
    if (!trimmedQuestion) {
      streamError.value = "Type a lineage question first.";
      streamingState.value = "error";
      return;
    }

    const userVisibleText = `[Lineage] ${trimmedQuestion}`;

    await _runStreamedChatSurface({
      userVisibleText,
      surface: "lineage",
      streamFn: (handlers, signal, pick) =>
        streamLineageQuestion(
          {
            flow_id: flowId,
            question: trimmedQuestion,
            ...pick,
            focus_node_id: focusNodeId ?? null,
          },
          handlers,
          signal,
        ),
    });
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
    try {
      const result = await generateFlow(
        flowId,
        text,
        provider,
        model,
        settings.simpleBuildOutput === "json" ? "simple" : "code",
        send_values,
      );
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
      reactivePlaceholder.buildCode = result.code;
      const lines = [`Built a flow with ${result.opCount} node(s).`];
      if (result.warnings.length > 0) {
        lines.push("", "Notes:", ...result.warnings.map((w) => `• ${w}`));
      }
      reactivePlaceholder.content = lines.join("\n");
    } catch (err) {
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
    if (flowStore.flowId === null || flowStore.flowId === -1) return;
    try {
      await acceptDiff(msg.buildDiffId, { flow_id: flowStore.flowId });
      msg.buildAdded = true;
      try {
        flowStore.requestReload();
      } catch (reloadErr) {
        console.warn("ai-store: requestReload after addBuiltFlow failed", reloadErr);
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
    trailFlowId,
    followChips,
    findsTables,
    stopFollowing,
    stopFinding,
    // actions
    askLineFor,
    forgetAsk,
    profileFromChat,
    askFromCard,
    showAnswer,
    carryToFlow,
    keepAgentEnding,
    generateFlowFromComposer,
    addBuiltFlow,
    openAiDrawer,
    clearMessages,
    appendMessages,
    keepVerdict,
    setPageContext,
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
    acceptPromotion,
    // Public re-export of ``_buildPromotedAgentPrompt`` so
    // ``AiAssistant.vue``'s manual-Agent-toggle path can fold in chat
    // history the same way auto-promotion does. Without this, flipping
    // the explicit Agent toggle and typing *"Implement the plan"*
    // sends a context-less prompt to the planner, which then asks
    // *"I'm not sure which specific plan you'd like me to implement?"*
    // — the prior chat assistant has laid out the plan but the agent
    // never saw it.
    buildAgentPromptWithHistory: _buildPromotedAgentPrompt,
  };
});

const inlineActionUserPrompt = (action: InlineActionType, headline: string): string => {
  // Cosmetic-only — the wire-level prompt is built server-side.
  // Keep these short and human-readable so the chat shows a clean trace
  // of what the user clicked.
  switch (action) {
    case "explain":
      return `Explain ${headline}.`;
    case "add_description":
      return `Add description to ${headline}.`;
    case "regenerate_code":
      return `Regenerate the code in ${headline}.`;
  }
};
