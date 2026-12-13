// The assistant's chat, kept per flow; the AI settings live in `ai-settings-store.ts`.

import { defineStore } from "pinia";
import { computed, hasInjectionContext, inject, ref, watch } from "vue";
import { routeLocationKey, routerKey } from "vue-router";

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
import { answeredFromNames, keptFlow, sourcesOf } from "../features/assistant/answerCard";
import { parseMentions } from "../features/ai/mentionVocabulary";
import {
  generateFlow,
  isGenerateFlowFailure,
  LOCAL_PROVIDER_ID,
} from "../views/AiSettingsView/localModelApi";
import { acceptDiff, rejectDiff } from "../services/aiDiffClient";
import { FlowApi } from "../api/flow.api";
import { NodeApi } from "../api/node.api";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiSettingsStore } from "./ai-settings-store";
import {
  highestPersistedMessageId,
  loadPersistedAiState,
  persistAiState,
  storedMessages,
} from "./ai-store-persistence";
import {
  ASK_MAX_SOURCES,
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
  /** A card with no question of the chat above it (a profile, a card from History, a card carried
   * along): it shows its task's own question. */
  askShowsQuestion?: boolean;
  /** An agent run's ending, kept in the trail so its pills outlive the run's events: the `at` of the
   * event that ended it, and its staged change. Such a message shows no content; later requests get its
   * `wireContent`, a line of what the run did. */
  agentRunAt?: number;
  agentDiffId?: string | null;
  /** On a run's ending: what became of its change, the canvas id of the step whose rows answer a
   * question about the data, and whether "Keep this as chat instead" took the run back. Stored, so the
   * run reads the same after a reload or a restart; nothing about the data. */
  agentChange?: "accepted" | "rejected";
  agentAnswerStep?: number;
  agentWithdrawn?: boolean;
  /** A question about the data that went to the agent, which adds the steps that work out the answer.
   * Stored, so its run still says where the answer shows after a reload or a flow switch. */
  dataQuestion?: boolean;
  /** A written reply the chat streamed for a message the person typed, the only kind "Do this in the
   * flow" hands on. Not stored, so a reply kept from before a reload offers no hand-over. */
  typedReply?: boolean;
  /** A reply to a message that asks for a dashboard: the button that opens the AI dashboard builder
   * shows under it. Stored with the chat. */
  dashboardReply?: boolean;
}

// What a card in the trail says in place of an answer it cannot show.
export const ANSWER_GONE = "This answer is no longer kept.";
export const ANSWER_STOPPED = "Stopped waiting for this answer.";
const ANSWER_READING = "Reading the answer…";
// What the router reads for an answer or a profile: never a table, a column or a value.
const ANSWERED_FROM_DATA = "I answered that from the data.";
const PROFILED_DATA = "I showed what the data holds.";
// What later requests and the router read for an ask answered from the names and types alone.
const ANSWERED_FROM_NAMES = "I answered that from the names and types.";
// What later requests and the router read for a card that ended without an answer: no name, no reason.
const NOT_ANSWERED = "I could not answer that from the data.";
const NOT_PROFILED = "I could not show what the data holds.";
// What the agent is told after the person's words when a question about the data adds steps instead.
export const DATA_QUESTION_NOTE =
  "The user asked a question about the data. Add the steps to this flow that work out the answer, " +
  "starting from the step that holds the data the question is about, rather than answering in words.";
// The banner's words when a question about the data, or a reply handed over, goes to the agent.
const DATA_QUESTION_REASON =
  "a question about the data, so the steps that work it out go in this flow";
const HANDED_REASON = "you asked to do it in the flow";
// What the router said about an ask, and the trail's last item before the message it sorted.
interface RoutedAsk {
  follow: boolean;
  profile: boolean;
  previous?: ChatMessage;
  /** The tables of the reply above, shown as chips when the message was sent; a follow-up reads them. */
  replyTables?: number[];
  /** A request to build, with no flow open: the page it was sent from, where its flow opens once
   * answered. It reads the chat's tables only with `follow`, else it is asked as a new question is. */
  build?: { from: string | undefined };
}
/** The banner over a run the router or "Do this in the flow" started from the chat. */
interface PromotionBanner {
  reason: string;
  /** The person's message the run works on. */
  message: string;
  /** The agent variant the run uses, by its name in Settings. */
  variant: string;
  /** A written reply handed to the agent, whose message already has its answer. */
  handed?: boolean;
  /** The router's ask for a data question, which "Keep this as chat" asks instead. */
  ask?: RoutedAsk;
  /** When the run started, so "Keep this as chat" can take back what it left. */
  since?: number;
  /** The run's session and the change it staged, once it ended: the banner goes when either moves on. */
  sessionId?: string;
  diffId?: string;
}
// A run from the chat always stages, so Live runs as Staged there.
const PROMOTED_VARIANT_NAMES: Record<string, string> = {
  agent_staged: "Staged",
  agent_complex: "Single-shot full",
};
// The marks some modes put before the person's words in the trail.
const MODE_MARK = /^\[(Build|Agent|Lineage)\]\s*/;
// The lines the app writes in the person's place when a staged change is accepted or rejected.
const DECISION_LINE = /^\[(Accepted|Rejected)\]/;

/** Whether a message is the app's own line for an accepted or rejected change. */
export const isDecisionLine = (message: Pick<ChatMessage, "role" | "content">): boolean =>
  message.role === "user" && DECISION_LINE.test(message.content);

// The longest question an ask takes (core's `AskIn.question`).
const ASK_QUESTION_MAX = 2_000;
// How many earlier turns an ask reads (core keeps the last six).
const ASK_TURNS = 6;
// How far back in the trail a written reply's tables stay at hand.
const REPLY_TABLES_WITHIN = 6;
// How much of an agent run's own words a later request carries.
const ENDING_WORDS_CAP = 600;
// How the line of a run that asked a question back begins.
const ASKED_BACK = "I asked:";

/**
 * What an agent run's ending says to later requests: what it did, in the app's words, then the run's
 * own. A run that staged nothing gives the app's sentence (`note`) first and then the model's reason,
 * marked as the model's.
 */
export function agentEndingLine(end: Record<string, unknown>): string {
  const text = (value: unknown): string => (typeof value === "string" ? value.trim() : "");
  const cap = (words: string): string =>
    words.length > ENDING_WORDS_CAP
      ? `${words.slice(0, ENDING_WORDS_CAP - 3).trimEnd()}...`
      : words;
  const question = text(end.question);
  if (question) return `${ASKED_BACK} ${cap(question)}`;
  const ops = typeof end.op_count === "number" ? end.op_count : 0;
  const applied = Array.isArray(end.applied) ? end.applied.length : 0;
  const did =
    ops > 0 || text(end.diff_id)
      ? "I staged a change to the flow for you to accept or reject."
      : applied > 0
        ? "I changed the flow."
        : "I staged no change to the flow.";
  const said = text(end.rationale);
  const note = text(end.note);
  const words = cap(note && said ? `${note} The model says: ${said}` : said || note);
  return words ? `${did} ${words}` : did;
}

/** Whether a run's ending kept in the trail is one that asked the person a question back. */
export const endingAskedBack = (ending: ChatMessage): boolean =>
  ending.wireContent?.startsWith(ASKED_BACK) === true;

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

// Endings that say a card's own sources could not answer its question.
const SOURCES_COULD_NOT_ANSWER = new Set(["model_cannot", "source_unreadable", "kept_from_ai"]);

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
 * Whether a card's ask or profile ended without an answer: it failed, abstained or was refused, or the
 * person stopped the wait (`stopped`); not one still running, nor an ask answered from the names and
 * types alone.
 */
const endedWithoutAnswer = (task: AssistantTask, stopped: boolean): boolean =>
  (task.kind === "ask" || task.kind === "profile") &&
  !(task.status === "done" && task.outcome === "answer") &&
  !answeredFromNames(task) &&
  (taskEnded(task) || stopped);

/**
 * What a later request sends for a card: one value-free line naming the tables it read, and the
 * answer's sentence or the profile's summary instead of it only when values may go to that model and
 * no source kept a column back; to the router a line with no name. An ask answered from the names
 * and types alone leaves a line saying so, naming its tables but to the router, never its words. A
 * card that ended without an answer (`endedWithoutAnswer`) leaves one line with no name, no reason and
 * no error, for both. Nothing for a card still running or without a task.
 */
export function askTurnText(
  task: AssistantTask | undefined,
  mayCarryValues: boolean,
  forRouter: boolean,
  stopped = false,
): string {
  if (!task || (task.kind !== "ask" && task.kind !== "profile")) return "";
  const answer = task.kind === "ask";
  const tableNames = (): string =>
    (task.tables ?? []).flatMap((t) => (t.name ? [t.name] : [])).join(", ");
  if (answeredFromNames(task)) {
    const read = forRouter ? "" : tableNames();
    return read ? `I answered that from the names and types of ${read}.` : ANSWERED_FROM_NAMES;
  }
  if (task.status !== "done" || task.outcome !== "answer") {
    if (!endedWithoutAnswer(task, stopped)) return "";
    return answer ? NOT_ANSWERED : NOT_PROFILED;
  }
  if (forRouter) return answer ? ANSWERED_FROM_DATA : PROFILED_DATA;
  const withValues = mayCarryValues && keptNoColumnBack(task);
  const names = tableNames();
  if (answer) {
    if (withValues && task.sentence) return task.sentence;
    return names ? `I answered that from ${names}.` : ANSWERED_FROM_DATA;
  }
  const line = names ? `I showed what ${names} holds.` : PROFILED_DATA;
  const summary = withValues ? task.summary?.text : undefined;
  return summary ? `${line} ${summary}` : line;
}

/** A catalog table a written reply chose or read, by id and full name. */
interface ReplyTable {
  id: number;
  name: string;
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
        if (!tables.some((t) => t.id === id)) tables.push({ id, name: s.name });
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
   * source and no flow chip in the row; a table whose page chip was removed stays out. */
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
  // Initialised to the default; the actual seed runs in the hydration
  // block below once ``_hydrated`` is available. Declaring it here
  // (rather than after `_hydrated`) so it stays grouped with the other
  // top-level state refs.
  const mode = ref<AiMode>("auto");
  // "Continue as agent" was pressed: later promotions in this chat show no banner.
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
  ): { role: ChatRole; content: string }[] => {
    const mayCarryValues = _mayCarryValues(sendValues, provider);
    const turns: { role: ChatRole; content: string }[] = [];
    for (const m of messages.value.slice(0, end)) {
      if (m.pending) continue;
      const isCard = m.askTaskId !== undefined;
      if (!isCard && !mayCarryValues && m.role === "assistant" && !_writtenWithoutValues(m)) {
        continue;
      }
      const content = isCard
        ? askTurnText(
            m.askTaskId ? asks.tasks[m.askTaskId] : undefined,
            mayCarryValues,
            forRouter,
            _waitStopped(m),
          )
        : _wireText(m);
      if (content.trim().length > 0) turns.push({ role: m.role, content });
    }
    return turns;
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
      ...(opts.dashboard ? { dashboardReply: true } : {}),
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
          page: chatPage.value,
          ...(opts.catalog !== undefined ? { catalog: opts.catalog } : {}),
          ...(aboutTables.length > 0 ? { follow_tables: aboutTables } : {}),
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
  const _dispatchPromotedAgent = async (
    text: string,
    reason: string,
    opts: { dataQuestion?: boolean; handed?: boolean; ask?: RoutedAsk } = {},
  ): Promise<void> => {
    const flowId = contextFlowId.value;
    if (flowId === null) {
      // Defensive — sendMessage gates on the page's flow before classifying, but we
      // double-check so undoPromotion's fall-through logic is sound.
      streamError.value = "Open a flow in the Designer first.";
      streamingState.value = "error";
      return;
    }

    const enrichedPrompt = _buildPromotedAgentPrompt(
      text,
      opts.dataQuestion ? DATA_QUESTION_NOTE : undefined,
    );
    // Auto-promotion always stages; Live runs only from the explicit Agent mode.
    const surface =
      settings.selectedAgentSurface === "agent_live"
        ? "agent_staged"
        : settings.selectedAgentSurface;
    // After "Continue as agent" the banner does not ask again in that chat.
    promotionBanner.value = agentModeAccepted.value
      ? null
      : {
          reason,
          message: text,
          variant: PROMOTED_VARIANT_NAMES[surface] ?? PROMOTED_VARIANT_NAMES.agent_staged,
          since: Date.now(),
          ...(opts.handed ? { handed: true } : {}),
          ...(opts.ask ? { ask: opts.ask } : {}),
        };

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
      asked: text,
      surface,
      ...agentPick(),
      skip_plan: skipPlan,
      verify_plan_completion: settings.verifyPlanCompletion,
      selected_node_ids: contextNodeIds.value.length ? contextNodeIds.value : null,
      // a question about the data adds steps and keeps every step there is
      ...(opts.dataQuestion ? { adds_only: true } : {}),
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
  // A turn cut shorter than this says too little to keep.
  const _PROMOTED_AGENT_MIN_CUT = 100;
  const _cutTurn = (turn: string, room: number): string =>
    turn.length > room ? turn.slice(0, room - 3).trimEnd() + "..." : turn;
  /** The agent's prompt: the chat's last turns, the person's latest message and the app's `note`,
   * within core's cap. The oldest turns go first, then the oldest left is cut; the message and the
   * note stay whole. */
  const _buildPromotedAgentPrompt = (text: string, note?: string): string => {
    const ending = note ? `\n\n${note}` : "";
    const { provider, send_values } = agentPick();
    const visible = _trailFor(send_values, provider);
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
    return framed(kept);
  };

  // The tasks whose flow the store is opening; their card holds its buttons meanwhile. Memory only.
  const openingFlows = ref<string[]>([]);
  const isOpeningFlow = (taskId: string): boolean => openingFlows.value.includes(taskId);

  /**
   * Opens a build's flow in the Designer as the card's Open the flow does, the card going along, once
   * its task ended as an answer with a flow, while the card is the trail's last message and the person
   * is on the page they asked from. Otherwise the card keeps its button.
   */
  const _openBuiltFlow = async (
    card: ChatMessage,
    taskId: string,
    from: string | undefined,
  ): Promise<void> => {
    const stillHere = (): boolean =>
      messages.value[messages.value.length - 1]?.id === card.id && route?.fullPath === from;
    const task = asks.tasks[taskId];
    if (router === null || !isAnswer(task) || !keptFlow(task) || !stillHere()) return;
    if (isOpeningFlow(taskId)) return;
    openingFlows.value = [...openingFlows.value, taskId];
    try {
      const flowId = await AssistantApi.openFlow(taskId);
      if (!stillHere()) return;
      carryToFlow(taskId, flowId);
      flowStore.setFlowId(flowId);
      await router.push({ name: "designer" });
    } catch (err) {
      console.warn("ai-store: the built flow could not be opened", err);
    } finally {
      openingFlows.value = openingFlows.value.filter((id) => id !== taskId);
    }
  };

  /**
   * Puts a card in the trail and follows the task `start` begins until it ends. A call that fails,
   * a 404 included, shows its sentence on the card. A build's card opens its flow once answered.
   */
  const _cardFrom = async (
    start: () => Promise<{ id: string }>,
    failure: string,
    opts: { showsQuestion?: boolean; build?: RoutedAsk["build"] } = {},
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
    if (opts.build && !failed) await _openBuiltFlow(card, started.id, opts.build.from);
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
   * row, the tables the flow's Read from Catalog steps read, else, for a follow-up, the tables of the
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
    // its chip removed, the chat answers instead; the flow chip stands for the tables the flow reads
    if (noneNamed && findOff.value && flowChip === null && replyTables.length === 0) return false;
    let flowTables: number[] = [];
    if (noneNamed && flowChip !== null) {
      // Stop and a trail swap end this wait, and no second message starts meanwhile.
      const reading: { taskId: string | null; stopped: boolean } = { taskId: null, stopped: false };
      activeAsk = reading;
      streamingState.value = "streaming";
      flowTables = await _flowTables(flowChip);
      if (reading.stopped) return true;
      activeAsk = null;
    }
    const tables = flowTables.length > 0 ? flowTables : replyTables;
    const findTables = noneNamed && tables.length === 0;
    const near = findTables ? nearOnPage() : null;
    const body: AskBody = {
      question,
      ...(followed ? { files: [], table_ids: [] } : (askedOver ?? sources)),
      ...(tables.length > 0 ? { files: [], table_ids: tables } : {}),
      send_values,
      provider,
      model,
      follows: followed?.id ?? null,
      find_tables: findTables,
      ...(near ? { near } : {}),
      ...(turns.length > 0 ? { turns } : {}),
    };
    return _cardFrom(() => AssistantApi.ask(body), "The question could not be sent.", {
      build: ask.build,
    });
  };

  /** The catalog tables the flow's Read from Catalog steps read by id, at most six; none when they
   * cannot be read, so the ask finds its tables instead, the flow's first. */
  const _flowTables = async (flowId: number): Promise<number[]> => {
    try {
      const { node_inputs } = await FlowApi.getFlowData(flowId);
      const readers = node_inputs.filter((n) => n.item === "catalog_reader");
      const ids: number[] = [];
      for (const reader of readers) {
        const settings = (await NodeApi.getNodeData(flowId, reader.id, false, false))
          ?.setting_input as { catalog_table_id?: unknown; source?: unknown } | undefined;
        const id = settings?.catalog_table_id;
        if ((settings?.source ?? "local") === "local" && typeof id === "number" && id > 0) {
          ids.push(id);
        }
      }
      return [...new Set(ids)].slice(0, ASK_MAX_SOURCES);
    } catch (err) {
      console.warn("ai-store: the flow's tables could not be read", err);
      return [];
    }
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
  const askFromCard = async (body: AskBody): Promise<void> => {
    if (!authService.isInDesktopMode() || streamingState.value === "streaming") return;
    await _cardFrom(() => AssistantApi.ask(body), "The question could not be sent.", {
      showsQuestion: true,
    });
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
    if (provider === null || !question) return;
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

  /** Adds a message to a flow's trail: the one shown, else where that trail is kept, unless one there
   * already matches. A kept trail with no message yet starts with `startWith` instead, if given. */
  const _addToFlowTrail = (
    flowId: number,
    make: () => ChatMessage,
    has: (m: ChatMessage) => boolean,
    startWith?: () => ChatMessage[],
  ): void => {
    if (trailFlowId.value === flowId) {
      if (!messages.value.some(has)) messages.value.push(make());
      return;
    }
    const kept = loadPersistedAiState(undefined, flowId);
    if (kept.messages.some(has)) return;
    const persistedMax = highestPersistedMessageId(kept.messages);
    if (persistedMax > _messageCounter) _messageCounter = persistedMax;
    const added = startWith && kept.messages.length === 0 ? startWith() : [make()];
    persistAiState(
      {
        messages: [...kept.messages, ...added],
        agentModeAccepted: kept.agentModeAccepted ?? null,
      },
      undefined,
      flowId,
    );
  };

  /** Add turns to a flow's trail, the one shown or where it is kept, so a reply that lands after the
   * person moved to another flow stays with the flow it is about. */
  const appendToFlowTrail = (
    flowId: number,
    ...turns: (Pick<ChatMessage, "role" | "content"> &
      Partial<Pick<ChatMessage, "answeredBy" | "sent">>)[]
  ): void => {
    for (const turn of turns) {
      _addToFlowTrail(
        flowId,
        () => ({ ...turn, id: nextMessageId(), createdAt: Date.now() }),
        () => false,
      );
    }
  };

  /** The trail shown as it is stored, for another trail to start with: up to the first message still
   * pending, without the person's question left above it unanswered, each message a copy under an id
   * of its own, so the trail shown keeps its own. A reply goes without its record and verdict, which
   * stay with the trail it was written in. */
  const _storedTrail = (): ChatMessage[] => {
    const pendingAt = messages.value.findIndex((m) => m.pending);
    const settled = pendingAt < 0 ? messages.value : messages.value.slice(0, pendingAt);
    let end = settled.length;
    while (end > 0 && settled[end - 1].role === "user") end -= 1;
    return storedMessages(settled.slice(0, end)).map((m) => {
      delete m.recordId;
      delete m.verdict;
      delete m.verdictNote;
      return { ...m, id: nextMessageId() };
    });
  };

  /**
   * A chat card whose flow opens goes along: the opened flow's trail gets the card, by task id, so
   * the answer stays in view in the Designer. A trail not shown yet is written where it is kept.
   * Opened from the unscoped trail into a flow whose trail holds nothing yet, the conversation goes
   * with it, the card where it stands, or after it when it is shown under the card `shownWith` (an
   * answer checked before, run again); a card from another flow's trail goes alone, since that trail
   * holds that flow's runs.
   */
  const carryToFlow = (taskId: string, flowId: number, shownWith: string = taskId): void => {
    const has = (m: ChatMessage): boolean => m.askTaskId === taskId;
    const fromUnscoped =
      trailFlowId.value === null && messages.value.some((m) => m.askTaskId === shownWith);
    const conversation = (): ChatMessage[] => {
      const trail = _storedTrail();
      return trail.some(has) ? trail : [...trail, _shownCard(taskId)];
    };
    _addToFlowTrail(flowId, () => _shownCard(taskId), has, fromUnscoped ? conversation : undefined);
  };

  /** An agent run's ending kept in its flow's trail: its record, model, what it was given and its
   * change, so its pills read the same once the run's events are gone. It shows no text; later
   * requests carry what the run did (`agentEndingLine`), so the chat knows that request was taken. */
  const keepAgentEnding = (
    flowId: number,
    at: number,
    end: {
      record_id?: unknown;
      sent?: unknown;
      diff_id?: unknown;
      answered_by?: { provider?: string | null; model?: string | null } | null;
      [key: string]: unknown;
    },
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
    _addToFlowTrail(
      flowId,
      () => ({
        id: nextMessageId(),
        createdAt: at,
        role: "assistant",
        content: "",
        wireContent: agentEndingLine(end),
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

  /** Marks what became of a run's change on its ending in the flow's trail (the one shown, else where
   * it is kept), with the step whose rows answer when the accept told it, so the run reads the same
   * after a reload or a restart. A change no run of the trail staged marks nothing. */
  const noteRunChange = (
    flowId: number,
    diffId: string,
    change: "accepted" | "rejected",
    step: number | null,
  ): void => {
    const mark = (trail: ChatMessage[]): boolean => {
      const ending = trail.find((m) => m.agentRunAt !== undefined && m.agentDiffId === diffId);
      if (!ending) return false;
      ending.agentChange = change;
      if (step !== null) ending.agentAnswerStep = step;
      else delete ending.agentAnswerStep;
      return true;
    };
    if (trailFlowId.value === flowId) {
      mark(messages.value);
      return;
    }
    const kept = loadPersistedAiState(undefined, flowId);
    if (!mark(kept.messages)) return;
    persistAiState(
      { messages: kept.messages, agentModeAccepted: kept.agentModeAccepted ?? null },
      undefined,
      flowId,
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
    const agentPossible = mode.value === "auto" && hasFlow && !settings.isLocalSelected;
    const wantsClassification =
      (mode.value === "auto" || mode.value === "chat") &&
      (authService.isInDesktopMode() || agentPossible);
    // The routing question runs on its own task's model (Settings, AI), else the main pick.
    const routePick = settings.requestFor("intent_classifier");
    const classifierHistory: RouteHistoryEntry[] = wantsClassification
      ? _trailFor(routePick.send_values, routePick.provider, true).slice(-4)
      : [];
    // The trail's last item before this message: a card a follow-up changes.
    const previous = messages.value[messages.value.length - 1];
    // The reply's tables shown as chips, the tables the chat was about, and the page, as they were
    // when the message was sent.
    const replyTables = replyFollowTables.value.map((t) => t.id);
    const aboutTables = followTables.value;
    const sentFrom = route?.fullPath;
    // a flow open in the Designer, its chip removed or not, is never swapped for a built one
    const designerFlowOpen = trailFlowId.value !== null;

    const userMessage: ChatMessage = {
      id: nextMessageId(),
      createdAt: Date.now(),
      role: "user",
      content: text,
    };
    messages.value.push(userMessage);

    let routed: Awaited<ReturnType<typeof routeMessage>> | null = null;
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
            // where steps cannot be added a question about a step's output is answered in writing
            ...(hasFlow ? { steps_addable: agentPossible && noSources.value } : {}),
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
      routed = result;
      activeAbort = null;
      routingId = null;
      messages.value = messages.value.filter((m) => m.id !== waiting.id);
      streamingState.value = "idle";
      const agentNow = mode.value === "auto" && hasFlow && !settings.isLocalSelected;
      if (result?.verdict === "agent" && agentNow) {
        await _dispatchPromotedAgent(text, result.reason);
        return;
      }
      // in a flow a data question adds steps, unless it follows or retries a card or names a source
      if (
        result?.dataQuestion &&
        agentNow &&
        noSources.value &&
        _followedCard(result.follow, previous) === null &&
        _retriedOver(result.follow, previous) === null
      ) {
        // kept so "Keep this as chat" can still answer it from the data
        const ask =
          result.verdict === "ask" && authService.isInDesktopMode()
            ? { follow: result.follow, profile: result.profile, previous }
            : undefined;
        const asked = messages.value.find((m) => m.id === userMessage.id);
        if (asked) asked.dataQuestion = true;
        await _dispatchPromotedAgent(text, DATA_QUESTION_REASON, { dataQuestion: true, ask });
        return;
      }
      // Core answers asks on a desktop only.
      if (result?.verdict === "ask" && authService.isInDesktopMode()) {
        // with no flow open a build opens as a flow; it follows the chat only when the router says so
        const build = result.kind === "build";
        const answered = await _routedCard(text, {
          follow: result.follow,
          profile: result.profile && !build,
          previous,
          replyTables,
          ...(build && !designerFlowOpen ? { build: { from: sentFrom } } : {}),
        });
        if (answered) return;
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
    // "Keep this as chat instead": that one message is answered as in Chat mode and the mode stays.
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
    // a data question the router could ask gets its answer card, as in Chat mode
    if (banner.ask && (await _routedCard(banner.message, banner.ask))) return;
    await _openChatStream();
  };

  const acceptPromotion = (): void => {
    // "Continue as agent": the run keeps going and the banner does not ask again in this chat.
    if (promotionBanner.value === null) return;
    agentModeAccepted.value = true;
    promotionBanner.value = null;
  };

  /** Whether a written reply can be handed to the agent: Auto-agent, the page's flow, not on-device. */
  const handsToAgent = computed(
    () => mode.value === "auto" && contextFlowId.value !== null && !settings.isLocalSelected,
  );

  /** "Do this in the flow" under a reply the chat wrote for a typed message: that message goes to the
   * agent, staged. */
  const handToAgent = async (replyId: number): Promise<void> => {
    if (!handsToAgent.value || streamingState.value === "streaming") return;
    const agentStore = useAiAgentStore();
    if (agentStore.status === "running" || agentStore.status === "paused_drift") return;
    const at = messages.value.findIndex((m) => m.id === replyId);
    if (at < 0 || messages.value[at].typedReply !== true) return;
    const text = questionOf(replyId);
    if (!text) return;
    await _dispatchPromotedAgent(text, HANDED_REASON, { handed: true });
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
    chatSources,
    trailFlowId,
    followChips,
    followHint,
    findsTables,
    stopFollowing,
    stopFinding,
    isOpeningFlow,
    // actions
    askLineFor,
    forgetAsk,
    profileFromChat,
    askFromCard,
    answerFromTables,
    showAnswer,
    carryToFlow,
    keepAgentEnding,
    noteRunChange,
    generateFlowFromComposer,
    addBuiltFlow,
    openAiDrawer,
    clearMessages,
    appendMessages,
    appendToFlowTrail,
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
    handsToAgent,
    handToAgent,
    questionOf,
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
