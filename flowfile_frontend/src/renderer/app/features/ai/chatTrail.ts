// The chat trail's shapes and the pure rules on it: what a message holds, and the lines later requests send.
import type { AiVerdict } from "../../api/ai.api";
import type { AssistantTask } from "../../api/assistant.api";
import type { PageRefKind } from "../../services/aiStreamClient";
import type { ExecutionMode } from "../../types/flow.types";
import { answeredFromNames } from "../assistant/answerCard";
import type { Sent } from "./frame/sentLine";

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
  agentChange?: "accepted" | "rejected" | "undone";
  agentAnswerStep?: number;
  /** What tells an undo or redo to be this change's once the page was loaded again: its step's
   * description in core's history, and when it was last accepted, undone or put back. */
  agentHistoryLabel?: string;
  agentChangedAt?: number;
  agentWithdrawn?: boolean;
  /** On the app's `[Accepted]` or `[Rejected]` line: the change it is about, by its diff id. */
  decisionOf?: string;
  /** The flow an agent run worked on, and its tab's name as shown when the run ended. */
  agentFlowId?: number;
  agentFlowName?: string | null;
  /** The flow a Simple build staged its change on. */
  buildFlowId?: number;
  /** A question about the data that went to the agent, which adds the steps that work out the answer.
   * Stored, so its run still says where the answer shows after a reload or a flow switch. */
  dataQuestion?: boolean;
  /** A written reply the chat streamed for a message the person typed, the only kind "Do this in the
   * flow" hands on. Not stored, so a reply kept from before a reload offers no hand-over. */
  typedReply?: boolean;
  replyTarget?: { sourceKey: string; flowId: number | null; nodes: number[]; tables: number[] };
  /** A reply to a message that asks for a dashboard: the button that opens the AI dashboard builder
   * shows under it. Stored with the chat. */
  dashboardReply?: boolean;
  /** A node-building reply on the Node Designer page; its card lives in memory in the node store
   * under the message id. Not stored, so after a reload it is a plain reply with its text. */
  nodeDesign?: boolean;
  /** The app's question whether to build a custom node; the value is the request it was asked for.
   * Stored, with `nodeOfferDone` once it was answered. */
  nodeOffer?: string;
  nodeOfferDone?: boolean;
  /** The app's offer to take back the last change of a flow (`undo`), or to reject the proposal waiting
   * there (`reject`, `undoDiffId`), and that flow's id. Stored, with `undoOfferDone` once it was used. */
  undoOffer?: "undo" | "reject";
  undoFlowId?: number;
  undoDiffId?: string;
  undoOfferDone?: boolean;
  /** The app's question whether it may run a flow, after setting `runMode` when the request named a
   * mode, and that flow's id. Stored, with `runOfferDone` once it was answered and `runModeSet` once
   * `runMode` was saved, which a run that then did not start leaves in place. */
  runOffer?: boolean;
  runFlowId?: number;
  runMode?: ExecutionMode;
  runModeSet?: boolean;
  runOfferDone?: boolean;
  /** A reply the router was not sure should be one: it offers "Build this instead". Not stored. */
  mayBuild?: boolean;
  /** A reply whose request carried a reply written with data values, which it may repeat: later
   * requests treat it as written with values, whatever its own record says. Stored with the chat. */
  fromValues?: boolean;
}

// What a card in the trail says in place of an answer it cannot show.
export const ANSWER_GONE = "This answer is no longer kept.";
export const ANSWER_STOPPED = "Stopped waiting for this answer.";
// What a reply says when its stream was stopped before any text came.
export const REPLY_CANCELLED = "[cancelled]";
export const ANSWER_READING = "Reading the answer…";
// What the router reads for an answer or a profile: never a table, a column or a value.
export const ANSWERED_FROM_DATA = "I answered that from the data.";
export const PROFILED_DATA = "I showed what the data holds.";
// What later requests and the router read for an ask answered from the names and types alone.
export const ANSWERED_FROM_NAMES = "I answered that from the names and types.";
// What later requests and the router read for a card that ended without an answer: no name, no reason.
export const NOT_ANSWERED = "I could not answer that from the data.";
export const NOT_PROFILED = "I could not show what the data holds.";
// What the agent is told after the person's words when a question about the data adds steps instead.
export const DATA_QUESTION_NOTE =
  "The user asked a question about the data. Add the steps to this flow that work out the answer, " +
  "starting from the step that holds the data the question is about, rather than answering in words.";
// What the agent is told after the person's words when a written reply is handed to the flow.
export const HANDED_NOTE =
  "The user pressed 'Do this in the flow' under the assistant's last reply. " +
  "Make the changes to this flow that the reply describes. " +
  "If it describes no change to the flow, change nothing and say so in one sentence.";
// What the agent is told when its own earlier proposal still waits for review.
export const WAITING_NOTE =
  "The change you staged before is still waiting for review and is not in the flow yet. " +
  "What you stage now replaces it, so stage again every step of it that is still wanted, " +
  "together with what is asked here.";
// The banner's words when a question about the data goes to the agent.
export const DATA_QUESTION_REASON =
  "a question about the data, so the steps that work it out go in this flow";
export const HANDED_REASON = "you asked to do it in the flow";
export const BUILD_INSTEAD_REASON = "you asked to build it instead";
// What the app says to "undo that", before and after its button was pressed.
export const UNDO_OFFER =
  "This takes back the last change in this flow, also when you made it by hand.";
export const UNDO_DONE = "Undone.";
export const NOTHING_TO_UNDO = "There is nothing to undo in this flow.";
export const UNDO_FAILED =
  "The last change could not be undone. Try again, or use Undo in the toolbar.";
export const REJECT_OFFER = "This change is not applied yet. Reject it?";
export const REJECT_DONE = "Rejected.";
// What each execution mode keeps, as the Results panel says it.
const MODE_KEEPS: Record<ExecutionMode, string> = {
  Development: "each step's data is kept to look at",
  Performance: "no data is kept per step",
};
/** What the app asks for "run the flow", before any of its buttons was pressed. */
export const runOfferText = (mode?: ExecutionMode): string =>
  mode ? `Run this flow in ${mode} mode? Then ${MODE_KEEPS[mode]}.` : "Run this flow?";
/** What the offer says once the run started. */
export const runStartedText = (mode?: ExecutionMode): string =>
  mode ? `The flow is running in ${mode} mode.` : "The flow is running.";
export const RUN_DENIED = "The flow was not run.";
/** What the app says once it set the mode a message ordered. */
export const modeSetText = (mode: ExecutionMode): string =>
  `This flow now runs in ${mode} mode: ${MODE_KEEPS[mode]}.`;
/** `said`, with the mode that was saved before a run that did not happen: the flow keeps it. */
export const withModeKept = (said: string, mode?: ExecutionMode): string =>
  mode ? `${said} ${modeSetText(mode)}` : said;
const MODE_SET_LINES = [modeSetText("Development"), modeSetText("Performance")];
/** Whether a message is the app's own line about a run or a mode, which never holds data values. */
export const isRunLine = (message: Pick<ChatMessage, "role" | "content" | "runOffer">): boolean =>
  message.runOffer === true ||
  (message.role === "assistant" && MODE_SET_LINES.includes(message.content));
const RUN_YES =
  /^(yes|yep|yeah|sure|ok|okay|go|go ahead|do it|run it|allow|allow once|ja|ja graag|doe maar)( please)?$/;
const RUN_NO = /^(no|nope|no thanks|don't|do not|deny|cancel|nee)$/;
/** The button a message typed right after "Run this flow?" stands for; null for anything else. */
export const typedRunAnswer = (text: string): "once" | "deny" | null => {
  const said = text
    .toLowerCase()
    .replace(/\u2019/g, "'")
    .replace(/[.,!]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (RUN_YES.test(said)) return "once";
  return RUN_NO.test(said) ? "deny" : null;
};
// What the window showing the app answers when it cannot run a flow or set its mode.
export const FLOW_NOT_IN_DESIGNER = "That flow is not open in the Designer.";
export const FLOW_ALREADY_RUNNING = "The flow is running already.";
export const RUN_NOT_STARTED = "The run did not start. Try again, or use Run in the toolbar.";
export const MODE_NOT_SAVED =
  "The execution mode could not be changed. Try again, or change it under Flow settings.";
const RUN_REFUSALS = [FLOW_NOT_IN_DESIGNER, FLOW_ALREADY_RUNNING, RUN_NOT_STARTED, MODE_NOT_SAVED];
/** The window's own sentence for a run or a mode change it refused; `fallback` for anything else. */
export const runRefusalText = (err: unknown, fallback: string): string =>
  err instanceof Error && RUN_REFUSALS.includes(err.message) ? err.message : fallback;
// Below this the router's own pick of a written reply counts as a guess.
export const SURE_REPLY = 0.7;
export const NEW_FLOW_NOT_OPENED =
  "A new flow was made, but the Designer could not be opened. Open the Designer to build it there.";
// What the router said about an ask, and the trail's last item before the message it sorted.
export interface RoutedAsk {
  follow: boolean;
  profile: boolean;
  previous?: ChatMessage;
  /** The tables of the reply above, shown as chips when the message was sent; a follow-up reads them. */
  replyTables?: number[];
}
/** The banner over a run the router or "Do this in the flow" started from the chat. */
export interface PromotionBanner {
  reason: string;
  /** The person's message the run works on. */
  message: string;
  /** The agent variant the run uses, by its name in Settings. */
  variant: string;
  /** A written reply handed to the agent, whose message already has its answer. */
  handed?: boolean;
  /** When the run started, so "Keep this as chat" can take back what it left. */
  since?: number;
  /** The run's session and the change it staged, once it ended: the banner goes when either moves on. */
  sessionId?: string;
  diffId?: string;
  /** The change that waited before the run, which taking the run back leaves waiting. */
  waitingDiffId?: string;
}
// A run from the chat always stages, so Live runs as Staged there.
export const PROMOTED_VARIANT_NAMES: Record<string, string> = {
  agent_staged: "Staged",
  agent_complex: "Single-shot full",
};
// The app's offer to build a custom node, as the chat shows it and as later requests read it.
export const NODE_OFFER_TEXT = "This sounds like a new custom node. Do you want to build it?";
export const NODE_OFFER_LINE = "I asked whether to build this as a custom node.";
/** Whether a message the router read as `node` right after the offer is a yes to it, not a request of
 * its own: the router says so (`follow`), or it holds too few words to say what to build. */
export const confirmsNodeOffer = (text: string, follow: boolean): boolean =>
  follow || text.trim().split(/\s+/).length <= 3;

// The marks some modes put before the person's words in the trail.
export const MODE_MARK = /^\[(Build|Agent|Lineage)\]\s*/;
// The lines the app writes in the person's place when a staged change is accepted or rejected.
export const DECISION_LINE = /^\[(Accepted|Rejected)\]/;

/** Whether a message is the app's own line for an accepted or rejected change. */
export const isDecisionLine = (message: Pick<ChatMessage, "role" | "content">): boolean =>
  message.role === "user" && DECISION_LINE.test(message.content);

// The longest question an ask takes (core's `AskIn.question`).
export const ASK_QUESTION_MAX = 2_000;
// How far back in the trail a written reply's tables stay at hand.
export const REPLY_TABLES_WITHIN = 6;
// How much of an agent run's own words a later request carries.
export const ENDING_WORDS_CAP = 600;
// How the line of a run that asked a question back begins.
export const ASKED_BACK = "I asked:";

/**
 * What an agent run's ending says to later requests: what it did, in the app's words, naming the
 * flow it worked on when known so a later turn on another flow is not read as about this one,
 * then the run's own words. A run that staged nothing gives the app's sentence (`note`) first and
 * then the model's reason, marked as the model's.
 */
export function agentEndingLine(end: Record<string, unknown>, flowName?: string | null): string {
  const text = (value: unknown): string => (typeof value === "string" ? value.trim() : "");
  const cap = (words: string): string =>
    words.length > ENDING_WORDS_CAP
      ? `${words.slice(0, ENDING_WORDS_CAP - 3).trimEnd()}...`
      : words;
  const named = text(flowName);
  const flow = named ? `the flow "${named}"` : "the flow";
  const question = text(end.question);
  if (question) {
    return named
      ? `${ASKED_BACK} (about ${flow}) ${cap(question)}`
      : `${ASKED_BACK} ${cap(question)}`;
  }
  const ops = typeof end.op_count === "number" ? end.op_count : 0;
  const applied = Array.isArray(end.applied) ? end.applied.length : 0;
  const did =
    ops > 0 || text(end.diff_id)
      ? `I staged a change to ${flow} for you to accept or reject.`
      : applied > 0
        ? `I changed ${flow}.`
        : `I staged no change to ${flow}.`;
  const said = text(end.rationale);
  const note = text(end.note);
  const words = cap(note && said ? `${note} The model says: ${said}` : said || note);
  return words ? `${did} ${words}` : did;
}

/** Whether a run's ending kept in the trail is one that asked the person a question back. */
export const endingAskedBack = (ending: ChatMessage): boolean =>
  ending.wireContent?.startsWith(ASKED_BACK) === true;

// What a page may name, as core reads it: these kinds, an id (`pageContext.ts::refId`), at most eight.
export const PAGE_REF_KINDS: ReadonlySet<string> = new Set<PageRefKind>([
  "table",
  "namespace",
  "flow",
  "schedule",
  "artifact",
  "dashboard",
]);
export const MAX_PAGE_REFS = 8;

export const taskEnded = (task: AssistantTask): boolean =>
  task.status === "done" || task.status === "failed";

// Endings that say a card's own sources could not answer its question.
export const SOURCES_COULD_NOT_ANSWER = new Set([
  "model_cannot",
  "source_unreadable",
  "kept_from_ai",
  "virtual_table",
]);

export const isAnswer = (task: AssistantTask | undefined): task is AssistantTask =>
  !!task && task.kind === "ask" && task.status === "done" && task.outcome === "answer";

export const isNotFound = (err: unknown): boolean =>
  (err as { response?: { status?: number } } | null)?.response?.status === 404;

/** Whether a task's sources kept no column back; a task that does not say counts as one that did. */
export const keptNoColumnBack = (task: AssistantTask): boolean => {
  const sources = task.sent?.sources;
  if (!sources) return false;
  return (task.sent?.columns_kept_back ?? 0) === 0 && sources.every((s) => !s.columns_kept_back);
};

/**
 * Whether a card's ask or profile ended without an answer: it failed, abstained or was refused, or the
 * person stopped the wait (`stopped`); not one still running, nor an ask answered from the names and
 * types alone.
 */
export const endedWithoutAnswer = (task: AssistantTask, stopped: boolean): boolean =>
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
export interface ReplyTable {
  id: number;
  name: string;
  /** A virtual table, which an ask answers by saying it cannot read one. */
  virtual?: boolean;
}

/** A chip for a file or table a follow-up would read again. */
export interface FollowChip {
  key: string;
  label: string;
  title: string;
  kind: "table" | "file" | "node";
}

export type StreamingState = "idle" | "streaming" | "error";

/** Stable per-tab IDs. Ask uses chat. Auto routes questions and stages explicit edits.
 * Build uses agent with the configured execution policy, or simple for whole-flow generation. */
export type AiMode = "chat" | "auto" | "agent" | "simple";
