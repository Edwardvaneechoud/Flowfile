/**
 * Building a custom node in the assistant's one chat: the person's words and the replies are chat
 * messages, and each reply's card is held here in memory under its message id. The draft itself is
 * in the window that holds the Node Designer, which may be another one, so this store reads and
 * changes it only through the assistant host: `context.nodeDraft` and the `nodeDraft` port. The
 * open draft is the source of truth: every send carries it as it is now and a proposal is applied
 * only while the draft is the one it was made for. Saving stays the designer's own Save.
 */
import { defineStore } from "pinia";
import { reactive, ref, watch } from "vue";
import {
  nodeDesignTurn,
  type NodeDesignQuestion,
  type NodeDesignTurnBody,
  type NodeDesignTurnResponse,
} from "../api/ai.api";
import type { DesignerState } from "../pages/nodeDesigner/designerState";
import {
  answersLine,
  answersOf,
  decisionsOf,
  draftJson,
  onTestSetupOf,
  proposalLine,
  replyLine,
  type ProposalState,
  type QuestionPicks,
} from "../features/ai/nodeDesigner/nodeDesign";
import { aiErrorText } from "../features/ai/frame/aiError";
import { assistantHost } from "../features/assistant/host";
import { useAiSettingsStore } from "./ai-settings-store";
import { useAiStore, type ChatMessage } from "./ai-store";

const MAX_DECISIONS = 12;
const STOPPED = "Stopped. The draft is as it was.";
const DROPPED = "This reply was for a draft that is no longer open.";

/** One node reply's card, kept under the chat message it fills. */
export interface AssistantEntry {
  /** The chat message's id. */
  id: number;
  /** The draft it was made for; a card for another draft is inert. */
  draftId: number;
  /** The request this reply answers, kept so it can be worked again on the latest draft. */
  prompt: string;
  requestId: string;
  state: "waiting" | "done" | "error";
  response: NodeDesignTurnResponse | null;
  error: unknown;
  /** The draft changed after it was asked, so this reply is for a draft that is gone. */
  stale: boolean;
  applied: boolean;
  discarded: boolean;
  /** A later proposal took its place before it was applied. */
  superseded: boolean;
  answered: boolean;
  /** Applied, then taken back with Undo. */
  undone: boolean;
  /** Asked again on the latest draft already. */
  reworked: boolean;
  /** Another draft is open now: no Apply, Rework, question or match buttons. */
  inert: boolean;
  /** What the person chose on a `new_node` card: a new node, or this node changed instead. */
  choice: "another" | "this" | null;
  /** The draft as it was sent, to tell what the person changed by hand since. */
  sentJson: string;
}

interface Pending {
  entryId: number;
  candidate: DesignerState;
  baseFingerprint: string;
  summary: string;
  /** The draft as it was sent: whether the draft is still the one this was made for (`nodeJson`), and the test
   * setup its candidate's was made from (`onTestSetupOf`). */
  sentJson: string;
}

/** The change applied last, which Undo takes back. */
interface Applied {
  entryId: number;
  summary: string;
}

let nextRequest = 1;

export const useAiNodeDesignerStore = defineStore("ai-node-designer", () => {
  const cards = reactive<Record<number, AssistantEntry>>({});
  const pending = ref<Pending | null>(null);
  const lastApplied = ref<Applied | null>(null);
  const decisions = ref<string[]>([]);
  const offerMatches = ref(true);
  const busy = ref(false);
  /** Moves when the designer's Build with AI asks for the node chip back. */
  const chipRequests = ref(0);
  /** A request carried over to a new node, until the chat takes it. */
  const handed = ref<string | null>(null);
  // A new node is being started from a card; the unsaved-work question may be open meanwhile.
  let starting = false;
  // Whether a node turn went out since the chat was last cleared.
  let asked = false;
  let abort: AbortController | null = null;
  let current: string | null = null;

  const host = assistantHost();
  const draft = () => host.context.nodeDraft;
  const chat = () => useAiStore();

  /** The card of a message, while it is a card of the draft on screen. */
  function liveCard(id: number): AssistantEntry | null {
    const card = cards[id];
    return card && !card.inert && card.draftId === draft()?.draftId ? card : null;
  }

  /** The chat message a card fills, through the chat's reactive list. */
  function messageOf(id: number): ChatMessage | undefined {
    return chat().messages.find((m) => m.id === id);
  }

  /** Ends a card that got no reply: its message settles with a line no later request carries. */
  function settle(card: AssistantEntry, text: string) {
    card.state = "error";
    card.error = text;
    const message = messageOf(card.id);
    if (!message) return;
    message.pending = false;
    message.content = text;
    message.wireContent = "";
  }

  /** Writes what became of a proposal into the line later turns carry; the bubble keeps the summary. */
  function markProposal(entryId: number, state: ProposalState) {
    const summary = cards[entryId]?.response?.proposal?.summary;
    const message = messageOf(entryId);
    if (summary === undefined || !message) return;
    message.wireContent = proposalLine(summary, state);
  }

  function cancel() {
    if (!abort) return;
    abort.abort();
    abort = null;
    current = null;
    busy.value = false;
    for (const card of Object.values(cards)) {
      if (card.state === "waiting") settle(card, STOPPED);
    }
  }

  // Sync, so a copy made and asked about at once starts with matches off. Code-only mode shows no
  // draft; coming back to the same one changes nothing.
  let seenDraft = draft()?.draftId ?? null;
  watch(
    () => draft()?.draftId ?? null,
    (id) => {
      if (id === null || id === seenDraft) return;
      seenDraft = id;
      cancel();
      if (pending.value) markProposal(pending.value.entryId, "not_applied");
      pending.value = null;
      lastApplied.value = null;
      decisions.value = [];
      offerMatches.value = true;
      for (const card of Object.values(cards)) {
        if (card.state === "waiting") settle(card, DROPPED);
        card.inert = true;
      }
    },
    { flush: "sync" },
  );

  /** Drops every card and what they held: the conversation they belonged to is cleared, or is
   * another window's now. The draft itself is left as it is. */
  function reset() {
    cancel();
    for (const id of Object.keys(cards)) delete cards[Number(id)];
    pending.value = null;
    lastApplied.value = null;
    decisions.value = [];
    offerMatches.value = true;
    handed.value = null;
  }

  watch(
    () => chat().chatCleared,
    () => {
      reset();
      // Only a chat that built on the draft left something there to drop.
      if (asked) void host.nodeDraft.forget().catch(() => undefined);
      asked = false;
    },
  );

  /** A request carried over to a new node in memory, taken once by the chat. */
  function hand(request: string) {
    handed.value = request.trim() || null;
  }

  function take(): string | null {
    const request = handed.value;
    handed.value = null;
    return request;
  }

  /** Opens the assistant with the node chip back, if it was removed. */
  function showChip() {
    chipRequests.value++;
    void host.run({ type: "revealAssistant" }).catch(() => undefined);
  }

  /**
   * Starts a new node in the Node Designer; a request goes along in memory and is answered there as the
   * first node reply. The window that holds the designer asks about unsaved work first: the person
   * may discard it, open that node as it is (no request goes along), or close the question, which
   * changes nothing. Resolves whether a new node was started.
   */
  async function startBuild(request: string | null, offerId?: number): Promise<boolean> {
    const outcome = await host.nodeDraft.startNew();
    if (outcome === "none") return false;
    // Handed once the new draft is open, so the chat answers it on that draft and no other.
    if (outcome === "new" && request) hand(request);
    await host.run({ type: "revealAssistant" }).catch(() => undefined);
    if (outcome !== "new") return false;
    if (offerId !== undefined) chat().noteNodeOffer(offerId);
    return true;
  }

  async function send(
    prompt: string,
    options: {
      /** The person's bubble; null adds none (their message is in the trail already). */
      shown?: string | null;
      answers?: NodeDesignTurnBody["answers"];
      handEditsSince?: string;
      rework?: boolean;
      /** The person chose to change the open node rather than start a new one. */
      changeThis?: boolean;
    } = {},
  ): Promise<void> {
    const open = draft();
    const text = prompt.trim();
    if (!text || !open) return;
    cancel();
    const settings = useAiSettingsStore();
    const pick = settings.requestFor("node_code");
    const earlier = chat().nodeTurns();
    const draftId = open.draftId;
    if (options.shown !== null) {
      chat().appendMessages({ role: "user", content: options.shown ?? text });
    }
    const [message] = chat().appendMessages({
      role: "assistant",
      content: "",
      pending: true,
      nodeDesign: true,
    });
    const requestId = `nd-${Date.now()}-${nextRequest++}`;
    cards[message.id] = {
      id: message.id,
      draftId,
      prompt: text,
      requestId,
      state: "waiting",
      response: null,
      error: null,
      stale: false,
      applied: false,
      discarded: false,
      superseded: false,
      answered: false,
      undone: false,
      reworked: false,
      inert: false,
      choice: null,
      sentJson: "",
    };
    // Written through the record's reactive proxy: the plain object would change without the view knowing.
    const card = cards[message.id];
    const controller = new AbortController();
    abort = controller;
    current = requestId;
    busy.value = true;
    asked = true;
    try {
      const input = await host.nodeDraft.turnInput(options.handEditsSince ?? null);
      if (current !== requestId) return;
      if (!input || input.draftId !== draftId) {
        settle(card, DROPPED);
        return;
      }
      const design = input.design;
      const sentJson = draftJson(design);
      card.sentJson = sentJson;
      const body: NodeDesignTurnBody = {
        request_id: requestId,
        draft_id: String(draftId),
        revision: input.revision,
        design,
        file_name: input.fileName,
        unsaved: input.unsaved,
        prompt: text,
        answers: options.answers ?? [],
        decisions: decisions.value.slice(-MAX_DECISIONS),
        selection: input.selection,
        turns: earlier,
        pending: pending.value
          ? {
              // On the test setup as it is now, so the next proposal is made from it.
              candidate: onTestSetupOf(
                pending.value.candidate,
                JSON.parse(pending.value.sentJson) as DesignerState,
                design,
              ),
              base_fingerprint: pending.value.baseFingerprint,
              summary: pending.value.summary,
            }
          : null,
        offer_matches: offerMatches.value,
        hand_edits: input.handEdits,
        rework: options.rework ?? false,
        ...(options.changeThis ? { change_this: true } : {}),
        replaceable_test_inputs: input.replaceableInputs,
        replaceable_test_settings: input.replaceableSettings,
        ...(input.testError ? { test_error: input.testError } : {}),
        ...pick,
      };
      const response = await nodeDesignTurn(body, controller.signal);
      if (current !== requestId) return;
      const now = await host.nodeDraft.stamp();
      if (current !== requestId) return;
      if (
        !now ||
        now.draftId !== draftId ||
        response.request_id !== requestId ||
        response.draft_id !== String(draftId)
      ) {
        settle(card, DROPPED);
        return;
      }
      card.response = response;
      card.state = response.kind === "error" ? "error" : "done";
      // Nodes that exist are offered on the draft's first node turn only.
      offerMatches.value = false;
      // Compared by content: the revision counter also moves when a watcher settles an earlier edit.
      card.stale = response.kind === "stale" || now.key !== input.key;
      if (response.kind === "stale" && pending.value) {
        markProposal(pending.value.entryId, "not_applied");
        pending.value = null;
      }
      if (response.kind === "proposal" && response.proposal && !card.stale) {
        const earlierId = pending.value?.entryId;
        if (earlierId !== undefined && cards[earlierId]) {
          cards[earlierId].superseded = true;
          markProposal(earlierId, "not_applied");
        }
        pending.value = {
          entryId: card.id,
          candidate: response.proposal.candidate,
          baseFingerprint: response.base_fingerprint,
          summary: response.proposal.summary,
          sentJson,
        };
      }
      const reply = messageOf(card.id);
      if (reply) {
        reply.pending = false;
        reply.content = replyLine(response);
        reply.answeredBy = { provider: response.provider, model: response.model };
        reply.sent = response.sent;
        reply.recordId = response.record_id;
      }
      if (response.kind === "proposal")
        markProposal(card.id, card.stale ? "not_applied" : "waiting");
    } catch (err) {
      if (controller.signal.aborted || current !== requestId) return;
      card.state = "error";
      card.error = err;
      const reply = messageOf(card.id);
      if (reply) {
        reply.pending = false;
        reply.content = aiErrorText(err);
        reply.wireContent = "";
      }
    } finally {
      if (current === requestId) {
        abort = null;
        current = null;
        busy.value = false;
      }
    }
  }

  /** Sends the answers of a question card with the request it was asked for. */
  async function answer(entryId: number, questions: NodeDesignQuestion[], picks: QuestionPicks) {
    const card = liveCard(entryId);
    if (!card) return;
    card.answered = true;
    decisions.value = [...decisions.value, ...decisionsOf(questions, picks)].slice(-MAX_DECISIONS);
    await send(card.prompt, {
      shown: answersLine(questions, picks),
      answers: answersOf(questions, picks),
    });
  }

  /** Builds a new node after all, without offering the existing ones again. */
  async function startNew(entryId: number) {
    const card = liveCard(entryId);
    if (!card) return;
    card.answered = true;
    offerMatches.value = false;
    await send(card.prompt, { shown: "Start a new node" });
  }

  /**
   * Starts a new node with a `new_node` card's request, which the new draft's first turn answers. The card
   * keeps its buttons when the person keeps the open node (the unsaved-work question closed or cancelled).
   */
  async function startAnother(entryId: number): Promise<boolean> {
    const card = liveCard(entryId);
    if (!card || card.choice || starting) return false;
    starting = true;
    try {
      const started = await startBuild(card.prompt);
      if (started) card.choice = "another";
      return started;
    } finally {
      starting = false;
    }
  }

  /** Changes the open node into what a `new_node` card's request asks, as the person chose. */
  async function changeThis(entryId: number) {
    const card = liveCard(entryId);
    if (!card || card.choice) return;
    card.choice = "this";
    await send(card.prompt, { shown: "Change this node instead", changeThis: true });
  }

  /** The request a reply answered. */
  function requestOf(entryId: number): string | null {
    return cards[entryId]?.prompt ?? null;
  }

  /** Asks the same thing again on the draft as it is now. */
  async function rework(entryId: number) {
    const card = liveCard(entryId);
    if (!card) return;
    card.reworked = true;
    if (pending.value) markProposal(pending.value.entryId, "not_applied");
    pending.value = null;
    await send(card.prompt, {
      shown: `Again on the latest draft: ${card.prompt}`,
      handEditsSince: card.sentJson || undefined,
      rework: true,
    });
  }

  /** Applies the pending proposal to the draft in place; false when the draft changed since. */
  async function apply(entryId: number): Promise<boolean> {
    const p = pending.value;
    const card = liveCard(entryId);
    if (!p || !card || p.entryId !== entryId) return false;
    const review = card.response?.proposal?.review;
    const written = await host.nodeDraft.apply({
      entryId,
      draftId: card.draftId,
      candidate: p.candidate,
      sentJson: p.sentJson,
      review: review ? { controls: review.controls, lines: review.process_lines } : null,
    });
    // Discarded, superseded or its draft gone while the window that holds the draft answered.
    const moved = pending.value !== p;
    if (!moved) pending.value = null;
    if (!written) {
      if (!moved) {
        card.stale = true;
        markProposal(entryId, "not_applied");
      }
      return false;
    }
    // The draft holds the change whatever happened to the card meanwhile, so the card says so.
    card.applied = true;
    card.discarded = false;
    card.superseded = false;
    markProposal(entryId, "applied");
    // Undo and the decisions belong to the draft on screen; a card of a draft gone gets neither.
    if (liveCard(entryId)) {
      lastApplied.value = { entryId, summary: p.summary };
      decisions.value = [...decisions.value, `Applied: ${p.summary}`].slice(-MAX_DECISIONS);
    }
    return true;
  }

  function discard(entryId: number) {
    const card = liveCard(entryId);
    if (card) card.discarded = true;
    if (card && !card.applied) markProposal(entryId, "discarded");
    if (pending.value?.entryId === entryId) pending.value = null;
  }

  /** Puts the draft back as it was before the last applied change; false once it was edited since. */
  async function undo(): Promise<boolean> {
    const last = lastApplied.value;
    if (!last) return false;
    if (!(await host.nodeDraft.undo(last.entryId))) return false;
    const card = cards[last.entryId];
    if (card) {
      card.applied = false;
      card.undone = true;
    }
    markProposal(last.entryId, "undone");
    if (lastApplied.value === last) lastApplied.value = null;
    chat().appendMessages({ role: "assistant", content: "Undid the AI change." });
    decisions.value = [
      ...decisions.value.filter((d) => d !== `Applied: ${last.summary}`),
      `Undone by the person: ${last.summary}`,
    ].slice(-MAX_DECISIONS);
    return true;
  }

  /** Whether Undo would still put back exactly what the last change replaced. */
  function undoCurrent(): boolean {
    return lastApplied.value !== null && (draft()?.undoable ?? false);
  }

  return {
    cards,
    pending,
    lastApplied,
    decisions,
    offerMatches,
    busy,
    handed,
    chipRequests,
    liveCard,
    hand,
    take,
    showChip,
    reset,
    startBuild,
    send,
    cancel,
    answer,
    startNew,
    startAnother,
    changeThis,
    rework,
    requestOf,
    apply,
    discard,
    undo,
    undoCurrent,
  };
});
