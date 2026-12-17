// Build with AI in the Node Designer: one conversation per open draft, held in memory.
// The open draft is the source of truth: every send carries it as it is now, a proposal is applied
// only while the draft is the one it was made for, and applying keeps the draft object, its id, its
// file, its hash and its saved baseline (so the Test tables and the dirty state stay as they are).
// Saving stays the designer's own Save.
import { defineStore } from "pinia";
import { computed, nextTick, reactive, ref } from "vue";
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
  applyInPlace,
  decisionsOf,
  draftJson,
  handEdits,
  selectionOf,
  turnsOf,
  type QuestionPicks,
} from "../features/ai/nodeDesigner/nodeDesign";
import { useAiSettingsStore } from "./ai-settings-store";
import { useEditorStore } from "./editor-store";
import { useNodeDesignerStore } from "./node-designer-store";

export const HIGHLIGHT_MS = 4000;
const MAX_DECISIONS = 12;

export interface UserEntry {
  id: number;
  role: "user";
  text: string;
}

/** What the app did on its own (an Undo): shown in the trail, never sent as the person's words. */
export interface NoteEntry {
  id: number;
  role: "note";
  text: string;
}

export interface AssistantEntry {
  id: number;
  role: "assistant";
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
  /** The draft as it was sent, to tell what the person changed by hand since. */
  sentJson: string;
}

export type Entry = UserEntry | NoteEntry | AssistantEntry;

interface Pending {
  entryId: number;
  candidate: DesignerState;
  baseFingerprint: string;
  summary: string;
  /** The draft as it was sent, so Apply can tell whether it is still the one this was made for. */
  sentJson: string;
}

interface Applied {
  entryId: number;
  before: DesignerState;
  appliedJson: string;
  summary: string;
}

interface Conversation {
  entries: Entry[];
  pending: Pending | null;
  decisions: string[];
  offerMatches: boolean;
  lastApplied: Applied | null;
}

export interface Highlight {
  controls: { section: string; control: string }[];
  lines: number[];
}

const newConversation = (): Conversation => ({
  entries: [],
  pending: null,
  decisions: [],
  offerMatches: true,
  lastApplied: null,
});

const replyText = (entry: AssistantEntry): string =>
  entry.response?.proposal?.summary || entry.response?.message || "";

let nextId = 1;
let nextRequest = 1;

export const useAiNodeDesignerStore = defineStore("ai-node-designer", () => {
  // The dock shows this node's conversation instead of the general chat while true.
  const active = ref(false);
  const conversations = reactive<Record<number, Conversation>>({});
  const highlight = ref<Highlight | null>(null);
  const busy = ref(false);
  let abort: AbortController | null = null;
  let current: string | null = null;
  let highlightTimer: ReturnType<typeof setTimeout> | null = null;

  const designer = () => useNodeDesignerStore();

  const conversation = computed<Conversation>(() => {
    const id = designer().draftId;
    if (!conversations[id]) conversations[id] = newConversation();
    return conversations[id];
  });

  const entries = computed(() => conversation.value.entries);
  const pending = computed(() => conversation.value.pending);
  const canUndo = computed(() => conversation.value.lastApplied !== null);

  function open() {
    active.value = true;
    useEditorStore().openAiDrawer();
  }

  function leave() {
    cancel();
    active.value = false;
  }

  function entry(id: number): AssistantEntry | null {
    const found = conversation.value.entries.find((e) => e.id === id);
    return found && found.role === "assistant" ? found : null;
  }

  function cancel() {
    if (!abort) return;
    abort.abort();
    abort = null;
    current = null;
    busy.value = false;
    for (const e of conversation.value.entries) {
      if (e.role === "assistant" && e.state === "waiting") {
        e.state = "error";
        e.error = "Stopped. The draft is as it was.";
      }
    }
  }

  /** What the person changed by hand since the draft `sinceJson` held, else since the last applied change. */
  function editsSince(sinceJson: string | null): string[] {
    const since = sinceJson ?? conversation.value.lastApplied?.appliedJson ?? null;
    if (!since) return [];
    return handEdits(JSON.parse(since) as DesignerState, designer().designerState);
  }

  async function send(
    prompt: string,
    options: {
      shown?: string;
      answers?: NodeDesignTurnBody["answers"];
      handEditsSince?: string;
      rework?: boolean;
    } = {},
  ): Promise<void> {
    const store = designer();
    const text = prompt.trim();
    if (!text || store.codeOnly) return;
    cancel();
    const convo = conversation.value;
    const draftId = store.draftId;
    const earlier = turnsOf(
      convo.entries.map((e) => ({
        role: e.role,
        text: e.role === "assistant" ? replyText(e) : e.text,
      })),
    );
    const edited = editsSince(options.handEditsSince ?? null);
    convo.entries.push({ id: nextId++, role: "user", text: options.shown ?? text });
    const requestId = `nd-${Date.now()}-${nextRequest++}`;
    const draft: AssistantEntry = {
      id: nextId++,
      role: "assistant",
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
      sentJson: draftJson(store.designerState),
    };
    convo.entries.push(draft);
    // Written through the list's reactive proxy: the plain object would change without the view knowing.
    const reply = convo.entries[convo.entries.length - 1] as AssistantEntry;
    const sentJson = draftJson(store.designerState);
    const sentRevision = store.revision;
    const settings = useAiSettingsStore();
    const body: NodeDesignTurnBody = {
      request_id: requestId,
      draft_id: String(draftId),
      revision: sentRevision,
      design: JSON.parse(sentJson),
      file_name: store.sourceFile,
      unsaved: store.isDirty,
      prompt: text,
      answers: options.answers ?? [],
      decisions: convo.decisions.slice(-MAX_DECISIONS),
      selection: selectionOf(
        store.sections,
        store.selectedSectionIndex,
        store.selectedComponentIndex,
      ),
      turns: earlier,
      pending: convo.pending
        ? {
            candidate: convo.pending.candidate,
            base_fingerprint: convo.pending.baseFingerprint,
            summary: convo.pending.summary,
          }
        : null,
      offer_matches: convo.offerMatches,
      hand_edits: edited,
      rework: options.rework ?? false,
      ...settings.requestFor("node_code"),
    };
    const controller = new AbortController();
    abort = controller;
    current = requestId;
    busy.value = true;
    try {
      const response = await nodeDesignTurn(body, controller.signal);
      if (current !== requestId || designer().draftId !== draftId) return;
      if (response.request_id !== requestId || response.draft_id !== String(draftId)) return;
      reply.response = response;
      reply.state = response.kind === "error" ? "error" : "done";
      // Compared by content: the revision counter also moves when a watcher settles an earlier edit.
      reply.stale = response.kind === "stale" || draftJson(designer().designerState) !== sentJson;
      if (response.kind === "stale") convo.pending = null;
      if (response.kind === "proposal" && response.proposal && !reply.stale) {
        for (const e of convo.entries) {
          if (e.role === "assistant" && e !== reply && convo.pending?.entryId === e.id) {
            e.superseded = true;
          }
        }
        convo.pending = {
          entryId: reply.id,
          candidate: response.proposal.candidate,
          baseFingerprint: response.base_fingerprint,
          summary: response.proposal.summary,
          sentJson,
        };
      }
    } catch (err) {
      if (controller.signal.aborted || current !== requestId) return;
      reply.state = "error";
      reply.error = err;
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
    const card = entry(entryId);
    if (!card) return;
    card.answered = true;
    const convo = conversation.value;
    convo.decisions = [...convo.decisions, ...decisionsOf(questions, picks)].slice(-MAX_DECISIONS);
    await send(card.prompt, {
      shown: answersLine(questions, picks),
      answers: answersOf(questions, picks),
    });
  }

  /** Builds a new node after all, without offering the existing ones again. */
  async function startNew(entryId: number) {
    const card = entry(entryId);
    if (!card) return;
    card.answered = true;
    conversation.value.offerMatches = false;
    await send(card.prompt, { shown: "Start a new node" });
  }

  /** The request a reply answered. */
  function requestOf(entryId: number): string | null {
    return entry(entryId)?.prompt ?? null;
  }

  /** The conversation of the draft open now, to carry it over to the draft opened next. */
  function trail(): Entry[] {
    return JSON.parse(JSON.stringify(conversation.value.entries)) as Entry[];
  }

  /** Carries a request over to the draft now open (a copy just made) with the trail that led to it, without
   * offering nodes again. */
  async function carryOver(prompt: string, shown: string, earlier: Entry[] = []) {
    const convo = conversation.value;
    convo.entries = [
      ...earlier.map((e) =>
        e.role === "assistant"
          ? { ...e, answered: true, state: e.state === "waiting" ? "error" : e.state }
          : e,
      ),
      ...convo.entries,
    ] as Entry[];
    convo.offerMatches = false;
    await send(prompt, { shown });
  }

  /** Asks the same thing again on the draft as it is now. */
  async function rework(entryId: number) {
    const card = entry(entryId);
    if (!card) return;
    card.reworked = true;
    conversation.value.pending = null;
    await send(card.prompt, {
      shown: `Again on the latest draft: ${card.prompt}`,
      handEditsSince: card.sentJson,
      rework: true,
    });
  }

  /** Whether the pending proposal is still for the draft on screen. */
  function pendingCurrent(): boolean {
    const p = conversation.value.pending;
    return p !== null && draftJson(designer().designerState) === p.sentJson;
  }

  /** Applies the pending proposal to the draft in place; false when the draft changed since. */
  async function apply(entryId: number): Promise<boolean> {
    const convo = conversation.value;
    const p = convo.pending;
    const card = entry(entryId);
    if (!p || !card || p.entryId !== entryId) return false;
    if (!pendingCurrent()) {
      card.stale = true;
      convo.pending = null;
      return false;
    }
    const store = designer();
    const before = JSON.parse(draftJson(store.designerState)) as DesignerState;
    applyInPlace(store.designerState, p.candidate);
    store.syncPreviewValues();
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    convo.lastApplied = {
      entryId,
      before,
      appliedJson: draftJson(store.designerState),
      summary: p.summary,
    };
    convo.decisions = [...convo.decisions, `Applied: ${p.summary}`].slice(-MAX_DECISIONS);
    convo.pending = null;
    card.applied = true;
    const review = card.response?.proposal?.review;
    if (review) {
      show({ controls: review.controls, lines: review.process_lines });
      // A change to the code only is seen where the code is.
      if (!review.controls.length && review.process_lines.length) store.activeTab = "code";
    }
    return true;
  }

  function discard(entryId: number) {
    const convo = conversation.value;
    const card = entry(entryId);
    if (card) card.discarded = true;
    if (convo.pending?.entryId === entryId) convo.pending = null;
  }

  /** Puts the draft back as it was before the last applied change; false once it was edited since. */
  async function undo(): Promise<boolean> {
    const convo = conversation.value;
    const last = convo.lastApplied;
    if (!last) return false;
    const store = designer();
    if (draftJson(store.designerState) !== last.appliedJson) return false;
    applyInPlace(store.designerState, last.before);
    store.syncPreviewValues();
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    const card = entry(last.entryId);
    if (card) {
      card.applied = false;
      card.undone = true;
    }
    convo.lastApplied = null;
    convo.entries.push({ id: nextId++, role: "note", text: "Undid the AI change." });
    convo.decisions = [
      ...convo.decisions.filter((d) => d !== `Applied: ${last.summary}`),
      `Undone by the person: ${last.summary}`,
    ].slice(-MAX_DECISIONS);
    return true;
  }

  /** Whether Undo would still put back exactly what the last change replaced. */
  function undoCurrent(): boolean {
    const last = conversation.value.lastApplied;
    return last !== null && draftJson(designer().designerState) === last.appliedJson;
  }

  function show(next: Highlight) {
    highlight.value = next;
    if (highlightTimer) clearTimeout(highlightTimer);
    highlightTimer = setTimeout(() => {
      highlight.value = null;
      highlightTimer = null;
    }, HIGHLIGHT_MS);
  }

  function clear() {
    cancel();
    const id = designer().draftId;
    conversations[id] = newConversation();
  }

  return {
    active,
    busy,
    highlight,
    entries,
    pending,
    canUndo,
    open,
    leave,
    send,
    cancel,
    answer,
    startNew,
    rework,
    requestOf,
    trail,
    carryOver,
    apply,
    discard,
    undo,
    undoCurrent,
    pendingCurrent,
    show,
    clear,
  };
});
