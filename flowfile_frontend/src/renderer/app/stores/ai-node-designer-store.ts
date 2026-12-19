/**
 * Building a custom node in the assistant's one chat: the person's words and the replies are chat
 * messages, and each reply's card is held here in memory under its message id, for the draft on screen.
 * The open draft is the source of truth: every send carries it as it is now, a proposal is applied
 * only while the draft is the one it was made for, and applying keeps the draft object, its id, its
 * file, its hash and its saved baseline. Saving stays the designer's own Save.
 */
import { defineStore } from "pinia";
import { nextTick, reactive, ref, watch } from "vue";
import {
  nodeDesignTurn,
  type NodeDesignQuestion,
  type NodeDesignTurnBody,
  type NodeDesignTurnResponse,
} from "../api/ai.api";
import type {
  ComponentState,
  DesignerState,
  ExampleInput,
} from "../pages/nodeDesigner/designerState";
import { useDryRunTest } from "../pages/nodeDesigner/composables/useDryRunTest";
import { hasSampleData } from "../pages/nodeDesigner/inputPorts";
import {
  columnDataToTable,
  tableToColumnData,
  type SampleTable,
} from "../pages/nodeDesigner/sampleData";
import {
  answersLine,
  answersOf,
  applyInPlace,
  decisionsOf,
  draftJson,
  handEdits,
  nodeJson,
  onTestSetupOf,
  proposalLine,
  replyLine,
  selectionOf,
  type ProposalState,
  type QuestionPicks,
} from "../features/ai/nodeDesigner/nodeDesign";
import { aiErrorText } from "../features/ai/frame/aiError";
import { useAiSettingsStore } from "./ai-settings-store";
import { useAiStore, type ChatMessage } from "./ai-store";
import { useEditorStore } from "./editor-store";
import { useNodeDesignerStore } from "./node-designer-store";

export const HIGHLIGHT_MS = 4000;
const MAX_DECISIONS = 12;
const MAX_TURNS = 8;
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

interface Applied {
  entryId: number;
  before: DesignerState;
  appliedJson: string;
  /** The draft's form and code with the Test dock's tables as Apply left them: a test run that writes the test
   * setup into the draft (Save test setup with node) is no hand edit, so Undo compares this. */
  undoKey: string;
  summary: string;
  /** The Test dock's tables before a change that brought sample data, to put back on Undo. */
  tables: SampleTable[] | null;
  aiTables: Record<number, string>;
  /** The test values the change set (`section.control` → value as JSON) and what each held before. */
  settings: { section: string; control: string; value: string; before: unknown }[];
  aiSettings: Record<string, string>;
  /** Every control's test value before the change, for the controls Undo brings back. */
  preview: Record<string, Record<string, unknown>>;
}

export interface Highlight {
  controls: { section: string; control: string }[];
  lines: number[];
}

let nextRequest = 1;

type PreviewValues = Record<string, Record<string, unknown>>;

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

const holdsRows = (example: ExampleInput | null | undefined): boolean =>
  !!example && Object.values(example.data).some((values) => values.length > 0);

export const useAiNodeDesignerStore = defineStore("ai-node-designer", () => {
  const cards = reactive<Record<number, AssistantEntry>>({});
  const pending = ref<Pending | null>(null);
  const lastApplied = ref<Applied | null>(null);
  const decisions = ref<string[]>([]);
  const offerMatches = ref(true);
  const highlight = ref<Highlight | null>(null);
  const busy = ref(false);
  /** Moves when the designer's Build with AI asks for the node chip back. */
  const chipRequests = ref(0);
  // The Test dock's tables the AI wrote and the person left as they are, by input, as JSON.
  let aiTables: Record<number, string> = {};
  // The test values the AI set, by `section.control`, as JSON.
  let aiSettings: Record<string, string> = {};
  let handed: string | null = null;
  // A new node is being started from a card; the unsaved-work question may be open meanwhile.
  let starting = false;
  let abort: AbortController | null = null;
  let current: string | null = null;
  let highlightTimer: ReturnType<typeof setTimeout> | null = null;

  const designer = () => useNodeDesignerStore();
  const chat = () => useAiStore();

  /** The card of a message, while it is a card of the draft on screen. */
  function liveCard(id: number): AssistantEntry | null {
    const card = cards[id];
    return card && !card.inert && card.draftId === designer().draftId ? card : null;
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

  // Sync, so a copy made and asked about at once starts with matches off.
  watch(
    () => designer().draftId,
    () => {
      cancel();
      if (pending.value) markProposal(pending.value.entryId, "not_applied");
      pending.value = null;
      lastApplied.value = null;
      decisions.value = [];
      offerMatches.value = true;
      aiTables = {};
      aiSettings = {};
      for (const card of Object.values(cards)) {
        if (card.state === "waiting") settle(card, DROPPED);
        card.inert = true;
      }
    },
    { flush: "sync" },
  );

  // A cleared chat drops every card and what they held.
  watch(
    () => chat().chatCleared,
    () => {
      cancel();
      for (const id of Object.keys(cards)) delete cards[Number(id)];
      pending.value = null;
      lastApplied.value = null;
      decisions.value = [];
      offerMatches.value = true;
      aiTables = {};
      aiSettings = {};
    },
  );

  /** A request carried over to the Node Designer in memory, taken once there. */
  function hand(request: string) {
    handed = request.trim() || null;
  }

  function take(): string | null {
    const request = handed;
    handed = null;
    return request;
  }

  /** Opens the assistant with the node chip back, if it was removed. */
  function showChip() {
    chipRequests.value++;
    useEditorStore().openAiDrawer();
  }

  /** What the person changed by hand since the draft `sinceJson` held, else since the last applied change. */
  function editsSince(sinceJson: string | null): string[] {
    const since = sinceJson ?? lastApplied.value?.appliedJson ?? null;
    if (!since) return [];
    return handEdits(JSON.parse(since) as DesignerState, designer().designerState);
  }

  /** The inputs whose Test table is still the starter grid, empty, or the AI's untouched sample. */
  function replaceableInputs(): number[] {
    const tables = useDryRunTest().tables.value;
    const count = Math.max(0, designer().designerState.number_of_inputs);
    const out: number[] = [];
    for (let i = 0; i < count; i++) {
      const table = tables[i];
      if (!hasSampleData(table) || aiTables[i] === JSON.stringify(table)) out.push(i);
    }
    return out;
  }

  /** Whether a control's test value is still the default, or the AI's own untouched one. */
  function settingReplaceable(comp: ComponentState, value: unknown, key: string): boolean {
    if (value === undefined) return true;
    const shown = JSON.stringify(value);
    return (
      shown === JSON.stringify(designer().defaultPreviewValue(comp)) || aiSettings[key] === shown
    );
  }

  /** The controls (`section.control`) whose test value a proposal may set. */
  function replaceableSettings(): string[] {
    const values = designer().previewValues;
    const out: string[] = [];
    for (const section of designer().designerState.sections) {
      for (const comp of section.components) {
        const key = `${section.name}.${comp.name}`;
        if (settingReplaceable(comp, values[section.name]?.[comp.name], key)) out.push(key);
      }
    }
    return out;
  }

  /** The draft as a turn gets it: with the Test dock's tables where the person filled one the draft does not
   * keep (Save test setup with node is off), so core keeps their rows and checks test settings against them. */
  function draftForTurn(): DesignerState {
    const state = JSON.parse(draftJson(designer().designerState)) as DesignerState;
    const count = Math.max(0, state.number_of_inputs);
    if (state.example_inputs !== null || replaceableInputs().length >= count) return state;
    const tables = useDryRunTest().tables.value;
    state.example_inputs = Array.from({ length: count }, (_, i) => ({
      data: hasSampleData(tables[i]) ? tableToColumnData(tables[i]) : {},
    }));
    return state;
  }

  /** The form, the code and the Test dock's tables, leaving out the test setup a test run writes into the draft. */
  function undoKey(): string {
    return JSON.stringify([nodeJson(designer().designerState), useDryRunTest().tables.value]);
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
    const store = designer();
    const text = prompt.trim();
    if (!text || store.codeOnly) return;
    cancel();
    const settings = useAiSettingsStore();
    const pick = settings.requestFor("node_code");
    const earlier = chat().nodeTurns(MAX_TURNS);
    const draftId = store.draftId;
    const edited = editsSince(options.handEditsSince ?? null);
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
    const design = draftForTurn();
    const sentJson = draftJson(design);
    const sentKey = nodeJson(store.designerState);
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
      sentJson,
    };
    // Written through the record's reactive proxy: the plain object would change without the view knowing.
    const card = cards[message.id];
    const body: NodeDesignTurnBody = {
      request_id: requestId,
      draft_id: String(draftId),
      revision: store.revision,
      design,
      file_name: store.sourceFile,
      unsaved: store.isDirty,
      prompt: text,
      answers: options.answers ?? [],
      decisions: decisions.value.slice(-MAX_DECISIONS),
      selection: selectionOf(
        store.sections,
        store.selectedSectionIndex,
        store.selectedComponentIndex,
      ),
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
      hand_edits: edited,
      rework: options.rework ?? false,
      ...(options.changeThis ? { change_this: true } : {}),
      replaceable_test_inputs: replaceableInputs(),
      replaceable_test_settings: replaceableSettings(),
      ...pick,
    };
    const controller = new AbortController();
    abort = controller;
    current = requestId;
    busy.value = true;
    try {
      const response = await nodeDesignTurn(body, controller.signal);
      if (current !== requestId) return;
      if (
        designer().draftId !== draftId ||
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
      card.stale = response.kind === "stale" || nodeJson(designer().designerState) !== sentKey;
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
   * `startNode.ts` imports this store, so it is loaded when pressed.
   */
  async function startAnother(entryId: number): Promise<boolean> {
    const card = liveCard(entryId);
    if (!card || card.choice || starting) return false;
    starting = true;
    try {
      const { startNodeBuild } = await import("../pages/nodeDesigner/startNode");
      const started = await startNodeBuild(card.prompt, { ai: true });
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
      handEditsSince: card.sentJson,
      rework: true,
    });
  }

  /** Whether the pending proposal is still for the draft on screen. */
  function pendingCurrent(): boolean {
    const p = pending.value;
    return (
      p !== null &&
      nodeJson(designer().designerState) === nodeJson(JSON.parse(p.sentJson) as DesignerState)
    );
  }

  /** Shows the candidate's sample data in the Test dock, for the inputs the person left to the AI, and
   * keeps the person's own tables in the draft. Runs after the input count's watcher settled. */
  function takeSamples(candidate: DesignerState, replaceable: Set<number>, oldCount: number) {
    const store = designer();
    const tables = useDryRunTest().tables.value;
    const examples = candidate.example_inputs ?? [];
    const kept: ExampleInput[] = [];
    for (let i = 0; i < tables.length; i++) {
      const example = examples[i];
      const own = i < oldCount && !replaceable.has(i);
      if (!own && holdsRows(example)) {
        tables[i] = columnDataToTable(example.data);
        aiTables[i] = JSON.stringify(tables[i]);
        kept.push({ data: clone(example.data) });
      } else {
        kept.push({ data: tableToColumnData(tables[i]) });
      }
    }
    if (candidate.example_inputs !== null) store.designerState.example_inputs = kept;
  }

  /** Shows the test values the candidate sets in the Test dock's settings, for controls the person left to
   * the AI, and answers what each held before. */
  function takeSettings(candidate: DesignerState, before: DesignerState, previous: PreviewValues) {
    const store = designer();
    const taken: Applied["settings"] = [];
    const earlier = before.example_settings ?? {};
    for (const [section, values] of Object.entries(candidate.example_settings ?? {})) {
      const comps = store.designerState.sections.find((s) => s.name === section)?.components ?? [];
      for (const [control, value] of Object.entries(values)) {
        const shown = JSON.stringify(value);
        if (JSON.stringify(earlier[section]?.[control]) === shown) continue;
        const comp = comps.find((c) => c.name === control);
        const bucket = store.previewValues[section];
        const key = `${section}.${control}`;
        if (!comp || !bucket || !settingReplaceable(comp, previous[section]?.[control], key))
          continue;
        taken.push({ section, control, value: shown, before: bucket[control] });
        bucket[control] = JSON.parse(shown);
        aiSettings[key] = shown;
      }
    }
    // The draft keeps the person's own test values and the AI's ones taken, as the Test dock now holds them.
    if (JSON.stringify(candidate.example_settings) !== JSON.stringify(before.example_settings)) {
      const kept = clone(earlier);
      for (const t of taken) (kept[t.section] ??= {})[t.control] = JSON.parse(t.value);
      store.designerState.example_settings = kept;
    }
    return taken;
  }

  /** Applies the pending proposal to the draft in place; false when the draft changed since. */
  async function apply(entryId: number): Promise<boolean> {
    const p = pending.value;
    const card = liveCard(entryId);
    if (!p || !card || p.entryId !== entryId) return false;
    if (!pendingCurrent()) {
      card.stale = true;
      pending.value = null;
      markProposal(entryId, "not_applied");
      return false;
    }
    const store = designer();
    const before = JSON.parse(draftJson(store.designerState)) as DesignerState;
    // A test run since the send may have written the test setup; the proposal's own tables and values go over it.
    const candidate = onTestSetupOf(p.candidate, JSON.parse(p.sentJson) as DesignerState, before);
    const samples =
      JSON.stringify(candidate.example_inputs ?? null) !==
      JSON.stringify(before.example_inputs ?? null);
    const test = samples ? useDryRunTest() : null;
    const tablesBefore = test ? clone(test.tables.value) : null;
    const aiTablesBefore = { ...aiTables };
    const replaceable = new Set(samples ? replaceableInputs() : []);
    const previewBefore = clone(store.previewValues);
    const aiSettingsBefore = { ...aiSettings };
    applyInPlace(store.designerState, candidate);
    store.syncPreviewValues();
    const settings = takeSettings(candidate, before, previewBefore);
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    if (tablesBefore) takeSamples(candidate, replaceable, tablesBefore.length);
    lastApplied.value = {
      entryId,
      before,
      appliedJson: draftJson(store.designerState),
      undoKey: undoKey(),
      summary: p.summary,
      tables: tablesBefore,
      aiTables: aiTablesBefore,
      settings,
      aiSettings: aiSettingsBefore,
      preview: previewBefore,
    };
    decisions.value = [...decisions.value, `Applied: ${p.summary}`].slice(-MAX_DECISIONS);
    pending.value = null;
    card.applied = true;
    markProposal(entryId, "applied");
    const review = card.response?.proposal?.review;
    if (review) {
      show({ controls: review.controls, lines: review.process_lines });
      // A change to the code only is seen where the code is.
      if (!review.controls.length && review.process_lines.length) store.activeTab = "code";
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
    const store = designer();
    if (undoKey() !== last.undoKey) return false;
    const applied = JSON.parse(last.appliedJson) as DesignerState;
    const stayed = new Set(
      applied.sections.flatMap((s) => s.components.map((c) => `${s.name}.${c.name}`)),
    );
    applyInPlace(store.designerState, last.before);
    store.syncPreviewValues();
    for (const [section, values] of Object.entries(last.preview)) {
      const bucket = store.previewValues[section];
      if (!bucket) continue;
      for (const [control, value] of Object.entries(values)) {
        // a control the change took away comes back with the test value it had
        if (control in bucket && !stayed.has(`${section}.${control}`)) bucket[control] = value;
      }
    }
    for (const set of last.settings) {
      const bucket = store.previewValues[set.section];
      // A test value the person changed since stays; a control the change added is gone already.
      if (bucket && JSON.stringify(bucket[set.control]) === set.value) {
        bucket[set.control] = set.before;
      }
    }
    store.dryRun = { running: false, result: null, error: null };
    await nextTick();
    if (last.tables) {
      useDryRunTest().tables.value = clone(last.tables);
      // The input count's watcher may have written the tables back meanwhile.
      applyInPlace(store.designerState, last.before);
    }
    aiTables = { ...last.aiTables };
    aiSettings = { ...last.aiSettings };
    const card = cards[last.entryId];
    if (card) {
      card.applied = false;
      card.undone = true;
    }
    markProposal(last.entryId, "undone");
    lastApplied.value = null;
    chat().appendMessages({ role: "assistant", content: "Undid the AI change." });
    decisions.value = [
      ...decisions.value.filter((d) => d !== `Applied: ${last.summary}`),
      `Undone by the person: ${last.summary}`,
    ].slice(-MAX_DECISIONS);
    return true;
  }

  /** Whether Undo would still put back exactly what the last change replaced. */
  function undoCurrent(): boolean {
    const last = lastApplied.value;
    return last !== null && undoKey() === last.undoKey;
  }

  function show(next: Highlight) {
    highlight.value = next;
    if (highlightTimer) clearTimeout(highlightTimer);
    highlightTimer = setTimeout(() => {
      highlight.value = null;
      highlightTimer = null;
    }, HIGHLIGHT_MS);
  }

  return {
    cards,
    pending,
    lastApplied,
    decisions,
    offerMatches,
    busy,
    highlight,
    chipRequests,
    liveCard,
    hand,
    take,
    showChip,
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
    pendingCurrent,
    show,
  };
});
