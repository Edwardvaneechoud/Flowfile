// What a judged answer can teach Flowfile: a join to remember after Right, a fact after Not right or
// on an assumption, kept in the semantic model as the person's own proposal.
import { computed, reactive, ref, watch } from "vue";
import { judgeRecord } from "../../api/ai.api";
import {
  AssistantApi,
  type AssistantTask,
  type FactBody,
  type FactDraft,
  type KnowledgeJoin,
  type KnowledgePlace,
  type SavedFact,
  type TaskKnowledge,
  type Verdict,
} from "../../api/assistant.api";
import { aiErrorText } from "../ai/frame/aiError";

export type FactStep = "closed" | "drafting" | "editing" | "saving" | "saved";

export interface FactFormApi {
  draftFact: (reason: string) => Promise<FactDraft>;
  saveFact: (body: FactBody) => Promise<SavedFact>;
}

// The longest note a verdict keeps (core's verdict body).
const NOTE_MAX = 1000;

// Said after "Saved" when the place's text now runs past what the assistant reads of it.
const TOO_LONG =
  "The text here is now longer than the assistant reads: shorten it in the semantic model.";

/** The sentence a kept fact or join shows. */
export const savedSentence = (saved: SavedFact): string => {
  const sentence =
    saved.status === "accepted" ? `Saved: ${saved.label}.` : `Waiting for review: ${saved.label}.`;
  return saved.too_long ? `${sentence} ${TOO_LONG}` : sentence;
};

/** The reason a "No" on an assumption keeps as the verdict's note. */
export const assumptionReason = (assumption: string): string =>
  `Wrong assumption: ${assumption}`.slice(0, NOTE_MAX);

/** The small form that keeps one fact: its place, its words, then the sentence of what happened. */
export function createFactForm(api: FactFormApi, places: () => KnowledgePlace[]) {
  const state = reactive({
    step: "closed" as FactStep,
    placeIndex: null as number | null,
    text: "",
    error: null as string | null,
    saved: null as string | null,
  });
  // Moves on every open and close, so an answer for an earlier form is dropped.
  let opened = 0;
  // The words the model drafted for this form, to tell core when they are saved unchanged.
  let drafted: string | null = null;

  const validIndex = (index: number | null | undefined): number | null =>
    typeof index === "number" && Number.isInteger(index) && index >= 0 && index < places().length
      ? index
      : null;
  const onlyPlace = (): number | null => (places().length === 1 ? 0 : null);

  const begin = (): number => {
    opened += 1;
    drafted = null;
    state.error = null;
    state.saved = null;
    return opened;
  };

  /** After Not right: the place and the words drafted from the reason, else left to the person. */
  const openFromReason = async (reason: string): Promise<void> => {
    const token = begin();
    state.step = "drafting";
    state.placeIndex = null;
    state.text = "";
    let draft: FactDraft | null = null;
    try {
      draft = await api.draftFact(reason);
    } catch {
      draft = null;
    }
    if (token !== opened) return;
    state.placeIndex = validIndex(draft?.place_index) ?? onlyPlace();
    state.text = draft?.text ?? "";
    drafted = draft?.text?.trim() || null;
    state.step = "editing";
  };

  /** "Keep as a fact" on an assumption: its words as the fact, the place picked by the person. */
  const openWithWords = (words: string): void => {
    begin();
    state.placeIndex = onlyPlace();
    state.text = words;
    state.step = "editing";
  };

  const canSave = computed(
    () =>
      state.step === "editing" &&
      validIndex(state.placeIndex) !== null &&
      state.text.trim().length > 0,
  );

  const save = async (): Promise<void> => {
    const index = validIndex(state.placeIndex);
    if (!canSave.value || index === null) return;
    const place = places()[index];
    const token = opened;
    const text = state.text.trim();
    state.step = "saving";
    state.error = null;
    try {
      const saved = await api.saveFact({
        kind: place.kind,
        table_id: place.table_id,
        column: place.column,
        text,
        ...(drafted !== null && text === drafted ? { drafted: true } : {}),
      });
      if (token !== opened) return;
      state.saved = savedSentence(saved);
      state.step = "saved";
    } catch (err) {
      if (token !== opened) return;
      state.error = aiErrorText(err, "The fact could not be saved.");
      state.step = "editing";
    }
  };

  const close = (): void => {
    opened += 1;
    state.step = "closed";
    state.error = null;
  };

  const setPlace = (index: number | null): void => {
    state.placeIndex = validIndex(index);
  };

  const setText = (text: string): void => {
    state.text = text;
  };

  return { state, canSave, openFromReason, openWithWords, save, close, setPlace, setText };
}

interface JoinLine {
  busy: boolean;
  sentence: string | null;
  error: string | null;
}

/**
 * The knowledge part of one answer card: read once per finished answer (nothing is offered when the
 * read fails, as on an older core), the joins to remember, the reason to keep, and the form.
 */
export function useAnswerKnowledge(
  task: () => AssistantTask,
  pick: () => { provider: string | null; model: string | null },
  onJudged: (verdict: Verdict, note: string | null) => void,
) {
  const knowledge = ref<TaskKnowledge | null>(null);
  const joinLines = ref<Record<number, JoinLine>>({});
  const verdictError = ref<string | null>(null);
  const form = createFactForm(
    {
      draftFact: (reason) => AssistantApi.draftFact(task().id, { reason, ...pick() }),
      saveFact: (body) => AssistantApi.saveFact(task().id, body),
    },
    () => knowledge.value?.places ?? [],
  );

  const answerId = computed(() => {
    const t = task();
    return t.kind === "ask" && t.status === "done" && t.outcome === "answer" ? t.id : null;
  });

  let reads = 0;
  watch(
    answerId,
    async (id) => {
      const token = ++reads;
      knowledge.value = null;
      joinLines.value = {};
      verdictError.value = null;
      form.close();
      if (!id) return;
      try {
        const read = await AssistantApi.knowledge(id);
        if (token === reads) knowledge.value = read;
      } catch {
        // Nothing to offer: the answer stays as it is.
      }
    },
    { immediate: true },
  );

  const canSave = computed(() => knowledge.value?.can_save === true);
  const verdict = computed(() => task().verdict);

  const joinsToRemember = computed<KnowledgeJoin[]>(() =>
    canSave.value && verdict.value?.verdict === "right"
      ? (knowledge.value?.joins ?? []).filter((join) => !join.known)
      : [],
  );

  const reasonToKeep = computed<string | null>(() => {
    const v = verdict.value;
    return canSave.value && v?.verdict === "not_right" && v.note ? v.note : null;
  });

  const whyNot = computed<string | null>(() => {
    const k = knowledge.value;
    if (!k || k.can_save) return null;
    return verdict.value || task().assumptions.length > 0 ? k.why_not : null;
  });

  const shows = computed(
    () =>
      Boolean(verdictError.value || whyNot.value || reasonToKeep.value) ||
      joinsToRemember.value.length > 0 ||
      form.state.step !== "closed",
  );

  const remember = async (index: number): Promise<void> => {
    const id = task().id;
    joinLines.value = { ...joinLines.value, [index]: { busy: true, sentence: null, error: null } };
    let line: JoinLine;
    try {
      const saved = await AssistantApi.rememberJoin(id, index);
      line = { busy: false, sentence: savedSentence(saved), error: null };
    } catch (err) {
      const error = aiErrorText(err, "The join could not be kept.");
      line = { busy: false, sentence: null, error };
    }
    if (task().id === id) joinLines.value = { ...joinLines.value, [index]: line };
  };

  const keepReason = (): void => {
    if (reasonToKeep.value) void form.openFromReason(reasonToKeep.value);
  };

  const confirmAssumption = (assumption: string): void => form.openWithWords(assumption);

  const denyAssumption = async (assumption: string): Promise<void> => {
    const id = task().id;
    const reason = assumptionReason(assumption);
    verdictError.value = null;
    try {
      await judgeRecord(id, "not_right", reason);
      if (task().id === id) onJudged("not_right", reason);
    } catch (err) {
      if (task().id !== id) return;
      verdictError.value = aiErrorText(err, "Your verdict could not be kept.");
    }
  };

  return reactive({
    knowledge,
    canSave,
    joinsToRemember,
    joinLines,
    reasonToKeep,
    whyNot,
    verdictError,
    shows,
    form,
    remember,
    keepReason,
    confirmAssumption,
    denyAssumption,
  });
}

export type AnswerKnowledgeState = ReturnType<typeof useAnswerKnowledge>;
