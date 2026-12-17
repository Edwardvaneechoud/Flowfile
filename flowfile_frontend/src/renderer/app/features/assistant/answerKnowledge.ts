// What a judged answer can keep in the semantic model: a join, a metric or a fact, as the person's own.
import { computed, reactive, ref, watch } from "vue";
import { judgeRecord } from "../../api/ai.api";
import {
  AssistantApi,
  type AssistantTask,
  type FactBody,
  type FactDraft,
  type KnowledgeJoin,
  type KnowledgeMeasure,
  type KnowledgePlace,
  type MetricBody,
  type SavedFact,
  type SavedMetric,
  type TaskKnowledge,
  type Verdict,
} from "../../api/assistant.api";
import { factKey, holdsFact } from "../../views/CatalogView/semantic/semanticFacts";
import { aiErrorText } from "../ai/frame/aiError";

export type FactStep = "closed" | "drafting" | "editing" | "saving" | "saved";

export interface FactFormApi {
  draftFact: (reason: string) => Promise<FactDraft>;
  saveFact: (body: FactBody) => Promise<SavedFact>;
}

/** The answer's measures the form offers as metrics, how one is saved, and who hears of a saved one. */
export interface MetricFormApi {
  measures: () => KnowledgeMeasure[];
  saveMetric: (body: MetricBody) => Promise<SavedMetric>;
  onSaved?: (measure: KnowledgeMeasure, saved: SavedMetric) => void;
}

// The longest note a verdict keeps (core's verdict body).
const NOTE_MAX = 1000;

// The longest question a kept assumption names (core's QUESTION_CHARS).
const QUESTION_MAX = 200;

// The longest metric name core keeps (ai/semantic_draft.py's snake).
export const METRIC_NAME_MAX = 48;

/** Said above the fact's field when it is an assumption kept with its question. */
export const ASSUMED_INTRO = "This is what the model assumed to answer that question.";

// Said after "Saved" when the assistant reads less of the fact than is there.
const FACT_TOO_LONG =
  "The fact is longer than the assistant reads, so its end is left out: shorten it in the semantic model.";
const TOO_LONG: Record<KnowledgePlace["kind"], string> = {
  schema:
    "The instructions are now longer than the assistant reads: shorten them in the semantic model.",
  table: FACT_TOO_LONG,
  column: FACT_TOO_LONG,
};

/** The sentence a kept join shows. */
export const savedSentence = (saved: SavedFact): string =>
  saved.status === "accepted" ? `Saved: ${saved.label}.` : `Waiting for review: ${saved.label}.`;

/**
 * The sentence a kept fact shows: core's label says where it went ("as a fact on table sales"), or for a fact kept
 * already where it is ("on table sales").
 */
export const factSentence = (saved: SavedFact, kind: KnowledgePlace["kind"]): string => {
  if (saved.status === "kept") return `Already kept ${saved.label}.`;
  const sentence =
    saved.status === "accepted"
      ? `Saved ${saved.label}.`
      : `Proposed ${saved.label}. It waits for review.`;
  return saved.too_long ? `${sentence} ${TOO_LONG[kind]}` : sentence;
};

/** An assumption as a fact that names the question it was made for, so it never reads as a rule of the data. */
export const assumptionFact = (question: string | null | undefined, assumption: string): string => {
  const asked = (question ?? "").split(/\s+/).filter(Boolean).join(" ");
  const said = assumption.trim();
  if (!asked) return said;
  const cut = asked.length <= QUESTION_MAX ? asked : `${asked.slice(0, QUESTION_MAX - 1)}…`;
  return `For "${cut}": ${said}`;
};

const lowerFirst = (text: string): string => text.charAt(0).toLowerCase() + text.slice(1);

/**
 * "Kept on table sales" (or "on column sales.amount", "in the instructions for schema sales") when the assumption, as
 * its fact reads, is kept already on one of the answer's `places`; else null.
 */
export const keptOn = (
  places: KnowledgePlace[],
  question: string | null | undefined,
  assumption: string,
): string | null => {
  const fact = assumptionFact(question, assumption);
  const place = places.find((p) => holdsFact(p.kept ?? [], fact));
  if (!place) return null;
  return place.kind === "schema"
    ? `Kept in the ${lowerFirst(place.label)}`
    : `Kept on ${lowerFirst(place.label)}`;
};

/** The reason a "No" on an assumption keeps as the verdict's note. */
export const assumptionReason = (assumption: string): string =>
  `Wrong assumption: ${assumption}`.slice(0, NOTE_MAX);

/** `text` in lower case with underscores, starting with a letter, as core names a metric; null when nothing is left. */
export const snakeName = (text: string): string | null => {
  const name = text
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return /^[a-z]/.test(name) ? name.slice(0, METRIC_NAME_MAX) : null;
};

/**
 * The name a metric of `measure` is offered with: the name its code gave it when no metric of its schema holds that
 * name, else that name with the column, else numbered.
 */
export const metricName = (measure: KnowledgeMeasure): string => {
  const taken = new Set(measure.taken ?? []);
  const column = snakeName(measure.column);
  const base =
    snakeName(measure.name) ?? snakeName(`${measure.aggregate}_${measure.column}`) ?? "metric";
  if (!taken.has(base)) return base;
  const named =
    column && base !== column && !base.endsWith(`_${column}`) ? `${base}_${column}` : base;
  if (!taken.has(named)) return named;
  let n = 2;
  while (taken.has(`${named}_${n}`)) n += 1;
  return `${named}_${n}`;
};

/** How a measure is listed under "Where it belongs". */
export const measureChoice = (measure: KnowledgeMeasure): string =>
  `A metric on table ${measure.table}: ${measure.label}`;

/** What a metric of `measure` is: "sum of amount on table sales". */
export const measureWhat = (measure: KnowledgeMeasure): string =>
  `${measure.label} on table ${measure.table}`;

/** The offer under an answer judged right. */
export const keepMeasureLine = (measure: KnowledgeMeasure): string =>
  `Keep ${measure.label} as a metric`;

/**
 * "Kept as the metric revenue" when a metric that holds one of the answer's measures is described in the
 * assumption's words, as the form fills them in (compared by `factKey`); else null.
 */
export const keptAsMetric = (measures: KnowledgeMeasure[], assumption: string): string | null => {
  const key = factKey(assumption);
  const held = measures.find(
    (m) => m.known && m.known_description && factKey(m.known_description) === key,
  );
  return held ? `Kept as the metric ${held.known}` : null;
};

const upperFirst = (text: string): string => text.charAt(0).toUpperCase() + text.slice(1);

/**
 * The small form that keeps one fact or one metric: where it belongs (the answer's measures first when the form was
 * opened from an assumption or a measure, then the places for a fact), its words, then the sentence of what happened
 * and where it went, for a link into the semantic model. `intro` is a line said above the words; `onSaved` hears of
 * each fact now kept, saved or there already, and `metrics.onSaved` of each metric.
 */
export function createFactForm(
  api: FactFormApi,
  places: () => KnowledgePlace[],
  onSaved?: (place: KnowledgePlace, text: string) => void,
  metrics?: MetricFormApi,
) {
  const state = reactive({
    step: "closed" as FactStep,
    placeIndex: null as number | null,
    measureIndex: null as number | null,
    text: "",
    name: "",
    description: "",
    withMeasures: false,
    intro: null as string | null,
    error: null as string | null,
    saved: null as string | null,
    savedPlace: null as KnowledgePlace | null,
    savedMeasure: null as KnowledgeMeasure | null,
  });
  // Moves on every open and close, so an answer for an earlier form is dropped.
  let opened = 0;
  // The words the model drafted for this form, to tell core when they are saved unchanged.
  let drafted: string | null = null;

  const measures = computed<KnowledgeMeasure[]>(() =>
    state.withMeasures ? (metrics?.measures() ?? []) : [],
  );
  const inRange = (index: number | null | undefined, length: number): number | null =>
    typeof index === "number" && Number.isInteger(index) && index >= 0 && index < length
      ? index
      : null;
  const validIndex = (index: number | null | undefined): number | null =>
    inRange(index, places().length);
  const validMeasure = (index: number | null | undefined): number | null =>
    inRange(index, measures.value.length);
  const onlyPlace = (): number | null =>
    places().length === 1 && measures.value.length === 0 ? 0 : null;

  const begin = (withMeasures: boolean): number => {
    opened += 1;
    drafted = null;
    state.withMeasures = withMeasures;
    state.measureIndex = null;
    state.name = "";
    state.description = "";
    state.intro = null;
    state.error = null;
    state.saved = null;
    state.savedPlace = null;
    state.savedMeasure = null;
    return opened;
  };

  /** A measure as where it belongs: its name filled in, the place for a fact let go. */
  const setMeasure = (index: number | null): void => {
    const valid = validMeasure(index);
    state.measureIndex = valid;
    if (valid === null) return;
    state.placeIndex = null;
    state.name = metricName(measures.value[valid]);
  };

  /** After Not right: the place and the words drafted from the reason, else left to the person. */
  const openFromReason = async (reason: string): Promise<void> => {
    const token = begin(false);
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

  /**
   * Keeping an assumption: its words with the question they were for as a fact, or as a metric's description with
   * a capital first letter, where it belongs picked by the person.
   */
  const openWithAssumption = (question: string | null | undefined, assumption: string): void => {
    begin(true);
    state.placeIndex = onlyPlace();
    if (places().length === 0 && measures.value.length === 1) setMeasure(0);
    state.text = assumptionFact(question, assumption);
    state.description = upperFirst(assumption.trim());
    state.intro = ASSUMED_INTRO;
    state.step = "editing";
  };

  /** Keeping one of the answer's measures as a metric, with an empty description. */
  const openWithMeasure = (index: number): void => {
    begin(true);
    state.placeIndex = null;
    state.text = "";
    setMeasure(index);
    state.step = "editing";
  };

  const canSave = computed(() => {
    if (state.step !== "editing") return false;
    if (validMeasure(state.measureIndex) !== null) return state.name.trim().length > 0;
    return validIndex(state.placeIndex) !== null && state.text.trim().length > 0;
  });

  const saveMeasure = async (index: number, through: MetricFormApi): Promise<void> => {
    const measure = measures.value[index];
    const token = opened;
    state.step = "saving";
    state.error = null;
    try {
      const saved = await through.saveMetric({
        table_id: measure.table_id,
        column: measure.column,
        aggregate: measure.aggregate,
        name: state.name.trim(),
        description: state.description.trim() || null,
      });
      if (token !== opened) return;
      state.saved = saved.line;
      state.savedMeasure = measure;
      state.step = "saved";
      through.onSaved?.(measure, saved);
    } catch (err) {
      if (token !== opened) return;
      state.error = aiErrorText(err, "The metric could not be saved.");
      state.step = "editing";
    }
  };

  const save = async (): Promise<void> => {
    const measureIndex = validMeasure(state.measureIndex);
    if (canSave.value && measureIndex !== null && metrics)
      return saveMeasure(measureIndex, metrics);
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
      state.saved = factSentence(saved, place.kind);
      state.savedPlace = place;
      state.step = "saved";
      onSaved?.(place, text);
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
    if (state.placeIndex !== null) state.measureIndex = null;
  };

  const setText = (text: string): void => {
    state.text = text;
  };

  const setName = (name: string): void => {
    state.name = name;
  };

  const setDescription = (description: string): void => {
    state.description = description;
  };

  return {
    state,
    measures,
    canSave,
    openFromReason,
    openWithAssumption,
    openWithMeasure,
    save,
    close,
    setPlace,
    setMeasure,
    setText,
    setName,
    setDescription,
  };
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
  // A fact just kept joins its place's kept texts, so its assumption reads as kept at once.
  const noteKept = (place: KnowledgePlace, text: string): void => {
    const k = knowledge.value;
    if (!k) return;
    const same = (p: KnowledgePlace) =>
      p.kind === place.kind && p.table_id === place.table_id && p.column === place.column;
    knowledge.value = {
      ...k,
      places: k.places.map((p) => (same(p) ? { ...p, kept: [text, ...(p.kept ?? [])] } : p)),
    };
  };
  const measures = computed<KnowledgeMeasure[]>(() => knowledge.value?.measures ?? []);
  // A metric just saved holds its measure, its name and description taken, so the card reads it at once.
  const noteMetric = (measure: KnowledgeMeasure, saved: SavedMetric): void => {
    const k = knowledge.value;
    if (!k) return;
    const same = (m: KnowledgeMeasure) =>
      m.table_id === measure.table_id &&
      m.column === measure.column &&
      m.aggregate === measure.aggregate;
    knowledge.value = {
      ...k,
      measures: (k.measures ?? []).map((m) => ({
        ...m,
        known: same(m) ? saved.name : m.known,
        known_description: same(m) ? saved.description : m.known_description,
        taken: m.taken.includes(saved.name) ? m.taken : [...m.taken, saved.name],
      })),
    };
  };
  const form = createFactForm(
    {
      draftFact: (reason) => AssistantApi.draftFact(task().id, { reason, ...pick() }),
      saveFact: (body) => AssistantApi.saveFact(task().id, body),
    },
    () => knowledge.value?.places ?? [],
    noteKept,
    {
      measures: () => measures.value,
      saveMetric: (body) => AssistantApi.saveMetric(task().id, body),
      onSaved: noteMetric,
    },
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

  // After Right, each measure the model does not hold yet, with its place in the answer's measures.
  const measuresToKeep = computed<{ measure: KnowledgeMeasure; index: number }[]>(() =>
    canSave.value && verdict.value?.verdict === "right"
      ? measures.value
          .map((measure, index) => ({ measure, index }))
          .filter((item) => !item.measure.known)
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
      measuresToKeep.value.length > 0 ||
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

  const confirmAssumption = (assumption: string): void =>
    form.openWithAssumption(task().question, assumption);

  const keepMeasure = (index: number): void => form.openWithMeasure(index);

  /** Where an assumption is kept already, as a fact or as a metric described in its words, else null. */
  const keptLine = (assumption: string): string | null =>
    keptOn(knowledge.value?.places ?? [], task().question, assumption) ??
    keptAsMetric(measures.value, assumption);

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
    measuresToKeep,
    reasonToKeep,
    whyNot,
    verdictError,
    shows,
    form,
    remember,
    keepReason,
    keepMeasure,
    confirmAssumption,
    keptLine,
    denyAssumption,
  });
}

export type AnswerKnowledgeState = ReturnType<typeof useAnswerKnowledge>;
