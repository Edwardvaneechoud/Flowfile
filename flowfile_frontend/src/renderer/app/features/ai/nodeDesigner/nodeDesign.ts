// Build with AI in the Node Designer: the pure parts (question answers, applying a checked draft in place,
// where a control sits, what a review row says). No Vue, no store, no requests.
import type {
  NodeDesignFormChange,
  NodeDesignQuestion,
  NodeDesignTurnBody,
} from "../../../api/ai.api";
import type { DesignerState, SectionState } from "../../../pages/nodeDesigner/designerState";

export type DraftStatus = "New" | "Editing" | "Unsaved";

/** The draft as the header says it: unsaved changes first, then a node never saved, else one being edited. */
export function draftStatus(sourceFile: string | null, dirty: boolean): DraftStatus {
  if (dirty) return "Unsaved";
  return sourceFile ? "Editing" : "New";
}

const NOT_HAND_EDITS = new Set([
  "sections",
  "class_name",
  "settings_class_name",
  "example_inputs",
  "example_settings",
  "schema_version",
]);

/** The fields (`intro`) and controls (`section.control`) that differ between two drafts, as the turn names them. */
export function handEdits(before: DesignerState, after: DesignerState): string[] {
  const edits: string[] = [];
  const a = before as unknown as Record<string, unknown>;
  const b = after as unknown as Record<string, unknown>;
  for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
    if (NOT_HAND_EDITS.has(key)) continue;
    if (JSON.stringify(a[key] ?? null) !== JSON.stringify(b[key] ?? null)) edits.push(key);
  }
  const controls = (state: DesignerState) =>
    new Map(
      state.sections.flatMap((s) =>
        s.components.map((c) => [`${s.name}.${c.name}`, JSON.stringify(c)] as const),
      ),
    );
  const was = controls(before);
  const now = controls(after);
  for (const name of new Set([...was.keys(), ...now.keys()])) {
    if (was.get(name) !== now.get(name)) edits.push(name);
  }
  return edits;
}

/** A draft with no file and no control yet is a node still to describe; anything else is a change. */
export function promptPlaceholder(sourceFile: string | null, controlCount: number): string {
  return !sourceFile && controlCount === 0
    ? "What should this node do?"
    : "What would you like to change?";
}

/** What a person picked on one question: option ids, and the text of its field. */
export interface QuestionPick {
  options: string[];
  text: string;
}

export type QuestionPicks = Record<string, QuestionPick>;

/** The card as it opens: the options marked safe ticked, a field's suggested text filled in. */
export function initialPicks(questions: NodeDesignQuestion[]): QuestionPicks {
  const picks: QuestionPicks = {};
  for (const question of questions) {
    picks[question.id] = {
      options: question.destructive
        ? []
        : question.options.filter((o) => o.default).map((o) => o.id),
      text: question.free_text?.default ?? "",
    };
  }
  return picks;
}

/** Whether the card has a suggestion to take for every question that needs an answer. */
export function hasSuggestedDefaults(questions: NodeDesignQuestion[]): boolean {
  return questions.some((q) => !q.destructive && q.options.some((o) => o.default));
}

export function freeTextShown(
  question: NodeDesignQuestion,
  pick: QuestionPick | undefined,
): boolean {
  if (!question.free_text) return false;
  const when = question.free_text.when_option;
  return when === null || Boolean(pick?.options.includes(when));
}

/** One readable sentence per question still to answer, keyed by its id; empty when the card can go. */
export function answerProblems(
  questions: NodeDesignQuestion[],
  picks: QuestionPicks,
): Record<string, string> {
  const problems: Record<string, string> = {};
  for (const question of questions) {
    const pick = picks[question.id] ?? { options: [], text: "" };
    if (question.type === "single" && pick.options.length !== 1) {
      problems[question.id] = question.destructive
        ? "Choose one. This choice can remove data, so nothing is picked for you."
        : "Choose one.";
      continue;
    }
    const field = question.free_text;
    if (field && field.when_option !== null && freeTextShown(question, pick) && !pick.text.trim()) {
      problems[question.id] = `Fill in “${field.label}”.`;
    }
  }
  return problems;
}

function labelsOf(question: NodeDesignQuestion, pick: QuestionPick): string[] {
  return question.options.filter((o) => pick.options.includes(o.id)).map((o) => o.label);
}

/** The answers as the turn sends them: the question's words, the labels chosen, the text typed. */
export function answersOf(
  questions: NodeDesignQuestion[],
  picks: QuestionPicks,
): NodeDesignTurnBody["answers"] {
  return questions.map((question) => {
    const pick = picks[question.id] ?? { options: [], text: "" };
    const text = freeTextShown(question, pick) ? pick.text.trim() : "";
    return { question: question.text, choices: labelsOf(question, pick), text: text || null };
  });
}

/** The answers in one line each, kept as settled decisions for the turns after. */
export function decisionsOf(questions: NodeDesignQuestion[], picks: QuestionPicks): string[] {
  return answersOf(questions, picks).map((answer) => {
    const chosen = answer.choices.join(", ") || "nothing";
    return `${answer.question} ${chosen}${answer.text ? ` (${answer.text})` : ""}`;
  });
}

/** What the person's bubble says for a card they answered. */
export function answersLine(questions: NodeDesignQuestion[], picks: QuestionPicks): string {
  return answersOf(questions, picks)
    .map((a) => [...a.choices, ...(a.text ? [a.text] : [])].join(", ") || "no choice")
    .join(" · ");
}

const json = (value: unknown): string => JSON.stringify(value ?? null);

/** Puts each field of `candidate` that differs on `target`, keeping `target` itself; the keys it changed. */
export function applyInPlace(target: DesignerState, candidate: DesignerState): string[] {
  const changed: string[] = [];
  const into = target as unknown as Record<string, unknown>;
  for (const [key, value] of Object.entries(candidate)) {
    if (json(into[key]) === json(value)) continue;
    into[key] = JSON.parse(json(value));
    changed.push(key);
  }
  return changed;
}

/** A draft as text, to tell whether it is still the one a reply or an applied change was for. */
export function draftJson(state: DesignerState): string {
  return JSON.stringify(state);
}

/** Where a control or a group is, by name, as the store selects it (by position). */
export function locate(
  sections: SectionState[],
  section: string | null,
  control: string | null,
): { section: number; control: number | null } | null {
  const sIdx = sections.findIndex((s) => s.name === section);
  if (sIdx < 0) return null;
  if (!control) return { section: sIdx, control: null };
  const cIdx = sections[sIdx].components.findIndex((c) => c.name === control);
  return cIdx < 0 ? null : { section: sIdx, control: cIdx };
}

/** The selected group and control by name, as the turn sends it. */
export function selectionOf(
  sections: SectionState[],
  sectionIndex: number | null,
  componentIndex: number | null,
): { section: string | null; control: string | null } | null {
  if (sectionIndex === null) return null;
  const section = sections[sectionIndex];
  if (!section) return null;
  const control =
    componentIndex === null ? null : (section.components[componentIndex]?.name ?? null);
  return { section: section.name, control };
}

/** The test inputs a smaller input count would drop that hold rows (0-based). */
export function inputsLosingRows(nextInputs: number, tables: { rows: unknown[] }[]): number[] {
  return tables
    .map((table, index) => ({ index, rows: table.rows.length }))
    .filter(({ index, rows }) => index >= nextInputs && rows > 0)
    .map(({ index }) => index);
}

/** Whether a review row can be shown on the form, and where. */
export function rowTarget(
  row: NodeDesignFormChange,
): { section: string; control: string | null } | null {
  if (row.kind === "removed" || !row.section) return null;
  if (row.target === "control") return { section: row.section, control: row.control };
  if (row.target === "section") return { section: row.section, control: null };
  return null;
}

export const ROW_VERBS: Record<NodeDesignFormChange["kind"], string> = {
  added: "Adds",
  removed: "Removes",
  changed: "Changes",
};

/** Earlier turns as the request carries them: the person's words and the assistant's sentences, newest last. */
export function turnsOf(
  entries: { role: "user" | "assistant" | "note"; text: string }[],
  limit = 8,
): NodeDesignTurnBody["turns"] {
  return entries
    .filter((entry): entry is { role: "user" | "assistant"; text: string } => entry.role !== "note")
    .filter((entry) => entry.text.trim())
    .slice(-limit)
    .map((entry) => ({ role: entry.role, content: entry.text }));
}
