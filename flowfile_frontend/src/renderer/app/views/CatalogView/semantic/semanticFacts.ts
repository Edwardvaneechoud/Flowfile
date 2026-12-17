// A table's or a column's facts (core's `notes`): the comparison and the whole lists the panel proposes
import type { SemanticNote } from "../../../types/semantic.types";
import { plural } from "../../../utils/text";

/** A fact's text as facts are compared: lower case, runs of whitespace as one space, a closing full stop ignored. */
export const factKey = (text: string): string => {
  const line = text.toLowerCase().split(/\s+/).filter(Boolean).join(" ");
  return line.endsWith(".") ? line.slice(0, -1).trimEnd() : line;
};

/** Whether `texts` hold `text` already, compared by `factKey`. */
export const holdsFact = (texts: readonly string[], text: string): boolean => {
  const key = factKey(text);
  return texts.some((t) => factKey(t) === key);
};

/** The sentence a fact kept already gets: `where` is "table sales" or "column sales.amount". */
export const alreadyKept = (where: string): string => `Already kept on ${where}.`;

/** Today as an ISO date in local time, the date a fact typed by hand is kept with. */
export const todayIso = (now: Date = new Date()): string =>
  `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, "0")}-${String(now.getDate()).padStart(2, "0")}`;

/** `notes` with a fact typed by hand first, on one line, with no question and the date `at`. */
export const withFact = (
  notes: readonly SemanticNote[],
  text: string,
  at: string,
): SemanticNote[] => [{ text: text.split(/\s+/).filter(Boolean).join(" "), at }, ...notes];

/** `notes` without the entry at `index`. */
export const withoutFact = (notes: readonly SemanticNote[], index: number): SemanticNote[] =>
  notes.filter((_, i) => i !== index);

/** A fact's ISO date as a person reads it ("11 Dec 2026"); the stored text when it is no date. */
export const factDate = (at: string): string => {
  const [year, month, day] = at.split("-").map(Number);
  const date = new Date(year, month - 1, day);
  if (Number.isNaN(date.getTime()) || !day) return at;
  return date.toLocaleDateString(undefined, { day: "numeric", month: "short", year: "numeric" });
};

/** A stored `notes` value as Review and History word it: the count and the newest text. */
export const notesText = (value: unknown): string => {
  const notes = Array.isArray(value)
    ? value.filter((n): n is SemanticNote => typeof (n as SemanticNote | null)?.text === "string")
    : [];
  if (notes.length === 0) return "No facts";
  return `${plural(notes.length, "fact")}, newest: ${notes[0].text}`;
};
