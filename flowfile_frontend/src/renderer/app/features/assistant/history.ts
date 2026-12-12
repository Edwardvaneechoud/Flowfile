// What History says and how it groups: each record's second line, the day headings, the filters and
// when each shows, a question asked again with no answer listed once, and a flow change's facts.
import type { RecordDetail, RecordLine, RecordSteps } from "../../api/ai.api";
import { asUtc } from "../../utils/catalogCdc";
import { answeredFromNames } from "./answerCard";

// The second line of an ask answered in words from the names and types, with no flow run.
const NAMES_SECOND_LINE = "Answered from the names and types.";

export type HistoryFilter = "all" | "answers" | "changes" | "right" | "not-right";

const ANSWER_KINDS: ReadonlySet<string> = new Set(["ask", "profile"]);
const CHANGE_KINDS: ReadonlySet<string> = new Set([
  "agent",
  "simple_build",
  "paste_flow",
  "fix_run",
]);

/** An answer or a profile, which opens as its card; every other kind is a flow change. */
export const isAnswerKind = (kind: string): boolean => ANSWER_KINDS.has(kind);

/** How long History keeps things, as core's record keeps them. */
export const KEPT_LINE =
  "Kept for 30 days. An answer, profile, pasted flow or fixed run you marked right or not right " +
  "is kept for a year from then.";

const KINDS: Record<string, { icon: string; label: string }> = {
  ask: { icon: "fa-circle-question", label: "Answer" },
  profile: { icon: "fa-table-list", label: "Profile" },
  agent: { icon: "fa-diagram-project", label: "Flow change" },
  simple_build: { icon: "fa-wand-magic-sparkles", label: "Simple build" },
  paste_flow: { icon: "fa-paste", label: "Pasted flow" },
  fix_run: { icon: "fa-screwdriver-wrench", label: "Fixed run" },
};

/** A kind's icon and its name in words. */
export const kindOf = (kind: string): { icon: string; label: string } =>
  KINDS[kind] ?? { icon: "fa-circle", label: "AI" };

type Judged = Pick<RecordLine, "kind" | "verdict">;

const FILTERS: { value: Exclude<HistoryFilter, "all">; test: (line: Judged) => boolean }[] = [
  { value: "answers", test: (line) => ANSWER_KINDS.has(line.kind) },
  { value: "changes", test: (line) => CHANGE_KINDS.has(line.kind) },
  { value: "right", test: (line) => line.verdict?.verdict === "right" },
  { value: "not-right", test: (line) => line.verdict?.verdict === "not_right" },
];

export const FILTER_LABELS: Record<HistoryFilter, string> = {
  all: "All",
  answers: "Answers",
  changes: "Flow changes",
  right: "Marked right",
  "not-right": "Not right",
};

/** The filters that would change the list, after All; none when no filter would. */
export function filtersShown(lines: Judged[]): HistoryFilter[] {
  const shown = FILTERS.filter((f) => {
    const n = lines.filter(f.test).length;
    return n > 0 && n < lines.length;
  }).map((f) => f.value);
  return shown.length > 0 ? ["all", ...shown] : [];
}

/** The filter in force: the one chosen while it is still shown, else All. */
export const filterInForce = (chosen: HistoryFilter, shown: HistoryFilter[]): HistoryFilter =>
  chosen !== "all" && shown.includes(chosen) ? chosen : "all";

/** The lines a filter shows, in the order they came. */
export function linesShown<T extends Judged>(lines: T[], filter: HistoryFilter): T[] {
  const test = FILTERS.find((f) => f.value === filter)?.test;
  return test ? lines.filter(test) : lines;
}

type Listed = Pick<RecordLine, "kind" | "status" | "outcome" | "question" | "verdict">;

/**
 * The lines newest first, leaving out a question that got no answer and no verdict once the same
 * question was asked again later, as each table picked on a card asks it again.
 */
export function withoutAskedAgain<T extends Listed>(rows: T[]): T[] {
  const askedLater = new Set<string>();
  return rows.filter((row) => {
    const question = row.kind === "ask" ? row.question?.trim().toLowerCase() : undefined;
    if (!question) return true;
    const ended = row.status === "done" || row.status === "failed";
    const answered = row.outcome === "answer" || answeredFromNames(row);
    const superseded = askedLater.has(question) && ended && !answered && !row.verdict;
    askedLater.add(question);
    return !superseded;
  });
}

const plural = (n: number, one: string): string => `${n} ${one}${n === 1 ? "" : "s"}`;

const listWords = (parts: string[]): string =>
  parts.length < 2 ? parts.join("") : `${parts.slice(0, -1).join(", ")} and ${parts.at(-1)}`;

/** What a flow change staged, in words, with whether it only added steps; null when it staged nothing. */
function stagedWords(
  steps: RecordSteps | null,
  opCount: number | null,
): { words: string; onlyAdded: boolean } | null {
  if (steps) {
    const parts: string[] = [];
    if (steps.added.length > 0) parts.push(`${plural(steps.added.length, "step")} added`);
    if (steps.changed > 0) parts.push(`${plural(steps.changed, "step")} changed`);
    if (steps.removed > 0) parts.push(`${plural(steps.removed, "step")} removed`);
    if (parts.length > 0) {
      return { words: listWords(parts), onlyAdded: steps.changed + steps.removed === 0 };
    }
  }
  if (opCount !== null && opCount > 0) {
    return { words: `${plural(opCount, "change")} staged`, onlyAdded: false };
  }
  return null;
}

const fateWords = (change: RecordLine["change"]): string =>
  change?.action === "accepted"
    ? "accepted"
    : change?.action === "rejected"
      ? "rejected"
      : "not decided";

const ended = (line: Pick<RecordLine, "status">): boolean =>
  line.status === "done" || line.status === "failed";

/** The second line of a row: what came of the question or the order. */
export function secondLine(line: RecordLine): string {
  if (answeredFromNames(line)) return NAMES_SECOND_LINE;
  if (ANSWER_KINDS.has(line.kind)) {
    return (
      line.sentence ?? line.message ?? (line.status === "done" ? "No answer." : "Not finished.")
    );
  }
  if (!ended(line)) return "Still working.";
  if (line.status === "failed") return "Stopped before it finished.";
  const flow = line.flow_name ?? "the flow";
  const staged = stagedWords(line.steps, line.op_count);
  if (staged) {
    return `${staged.words} ${staged.onlyAdded ? "to" : "in"} ${flow}, ${fateWords(line.change)}.`;
  }
  if (line.op_count === null && line.outcome === "proposed") {
    return `A change staged in ${flow}, ${fateWords(line.change)}.`;
  }
  if (line.op_count === null && line.kind === "fix_run") return "Explained what went wrong.";
  return line.flow_name ? `Nothing staged in ${line.flow_name}.` : "Nothing staged.";
}

/** A time core sent, read as UTC when it names no zone; null when it cannot be read. */
export function dateOf(iso: string | null | undefined): Date | null {
  if (!iso) return null;
  const when = new Date(asUtc(iso));
  return Number.isNaN(when.getTime()) ? null : when;
}

const sameDay = (a: Date, b: Date): boolean =>
  a.getFullYear() === b.getFullYear() &&
  a.getMonth() === b.getMonth() &&
  a.getDate() === b.getDate();

/** The day a record belongs under: Today, Yesterday, else the date. */
export function dayHeading(when: Date | null, now: Date): string {
  if (!when) return "Earlier";
  if (sameDay(when, now)) return "Today";
  if (sameDay(when, new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1))) {
    return "Yesterday";
  }
  return new Intl.DateTimeFormat(undefined, {
    weekday: "long",
    day: "numeric",
    month: "long",
    ...(when.getFullYear() !== now.getFullYear() ? { year: "numeric" } : {}),
  }).format(when);
}

/** The lines under their day headings, in the order they came. */
export function byDay<T extends Pick<RecordLine, "created_at">>(
  lines: T[],
  now: Date,
): { heading: string; lines: T[] }[] {
  const groups: { heading: string; lines: T[] }[] = [];
  for (const line of lines) {
    const heading = dayHeading(dateOf(line.created_at), now);
    const last = groups.at(-1);
    if (last && last.heading === heading) last.lines.push(line);
    else groups.push({ heading, lines: [line] });
  }
  return groups;
}

/** The time of day a record was made, as the clock shows it here. */
export function timeOf(iso: string | null): string {
  const when = dateOf(iso);
  if (!when) return "";
  return new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" }).format(when);
}

/** When something happened, to follow a word: "today at 14:02", "on Monday 8 December at 9:30". */
function whenWords(iso: string | null, now: Date): string {
  const when = dateOf(iso);
  if (!when) return "";
  const day = dayHeading(when, now);
  const prefix = day === "Today" || day === "Yesterday" ? day.toLowerCase() : `on ${day}`;
  return `${prefix} at ${timeOf(iso)}`;
}

/**
 * What a flow change's card says, in order: the flow, the steps, what became of it and when.
 * `stagedNow` is whether its change is the one waiting to be accepted or rejected in this window.
 */
export function changeFacts(
  detail: RecordDetail,
  now: Date,
  stagedNow = true,
): { label: string; value: string }[] {
  const facts = [{ label: "Flow", value: detail.flow_name ?? "Not kept" }];
  const steps = detail.steps;
  if (steps && steps.added.length > 0) {
    facts.push({ label: "Steps added", value: steps.added.join(", ") });
  }
  if (steps && steps.changed + steps.removed > 0) {
    const parts: string[] = [];
    if (steps.changed > 0) parts.push(`${plural(steps.changed, "step")} changed`);
    if (steps.removed > 0) parts.push(`${plural(steps.removed, "step")} removed`);
    facts.push({ label: "Also", value: listWords(parts) });
  }
  const staged = stagedWords(steps, detail.op_count) !== null || detail.outcome === "proposed";
  if (!steps && staged && detail.op_count) {
    facts.push({ label: "Changes", value: `${plural(detail.op_count, "change")} staged` });
  }
  let became: string;
  if (!ended(detail)) became = "Still working.";
  else if (detail.status === "failed") became = "Stopped before it finished.";
  else if (detail.change) {
    const action = detail.change.action === "accepted" ? "Accepted" : "Rejected";
    became = `${action} ${whenWords(detail.change.at, now)}`.trim() + ".";
  } else if (staged) {
    became = stagedNow ? "Not decided yet." : "Not decided, and it can no longer be accepted.";
  } else became = "Nothing staged.";
  facts.push({ label: "What became of it", value: became });
  const asked = whenWords(detail.created_at, now);
  if (asked) facts.push({ label: "Asked", value: asked.charAt(0).toUpperCase() + asked.slice(1) });
  return facts;
}
