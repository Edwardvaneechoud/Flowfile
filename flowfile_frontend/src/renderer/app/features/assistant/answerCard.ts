// The words an answer card shows, made from the task alone.
import type { AssistantTask, ProfileColumn, Verdict } from "../../api/assistant.api";
import { isSent, sentParts, type Sent } from "../ai/frame/sentLine";
import { formatCellValue } from "../../utils/cellFormat";
import { isNumericDtype } from "../../utils/dtype";
import { plural } from "../../utils/text";

export const SHOWN_ROWS = 10;

// Each trust label's words and what it means.
const LABELS: Record<string, { text: string; title: string }> = {
  new: {
    text: "New answer",
    title: "Written by code from the flow's result. Not checked by a person yet.",
  },
};

export const labelOf = (label: string | null): { text: string; title: string } | null =>
  label ? (LABELS[label] ?? { text: label, title: "" }) : null;

const sourceName = (source: AssistantTask["tables"][number]): string | null => {
  if (source.name) return source.name;
  if (source.path) return source.path.split(/[\\/]/).pop() || source.path;
  return typeof source.table_id === "number" ? `table ${source.table_id}` : null;
};

const oneLine = (parts: string[]): string => {
  const line = parts.join(" · ");
  return line.charAt(0).toUpperCase() + line.slice(1);
};

/** What an ask sent, in the one shape every AI place uses; null for a profile's older shape. */
export function sentOf(task: AssistantTask): Sent | null {
  if (isSent(task.sent)) return task.sent;
  const sources = task.kind === "profile" ? [] : (task.sent?.sources ?? []);
  if (sources.length === 0) return null;
  return {
    level: sources.some((s) => s.rows_sampled > 0) ? "values" : "structure",
    sources: sources.map((s) => ({
      name: s.name,
      kind: "table",
      columns: s.columns.length,
      rows_sampled: s.rows_sampled,
      columns_kept_back: s.columns_kept_back,
    })),
    facts: task.sent?.facts ?? {},
    calls: [],
  };
}

/** What was read and what was sent to the model, in one line. */
export function checksLine(task: AssistantTask): string {
  const sent = sentOf(task);
  if (task.kind === "profile" && !sent) return profileChecksLine(task);
  const parts: string[] = [];
  if (task.kind === "profile" && task.profile) {
    parts.push(`read all ${plural(task.profile.rows, "row")}`);
  }
  const read = task.tables.flatMap((source) => sourceName(source) ?? []);
  if (task.kind !== "profile" && read.length > 0) parts.push(`read ${read.join(", ")}`);
  if (task.table) {
    const rows = plural(task.table.rows.length, "row");
    parts.push(task.table.truncated ? `first ${rows} of the result` : `${rows} in the result`);
  }
  if (sent) parts.push(...sentParts(sent));
  const calls = task.usage?.calls ?? 0;
  if (calls > 0) parts.push(plural(calls, "model call"));
  return oneLine(parts);
}

/** The approved metrics an answer used: "Used the metric revenue". */
export function usesText(uses: AssistantTask["uses"]): string {
  const names = (uses ?? []).filter((name) => typeof name === "string" && name);
  if (names.length === 0) return "";
  return `Used the ${names.length === 1 ? "metric" : "metrics"} ${names.join(", ")}`;
}

/** The approved metrics the model says it used and code could not confirm, as the model's claim. */
export function claimsText(claims: AssistantTask["claims"]): string {
  const names = (claims ?? []).filter((name) => typeof name === "string" && name);
  if (names.length === 0) return "";
  return `Says it used the ${names.length === 1 ? "metric" : "metrics"} ${names.join(", ")}`;
}

// Notes that change what the number covers: a row limit, a join that multiplies rows, a retry, an
// assumption the code made, a count of 0 left by an empty step. Any other kind is a plain line.
const WARNING_NOTES = new Set(["rows", "fan_out", "retry", "assumption", "empty"]);

export interface ShownNote {
  text: string;
  warning: boolean;
}

/** The lines code wrote about what the answer's code chose, the ones that change its number marked. */
export function notesOf(task: AssistantTask): ShownNote[] {
  return (task.notes ?? []).flatMap((note) =>
    note && typeof note.text === "string" && note.text
      ? [{ text: note.text, warning: WARNING_NOTES.has(note.kind) }]
      : [],
  );
}

/** The checked answers the model was shown as examples, in one sentence. */
export const examplesText = (n: number | undefined): string =>
  n ? `Used ${plural(n, "checked answer")} as examples` : "";

/** What the thumbs on an answer do, said under them until a verdict is given. */
export const VERDICT_HINT =
  "Right: kept for a year, used as an example. Not right: save why as a fact.";

/** The earlier answer to this question the person checked, with its day; "" when there is none. */
export function checkedBeforeText(checked: AssistantTask["checked_before"]): string {
  if (!checked?.task_id) return "";
  const when = new Date(checked.judged_at);
  if (Number.isNaN(when.getTime())) return "You checked an answer to this question before.";
  const day = when.toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" });
  return `You checked an answer to this question on ${day}.`;
}

/** An answer that came from one approved metric: "From the approved metric revenue". */
export const metricText = (metric: AssistantTask["metric"]): string =>
  metric?.name ? `From the approved metric ${metric.name}` : "";

/** A failed task in one sentence: stopped by Flowfile, or something went wrong. */
export const failedText = (task: AssistantTask): string =>
  task.error_code === "interrupted"
    ? "Flowfile stopped before this answer finished."
    : "Something went wrong while answering.";

/** What a card says while its task has not ended; "" once it has. */
export function waitingText(task: Pick<AssistantTask, "kind" | "status">): string {
  if (task.status === "queued") return "Waiting to start…";
  if (task.status !== "running") return "";
  return task.kind === "profile" ? "Profiling every column…" : "Writing a flow and running it…";
}

/** The tables the assistant chose for the question, in one line; "" when the person named them. */
export function pickedText(picked: AssistantTask["picked"]): string {
  const names = (picked ?? []).flatMap((table) => (table?.name ? [table.name] : []));
  if (names.length === 0) return "";
  const listed =
    names.length === 1
      ? names[0]
      : `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`;
  return `The assistant chose the ${names.length === 1 ? "table" : "tables"} ${listed}.`;
}

/** The files and catalog tables a task read, as an ask sends them. */
export const sourcesOf = (task: AssistantTask): { files: string[]; table_ids: number[] } => ({
  files: task.tables.flatMap((t) => (t.path ? [t.path] : [])),
  table_ids: task.tables.flatMap((t) => (typeof t.table_id === "number" ? [t.table_id] : [])),
});

/** A task with the verdict core kept on it, or none when it was taken back. */
export const withVerdict = (
  task: AssistantTask,
  verdict: Verdict | null,
  note: string | null,
): AssistantTask => ({
  ...task,
  verdict: verdict ? { verdict, note, at: new Date().toISOString() } : null,
  judged_before_rerun: false,
});

/** Why there is no answer, in one sentence: core's own, else one for a time-out. */
export const noAnswerText = (task: AssistantTask): string =>
  task.message ??
  (task.reason === "timeout"
    ? "The answer took too long."
    : "No answer to this question.");

function profileChecksLine(task: AssistantTask): string {
  const parts: string[] = [];
  if (task.profile) parts.push(`read all ${plural(task.profile.rows, "row")}`);
  const sent = task.sent;
  if (sent?.columns && sent.columns.length > 0) {
    parts.push(
      sent.values
        ? "names, types, counts and common values sent"
        : "names, types and what looks off sent, no values",
    );
  }
  if (sent?.columns_kept_back) parts.push(`${plural(sent.columns_kept_back, "column")} kept back`);
  const calls = task.usage?.calls ?? 0;
  if (calls > 0) parts.push(plural(calls, "model call"));
  return oneLine(parts);
}

/** How many rows of a profiled column are empty, with the share. */
export function emptyText(column: ProfileColumn, rows: number): string {
  if (column.empty === undefined) return "";
  if (column.empty === 0 || rows === 0) return cellText(column.empty);
  return `${cellText(column.empty)} (${Math.round((100 * column.empty) / rows)}%)`;
}

/** A profiled column's smallest and largest value. */
export const rangeText = (column: ProfileColumn): string =>
  column.min === null || column.min === undefined
    ? ""
    : `${cellText(column.min)} to ${cellText(column.max)}`;

/** A profiled column's commonest values, each with how often it occurs. */
export const topText = (column: ProfileColumn): string =>
  (column.top ?? []).map((t) => `${cellText(t.value)} (${cellText(t.count)})`).join(", ");

/** Which columns of the rows table hold numbers, so the table can line them up on the right. */
export const numericColumns = (table: AssistantTask["table"] | undefined): boolean[] =>
  table
    ? table.columns.map((_, c) =>
        table.types?.[c]
          ? isNumericDtype(table.types[c])
          : table.rows.some((row) => row[c] != null) &&
            table.rows.every((row) => row[c] == null || typeof row[c] === "number"),
      )
    : [];

/** A cell as the table shows it. */
export const cellText = (value: unknown): string =>
  typeof value === "number"
    ? value.toLocaleString(undefined, { maximumFractionDigits: 4 })
    : formatCellValue(value);

export interface ChartBar {
  label: string;
  value: number | null;
  text: string;
  // The bar's length as a share of the longest, 0 to 100.
  share: number;
}

export interface ChartPoint {
  t: number;
  value: number;
  label: string;
  text: string;
}

export type AnswerChart =
  | { kind: "bar"; measure: string; labels: string; bars: ChartBar[] }
  | { kind: "line"; measure: string; labels: string; points: ChartPoint[] };

const numberOf = (value: unknown): number | null => {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string" && value.trim() !== "") {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }
  return null;
};

/**
 * The chart an answer's own rows draw: bars for a ranking or a grouping, a line for a trend, else
 * null. The measure is the one number column the sentence was written from; the rest are labels.
 */
export function chartOf(task: AssistantTask): AnswerChart | null {
  const table = task.table;
  if (!task.sentence || !table || table.rows.length === 0) return null;
  if (task.shape !== "ranking" && task.shape !== "grouping" && task.shape !== "trend") return null;
  const numbers = table.types.flatMap((type, i) => (isNumericDtype(type) ? [i] : []));
  if (numbers.length !== 1) return null;
  const m = numbers[0];
  const labelIdx = table.columns.flatMap((_, i) => (i === m ? [] : [i]));
  const measure = table.columns[m];
  const labels = labelIdx.map((i) => table.columns[i]).join(" / ");
  const labelOfRow = (row: unknown[]): string => labelIdx.map((i) => cellText(row[i])).join(" / ");
  if (task.shape === "trend") {
    if (labelIdx.length !== 1) return null;
    const points = table.rows.flatMap((row) => {
      const t = Date.parse(String(row[labelIdx[0]]));
      const value = numberOf(row[m]);
      return Number.isNaN(t) || value === null
        ? []
        : [{ t, value, label: labelOfRow(row), text: cellText(row[m]) }];
    });
    return points.length >= 2 ? { kind: "line", measure, labels, points } : null;
  }
  const values = table.rows.map((row) => numberOf(row[m]));
  const longest = Math.max(0, ...values.map((v) => Math.abs(v ?? 0)));
  const bars = table.rows.map((row, r) => ({
    label: labelOfRow(row),
    value: values[r],
    text: cellText(row[m]),
    share: longest > 0 && values[r] !== null ? (100 * Math.abs(values[r] as number)) / longest : 0,
  }));
  return { kind: "bar", measure, labels, bars };
}
