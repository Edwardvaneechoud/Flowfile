// The words an answer card shows, made from the task alone.
import type { AssistantTask, ProfileColumn } from "../../api/assistant.api";
import { isNumericDtype } from "../../utils/dtype";
import { plural } from "../../utils/text";

export const SHOWN_ROWS = 10;

// Each trust label's words and what it means.
const LABELS: Record<string, { text: string; title: string }> = {
  new: {
    text: "New answer",
    title:
      "Code wrote this sentence from the result of the flow below. No person has checked it yet.",
  },
};

export const labelOf = (label: string | null): { text: string; title: string } | null =>
  label ? (LABELS[label] ?? { text: label, title: "" }) : null;

/** What was checked and what was sent, in one line. */
export function checksLine(task: AssistantTask): string {
  if (task.kind === "profile") return profileChecksLine(task);
  const parts: string[] = [];
  if (task.sentence && task.facts.length > 0) {
    parts.push(`${plural(task.facts.length, "figure")} read from the result`);
  }
  if (task.table) {
    const rows = plural(task.table.rows.length, "row");
    parts.push(task.table.truncated ? `first ${rows} of more` : rows);
  }
  if (task.code) parts.push("ran without writing anything");
  const sources = task.sent?.sources ?? [];
  if (sources.length > 0) {
    const sampled = sources.some((s) => s.rows_sampled > 0);
    parts.push(sampled ? "names, types and sample rows sent" : "names and types sent, no rows");
    const kept = sources.reduce((n, s) => n + s.columns_kept_back, 0);
    if (kept > 0) parts.push(`${plural(kept, "column")} kept back`);
  }
  const calls = task.usage?.calls ?? 0;
  if (calls > 0) parts.push(plural(calls, "model call"));
  return parts.join(" · ");
}

function profileChecksLine(task: AssistantTask): string {
  const parts: string[] = [];
  if (task.profile) parts.push(`counted by code over all ${plural(task.profile.rows, "row")}`);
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
  return parts.join(" · ");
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

/** A cell as the table shows it. */
export const cellText = (value: unknown): string => {
  if (value === null || value === undefined) return "";
  if (typeof value === "number")
    return value.toLocaleString(undefined, { maximumFractionDigits: 4 });
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
};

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
