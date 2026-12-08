// The words an answer card shows, made from the task alone.
import type { AssistantTask, ProfileColumn } from "../../api/assistant.api";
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
