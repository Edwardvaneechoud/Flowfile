// The words an answer card shows, made from the task alone.
import type { AskBody, AssistantTask, ProfileColumn, Verdict } from "../../api/assistant.api";
import type { AskSources, AskTable } from "../../stores/assistant-ask-store";
import type { CatalogTable } from "../../types";
import type { NamespaceTree } from "../../types/catalog.types";
import { isHubRow, unavailableReason } from "../../views/CatalogView/hubRows";
import { isSent, itemName, type Sent } from "../ai/frame/sentLine";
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

const oneLine = (parts: string[]): string => {
  const line = parts.join(" · ");
  return line.charAt(0).toUpperCase() + line.slice(1);
};

/**
 * How much of a result the card shows: "Showing 10 of 341 rows" when the whole result's size is known
 * (every row came, or core counted them), else only that there are more; "" when every row shows.
 */
export function rowsShownText(table: AssistantTask["table"] | undefined, shown: number): string {
  if (!table) return "";
  const total = table.total_rows ?? (table.truncated ? null : table.rows.length);
  if (total !== null && total > shown) {
    return `Showing ${cellText(shown)} of ${cellText(total)} rows.`;
  }
  if (total !== null) return "";
  return "The result has more rows than are shown.";
}

// The endings where another way to ask, a build among them, may do what the question wanted.
const DATA_CANNOT = new Set([
  "model_cannot",
  "no_table_found",
  "virtual_table",
  "no_code",
  "not_built",
  "sandbox_refused",
]);

/** Whether an ask ended because the data at hand, or a read-only answer over it, could not do it. */
export const couldNotAnswer = (task: AssistantTask): boolean =>
  task.status === "done" && task.outcome === "abstain" && DATA_CANNOT.has(task.reason ?? "");

const OTHER_CHART = /\b(line|area|pie|donut|doughnut|scatter|bubble)[ -]?(chart|graph|plot)s?\b/i;

/** The line under a card's bars when its question asked for another kind of chart. */
export const chartNote = (
  task: Pick<AssistantTask, "question">,
  chart: AnswerChart | null,
): string => {
  const asked = OTHER_CHART.exec(task.question ?? "")?.[1].toLowerCase();
  if (!asked || (chart?.kind === "line" && asked === "line")) return "";
  if (chart?.kind !== "bar") return "";
  return "Only bars are possible here.";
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

/** The rows read, the rows in the result and the model calls, in one line; what went is the pills'. */
export function checksLine(task: AssistantTask): string {
  const parts: string[] = [];
  if (task.kind === "profile" && task.profile) {
    parts.push(`read all ${plural(task.profile.rows, "row")}`);
  }
  if (task.table) {
    const rows = plural(task.table.rows.length, "row");
    parts.push(task.table.truncated ? `first ${rows} of the result` : `${rows} in the result`);
  }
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

/** Whether an answer has a flow behind it to open: the model's code, or the approved metric's query. */
export const keptFlow = (task: Pick<AssistantTask, "code" | "metric">): boolean =>
  task.code !== null || metricText(task.metric) !== "";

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

/** Whether an ask was answered in words from the names and types of its sources, with no flow run. */
export const answeredFromNames = (task: {
  kind: string;
  status: string;
  outcome: string | null;
}): boolean => task.kind === "ask" && task.status === "done" && task.outcome === "explanation";

/** The app's line over such an answer, kept apart from the model's words under it. */
export const NAMES_LINE = "Read from the names and types. No rows were read.";
// The same when sample rows went to the model, which the footer then says.
const NAMES_LINE_SAMPLED = "Read from the names and types. No flow was run.";

/** The app's line over an answer from the names and types: no rows read only when none went. */
export const namesLine = (task: AssistantTask): string =>
  sentOf(task)?.level === "values" ? NAMES_LINE_SAMPLED : NAMES_LINE;

/**
 * The files and catalog tables a task read, as an ask sends them. A table a remote catalog keeps goes
 * with the name the task kept for it (`table_names`): its id is that catalog's count for one sign-in,
 * so core refuses one that names another table now.
 */
export const sourcesOf = (task: AssistantTask): AskSources => {
  const kept = task.tables.flatMap((t) =>
    typeof t.table_id === "number" && t.table_id < 0 && t.name
      ? [[t.table_id, t.name] as const]
      : [],
  );
  return {
    files: task.tables.flatMap((t) => (t.path ? [t.path] : [])),
    table_ids: task.tables.flatMap((t) => (typeof t.table_id === "number" ? [t.table_id] : [])),
    ...(kept.length > 0 ? { table_names: Object.fromEntries(kept) } : {}),
  };
};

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

/**
 * A question the card asks the person back, answered by picking, and the other way on when picking
 * may not help; one kind for now.
 */
export type AskBack = { kind: "table"; text: string; otherwise: string | null };

// The asks that ended because the data at hand does not hold the answer, and the question for each.
const TABLE_QUESTIONS: Record<string, Omit<AskBack, "kind">> = {
  no_table_found: { text: "Which table should I use?", otherwise: null },
  // no table may hold it, so the other way stays
  model_cannot: {
    text: "Is the answer in another table?",
    otherwise: "Or ask about columns the data has.",
  },
};

/**
 * The question an ask that ended without an answer asks back, or null when it asks none: also when
 * the card already holds as many files and tables as one question may read, so no pick could help.
 */
export function askBack(task: AssistantTask, maxSources: number): AskBack | null {
  if (task.kind !== "ask" || task.status !== "done" || task.outcome !== "abstain") return null;
  const question = task.reason ? TABLE_QUESTIONS[task.reason] : undefined;
  if (!question) return null;
  const { files, table_ids } = sourcesOf(task);
  return files.length + table_ids.length < maxSources ? { kind: "table", ...question } : null;
}

/** The schemas listed first in a card's table picker: its own tables', else the page's schema. */
export function schemasFirst(
  cardTableIds: number[],
  tables: { id: number; namespace_id: number | null }[],
  pageSchemaId: number | null,
): number[] {
  const own = tables.flatMap((t) =>
    cardTableIds.includes(t.id) && t.namespace_id !== null ? [t.namespace_id] : [],
  );
  if (own.length > 0) return [...new Set(own)];
  return pageSchemaId !== null ? [pageSchemaId] : [];
}

/** A table picker's rows: those of the first schemas, then the rest, each part by name. */
export function pickerOrder<T extends { name: string; schemaId: number | null }>(
  rows: T[],
  first: number[],
): T[] {
  const leads = (row: T): number => (row.schemaId !== null && first.includes(row.schemaId) ? 0 : 1);
  return [...rows].sort((a, b) => leads(a) - leads(b) || a.name.localeCompare(b.name));
}

/** A catalog table in a table list, by its full name. */
export interface ListedTable {
  table: CatalogTable;
  name: string;
  schemaId: number | null;
}

/** The tables of the remote catalogs in `tree` that this Flowfile can read, named by their place in it. */
const remoteTables = (tree: NamespaceTree[]): ListedTable[] =>
  tree
    .filter((root) => isHubRow(root) && !unavailableReason(root))
    .flatMap((root) =>
      root.children.flatMap((schema) =>
        schema.tables.map((table) => ({
          table,
          name: `${root.name}.${schema.name}.${table.name}`,
          schemaId: schema.id,
        })),
      ),
    );

/**
 * The rows of a table list, in `pickerOrder`: this install's catalog tables named catalog.schema.table,
 * then those the catalog `tree` lists for a remote catalog, whose rows the list of tables leaves out.
 */
export const listedTables = (
  tables: CatalogTable[],
  first: number[],
  tree: NamespaceTree[] = [],
): ListedTable[] =>
  pickerOrder(
    [
      ...tables
        .filter((table) => !isHubRow(table))
        .map((table) => ({
          table,
          name: table.qualified_name ?? table.full_table_name ?? table.name,
          schemaId: table.namespace_id,
        })),
      ...remoteTables(tree),
    ],
    first,
  );

/** A virtual table: a list shows it, but the assistant does not read it. */
export const isVirtual = (table: Pick<CatalogTable, "table_type">): boolean =>
  table.table_type === "virtual";

/** A listed table as a pick sends it. */
export const tablePick = ({ table, name }: ListedTable): AskTable => ({
  key: `picked:table:${table.id}`,
  id: table.id,
  label: name,
});

// How many tables a card's shrunk table list suggests.
const SUGGESTED_TABLES = 4;

/** A table a card suggests: the pick, its short name and its full name for the hover. */
export interface SuggestedTable {
  pick: AskTable;
  short: string;
  name: string;
}

/** The tables the assistant looked through for a card, by full name, in the order it listed them. */
export const lookedAt = (task: AssistantTask): string[] =>
  (sentOf(task)?.sources ?? []).filter((s) => s.kind === "table" && s.offered).map((s) => s.name);

/**
 * The first tables of a card's list that the card does not hold yet and the assistant reads, those
 * the assistant looked through for the question (`looked`, by full name) first, in its order.
 */
export function suggestedTables(
  listed: ListedTable[],
  takenIds: number[],
  looked: string[] = [],
): SuggestedTable[] {
  const rank = (name: string): number => {
    const at = looked.indexOf(name);
    return at < 0 ? looked.length : at;
  };
  const first = listed
    .filter(({ table }) => !isVirtual(table) && !takenIds.includes(table.id))
    .sort((a, b) => rank(a.name) - rank(b.name))
    .slice(0, SUGGESTED_TABLES);
  const names = first.map(({ name }) => name);
  return first.map((row) => ({
    pick: tablePick(row),
    short: itemName("table", row.name, names),
    name: row.name,
  }));
}

/**
 * The model's readings of a question, in its words: on an ask it could not answer because the
 * question reads more than one way, the ones to choose from (`which`); on an answer, other ways to
 * read it (`another`). Each with the line the card puts over them.
 */
export interface Readings {
  kind: "which" | "another";
  label: string;
  options: string[];
}

/** The readings a finished ask offers, or null when the model offered none. */
export function readingsOf(task: AssistantTask): Readings | null {
  if (task.kind !== "ask" || task.status !== "done") return null;
  const options = (task.options ?? []).filter((o) => typeof o === "string" && o.trim() !== "");
  if (options.length === 0) return null;
  if (task.outcome === "answer") {
    return { kind: "another", label: "Another way to read it:", options };
  }
  if (task.outcome === "abstain" && task.reason === "model_cannot") {
    return { kind: "which", label: "Which do you mean?", options };
  }
  return null;
}

// The longest question an ask takes (core's `AskIn.question`).
const ASK_QUESTION_MAX = 2_000;

/**
 * What a click on a reading asks. A card without an answer asks again over its own files and tables,
 * with the table picked on it if one was, its question with the reading under it, or the reading
 * alone when the two pass an ask's length; an answer asks the reading as its follow-up, whose sources
 * core takes from that answer.
 */
export function readingAsk(
  task: AssistantTask,
  option: string,
  pickedTableId: number | null = null,
): Pick<AskBody, "question" | "files" | "table_ids" | "table_names" | "follows"> {
  if (task.outcome === "answer") {
    return { question: option, files: [], table_ids: [], follows: task.id };
  }
  const asked = task.question?.trim() ?? "";
  const fits = asked !== "" && asked.length + 1 + option.length <= ASK_QUESTION_MAX;
  const { table_ids, ...own } = sourcesOf(task);
  const usesOutput = task.tables.some((t) => t.flow_id !== undefined);
  return {
    ...(usesOutput && pickedTableId === null ? { follows: task.id } : {}),
    question: fits ? `${asked}\n${option}` : option,
    ...own,
    table_ids: pickedTableId === null ? table_ids : [...table_ids, pickedTableId],
  };
}

/**
 * Whether a card's readings may be offered: they are the model's words, so when that model saw values,
 * or what it saw is not known, only where values may go to the model asked now (`valuesMayGo`).
 */
export const readingsMayGo = (task: AssistantTask, valuesMayGo: boolean): boolean =>
  valuesMayGo || (sentOf(task)?.level ?? "values") !== "values";

/** The line that takes the readings' place once one was asked. */
export function readingAskedLine(kind: Readings["kind"], option: string): string {
  const said = /[.?!]$/.test(option) ? option : `${option}.`;
  return kind === "which" ? `Asked again: ${said}` : `Asked: ${said}`;
}

/** Endings no model reply decided, so there is no reply to judge. */
const NOT_DECIDED_BY_A_REPLY = new Set([
  "worker_unreachable",
  "source_unreadable",
  "kept_from_ai",
  "virtual_table",
  "model_unavailable",
  "timeout",
]);

/**
 * Whether a model's reply decided how the card ended: an answer, or a reason the reply gave. A card
 * that ended for any other reason, a profile whose summary never came included, says neither who
 * answered nor "Was this right?". No table found is the model's empty pick only when a model call was
 * made; with none the finder had no table to offer it.
 */
export const decidedByReply = (task: Pick<AssistantTask, "reason" | "usage">): boolean => {
  if (task.reason === "no_table_found") return (task.usage?.calls ?? 0) > 0;
  return !task.reason || !NOT_DECIDED_BY_A_REPLY.has(task.reason);
};

/**
 * Why there is no answer, in one sentence: that the question reads more than one way when the model
 * asks which, else core's own, else one for a time-out.
 */
export const noAnswerText = (task: AssistantTask): string =>
  readingsOf(task)?.kind === "which"
    ? "The question can be read in more than one way."
    : (task.message ??
      (task.reason === "timeout" ? "The answer took too long." : "No answer to this question."));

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
    points.sort((a, b) => a.t - b.t);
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
