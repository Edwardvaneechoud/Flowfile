import { ElMessage } from "element-plus";
import type {
  SemanticFact,
  SemanticFactStatus,
  SemanticSourceKind,
} from "../../../types/semantic.types";
import { describeRules } from "./dataRules";
import { notesText } from "./semanticFacts";

/** Whether a model's write controls are offered: only to someone who may propose facts in it. */
export const mayWrite = (model: { can_write?: boolean } | null | undefined): boolean =>
  model?.can_write !== false;

/** The catalog page of a table (the same location CatalogView pushes when a table is selected). */
export const tablePageLocation = (tableId: number) => ({
  name: "catalog",
  query: { tab: "catalog", tableId: String(tableId) },
});

/** The catalog page of a registered flow (the location CatalogView.selectFlow pushes). */
export const flowPageLocation = (registrationId: number) => ({
  name: "catalog",
  query: { tab: "catalog", flowId: String(registrationId) },
});

/** A schema's semantic model (the location CatalogView.selectSemanticModel pushes). */
export const semanticModelLocation = (namespaceId: number) => ({
  name: "catalog",
  query: { tab: "catalog", semanticNamespaceId: String(namespaceId) },
});

/** What a column can be set to: `value` is what the ledger stores, `hint` what it means. */
interface Option {
  value: string;
  label: string;
  hint: string;
}

export const ROLE_OPTIONS: Option[] = [
  { value: "key", label: "Identifier", hint: "Tells rows apart. Counted, never added up." },
  { value: "time", label: "Date", hint: "When it happened. Used for trends over time." },
  { value: "category", label: "Group by", hint: "A label to split a number by." },
  { value: "amount", label: "Amount", hint: "A number to add up or average." },
];

// People see every level; the hint says what AI sees.
const KEPT = "Kept from AI: it sees the name and type only.";
export const CONFIDENTIALITY_OPTIONS: Option[] = [
  { value: "public", label: "Public", hint: "AI may read it." },
  { value: "internal", label: "Internal", hint: "AI may read it." },
  { value: "confidential", label: "Confidential", hint: KEPT },
  { value: "restricted", label: "Restricted", hint: KEPT },
];

export const CONFIDENTIALITY_HELP =
  "Confidential and restricted columns are kept from AI: only their name and type are sent, " +
  "from the moment the level is proposed. People who can open this schema still see everything.";

export const ROLE_HELP =
  "How this column is used when you ask for a number: an identifier is counted, " +
  "an amount is added up, a date gives a trend, and a group-by column splits the result.";

const ATTRIBUTE_LABELS: Record<string, string> = {
  role: "used as",
  aggregate: "kind of calculation",
  checks: "data rules",
  ai_instructions: "note for the AI",
  notes: "facts",
};

/** An attribute in the panel's words; a model's own `ai_instructions` are its instructions for the AI. */
export const attributeLabel = (attribute: string, subjectKind?: string): string =>
  attribute === "ai_instructions" && subjectKind === "model"
    ? "instructions for the AI"
    : (ATTRIBUTE_LABELS[attribute] ?? attribute.replace(/_/g, " "));

/** A fact's rationale as shown: a join stored where nothing computes says where it is measured. */
export const rationaleText = (rationale: string): string =>
  rationale.startsWith("Direction not checked: compute was not available")
    ? "Direction not measured yet. The Joins tab measures it."
    : rationale;

/** A result cell as shown: a period's start, which the query answers as midnight, is its date. */
export const periodText = (cell: string): string =>
  cell.replace(/^(\d{4}-\d{2}-\d{2})[ T]00:00:00(\.0+)?$/, "$1");

/** Questions to try, from the approved metrics: worded so that a metric named in the plural reads right too. */
export function exampleQuestions(metrics: { name: string; dimensions: string[] }[]): string[] {
  const [first, second] = metrics;
  const words = (name: string) => name.replace(/_/g, " ");
  const list = first ? [`Show ${words(first.name)}`] : [];
  if (first?.dimensions.length) list.push(`${words(first.name)} by ${words(first.dimensions[0])}`);
  if (second) list.push(`Show ${words(second.name)}`);
  return list;
}

/**
 * A fact's value as a person reads it: a role by its label, data rules as words, facts as their count and newest
 * text, anything else as text.
 */
export const displayValue = (attribute: string, value: unknown): string => {
  if (attribute === "checks") return describeRules(value);
  if (attribute === "notes") return notesText(value);
  if (attribute === "role") {
    const option = ROLE_OPTIONS.find((o) => o.value === value);
    if (option) return option.label;
  }
  // A metric's formula is stored as {sql}; show the SQL, not the wrapper.
  const sql = (value as { sql?: unknown } | null)?.sql;
  if (typeof sql === "string") return sql;
  return valueText(value);
};

export const chipState = (status: SemanticFactStatus): "accepted" | "pending" | "stale" | null => {
  if (status === "proposed" || status === "reviewed") return "pending";
  return status === "accepted" || status === "stale" ? status : null;
};

/** Whether a fact, join or metric still needs a person: proposed or stale. */
export const needsReview = (of: { status: SemanticFactStatus } | undefined): boolean =>
  !!of && ["pending", "stale"].includes(chipState(of.status) ?? "");

export const SOURCES: Record<SemanticSourceKind, { label: string; icon: string }> = {
  human: { label: "Person", icon: "fa-solid fa-user" },
  ai: { label: "AI", icon: "fa-solid fa-wand-magic-sparkles" },
  inferred: { label: "Rules", icon: "fa-solid fa-gears" },
  catalog: { label: "Catalog", icon: "fa-solid fa-database" },
  import: { label: "Import", icon: "fa-solid fa-file-import" },
  system: { label: "System", icon: "fa-solid fa-microchip" },
  other: { label: "Other", icon: "fa-solid fa-circle-question" },
};

export const valueText = (value: unknown): string => {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  if (Array.isArray(value)) return value.map(valueText).join(", ");
  return JSON.stringify(value);
};

export const factText = (fact: SemanticFact | undefined): string => valueText(fact?.value);

/**
 * Who stated a proposal a person sent: "Rules", or "AI" with its provider and model. A source stored with the
 * provider named twice (`ai:openai/openai/gpt-x`) reads with it once.
 */
export const statedBy = (source: string): string => {
  const [kind, rest] = [source.split(":", 1)[0], source.slice(source.indexOf(":") + 1)];
  if (kind === "inferred") return SOURCES.inferred.label;
  return kind === "ai" ? `${SOURCES.ai.label} ${rest.replace(/^([^/]+)\/\1\//, "$1/")}` : source;
};

/** One sentence on who stated a fact that is waiting for review, for a tooltip. */
export const sourceHint = (fact: SemanticFact): string => {
  const parts = [`Proposed by ${SOURCES[fact.source_kind].label.toLowerCase()}`];
  if (fact.confidence !== null) parts.push(`${Math.round(fact.confidence * 100)}% confident`);
  if (fact.rationale) parts.push(rationaleText(fact.rationale));
  return parts.join(" · ");
};

/** The words of a comma-separated list, each once. */
export const splitWords = (text: string): string[] => [
  ...new Set(
    text
      .split(",")
      .map((w) => w.trim())
      .filter(Boolean),
  ),
];

/** A table's own name: the last part of its key. */
export const shortName = (key: string): string => key.slice(key.lastIndexOf(".") + 1);

/**
 * The first table a query reads from outside the schema `schemaKey` (`catalog.schema`), else null. Keep as a flow reads
 * the tables of one schema only (core refuses the rest), so such a query cannot be kept.
 */
export function tableOutsideSchema(tables: string[] | undefined, schemaKey: string): string | null {
  return (tables ?? []).find((key) => !key.startsWith(`${schemaKey}.`)) ?? null;
}

/** Say that data rules were stored without their check (core marks the fact's rationale); nothing otherwise. */
export function noteUncheckedRules(facts: SemanticFact[]) {
  const unchecked = facts.some(
    (f) => f.attribute === "checks" && f.rationale?.startsWith("Not checked"),
  );
  if (unchecked)
    ElMessage.warning("Saved, but the rule could not be checked now. It is judged when it runs.");
  return unchecked;
}

/** Say that a stored proposal waits for a person; nothing when all of it was accepted at once. */
export function notePending(facts: SemanticFact[], text = "Proposed. It waits in the Review tab.") {
  const waits = facts.some((f) => f.status !== "accepted");
  if (waits) ElMessage.info(text);
  return waits;
}

/** A type short enough for the grid: the name, plus the time zone of a zoned datetime itself. */
export function shortDtype(dtype: string): string {
  const full = dtype.trim();
  if (full.length <= 16 || !full.includes("(")) return full;
  const base = full.slice(0, full.indexOf("("));
  const zone = base === "Datetime" ? /time_zone='([^']+)'/.exec(full)?.[1] : undefined;
  return zone ? `${base} · ${zone}` : base;
}
