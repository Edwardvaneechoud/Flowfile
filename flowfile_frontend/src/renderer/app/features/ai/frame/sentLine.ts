// What an AI request sent to the model, in one line, from core's one shape of it.
import { plural } from "../../../utils/text";

/** How much of the data went: only the person's words, names and types, or values too. */
export type SentLevel = "nothing" | "structure" | "values";

export interface SentSourceSummary {
  name: string;
  kind: "table" | "file" | "flow" | "node" | "namespace" | "schedule" | "artifact" | "dashboard";
  columns: number;
  rows_sampled: number;
  columns_kept_back: number;
}

/** The semantic model's approved facts a request used. */
export interface SentFacts {
  descriptions?: number;
  roles?: number;
  /** Each join by name, or by the two tables it joins. */
  joins?: (string | string[])[];
  metrics?: string[];
  instructions?: number;
  other_names?: number;
  /** Facts left out because they name a column kept back; absent when none were. */
  kept_back?: number;
}

/** What was sent, as core's record keeps it (`ai/record.py`'s `Sent`). */
export interface Sent {
  level: SentLevel;
  sources: SentSourceSummary[];
  facts: SentFacts;
  calls: string[];
  /** The values went to the on-device model and stayed on this computer; absent in older records. */
  on_device?: boolean;
}

const named = (word: string, names: (string | string[])[] | undefined): string | null => {
  if (!names || names.length === 0) return null;
  const shown = names.map((name) => (Array.isArray(name) ? name.join(" to ") : name));
  return `the ${names.length === 1 ? word : `${word}s`} ${shown.join(", ")}`;
};

const counted = (n: number | undefined, word: string): string | null =>
  n ? plural(n, word) : null;

function factsText(facts: SentFacts): string | null {
  const parts = [
    named("metric", facts.metrics),
    named("join", facts.joins),
    counted(facts.descriptions, "description"),
    counted(facts.roles, "column role"),
    counted(facts.instructions, "instruction"),
    counted(facts.other_names, "other name"),
  ].filter((part): part is string => part !== null);
  return parts.length > 0 ? `approved facts sent: ${parts.join(", ")}` : null;
}

/** The parts of the line, each in lower case: what went, columns and facts kept back, the facts used. */
export function sentParts(sent: Sent): string[] {
  const parts: string[] = [];
  const facts = factsText(sent.facts ?? {});
  const keptFacts = sent.facts?.kept_back ?? 0;
  const sampled = sent.sources.reduce((n, s) => n + (s.rows_sampled || 0), 0);
  if (sent.level === "nothing") parts.push("nothing about your data was sent");
  // Approved facts go whatever the switch says, and a fact can hold a value.
  else if (sent.level === "structure")
    parts.push(
      facts
        ? "names and types sent, values only in approved facts"
        : "names and types sent, no values",
    );
  else if (sent.on_device) parts.push("on-device model, nothing left this computer");
  else if (sampled > 0) parts.push(`names, types and ${plural(sampled, "sample row")} sent`);
  else parts.push("names, types and values sent");
  const kept = sent.sources.reduce((n, s) => n + (s.columns_kept_back || 0), 0);
  if (kept > 0) parts.push(`${plural(kept, "column")} kept back`);
  if (keptFacts > 0) parts.push(`${plural(keptFacts, "fact")} kept back`);
  if (facts) parts.push(facts);
  return parts;
}

const KIND_WORDS: Record<string, string> = {
  table: "table",
  file: "file",
  flow: "flow",
  node: "node",
  namespace: "schema",
  schedule: "schedule",
  artifact: "model",
  dashboard: "dashboard",
};

const andList = (items: string[]): string =>
  items.length > 1 ? `${items.slice(0, -1).join(", ")} and ${items[items.length - 1]}` : items[0];

/** "the table sales and the flow Daily sync": each source by kind and name; null when none has a name. */
function sourcesText(sources: SentSourceSummary[]): string | null {
  const byKind = new Map<string, string[]>();
  for (const source of sources) {
    if (!source.name) continue;
    const names = byKind.get(source.kind) ?? [];
    if (!names.includes(source.name)) names.push(source.name);
    byKind.set(source.kind, names);
  }
  const groups = Array.from(byKind, ([kind, names]) => {
    const word = KIND_WORDS[kind];
    if (!word) return andList(names);
    return `the ${names.length === 1 ? word : `${word}s`} ${andList(names)}`;
  });
  return groups.length > 0 ? andList(groups) : null;
}

/** "The table sales: names and types sent, no values · 1 column kept back · …", capitalised. */
export function sentLine(sent: Sent): string {
  const parts = sentParts(sent).join(" · ");
  const named = sent.level === "nothing" ? null : sourcesText(sent.sources);
  const line = named ? `${named}: ${parts}` : parts;
  return line.charAt(0).toUpperCase() + line.slice(1);
}

/** The kit's `Sent`, when a value has its shape. */
export const isSent = (value: unknown): value is Sent =>
  typeof value === "object" &&
  value !== null &&
  typeof (value as { level?: unknown }).level === "string" &&
  Array.isArray((value as { sources?: unknown }).sources);
