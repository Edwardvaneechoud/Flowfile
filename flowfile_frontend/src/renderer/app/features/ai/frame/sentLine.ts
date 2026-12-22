// What an AI request was given, from core's one shape of it: the pills under a reply and a few words.
import { plural } from "../../../utils/text";

/** How much of the data went: only the person's words, names and types, or values too. */
export type SentLevel = "nothing" | "structure" | "values";

export type SentKind =
  | "table"
  | "file"
  | "flow"
  | "node"
  | "namespace"
  | "schedule"
  | "artifact"
  | "dashboard";

export interface SentSourceSummary {
  name: string;
  kind: SentKind;
  columns: number;
  rows_sampled: number;
  columns_kept_back: number;
  /** The flow open in the Designer. */
  open?: boolean;
  /** A table the assistant chose itself. */
  chosen?: boolean;
  /** On the assistant's menu of tables. */
  offered?: boolean;
  /** On that menu from where it looked first. */
  near?: boolean;
  /** The item's row count went. */
  row_count?: boolean;
  /** The columns an answer used, read from its code. */
  used?: string[];
  /** A failed step's error text went whole. */
  error?: boolean;
  /** A catalog table's id, on a table the chat listed from the catalog or read from the page; a
   * registered flow's id on a flow the catalog listed. */
  id?: number;
  /** A table the chat was given as one it was about, drawn as a pill also when the catalog listed it
   * (`offered`); a reply's own only when `named` or `chosen`. */
  followed?: boolean;
  /** A `followed` table the reply names by its full name. */
  named?: boolean;
  /** A virtual table, which a written reply can describe and an answer card says it cannot read. */
  virtual?: boolean;
}

/** The facts about the data a request used: a table's description and what its semantic model holds. */
export interface SentFacts {
  descriptions?: number;
  roles?: number;
  /** Each join by name, or by the two tables it joins. */
  joins?: (string | string[])[];
  metrics?: string[];
  instructions?: number;
  other_names?: number;
  /** A table's or a column's own facts; absent when none went. */
  notes?: number;
  /** The person's own answers judged right, sent as worked examples. */
  examples?: number;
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
  /** Earlier turns of the conversation sent; absent when none. */
  turns?: number;
  /** Page items left out as not found or not the person's; absent when none. */
  left_out?: number;
  /** Where the assistant looked first for tables; absent when it did not look near the page. */
  looked_first?: { kind: string; name: string } | null;
}

/** Each kind's icon, the same on a chip above the box and on a pill under a reply. */
export const KIND_ICONS: Record<SentKind, string> = {
  table: "fa-table",
  file: "fa-file-lines",
  flow: "fa-diagram-project",
  node: "fa-circle-nodes",
  namespace: "fa-folder",
  schedule: "fa-clock",
  artifact: "fa-cube",
  dashboard: "fa-chart-column",
};

export const iconOf = (kind: string): string => KIND_ICONS[kind as SentKind] ?? "fa-circle";

/** At most this many column pills follow a table's pill, then "+N more". */
export const MAX_COLUMN_PILLS = 6;

export interface SentPill {
  key: string;
  label: string;
  title: string;
  icon: string;
  /** "chosen" for a table the assistant chose itself. */
  mark: string | null;
  columns: string[];
  /** Columns used beyond those shown. */
  more: number;
}

export interface SentShown {
  pills: SentPill[];
  /** What of them went, and what went without a pill: "Names and types · 1 column kept back". */
  words: string;
  /** For tables the assistant chose: how many it looked at, where first, which it chose; else "". */
  looked: string;
}

const NOTHING = "Nothing from the page";

// Where the assistant looked first, by core's kind.
const LOOKED_FIRST: Record<string, string> = {
  flow: "this flow's first",
  schema: "this schema's first",
  catalog: "this catalog's first",
  dashboard: "this dashboard's first",
};

const andList = (items: string[]): string =>
  items.length > 1 ? `${items.slice(0, -1).join(", ")} and ${items[items.length - 1]}` : items[0];

// Where a kind's full name is cut for its short one: a table's or schema's path, a file's folders.
const SHORTENED: Partial<Record<string, RegExp>> = { table: /\./, namespace: /\./, file: /[\\/]/ };

const shortOf = (kind: string, name: string): string => {
  const split = SHORTENED[kind];
  return split ? name.split(split).pop() || name : name;
};

/**
 * The name a chip, a follow chip or a pill shows for an item: a table's or schema's last part and a
 * file's own name, else the name as it is; the full name where another of `names` (the items of that
 * kind in view) has the same short one. The full name goes on the hover.
 */
export function itemName(kind: string, name: string, names: string[] = []): string {
  const short = shortOf(kind, name);
  const sharing = new Set([name, ...names].filter((n) => shortOf(kind, n) === short));
  return sharing.size > 1 ? name : short;
}

const capitalised = (text: string): string => text.charAt(0).toUpperCase() + text.slice(1);

// A table the menu only offered is counted in the looked line, not drawn; one the chat was given is drawn.
const given = (sent: Sent): SentSourceSummary[] =>
  sent.sources.filter((s) => !(s.offered && !s.chosen && !s.followed));

const factCount = (facts: SentFacts): number =>
  (facts.descriptions ?? 0) +
  (facts.roles ?? 0) +
  (facts.instructions ?? 0) +
  (facts.other_names ?? 0) +
  (facts.notes ?? 0) +
  (facts.metrics?.length ?? 0) +
  (facts.joins?.length ?? 0);

function amount(sent: Sent, sources: SentSourceSummary[]): string | null {
  if (sent.level === "nothing") return null;
  if (sent.level === "structure") return "names and types";
  const sampled = sources.reduce((n, s) => n + (s.rows_sampled || 0), 0);
  // with no row, what went of a flow beyond names and types is what is typed into its steps
  const flowLike = sources.some((s) => s.kind === "flow" || s.kind === "node");
  const settings = sources.some((s) => s.error)
    ? "names, types, settings and the error"
    : "names, types and settings";
  const values =
    sampled > 0
      ? `names, types and ${plural(sampled, "sample row")}`
      : flowLike
        ? settings
        : sources.some((s) => s.row_count)
          ? "names, types and row count"
          : "names, types and values";
  return sent.on_device ? `${values}, kept on this computer` : values;
}

function words(sent: Sent, sources: SentSourceSummary[]): string {
  const facts = sent.facts ?? {};
  // a menu nothing was chosen from still went without its kept-back columns
  const counted = sources.length > 0 ? sources : sent.sources;
  const kept = counted.reduce((n, s) => n + (s.columns_kept_back || 0), 0);
  const parts = [
    amount(sent, sources) ?? (sources.length === 0 ? NOTHING : null),
    kept > 0 ? `${plural(kept, "column")} kept back` : null,
    factCount(facts) > 0 ? `${plural(factCount(facts), "fact")} from the catalog` : null,
    facts.kept_back ? `${plural(facts.kept_back, "fact")} kept back` : null,
    facts.examples ? `${plural(facts.examples, "checked answer")} as examples` : null,
    sent.left_out ? `${plural(sent.left_out, "item")} left out` : null,
    sent.turns ? "with the chat so far" : null,
  ].filter((part): part is string => part !== null);
  return capitalised(parts.join(" · "));
}

function looked(sent: Sent): string {
  const offered = sent.sources.filter((s) => s.offered);
  if (offered.length === 0) return "";
  const first = LOOKED_FIRST[sent.looked_first?.kind ?? ""];
  const picked = sent.sources.filter((s) => s.chosen);
  const pickedNames = picked.map((s) => s.name);
  const chosen = picked.map((s) => itemName(s.kind, s.name, pickedNames));
  const where = first ? `, ${first}` : "";
  // the catalog's menu holds tables and, since it lists them, registered flows
  const flows = offered.filter((s) => s.kind === "flow").length;
  const tables = offered.length - flows;
  const counted = [tables ? plural(tables, "table") : "", flows ? plural(flows, "flow") : ""];
  const looked = `Looked at ${counted.filter(Boolean).join(" and ")}${where}`;
  return chosen.length > 0 ? `${looked}; chose ${andList(chosen)}.` : `${looked}.`;
}

function pills(sources: SentSourceSummary[]): SentPill[] {
  const out: SentPill[] = [];
  const seen = new Set<string>();
  const nodes = sources.filter((s) => s.kind === "node");
  const namesOf = (kind: string): string[] =>
    sources.filter((s) => s.kind === kind).map((s) => s.name);
  for (const s of sources) {
    const key = `${s.kind}:${s.name}`;
    if (s.kind === "node" || seen.has(key)) continue;
    seen.add(key);
    const label =
      s.kind === "flow" && s.open ? "This flow" : itemName(s.kind, s.name, namesOf(s.kind));
    const used = s.used ?? [];
    out.push({
      key,
      label,
      title: s.name,
      icon: iconOf(s.kind),
      mark: s.chosen ? "chosen" : null,
      columns: used.slice(0, MAX_COLUMN_PILLS),
      more: Math.max(used.length - MAX_COLUMN_PILLS, 0),
    });
  }
  if (nodes.length > 0) {
    // counted, not grouped by name: two Filter nodes are "2 nodes", as the chip says
    out.splice(out.findIndex((p) => p.label === "This flow") + 1, 0, {
      key: "nodes",
      label: nodes.length === 1 ? nodes[0].name : plural(nodes.length, "node"),
      title: nodes.map((n) => n.name).join(", "),
      icon: KIND_ICONS.node,
      mark: null,
      columns: [],
      more: 0,
    });
  }
  return out;
}

/** The pills a reply shows for what it was given, the words on what of them went, and the looked line. */
export function sentPills(sent: Sent): SentShown {
  const sources = given(sent);
  return { pills: pills(sources), words: words(sent, sources), looked: looked(sent) };
}

/** The kit's `Sent`, when a value has its shape. */
export const isSent = (value: unknown): value is Sent =>
  typeof value === "object" &&
  value !== null &&
  typeof (value as { level?: unknown }).level === "string" &&
  Array.isArray((value as { sources?: unknown }).sources);
