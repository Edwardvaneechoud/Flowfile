// The tables and registered flows a chat reply named from the catalog, as the rows under it offer them.
import { itemName, type Sent } from "./frame/sentLine";

/** At most this many tables get a row under a reply. */
export const MAX_CATALOG_TABLES = 6;

/** Whether "Add to next question" adds the table, it is in the sources row already, or the row is full. */
export type CatalogTableState = "add" | "added" | "full";

export interface CatalogTableRow {
  id: number;
  /** The table's full name, for the hover and the chip it becomes. */
  name: string;
  /** Its short name, as a pill shows it. */
  label: string;
  state: CatalogTableState;
  /** A virtual table, which the row says: a written reply can describe it, an answer card cannot read it. */
  virtual: boolean;
}

/**
 * The tables a reply chose that carry a catalog id, each once, at most six, with what adding each
 * would do: `inRow` are the table ids in the sources row, `rowFull` whether it holds all it may.
 */
export function catalogTables(
  sent: Sent | null | undefined,
  inRow: number[],
  rowFull: boolean,
): CatalogTableRow[] {
  const chosen: { id: number; name: string; virtual: boolean }[] = [];
  for (const source of sent?.sources ?? []) {
    const id = source.id;
    if (source.kind !== "table" || !source.chosen || typeof id !== "number") continue;
    if (chosen.some((t) => t.id === id)) continue;
    chosen.push({ id, name: source.name, virtual: source.virtual === true });
  }
  const shown = chosen.slice(0, MAX_CATALOG_TABLES);
  const names = shown.map((t) => t.name);
  return shown.map(({ id, name, virtual }) => ({
    id,
    name,
    label: itemName("table", name, names),
    state: inRow.includes(id) ? "added" : rowFull ? "full" : "add",
    virtual,
  }));
}

export interface CatalogFlowRow {
  /** The flow's registration id, which its catalog page opens by. */
  id: number;
  name: string;
}

/** The registered flows a reply named from the catalog, each once, at most six. */
export function catalogFlows(sent: Sent | null | undefined): CatalogFlowRow[] {
  const chosen: CatalogFlowRow[] = [];
  for (const source of sent?.sources ?? []) {
    const id = source.id;
    if (source.kind !== "flow" || !source.chosen || typeof id !== "number" || id <= 0) continue;
    if (!chosen.some((f) => f.id === id)) chosen.push({ id, name: source.name });
  }
  return chosen.slice(0, MAX_CATALOG_TABLES);
}

/**
 * The tables the dashboard builder opens with from a reply: this install's tables of the sources
 * row, then those the reply was about (chosen, named, followed or given it, never a catalog menu
 * entry it only looked through), then `trail`, the tables the conversation before it was about;
 * positive ids only, each once, at most `max`.
 */
export function dashboardTables(
  sent: Sent | null | undefined,
  inRow: number[],
  max: number,
  trail: number[] = [],
): number[] {
  const replied: number[] = [];
  for (const source of sent?.sources ?? []) {
    if (source.kind !== "table" || typeof source.id !== "number") continue;
    if (source.offered && !source.chosen && !source.followed) continue;
    replied.push(source.id);
  }
  const ids: number[] = [];
  for (const id of [...inRow, ...replied, ...trail]) {
    if (Number.isInteger(id) && id > 0 && !ids.includes(id)) ids.push(id);
  }
  return ids.slice(0, max);
}

const MIN_DRAFTED_PROMPT_CHARS = 20;
const PROMPT_FENCE_LANGS = new Set(["", "text", "txt", "prompt", "markdown", "md"]);
// A line that starts a block of its own, so it never continues a quote's paragraph.
const BLOCK_START = /^(?:#{1,6}\s|[-*+]\s|\d+[.)]\s|-{3,}$|\*{3,}$|_{3,}$)/;

/**
 * The prompt handed to the Dashboard AI Builder from a reply: a prompt the assistant drafted in a
 * markdown blockquote (`> ...`) or plain/text fenced block (` ``` `, ` ```text `, ` ```prompt `),
 * else `fallbackQuestion` (the user's own message). Code fences such as Python or SQL are ignored.
 */
export function dashboardPrompt(
  replyContent: string | null | undefined,
  fallbackQuestion: string,
): string {
  const text = (replyContent ?? "").trim();
  if (!text) return fallbackQuestion;

  const quotes: string[] = [];
  const fenced: string[] = [];
  let quoteLines: string[] = [];
  let fenceLang: string | null = null;
  let fenceLines: string[] = [];

  const flushQuote = (): void => {
    if (quoteLines.length === 0) return;
    quotes.push(quoteLines.join("\n").trim());
    quoteLines = [];
  };

  for (const line of text.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (fenceLang !== null) {
      if (trimmed.startsWith("```")) {
        if (PROMPT_FENCE_LANGS.has(fenceLang)) {
          const body = fenceLines.join("\n").trim();
          if (body.length >= MIN_DRAFTED_PROMPT_CHARS) fenced.push(body);
        }
        fenceLang = null;
        fenceLines = [];
      } else {
        fenceLines.push(line);
      }
      continue;
    }
    if (trimmed.startsWith("```")) {
      flushQuote();
      fenceLang = trimmed.slice(3).trim().split(/\s+/)[0]?.toLowerCase() ?? "";
      fenceLines = [];
      continue;
    }
    const quoteMatch = /^\s*>\s?(.*)$/.exec(line);
    const quoteOpen = quoteLines.length > 0 && quoteLines[quoteLines.length - 1].trim() !== "";
    if (quoteMatch) {
      quoteLines.push(quoteMatch[1]);
    } else if (quoteOpen && trimmed !== "" && !BLOCK_START.test(trimmed)) {
      // a wrapped line of the quote's paragraph, which Markdown draws inside the quote too
      quoteLines.push(trimmed);
    } else {
      flushQuote();
    }
  }
  flushQuote();

  const bestQuote = quotes
    .filter((q) => q.length >= MIN_DRAFTED_PROMPT_CHARS && !/^\[![A-Z]+\]/.test(q))
    .sort((a, b) => b.length - a.length)[0];
  if (bestQuote) return bestQuote;

  if (fenced.length > 0) {
    return fenced.sort((a, b) => b.length - a.length)[0];
  }

  return fallbackQuestion;
}

const NEW_FLOW_OFFER_RE = /\bbuild\s+(?:this|it)\s+as\s+a\s+new\s+flow\b/i;

/** Whether a no-flow chat reply offers to build the described steps as a new flow. */
export function offersNewFlow(replyContent: string | null | undefined): boolean {
  return NEW_FLOW_OFFER_RE.test(replyContent ?? "");
}
