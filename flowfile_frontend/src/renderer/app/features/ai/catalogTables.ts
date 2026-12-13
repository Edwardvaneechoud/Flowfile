// The tables a chat reply named from the catalog, as the row under it offers them.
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
  const chosen: { id: number; name: string }[] = [];
  for (const source of sent?.sources ?? []) {
    const id = source.id;
    if (source.kind !== "table" || !source.chosen || typeof id !== "number") continue;
    if (chosen.some((t) => t.id === id)) continue;
    chosen.push({ id, name: source.name });
  }
  const shown = chosen.slice(0, MAX_CATALOG_TABLES);
  const names = shown.map((t) => t.name);
  return shown.map(({ id, name }) => ({
    id,
    name,
    label: itemName("table", name, names),
    state: inRow.includes(id) ? "added" : rowFull ? "full" : "add",
  }));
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
