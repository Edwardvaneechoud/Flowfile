// What a staged step does to its columns, in the words the review rows show.
import { plural } from "../../utils/text";
import type { GraphDiffPayload, StagedAddition, StagedSchemaColumn } from "./aiDiffTypes";

export interface RetypedColumn {
  name: string;
  from: string | null;
  to: string | null;
}

/** The columns a step adds, drops and retypes, and how many it leaves as they were. */
export interface ColumnChange {
  added: StagedSchemaColumn[];
  removed: StagedSchemaColumn[];
  retyped: RetypedColumn[];
  unchanged: number;
}

export type BadgeTone = "neutral" | "add" | "remove" | "change";

export interface StepBadge {
  text: string;
  tone: BadgeTone;
}

/** Columns compared by name: order is not a change, a new type is. */
export function columnChange(
  before: StagedSchemaColumn[],
  after: StagedSchemaColumn[],
): ColumnChange {
  const earlier = new Map(before.map((col) => [col.name, col]));
  const later = new Set(after.map((col) => col.name));
  const change: ColumnChange = { added: [], removed: [], retyped: [], unchanged: 0 };
  for (const col of after) {
    const was = earlier.get(col.name);
    if (!was) change.added.push(col);
    else if (was.data_type !== col.data_type) {
      change.retyped.push({ name: col.name, from: was.data_type, to: col.data_type });
    } else change.unchanged += 1;
  }
  change.removed = before.filter((col) => !later.has(col.name));
  return change;
}

export const hasChange = (change: ColumnChange): boolean =>
  change.added.length + change.removed.length + change.retyped.length > 0;

/**
 * The badge on a step's row: "+8 columns", "−2 columns", "Same columns", or the plain count
 * when the step's input columns are not known. Null when no output was predicted.
 */
export function columnBadge(
  before: StagedSchemaColumn[] | null,
  after: StagedSchemaColumn[] | null,
): StepBadge | null {
  if (!after || after.length === 0) return null;
  if (!before) return { text: plural(after.length, "column"), tone: "neutral" };
  const change = columnChange(before, after);
  const added = change.added.length;
  const removed = change.removed.length;
  const retyped = change.retyped.length;
  if (added + removed + retyped === 0) return { text: "Same columns", tone: "neutral" };
  if (removed + retyped === 0) return { text: `+${plural(added, "column")}`, tone: "add" };
  if (added + retyped === 0) return { text: `−${plural(removed, "column")}`, tone: "remove" };
  if (added + removed === 0)
    return { text: `${plural(retyped, "column")} retyped`, tone: "change" };
  const parts: string[] = [];
  if (added > 0) parts.push(`+${added}`);
  if (removed > 0) parts.push(`−${removed}`);
  if (retyped > 0) parts.push(`${retyped} retyped`);
  return { text: retyped > 0 ? parts.join(", ") : `${parts.join(", ")} columns`, tone: "change" };
}

/** "24 columns, all String", or the plain count when the types differ or are unknown. */
export function typeSummary(columns: StagedSchemaColumn[]): string {
  const count = plural(columns.length, "column");
  const types = new Set(columns.map((col) => col.data_type));
  const only = types.size === 1 ? columns[0]?.data_type : null;
  return only && columns.length > 1 ? `${count}, all ${only}` : count;
}

/** "Date, Store Number and 22 more": the first `limit` names, then how many follow. */
export function namesPreview(columns: StagedSchemaColumn[], limit = 8): string {
  const shown = columns.slice(0, limit).map((col) => col.name);
  const rest = columns.length - shown.length;
  if (rest > 0) return `${shown.join(", ")} and ${rest} more`;
  return shown.join(", ");
}

/**
 * The columns an added step reads, when the change itself says so: its one input is another
 * step of the change. A step fed by the canvas, or by more than one input, gives null.
 */
export function inputSchemaOf(
  diff: GraphDiffPayload,
  addition: StagedAddition,
): StagedSchemaColumn[] | null {
  const context = addition.insertion_context;
  if (context.upstream_node_ids.length !== 1 || context.right_input_node_id !== null) return null;
  const inputId = context.upstream_node_ids[0];
  const changed = diff.modifications.find((mod) => mod.node_id === inputId);
  if (changed?.predicted_output_schema) return changed.predicted_output_schema;
  const added = diff.additions.find((add) => add.settings?.node_id === inputId);
  return added?.predicted_output_schema ?? null;
}

/** The header's count: "3 new steps, 1 step changed, 1 connection removed". */
export function summaryText(diff: GraphDiffPayload): string {
  const parts: [number, string][] = [
    [diff.additions.length, plural(diff.additions.length, "new step")],
    [diff.modifications.length, `${plural(diff.modifications.length, "step")} changed`],
    [diff.connections_added.length, `${plural(diff.connections_added.length, "connection")} added`],
    [diff.deletions.length, `${plural(diff.deletions.length, "step")} removed`],
    [
      diff.connections_removed.length,
      `${plural(diff.connections_removed.length, "connection")} removed`,
    ],
  ];
  const said = parts.filter(([count]) => count > 0).map(([, words]) => words);
  return said.length > 0 ? said.join(", ") : "No operations";
}
