// A staged change in words: its steps named as the canvas shows them, and what an accept applied.
import type { AcceptDiffResponse } from "../../services/aiDiffClient";
import { plural } from "../../utils/text";
import { opCount, type GraphDiffPayload, type StagedConnection } from "./aiDiffTypes";

/** A step as the canvas shows it: its type's name and the description above it. */
export interface StepName {
  type: string;
  name: string | null;
}

/** "Group by (By segment: sum(amount))", or `fallback` when the canvas does not show the step. */
export function stepText(step: StepName | null, fallback: string): string {
  if (!step) return fallback;
  return step.name ? `${step.type} (${step.name})` : step.type;
}

// "input-1" is the second input; the first input and output need no mention.
const handleNumber = (handle: string | undefined, side: "input" | "output"): number | null => {
  const match = new RegExp(`^${side}-(\\d+)$`).exec(handle ?? "");
  const index = match ? Number(match[1]) : 0;
  return index > 0 ? index + 1 : null;
};

const APP_SUMMARY =
  /^(?:(?:Adds|Changes|Removes) \d+ steps?: .*|Changes how the steps are connected\.)(?:\n|$)/;

type DiffWords = Pick<
  GraphDiffPayload,
  "rationale" | "summary" | "stopped_early" | "app_note" | "model_note"
>;

/**
 * What a change says beside its steps, which the card shows as rows: why the run stopped early, what the
 * app did with the reply, and the model's own words, marked as the model's. Empty when there is nothing
 * more to say. A change without these fields (an older core, or one no agent staged) is read from its
 * rationale: a first line that lists the steps is left out, any other text stays whole.
 */
export function besideTheSteps(diff: DiffWords): string {
  const { summary, stopped_early, app_note, model_note } = diff;
  if (summary || stopped_early || app_note || model_note) {
    const note = model_note ? `The model's note: ${model_note}` : "";
    return [stopped_early, app_note, note].filter(Boolean).join("\n").trim();
  }
  return (diff.rationale ?? "").trim().replace(APP_SUMMARY, "").trim();
}

/** The description core gives the undo step of an accepted diff (`ai/diff.py::_apply_checked`): the app's
 * summary, else the first line of its rationale. */
export const historyLabelOf = (diff: GraphDiffPayload): string => {
  const said = (diff.summary || diff.rationale || "").trim().split("\n")[0].trim();
  return said ? `AI diff: ${said}` : `AI diff (${opCount(diff)} ops)`;
};

export interface WireRow {
  text: string;
  change: "rewired" | "connected" | "disconnected";
}

type End = { node_id?: number; connection_class?: string } | undefined;

/**
 * The connections a change adds and removes, read from the step they go into: "Join (left join on sku)
 * now reads from Filter instead of Read data (orders.csv)". A connection that only goes because one of
 * its steps is removed is left to that step's own row.
 */
export function wireRows(
  added: StagedConnection[],
  removed: StagedConnection[],
  removedSteps: number[],
  nameOf: (nodeId: number) => string,
): WireRow[] {
  const name = (end: End): string =>
    typeof end?.node_id === "number" ? nameOf(end.node_id) : "an unknown step";
  const from = ({ connection }: StagedConnection): string => {
    const n = handleNumber(connection.output_connection?.connection_class, "output");
    return n === null
      ? name(connection.output_connection)
      : `${name(connection.output_connection)}, output ${n}`;
  };
  const inputOf = ({ connection }: StagedConnection): string =>
    `${connection.input_connection?.node_id}:${connection.input_connection?.connection_class ?? "input-0"}`;
  const asInput = ({ connection }: StagedConnection): string => {
    const n = handleNumber(connection.input_connection?.connection_class, "input");
    return n === null ? "" : ` as input ${n}`;
  };
  const gone = [...removed];
  const rows: WireRow[] = added.map((wire) => {
    const step = name(wire.connection.input_connection);
    const at = gone.findIndex((old) => inputOf(old) === inputOf(wire));
    if (at < 0) {
      return { change: "connected", text: `${step} now reads from ${from(wire)}${asInput(wire)}` };
    }
    const [old] = gone.splice(at, 1);
    return {
      change: "rewired",
      text: `${step} now reads from ${from(wire)} instead of ${from(old)}${asInput(wire)}`,
    };
  });
  const isRemoved = (end: End): boolean =>
    typeof end?.node_id === "number" && removedSteps.includes(end.node_id);
  for (const wire of gone) {
    const { input_connection: into, output_connection: out } = wire.connection;
    if (isRemoved(into) || isRemoved(out)) continue;
    rows.push({ change: "disconnected", text: `${name(into)} no longer reads from ${from(wire)}` });
  }
  return rows;
}

/** What an accept applied: "1 step changed", "1 step removed, 1 connection added". */
export function appliedText(result: AcceptDiffResponse): string {
  const parts: [number, string, string][] = [
    [result.applied_node_ids.length, "step", "added"],
    [result.modified_node_ids?.length ?? 0, "step", "changed"],
    [result.removed_node_ids.length, "step", "removed"],
    [result.applied_connection_count, "connection", "added"],
    [result.removed_connection_count, "connection", "removed"],
  ];
  const said = parts.filter(([n]) => n > 0).map(([n, noun, verb]) => `${plural(n, noun)} ${verb}`);
  return said.length > 0 ? said.join(", ") : "nothing changed";
}
