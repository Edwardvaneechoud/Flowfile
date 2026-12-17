// A staged change in words: its steps named as the canvas shows them, and what an accept applied.
import type { AcceptDiffResponse } from "../../services/aiDiffClient";
import { plural } from "../../utils/text";
import type { StagedConnection } from "./aiDiffTypes";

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

/** "Read data (orders.csv) → Join (inner join on customer_id), input 2". */
export function connectionText(
  connection: StagedConnection,
  nameOf: (nodeId: number) => string,
): string {
  const from = connection.connection.output_connection;
  const to = connection.connection.input_connection;
  const side = (
    end: { node_id?: number; connection_class?: string } | undefined,
    kind: "input" | "output",
  ): string => {
    const name = typeof end?.node_id === "number" ? nameOf(end.node_id) : "an unknown step";
    const n = handleNumber(end?.connection_class, kind);
    return n === null ? name : `${name}, ${kind} ${n}`;
  };
  return `${side(from, "output")} → ${side(to, "input")}`;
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
