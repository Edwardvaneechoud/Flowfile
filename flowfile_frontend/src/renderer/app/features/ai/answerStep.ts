// The step whose rows answer a question about the data, of the steps a staged change added.
import type { GraphDiffPayload } from "./aiDiffTypes";

/**
 * Of the steps the change added, the one no other added step reads from, the last added when several
 * are. Its id is the one the accept answered with, which keeps the order of the additions (core moves an
 * addition whose id was taken since staging). Null when the change or the accept's answer does not tell.
 */
export function answerStep(diff: unknown, applied: number[] | undefined): number | null {
  if (!diff || typeof diff !== "object" || !applied) return null;
  const { additions, connections_added } = diff as Partial<GraphDiffPayload>;
  if (!Array.isArray(additions) || !additions.length || additions.length !== applied.length) {
    return null;
  }
  const added = additions.map((add) => Number(add.settings?.node_id));
  if (!added.every(Number.isFinite)) return null;
  const addedIds = new Set(added);
  const read = new Set<number>();
  for (const add of additions) {
    const context = add.insertion_context;
    for (const id of [...(context?.upstream_node_ids ?? []), context?.right_input_node_id]) {
      if (typeof id === "number") read.add(id);
    }
  }
  for (const { connection } of connections_added ?? []) {
    const from = connection?.output_connection?.node_id;
    const into = connection?.input_connection?.node_id;
    if (typeof from === "number" && typeof into === "number" && addedIds.has(into)) read.add(from);
  }
  for (let i = added.length - 1; i >= 0; i -= 1) if (!read.has(added[i])) return applied[i];
  return null;
}
