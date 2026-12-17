// Input ports in handle order, named the same in the preview, Test selector and Code dock.
import type { SampleTable } from "./sampleData";

export interface InputPort {
  /** Zero-based handle index; `inputs[index]` in process(). */
  index: number;
  /** The configured label, trimmed; empty when none was given. */
  label: string;
  /** Short name shown on buttons: the label, numbered when repeated, else "Input i". */
  name: string;
  /** Name with its handle, for titles and screen readers: "Input 1: Customers". */
  fullName: string;
  rows: number;
  columns: number;
  hasData: boolean;
}

/** True once a sample table holds anything beyond the blank starter grid. */
export function hasSampleData(table: SampleTable | undefined): boolean {
  if (!table) return false;
  return (
    table.columns.length > 1 ||
    (table.columns.length === 1 && table.columns[0].name !== "column_1") ||
    table.rows.length > 1 ||
    table.rows.some((row) => Object.values(row).some((value) => value !== "" && value !== null))
  );
}

export function inputPorts(
  count: number,
  labels: readonly (string | null | undefined)[] | null | undefined,
  tables: readonly (SampleTable | undefined)[],
): InputPort[] {
  const size = Math.max(0, count);
  const trimmed = Array.from({ length: size }, (_, i) => (labels?.[i] ?? "").trim());
  const uses = new Map<string, number>();
  for (const label of trimmed) if (label) uses.set(label, (uses.get(label) ?? 0) + 1);
  return trimmed.map((label, index) => {
    const table = tables[index];
    const repeated = label !== "" && (uses.get(label) ?? 0) > 1;
    return {
      index,
      label,
      name: !label ? `Input ${index}` : repeated ? `${label} (${index})` : label,
      fullName: label ? `Input ${index}: ${label}` : `Input ${index}`,
      rows: table?.rows.length ?? 0,
      columns: table?.columns.length ?? 0,
      hasData: hasSampleData(table),
    };
  });
}

/** "No rows yet", or the table's size: "2 rows · 2 columns". */
export function portSummary(port: InputPort): string {
  if (!port.hasData) return "No rows yet";
  const rows = `${port.rows} ${port.rows === 1 ? "row" : "rows"}`;
  const columns = `${port.columns} ${port.columns === 1 ? "column" : "columns"}`;
  return `${rows} · ${columns}`;
}

/** The ports a reduction to `count` would remove that hold test data. */
export function populatedPortsBeyond(ports: readonly InputPort[], count: number): InputPort[] {
  return ports.slice(Math.max(0, count)).filter((port) => port.hasData);
}
