// Core's resource URIs (flowfile_core/search/resources.py), built and read on this side.
import type { SearchKind } from "../../types/search.types";

const SCHEME = "flowfile://";

// The path before the id, per kind; a column is `catalog/tables/{table_id}/columns/{name}`.
const PATHS: Record<Exclude<SearchKind, "column">, string> = {
  namespace: "catalog/namespaces",
  table: "catalog/tables",
  flow: "catalog/flows",
  schedule: "catalog/schedules",
  notebook: "catalog/notebooks",
  visualization: "catalog/visualizations",
  dashboard: "catalog/dashboards",
  artifact: "catalog/artifacts",
  kernel: "kernels",
  custom_node: "custom-nodes",
};

export type ResourceRef =
  | { kind: Exclude<SearchKind, "column">; id: string }
  | { kind: "column"; tableId: string; name: string };

/** The URI of one item, as core mints it. */
export function resourceUri(kind: Exclude<SearchKind, "column">, id: number | string): string {
  return `${SCHEME}${PATHS[kind]}/${encodeURIComponent(String(id))}`;
}

const decoded = (segment: string): string | null => {
  try {
    return decodeURIComponent(segment);
  } catch {
    return null;
  }
};

/** What a `flowfile://` URI names, or null when it is not one core mints. */
export function parseResourceUri(uri: string): ResourceRef | null {
  if (!uri.startsWith(SCHEME)) return null;
  const path = uri.slice(SCHEME.length);
  const column = /^catalog\/tables\/([^/]+)\/columns\/([^/]+)$/.exec(path);
  if (column) {
    const tableId = decoded(column[1]);
    const name = decoded(column[2]);
    return tableId && name ? { kind: "column", tableId, name } : null;
  }
  for (const [kind, prefix] of Object.entries(PATHS) as [Exclude<SearchKind, "column">, string][]) {
    if (!path.startsWith(`${prefix}/`)) continue;
    const rest = path.slice(prefix.length + 1);
    if (!rest || rest.includes("/")) return null;
    const id = decoded(rest);
    return id ? { kind, id } : null;
  }
  return null;
}
