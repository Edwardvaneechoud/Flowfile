// What the assistant dock takes from the page it is on: a pure table by route name, read when
// Send is pressed. Each item shows as a removable chip; the server checks every one again.
import type { SearchKind } from "../../types/search.types";
import { ID_PATTERN, type CatalogSelectionKey } from "../../views/CatalogView/catalogLastLocation";
import { resourceUri } from "../search/resourceUri";

export type PageContextItem =
  | { kind: "flow"; key: string; label: string; flowId: number }
  | { kind: "nodes"; key: string; label: string; flowId: number; nodeIds: number[] }
  | { kind: "ref"; key: string; label: string; uri: string };

export interface PageState {
  routeName: string | null;
  query: Record<string, unknown>;
  params: Record<string, unknown>;
  /** The Designer's flow; -1 when none is open. */
  flowId: number;
  /** The canvas's selected nodes and the node open in its settings drawer. */
  nodes: { id: number; label: string | null }[];
}

type RefKind = Exclude<SearchKind, "column">;

// The words a chip shows until its check answers the item's name.
export const KIND_WORDS: Partial<Record<RefKind, string>> = {
  namespace: "namespace",
  table: "table",
  flow: "flow",
  schedule: "schedule",
  artifact: "model",
  dashboard: "dashboard",
};

// The catalog's query keys that name one item, in chip order (a run has no search kind).
const CATALOG_KEYS: ReadonlyArray<[CatalogSelectionKey, RefKind]> = [
  ["tableId", "table"],
  ["flowId", "flow"],
  ["namespaceId", "namespace"],
  ["semanticNamespaceId", "namespace"],
  ["scheduleId", "schedule"],
  ["artifactId", "artifact"],
];

const idOf = (value: unknown): string | null =>
  typeof value === "string" && ID_PATTERN.test(value) ? value : null;

const refItem = (kind: RefKind, id: string): PageContextItem => {
  const uri = resourceUri(kind, id);
  return { kind: "ref", key: uri, label: `${KIND_WORDS[kind] ?? kind} ${id}`, uri };
};

const designer = (page: PageState): PageContextItem[] => {
  if (page.flowId <= 0) return [];
  const items: PageContextItem[] = [
    { kind: "flow", key: `flow:${page.flowId}`, label: "This flow", flowId: page.flowId },
  ];
  const nodes = page.nodes.filter((n, i) => page.nodes.findIndex((m) => m.id === n.id) === i);
  if (nodes.length > 0) {
    const nodeIds = nodes.map((n) => n.id);
    const label =
      nodes.length === 1 ? (nodes[0].label ?? `node ${nodes[0].id}`) : `${nodes.length} nodes`;
    items.push({
      kind: "nodes",
      key: `nodes:${page.flowId}:${nodeIds.join(",")}`,
      label,
      flowId: page.flowId,
      nodeIds,
    });
  }
  return items;
};

const catalog = (page: PageState): PageContextItem[] => {
  const items: PageContextItem[] = [];
  for (const [key, kind] of CATALOG_KEYS) {
    const id = idOf(page.query[key]);
    if (id === null) continue;
    const item = refItem(kind, id);
    if (!items.some((i) => i.key === item.key)) items.push(item);
  }
  return items;
};

const dashboard = (page: PageState): PageContextItem[] => {
  const id = idOf(page.params.id);
  return id === null ? [] : [refItem("dashboard", id)];
};

const contextByRoute: Record<string, (page: PageState) => PageContextItem[]> = {
  designer,
  catalog,
  "dashboard-view": dashboard,
  "dashboard-edit": dashboard,
  home: () => [],
};

export const pageContext = (page: PageState): PageContextItem[] =>
  contextByRoute[page.routeName ?? ""]?.(page) ?? [];
