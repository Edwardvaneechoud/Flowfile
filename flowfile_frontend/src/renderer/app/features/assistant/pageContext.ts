// What the assistant dock takes from the page it is on: a pure table by route name, read when
// Send is pressed. Each item shows as a removable chip; the server checks every one again.
import type { SearchKind } from "../../types/search.types";
import type { DraftStatus } from "../ai/nodeDesigner/nodeDesign";
import { ID_PATTERN, type CatalogSelectionKey } from "../../views/CatalogView/catalogLastLocation";

export type RefKind = Exclude<SearchKind, "column">;

export type PageContextItem =
  | { kind: "flow"; key: string; label: string; flowId: number }
  | { kind: "nodes"; key: string; label: string; flowId: number; nodeIds: number[] }
  | { kind: "ref"; key: string; label: string; refKind: RefKind; id: string }
  | { kind: "customNode"; key: string; label: string; draftId: number; status: DraftStatus };

export interface PageState {
  routeName: string | null;
  query: Record<string, unknown>;
  params: Record<string, unknown>;
  /** The Designer's flow; -1 when none is open. */
  flowId: number;
  /** The canvas's selected nodes and the node open in its settings drawer. */
  nodes: { id: number; label: string | null }[];
  /** The Node Designer's draft; absent or null when none can be built in the chat (code only). */
  node?: { draftId: number; name: string; status: DraftStatus } | null;
}

// The words a chip shows ("This table") until its check answers the item's name.
export const KIND_WORDS: Partial<Record<RefKind, string>> = {
  namespace: "schema",
  table: "table",
  flow: "flow",
  schedule: "schedule",
  artifact: "model",
  dashboard: "dashboard",
};

// A table or schema a remote catalog keeps has a negative id here; core reads only those two kinds there.
export const REMOTE_ID_PATTERN = /^-[1-9]\d{0,8}$/;
const REMOTE_KINDS: ReadonlySet<RefKind> = new Set<RefKind>(["table", "namespace"]);

/** A reference's id as a number: any kind's own id, and a remote catalog's for a table or a schema. */
export const refId = (kind: RefKind, id: string): number | null =>
  /^[1-9]\d{0,8}$/.test(id) || (REMOTE_KINDS.has(kind) && REMOTE_ID_PATTERN.test(id))
    ? Number(id)
    : null;

// The catalog's query keys that name one item, in chip order (a run has no search kind).
const CATALOG_KEYS: ReadonlyArray<[CatalogSelectionKey, RefKind]> = [
  ["tableId", "table"],
  ["flowId", "flow"],
  ["namespaceId", "namespace"],
  ["semanticNamespaceId", "namespace"],
  ["scheduleId", "schedule"],
  ["artifactId", "artifact"],
];

const idOf = (value: unknown, kind?: RefKind): string | null => {
  if (typeof value !== "string") return null;
  const remote = kind !== undefined && REMOTE_KINDS.has(kind) && REMOTE_ID_PATTERN.test(value);
  return ID_PATTERN.test(value) || remote ? value : null;
};

const refItem = (kind: RefKind, id: string): PageContextItem => ({
  kind: "ref",
  key: `ref:${kind}:${id}`,
  label: `This ${KIND_WORDS[kind] ?? "item"}`,
  refKind: kind,
  id,
});

/** The kind a chip names, as core's record names it, for its icon. */
export const chipKind = (item: PageContextItem): string => {
  if (item.kind === "ref") return item.refKind;
  if (item.kind === "customNode") return "custom_node";
  return item.kind === "nodes" ? "node" : "flow";
};

// The node chip: while it is there, every message builds the node on screen.
const nodeDesigner = (page: PageState): PageContextItem[] => {
  const node = page.node;
  if (!node) return [];
  return [
    {
      kind: "customNode",
      key: `customNode:${node.draftId}`,
      label: node.name.trim() || "New node",
      draftId: node.draftId,
      status: node.status,
    },
  ];
};

const designer = (page: PageState): PageContextItem[] => {
  if (page.flowId <= 0) return [];
  const items: PageContextItem[] = [
    { kind: "flow", key: `flow:${page.flowId}`, label: "This flow", flowId: page.flowId },
  ];
  const nodes = page.nodes.filter((n, i) => page.nodes.findIndex((m) => m.id === n.id) === i);
  if (nodes.length > 0) {
    const nodeIds = nodes.map((n) => n.id);
    const label = nodes.length === 1 ? (nodes[0].label ?? "This node") : `${nodes.length} nodes`;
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
    const id = idOf(page.query[key], kind);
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
  nodeDesigner,
  home: () => [],
};

export const pageContext = (page: PageState): PageContextItem[] =>
  contextByRoute[page.routeName ?? ""]?.(page) ?? [];
