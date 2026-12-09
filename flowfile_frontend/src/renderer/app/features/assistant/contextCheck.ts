// Checks a page reference through the route its page already uses: a 403 or 404 drops the chip.
// A hint only; the server checks the reference again when it is used.
import { CatalogApi } from "../../api/catalog.api";
import type { NamespaceTree } from "../../types/catalog.types";
import { parseResourceUri } from "../search/resourceUri";
import type { PageContextItem } from "./pageContext";

export type ReferenceCheck = { status: "ok"; name: string | null } | { status: "dropped" };

/** The chips to show, named once checked, and the labels of the references left out. */
export function applyChecks(
  items: PageContextItem[],
  checks: ReadonlyMap<string, ReferenceCheck>,
  removed: ReadonlySet<string>,
): { chips: PageContextItem[]; dropped: string[] } {
  const chips: PageContextItem[] = [];
  const dropped: string[] = [];
  for (const item of items) {
    const check = checks.get(item.key);
    if (check?.status === "dropped") dropped.push(item.label);
    else if (removed.has(item.key)) continue;
    else chips.push(check?.name ? { ...item, label: check.name } : item);
  }
  return { chips, dropped };
}

/** The line naming the references left out. */
export const droppedText = (labels: string[]): string =>
  `Left out ${labels.join(", ")}: not found, or not yours to read.`;

// Each answers the item's name, or undefined when the caller's listing does not hold it.
type NameLoader = (id: number) => Promise<string | null | undefined>;

const findNamespace = (nodes: NamespaceTree[], id: number): NamespaceTree | undefined => {
  for (const node of nodes) {
    if (node.id === id) return node;
    const child = findNamespace(node.children ?? [], id);
    if (child) return child;
  }
  return undefined;
};

const LOADERS: Record<string, NameLoader> = {
  table: async (id) => (await CatalogApi.getTable(id)).name,
  flow: async (id) => (await CatalogApi.getFlow(id)).name,
  schedule: async (id) => (await CatalogApi.getSchedule(id)).name,
  artifact: async (id) => (await CatalogApi.getArtifactById(id)).name,
  dashboard: async (id) => (await CatalogApi.getDashboard(id)).name,
  namespace: async (id) => findNamespace(await CatalogApi.getNamespaceTree(), id)?.name,
};

const statusOf = (err: unknown): number | undefined =>
  (err as { response?: { status?: number } })?.response?.status;

export async function checkReference(uri: string): Promise<ReferenceCheck> {
  const ref = parseResourceUri(uri);
  if (!ref || ref.kind === "column") return { status: "ok", name: null };
  const loader = LOADERS[ref.kind];
  if (!loader) return { status: "ok", name: null };
  try {
    const name = await loader(Number(ref.id));
    return name === undefined ? { status: "dropped" } : { status: "ok", name };
  } catch (err) {
    const status = statusOf(err);
    if (status === 403 || status === 404) return { status: "dropped" };
    return { status: "ok", name: null };
  }
}
