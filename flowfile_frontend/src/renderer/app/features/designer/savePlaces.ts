// What each schema means for a flow saved into it (GET /catalog/save-places), and where a save dialog starts.
import { findDefaultSaveNamespace, findNamespacePath } from "../../types";
import type { NamespaceTree, SavePlace } from "../../types";
import { onSessionEnd } from "../../stores/sessionScoped";

export type PlaceMap = Map<number, SavePlace>;

export function byNamespace(places: SavePlace[]): PlaceMap {
  return new Map(places.map((place) => [place.namespace_id, place]));
}

/** What a save dialog says under a schema the person may not write, as a greyed save row says it. */
export const CANNOT_WRITE = "You cannot save in this schema. Pick another one.";

/** Why a new flow cannot be saved in a schema: its place's refusal, else `CANNOT_WRITE` for `can_write: false`. */
export function refusalOf(
  node: Pick<NamespaceTree, "can_write"> | null | undefined,
  place: SavePlace | null | undefined,
): string | null {
  if (place?.refusal) return place.refusal;
  return node?.can_write === false ? CANNOT_WRITE : null;
}

const schemasInOrder = (tree: NamespaceTree[]): NamespaceTree[] =>
  tree.flatMap((node) => (node.level === 1 ? [node] : schemasInOrder(node.children ?? [])));

/** The schema `id` in the tree; null when the tree holds no such schema. */
export function findSchema(tree: NamespaceTree[], id: number | null): NamespaceTree | null {
  if (id === null) return null;
  return schemasInOrder(tree).find((schema) => schema.id === id) ?? null;
}

/** The refusal of the schema `id` in the tree (`refusalOf`); null when it is not refused or not in the tree. */
export function schemaRefusal(
  tree: NamespaceTree[],
  places: PlaceMap,
  id: number | null,
): string | null {
  const node = findSchema(tree, id);
  return node ? refusalOf(node, places.get(node.id)) : null;
}

/** The first schema in tree order that is marked preferred and not refused. */
export function preferredSchema(
  tree: NamespaceTree[],
  places: PlaceMap,
  usable: (node: NamespaceTree) => boolean = () => true,
): number | null {
  const hit = schemasInOrder(tree).find((node) => {
    const place = places.get(node.id);
    return Boolean(place?.preferred) && !refusalOf(node, place) && usable(node);
  });
  return hit?.id ?? null;
}

let remembered: number | null = null;
onSessionEnd(() => {
  remembered = null;
});

/** Remember the schema a person picked or saved into; the dialogs and the File tab's chip share it. Null forgets it. */
export function rememberSchema(id: number | null): void {
  remembered = id;
}

/** The schema last picked or saved into in this session; null before any. */
export function lastSchema(): number | null {
  return remembered;
}

/**
 * Where a save dialog starts: the flow's own schema, the last one used, the preferred one, General's default, then the
 * first schema, skipping refused ones unless every schema is refused. The last one used comes before the preferred one
 * because the person chose it; a server that must keep flows out of a schema refuses it.
 */
export function startSchema(options: {
  own: number | null;
  places: PlaceMap;
  tree: NamespaceTree[];
  touched: boolean;
  last?: number | null;
  usable?: (node: NamespaceTree) => boolean;
}): number | null {
  const { own, places, tree, touched } = options;
  const usable = options.usable ?? (() => true);
  if (touched) return null;
  if (own !== null && findNamespacePath(tree, own).length) return own;
  const schemas = schemasInOrder(tree);
  const last = options.last ?? null;
  const lastNode = last === null ? undefined : schemas.find((node) => node.id === last);
  const refused = (node: NamespaceTree) => refusalOf(node, places.get(node.id)) !== null;
  if (lastNode && usable(lastNode) && !refused(lastNode)) return lastNode.id;
  const preferred = preferredSchema(tree, places, usable);
  if (preferred !== null) return preferred;
  const open = (node: NamespaceTree) => usable(node) && !refused(node);
  const start = findDefaultSaveNamespace(tree, open) ?? schemas.find(open);
  if (start) return start.id;
  return (findDefaultSaveNamespace(tree, usable) ?? schemas.find(usable))?.id ?? null;
}
