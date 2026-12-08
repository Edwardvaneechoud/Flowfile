// What each schema means for a flow saved into it (GET /catalog/save-places), and where a save dialog starts.
import { findDefaultSaveNamespace, findNamespacePath } from "../../types";
import type { NamespaceTree, SavePlace } from "../../types";

export type PlaceMap = Map<number, SavePlace>;

export function byNamespace(places: SavePlace[]): PlaceMap {
  return new Map(places.map((place) => [place.namespace_id, place]));
}

/** A schema written as `catalog.schema`, the catalog's name and the schema's joined by a dot; null when not in the tree. */
export function placePath(tree: NamespaceTree[], id: number | null): string | null {
  if (id === null) return null;
  const path = findNamespacePath(tree, id);
  return path.length ? path.join(".") : null;
}

export function isRefused(places: PlaceMap, id: number | null): boolean {
  return id !== null && Boolean(places.get(id)?.refusal);
}

const schemasInOrder = (tree: NamespaceTree[]): NamespaceTree[] =>
  tree.flatMap((node) => (node.level === 1 ? [node] : schemasInOrder(node.children ?? [])));

/** The first schema in tree order that is marked preferred and not refused. */
export function preferredSchema(
  tree: NamespaceTree[],
  places: PlaceMap,
  usable: (node: NamespaceTree) => boolean = () => true,
): number | null {
  const hit = schemasInOrder(tree).find((node) => {
    const place = places.get(node.id);
    return Boolean(place?.preferred) && !place?.refusal && usable(node);
  });
  return hit?.id ?? null;
}

let remembered: number | null = null;

/**
 * Remember the schema a person picked or saved into, for the rest of the session. Module state, so the Save and Create
 * dialogs and the File tab's "Also register in catalog" chip share one last schema, as the pickers did when they kept
 * their selection between opens. A dialog's own start never calls it.
 */
export function rememberSchema(id: number | null): void {
  remembered = id;
}

/** The schema last picked or saved into in this session; null before any. */
export function lastSchema(): number | null {
  return remembered;
}

/**
 * Where a save dialog starts: nothing once the person picked a schema themselves, else the open flow's own schema,
 * else the last schema used in this session when it is not refused, else the one marked preferred, else General's
 * default when it is not refused, else the first schema in tree order that is not refused. When every schema is
 * refused it starts on General's default, else the first schema, so the refusal is on screen and Save stays off. Null
 * only when the tree holds no usable schema. The last schema comes before the preferred one because it is what the
 * person chose, and a server that must keep flows out of a schema refuses it rather than not preferring it.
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
  if (lastNode && usable(lastNode) && !isRefused(places, lastNode.id)) return lastNode.id;
  const preferred = preferredSchema(tree, places, usable);
  if (preferred !== null) return preferred;
  const open = (node: NamespaceTree) => usable(node) && !isRefused(places, node.id);
  const start = findDefaultSaveNamespace(tree, open) ?? schemas.find(open);
  if (start) return start.id;
  return (findDefaultSaveNamespace(tree, usable) ?? schemas.find(usable))?.id ?? null;
}
