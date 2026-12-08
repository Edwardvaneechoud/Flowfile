// What each schema means for a flow saved into it (GET /catalog/save-places), and where a save dialog starts.
import { findDefaultSaveNamespace, findNamespacePath } from "../../types";
import type { NamespaceTree, SavePlace } from "../../types";

export type PlaceMap = Map<number, SavePlace>;

export function byNamespace(places: SavePlace[]): PlaceMap {
  return new Map(places.map((place) => [place.namespace_id, place]));
}

/** A schema written as `catalog.schema`, as Validate and the pull request check write it; null when not in the tree. */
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

/**
 * Where a save dialog starts: nothing once the person picked a schema themselves, else the open flow's own schema,
 * else the one marked preferred, else General's default when it is not refused, else nothing.
 */
export function startSchema(options: {
  own: number | null;
  places: PlaceMap;
  tree: NamespaceTree[];
  touched: boolean;
  usable?: (node: NamespaceTree) => boolean;
}): number | null {
  const { own, places, tree, touched } = options;
  const usable = options.usable ?? (() => true);
  if (touched) return null;
  if (own !== null && findNamespacePath(tree, own).length) return own;
  const preferred = preferredSchema(tree, places, usable);
  if (preferred !== null) return preferred;
  return (
    findDefaultSaveNamespace(tree, (node) => usable(node) && !isRefused(places, node.id))?.id ??
    null
  );
}
