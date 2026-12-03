import type { CatalogTable, NamespaceTree } from "../../types";

/** How many tables and saved queries one AI build reads. */
export const MAX_AI_SOURCES = 6;

/** The catalog and schema a namespace of this machine's tree sits in. */
export interface SourcePlace {
  catalogId: number;
  catalogName: string;
  schemaId: number;
  schemaName: string;
}

/** `catalog:<id>` or `schema:<id>`; empty or missing means every catalog. */
export type SourceScope = string | null | undefined;

export interface ScopeOption {
  value: SourceScope;
  label: string;
  count: number;
}

export interface ScopeGroup {
  label: string;
  options: ScopeOption[];
}

export interface SourceGroup {
  key: string;
  label: string;
  tables: CatalogTable[];
}

const UNPLACED = "unplaced:";
const NO_SCHEMA = `${UNPLACED}none`;

/** Placed schemas first, then schemas the tree does not place, then tables without one. */
const groupRank = (key: string): number =>
  key === NO_SCHEMA ? 2 : key.startsWith(UNPLACED) ? 1 : 0;

/** Each namespace of this machine's tree by id, with the catalog above it; a hub's catalogs are left out. */
export const placesByNamespace = (tree: NamespaceTree[]): Map<number, SourcePlace> => {
  const places = new Map<number, SourcePlace>();
  for (const catalog of tree) {
    if (catalog.source === "hub") continue;
    const visit = (node: NamespaceTree) => {
      places.set(node.id, {
        catalogId: catalog.id,
        catalogName: catalog.name,
        schemaId: node.id,
        schemaName: node.name,
      });
      node.children.forEach(visit);
    };
    visit(catalog);
  }
  return places;
};

const placeOf = (table: CatalogTable, places: Map<number, SourcePlace>): SourcePlace | null =>
  table.namespace_id == null ? null : (places.get(table.namespace_id) ?? null);

const schemaLabel = (place: SourcePlace): string =>
  place.schemaId === place.catalogId
    ? place.catalogName
    : `${place.catalogName}.${place.schemaName}`;

export const inScope = (
  table: CatalogTable,
  scope: SourceScope,
  places: Map<number, SourcePlace>,
): boolean => {
  if (!scope) return true;
  const place = placeOf(table, places);
  if (!place) return false;
  const [kind, id] = scope.split(":");
  return kind === "catalog" ? place.catalogId === Number(id) : place.schemaId === Number(id);
};

/** The catalogs and schemas that hold at least one of the tables, each catalog first as a whole. */
export const scopeGroups = (
  tables: CatalogTable[],
  places: Map<number, SourcePlace>,
): ScopeGroup[] => {
  const catalogs = new Map<
    number,
    { name: string; count: number; schemas: Map<number, ScopeOption> }
  >();
  for (const table of tables) {
    const place = placeOf(table, places);
    if (!place) continue;
    let catalog = catalogs.get(place.catalogId);
    if (!catalog) {
      catalog = { name: place.catalogName, count: 0, schemas: new Map() };
      catalogs.set(place.catalogId, catalog);
    }
    catalog.count += 1;
    const schema = catalog.schemas.get(place.schemaId) ?? {
      value: `schema:${place.schemaId}`,
      label: schemaLabel(place),
      count: 0,
    };
    schema.count += 1;
    catalog.schemas.set(place.schemaId, schema);
  }
  return [...catalogs.entries()]
    .sort(([, a], [, b]) => a.name.localeCompare(b.name))
    .map(([id, catalog]) => ({
      label: catalog.name,
      options: [
        { value: `catalog:${id}`, label: `All of ${catalog.name}`, count: catalog.count },
        ...[...catalog.schemas.values()].sort((a, b) => a.label.localeCompare(b.label)),
      ],
    }));
};

/** What the picker lists: the tables in scope and every selected one, grouped by schema. */
export const sourceGroups = (
  tables: CatalogTable[],
  places: Map<number, SourcePlace>,
  scope: SourceScope,
  selected: readonly number[],
): SourceGroup[] => {
  const chosen = new Set(selected);
  const groups = new Map<string, SourceGroup>();
  for (const table of tables) {
    if (!chosen.has(table.id) && !inScope(table, scope, places)) continue;
    const place = placeOf(table, places);
    const unplacedKey = table.namespace_id ?? table.namespace_name ?? "none";
    const key = place ? `schema:${place.schemaId}` : `${UNPLACED}${unplacedKey}`;
    const label = place ? schemaLabel(place) : (table.namespace_name ?? "Other");
    const group = groups.get(key) ?? { key, label, tables: [] };
    group.tables.push(table);
    groups.set(key, group);
  }
  for (const group of groups.values()) group.tables.sort((a, b) => a.name.localeCompare(b.name));
  return [...groups.values()].sort(
    (a, b) => groupRank(a.key) - groupRank(b.key) || a.label.localeCompare(b.label),
  );
};

/** The tables in scope that are not selected yet, in the order the picker lists them. */
export const unselectedInScope = (
  tables: CatalogTable[],
  places: Map<number, SourcePlace>,
  scope: SourceScope,
  selected: readonly number[],
): number[] => {
  if (!scope) return [];
  const chosen = new Set(selected);
  return sourceGroups(tables, places, scope, [])
    .flatMap((group) => group.tables)
    .map((table) => table.id)
    .filter((id) => !chosen.has(id));
};

/** The `?tables=` value that opens the AI builder with these tables selected. */
export const tableIdsQuery = (ids: readonly number[]): string => ids.join(",");

/** The table ids a `?tables=` value names, without repeats or anything that is not an id. */
export const tableIdsFromQuery = (value: unknown): number[] => {
  const raw = Array.isArray(value) ? value.join(",") : typeof value === "string" ? value : "";
  const ids = raw
    .split(",")
    .map((part) => part.trim())
    .filter((part) => /^\d+$/.test(part))
    .map(Number);
  return [...new Set(ids)];
};
