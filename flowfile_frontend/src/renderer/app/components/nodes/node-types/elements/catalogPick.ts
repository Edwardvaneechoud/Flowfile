// What the catalog reader and writer offer from the catalog tree, and what a choice writes into their settings.
import { SYSTEM_NAMESPACE_NAMES } from "../../../../types/catalog.types";
import type { CatalogTable, NamespaceTree } from "../../../../types/catalog.types";
import type { CatalogWriteSettings, NodeCatalogReader } from "../../../../types/node.types";
import type { AccessInfo } from "../../../../types/sharing.types";
import {
  byPlace,
  isHubRow,
  isOffered,
  showsPlaces,
  unavailableReason,
} from "../../../../views/CatalogView/hubRows";

/** The schema a hub's organisation writes to by default. */
export const HUB_DEFAULT_SCHEMA = "main.default";

/** Why the writer offers a schema the person may only read, greyed. */
export const READ_ONLY = "You can read this but not write to it";

/** The warning on a saved reader asking for changes of a table ``catalog`` keeps; core's own words. */
export const outsideNoChanges = (catalog: string): string =>
  `${catalog} keeps this table. Flowfile can read it only as it is now; reading its changes is not available there.`;

/** The warning on a saved reader asking for a version of a table ``catalog`` keeps; core's own words. */
export const outsideNoVersion = (catalog: string): string =>
  `${catalog} keeps this table. Flowfile can read it only as it is now; reading it at a version is not available there.`;

/** One schema in a picker. ``id`` is the tree's id (negative for a hub schema), ``hubId`` the hub's own. */
export interface NamespaceOption {
  id: number;
  /** The tree id of the schema's catalog. */
  catalogId: number;
  label: string;
  full: string;
  source: "local" | "hub";
  hubId: number | null;
  /** Where the schema's catalog lives, as core words it; null when core does not say (no hub beside it). */
  place: string | null;
  /** Why this Flowfile cannot use the schema's tables, as core words it; null when it can. */
  unavailableReason: string | null;
  /**
   * Whether the access the listing answers lets this person write here: owner or manage, or for a local schema no
   * access at all (unrestricted). A hub schema the hub stamped nothing on is not counted: the hub decides at run.
   * A schema the catalog marks ``can_write: false`` is never writable, whatever its access says.
   */
  writable: boolean;
  /**
   * Whether the listing says this person may read a hub's schema here and not write: a ``use`` grant, or
   * ``can_write: false``. A schema of this machine's own is never read only: core decides each write, and a person
   * who manages a table may write it in a schema they may only use.
   */
  readOnly: boolean;
  /** Whether another catalog keeps this schema (an Iceberg REST catalog): its tables are listed live, by name. */
  keptElsewhere: boolean;
}

const writableBy = (access: AccessInfo | null | undefined, hub: boolean): boolean =>
  access ? access.is_owner || access.access_level === "manage" : !hub;

const readOnlyBy = (access: AccessInfo | null | undefined): boolean =>
  !!access && !access.is_owner && access.access_level === "use";

export type ReaderTarget = Pick<
  NodeCatalogReader,
  "source" | "catalog_table_id" | "catalog_namespace_id" | "catalog_full_table_name"
>;

export type WriterTarget = Pick<
  CatalogWriteSettings,
  "source" | "namespace_id" | "namespace_full_name"
>;

type TableWrites = Pick<
  NodeCatalogReader,
  | "source"
  | "catalog_table_id"
  | "catalog_namespace_id"
  | "catalog_table_name"
  | "catalog_full_table_name"
>;

/** The qualified schema (``catalog.schema``) of a qualified table name; null for a bare name or none. */
export function hubSchemaName(qualified: string | null | undefined): string | null {
  if (!qualified) return null;
  const at = qualified.lastIndexOf(".");
  return at > 0 ? qualified.slice(0, at) : null;
}

const isWriter = (settings: ReaderTarget | WriterTarget): settings is WriterTarget =>
  "namespace_id" in settings;

/**
 * One option per schema, the local catalogs first and the hub's after them. The system schemas under the local
 * ``General`` are left out unless ``includeSystemSchemas`` (the reader reads tables kept there), and so is every
 * catalog core does not offer (a joined server's own). A catalog kept elsewhere (an Iceberg REST catalog) is listed
 * among this machine's, its schemas marked ``keptElsewhere``. A schema this machine cannot use is listed, marked with
 * why, so a node saved on it still finds its row; ``pickable`` decides what a picker shows.
 */
export function namespaceOptions(
  tree: NamespaceTree[],
  includeSystemSchemas = false,
): NamespaceOption[] {
  const options: NamespaceOption[] = [];
  const offered = tree.filter(isOffered);
  const ordered = [...offered.filter((c) => !isHubRow(c)), ...offered.filter(isHubRow)];
  for (const catalog of ordered) {
    const hub = isHubRow(catalog);
    for (const schema of catalog.children ?? []) {
      if (
        !hub &&
        !includeSystemSchemas &&
        catalog.name === "General" &&
        SYSTEM_NAMESPACE_NAMES.has(schema.name)
      ) {
        continue;
      }
      options.push({
        id: schema.id,
        catalogId: catalog.id,
        label: `${catalog.name} / ${schema.name}`,
        full: `${catalog.name}.${schema.name}`,
        source: hub ? "hub" : "local",
        hubId: hub ? -schema.id : null,
        place: catalog.place ?? null,
        unavailableReason: unavailableReason(schema) ?? unavailableReason(catalog),
        writable: schema.can_write !== false && writableBy(schema.access ?? catalog.access, hub),
        readOnly:
          hub && (readOnlyBy(schema.access ?? catalog.access) || schema.can_write === false),
        keptElsewhere: !hub && !!(catalog.kept_elsewhere || schema.kept_elsewhere),
      });
    }
  }
  return options;
}

/** What a picker shows: the schemas this machine can use, and the one a saved node already points at. */
export function pickable(options: NamespaceOption[], selectedId: number | null): NamespaceOption[] {
  return options.filter((o) => o.unavailableReason === null || o.id === selectedId);
}

/** Why the writer cannot write into a schema it lists, greyed: out of this machine's reach, or read only; else null. */
export function writeBlock(option: NamespaceOption): string | null {
  return option.unavailableReason ?? (option.readOnly ? READ_ONLY : null);
}

/** One group of a picker's select: the rows of one place under its heading, blank where places are not shown. */
export interface OptionGroup<T> {
  label: string;
  rows: T[];
}

/**
 * A picker's rows under the place each lives in, in the order given, as the select's option groups. The headings
 * say something only where catalogs of more than one place are listed side by side; otherwise they are blank, and
 * the select shows the one group as a plain list.
 */
export function optionGroups<T>(rows: T[], placeOf: (row: T) => string | null): OptionGroup<T>[] {
  const groups = byPlace(rows.map((row) => ({ row, place: placeOf(row) })));
  const headed = showsPlaces(groups);
  return groups.map((group) => ({
    label: headed ? (group.place ?? "") : "",
    rows: group.rows.map((entry) => entry.row),
  }));
}

/** A table's heading: the place core names for the catalog of its schema. */
export const tablePlace = (table: CatalogTable, options: NamespaceOption[]): string | null =>
  options.find((o) => o.id === table.namespace_id)?.place ?? null;

/** The tree ids of the namespaces whose tables this machine cannot use, catalogs and schemas alike. */
export function unusableNamespaceIds(tree: NamespaceTree[]): Set<number> {
  const ids = new Set<number>();
  for (const catalog of tree) {
    const catalogReason = unavailableReason(catalog);
    for (const ns of [catalog, ...(catalog.children ?? [])]) {
      if (catalogReason !== null || unavailableReason(ns) !== null) ids.add(ns.id);
    }
  }
  return ids;
}

/**
 * The hub's default schema: ``main.default`` when this machine can use it and the person may write it, else the
 * first hub schema that holds for, else none.
 */
export function hubDefaultSchema(options: NamespaceOption[]): NamespaceOption | null {
  const usable = options.filter(
    (o) => o.source === "hub" && o.unavailableReason === null && o.writable,
  );
  return usable.find((o) => o.full === HUB_DEFAULT_SCHEMA) ?? usable[0] ?? null;
}

/**
 * What a new writer preselects. Nothing while this machine's own schemas are offered (a desktop, as before); where
 * only a hub's are (a server joined to it), the hub's default schema.
 */
export function writerDefault(options: NamespaceOption[]): NamespaceOption | null {
  if (options.some((o) => o.source === "local")) return null;
  return hubDefaultSchema(options);
}

/**
 * The reader's fields for a picked table: a hub table by its qualified name (``catalog.schema.table``) only, never
 * an id of the hub's database; a local one as before.
 */
export function tableChoice(table: CatalogTable | null): Partial<TableWrites> {
  if (!table) {
    return {
      catalog_table_id: null,
      catalog_table_name: null,
      catalog_full_table_name: null,
    };
  }
  if (isHubRow(table)) {
    return {
      source: "hub",
      catalog_table_name: table.name,
      catalog_full_table_name: table.qualified_name ?? null,
      catalog_table_id: null,
      catalog_namespace_id: null,
    };
  }
  return {
    source: "local",
    catalog_table_name: table.name,
    catalog_full_table_name: table.full_table_name ?? null,
    catalog_table_id: table.id,
    catalog_namespace_id: table.namespace_id,
  };
}

/**
 * The reader's fields for a table kept by another catalog: its name only (``catalog.schema.table``), never an id of
 * this install's, so the name wins wherever the flow is opened.
 */
export function outsideTableChoice(option: NamespaceOption, name: string): Partial<TableWrites> {
  return {
    source: "local",
    catalog_table_name: name,
    catalog_full_table_name: `${option.full}.${name}`,
    catalog_table_id: null,
    catalog_namespace_id: null,
  };
}

/** The reader's namespace fields for a picked schema (the table list's filter): where it lives, and a local id. */
export function readerNamespaceChoice(
  option: NamespaceOption | null,
): Pick<ReaderTarget, "source" | "catalog_namespace_id"> {
  if (option?.source === "hub") return { source: "hub", catalog_namespace_id: null };
  if (option?.keptElsewhere) return { source: "local", catalog_namespace_id: null };
  return { source: "local", catalog_namespace_id: option?.id ?? null };
}

/**
 * The schema and table a saved reader names in a catalog kept elsewhere, as core finds it: by its
 * ``catalog.schema.table``, else by the schema's id and the table's name (as the Python API may save it).
 */
export function selectedOutsideTable(
  settings: ReaderTarget & Partial<Pick<NodeCatalogReader, "catalog_table_name">>,
  options: NamespaceOption[],
): { option: NamespaceOption; name: string } | null {
  if (settings.source === "hub" || settings.catalog_table_id != null) return null;
  const full = settings.catalog_full_table_name;
  const schema = hubSchemaName(full);
  if (full && schema && full.split(".").length === 3) {
    const option = options.find((o) => o.keptElsewhere && o.full === schema);
    if (!option) return null;
    return { option, name: settings.catalog_table_name || full.slice(schema.length + 1) };
  }
  const id = settings.catalog_namespace_id;
  const option = id != null ? options.find((o) => o.keptElsewhere && o.id === id) : undefined;
  const name = settings.catalog_table_name || full?.split(".").pop();
  return option && name ? { option, name } : null;
}

/**
 * The writer's fields for a picked schema: a hub schema, or one kept by another catalog, by its qualified name only;
 * a local one as before.
 */
export function namespaceChoice(option: NamespaceOption | null): WriterTarget {
  if (option?.source === "hub") {
    return { source: "hub", namespace_id: null, namespace_full_name: option.full };
  }
  if (option?.keptElsewhere) {
    return { source: "local", namespace_id: null, namespace_full_name: option.full };
  }
  return {
    source: "local",
    namespace_id: option?.id ?? null,
    namespace_full_name: option?.full ?? null,
  };
}

/**
 * The option a saved reader or writer points at: a hub target by its qualified schema name (a reader's, the schema of
 * its table's name), a local one by its id, else by its full name.
 */
export function selectedNamespaceRow(
  settings: ReaderTarget | WriterTarget,
  options: NamespaceOption[],
): NamespaceOption | null {
  if (settings.source === "hub") {
    const full = isWriter(settings)
      ? settings.namespace_full_name
      : hubSchemaName(settings.catalog_full_table_name);
    return full ? (options.find((o) => o.source === "hub" && o.full === full) ?? null) : null;
  }
  if (!isWriter(settings)) {
    const outside = selectedOutsideTable(settings, options);
    if (outside) return outside.option;
  }
  const localId = isWriter(settings) ? settings.namespace_id : settings.catalog_namespace_id;
  const local = options.filter((o) => o.source === "local");
  if (localId != null) {
    const byId = local.find((o) => o.id === localId);
    if (byId) return byId;
  }
  const full = isWriter(settings) ? settings.namespace_full_name : null;
  if (full) return local.find((o) => o.full === full) ?? null;
  return null;
}

/** The table a saved reader points at: a hub table by its qualified name, a local one by its id. */
export function selectedTableRow(
  settings: ReaderTarget,
  tables: CatalogTable[],
): CatalogTable | null {
  if (settings.source === "hub") {
    const name = settings.catalog_full_table_name;
    return name ? (tables.find((t) => isHubRow(t) && t.qualified_name === name) ?? null) : null;
  }
  if (settings.catalog_table_id == null) return null;
  return tables.find((t) => !isHubRow(t) && t.id === settings.catalog_table_id) ?? null;
}

/** Whether a reader reads, or a writer writes, a table on the hub. */
export function isHubTarget(settings: ReaderTarget | WriterTarget): boolean {
  return settings.source === "hub";
}
