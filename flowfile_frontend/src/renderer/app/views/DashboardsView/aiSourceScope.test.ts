import { describe, expect, it } from "vitest";

import type { CatalogTable, NamespaceTree } from "../../types";
import {
  inScope,
  placesByNamespace,
  scopeGroups,
  sourceGroups,
  tableIdsFromQuery,
  tableIdsQuery,
  unselectedInScope,
} from "./aiSourceScope";

const ns = (id: number, name: string, children: NamespaceTree[] = [], extra = {}) =>
  ({ id, name, children, ...extra }) as unknown as NamespaceTree;
const table = (id: number, name: string, namespace_id: number | null, extra = {}) =>
  ({ id, name, namespace_id, namespace_name: null, ...extra }) as unknown as CatalogTable;

const tree = [
  ns(20, "Support", [ns(21, "desk")]),
  ns(10, "Sales", [ns(12, "wholesale"), ns(11, "retail")]),
  ns(-4, "Hub", [ns(-5, "shared")], { source: "hub" }),
];
const places = placesByNamespace(tree);
const tables = [
  table(1, "orders", 11),
  table(2, "customers", 11),
  table(3, "invoices", 12),
  table(4, "tickets", 21),
  table(5, "loose", null, { namespace_name: "legacy" }),
];
const ids = (groups: { tables: CatalogTable[] }[]) =>
  groups.flatMap((g) => g.tables.map((t) => t.id));

describe("placesByNamespace", () => {
  it("puts each schema under its catalog and leaves a hub's catalogs out", () => {
    expect(places.get(11)).toEqual({
      catalogId: 10,
      catalogName: "Sales",
      schemaId: 11,
      schemaName: "retail",
    });
    expect(places.has(-5)).toBe(false);
  });
});

describe("inScope", () => {
  it("takes every table without a scope, else the catalog's or the schema's", () => {
    expect(inScope(tables[0], undefined, places)).toBe(true);
    expect(inScope(tables[0], "", places)).toBe(true);
    expect(inScope(tables[2], "catalog:10", places)).toBe(true);
    expect(inScope(tables[2], "schema:11", places)).toBe(false);
    expect(inScope(tables[4], "catalog:10", places)).toBe(false);
  });
});

describe("scopeGroups", () => {
  it("offers each catalog whole and then its schemas, with their counts, by name", () => {
    expect(scopeGroups(tables, places)).toEqual([
      {
        label: "Sales",
        options: [
          { value: "catalog:10", label: "All of Sales", count: 3 },
          { value: "schema:11", label: "Sales.retail", count: 2 },
          { value: "schema:12", label: "Sales.wholesale", count: 1 },
        ],
      },
      {
        label: "Support",
        options: [
          { value: "catalog:20", label: "All of Support", count: 1 },
          { value: "schema:21", label: "Support.desk", count: 1 },
        ],
      },
    ]);
  });
});

describe("sourceGroups", () => {
  it("groups by schema, names sorted, a table the tree does not place last", () => {
    const groups = sourceGroups(tables, places, undefined, []);
    expect(groups.map((g) => g.label)).toEqual([
      "Sales.retail",
      "Sales.wholesale",
      "Support.desk",
      "legacy",
    ]);
    expect(ids(groups)).toEqual([2, 1, 3, 4, 5]);
  });

  it("groups tables the tree does not place by their own schema, before tables without one", () => {
    const unplaced = [
      table(6, "b", 70, { namespace_name: "west" }),
      table(7, "a", null),
      table(8, "c", 71, { namespace_name: "east" }),
      table(9, "d", 70, { namespace_name: "west" }),
    ];
    const groups = sourceGroups(unplaced, new Map(), undefined, []);
    expect(groups.map((g) => [g.label, g.tables.map((t) => t.id)])).toEqual([
      ["east", [8]],
      ["west", [6, 9]],
      ["Other", [7]],
    ]);
  });

  it("keeps a selected table listed outside the scope", () => {
    expect(ids(sourceGroups(tables, places, "schema:21", [3]))).toEqual([3, 4]);
  });
});

describe("unselectedInScope", () => {
  it("lists what Add all would add, and nothing without a scope", () => {
    expect(unselectedInScope(tables, places, "catalog:10", [1])).toEqual([2, 3]);
    expect(unselectedInScope(tables, places, undefined, [])).toEqual([]);
  });
});

describe("the ?tables= value", () => {
  it("round-trips ids and ignores anything that is not one", () => {
    expect(tableIdsFromQuery(tableIdsQuery([4, 1]))).toEqual([4, 1]);
    expect(tableIdsFromQuery("3, x,3,-1,2.5,7")).toEqual([3, 7]);
    expect(tableIdsFromQuery(["1", "2"])).toEqual([1, 2]);
    expect(tableIdsFromQuery(undefined)).toEqual([]);
  });
});
