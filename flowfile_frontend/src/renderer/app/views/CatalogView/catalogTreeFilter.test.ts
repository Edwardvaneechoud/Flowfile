// Guards which namespaces count as a search match (and so auto-expand), and the
// storage-key format, which persisted localStorage depends on.

import { describe, it, expect } from "vitest";
import {
  countMatches,
  groupArtifacts,
  namespaceShown,
  normalizeQuery,
  nsKey,
  secKey,
  shownNamespaces,
  subtreeLeafCount,
  subtreeMatches,
  visibleFlows,
  visibleNotebooks,
  visibleTables,
  visibleVisualizations,
  type TreeFilter,
} from "./catalogTreeFilter";
import type { NamespaceTree } from "../../types";

const node = (over: Partial<NamespaceTree> & { id: number; name: string; level: number }) =>
  ({
    parent_id: null,
    children: [],
    flows: [],
    artifacts: [],
    tables: [],
    visualizations: [],
    notebooks: [],
    ...over,
  }) as unknown as NamespaceTree;

const flow = (name: string, file_exists = true) => ({ id: 1, name, file_exists }) as any;
const table = (name: string, file_exists = true) => ({ id: 1, name, file_exists }) as any;
const artifact = (name: string, version: number, blob_exists = true) =>
  ({ id: version, name, version, blob_exists }) as any;

const filter = (query: string, showUnavailable = false): TreeFilter => ({
  query,
  showUnavailable,
});

describe("normalizeQuery", () => {
  it("trims and lowercases", () => {
    expect(normalizeQuery("  MyFlow \t")).toBe("myflow");
  });

  it("treats a whitespace-only query as empty", () => {
    expect(normalizeQuery("   ")).toBe("");
    expect(normalizeQuery(undefined)).toBe("");
  });
});

describe("storage keys", () => {
  // Persisted in localStorage — changing the format orphans saved tree layouts.
  it("uses the established format", () => {
    expect(nsKey(4)).toBe("ns:4");
    expect(secKey(4, "flows")).toBe("sec:4:flows");
    expect(secKey(4, "visualizations")).toBe("sec:4:visualizations");
  });
});

describe("subtreeMatches", () => {
  it("matches everything when there is no query", () => {
    expect(subtreeMatches(node({ id: 1, name: "Marketing", level: 0 }), filter(""))).toBe(true);
  });

  it("matches a schema holding a matching flow", () => {
    const schema = node({ id: 2, name: "default", level: 1, flows: [flow("Q3 Sales")] });
    expect(subtreeMatches(schema, filter("sales"))).toBe(true);
  });

  it("matches a flow by the summary of its description, never by the rest of it", () => {
    const described = {
      ...flow("orders"),
      summary: "Weekly revenue per region.",
      description: "Weekly revenue per region.\n\nReads the archive.",
    };
    const schema = node({ id: 2, name: "default", level: 1, flows: [described, flow("other")] });
    expect(visibleFlows(schema, filter("revenue")).map((f) => f.name)).toEqual(["orders"]);
    expect(visibleFlows(schema, filter("archive"))).toEqual([]);
  });

  it("matches a catalog through its child schema", () => {
    const schema = node({ id: 2, name: "default", level: 1, flows: [flow("Q3 Sales")] });
    const catalog = node({ id: 1, name: "General", level: 0, children: [schema] });
    expect(subtreeMatches(catalog, filter("sales"))).toBe(true);
  });

  it("ignores leaves attached to a level-0 catalog", () => {
    // The backend attaches them but the tree only renders leaves on schemas, so
    // matching here would expand a catalog row with nothing underneath it.
    const catalog = node({ id: 1, name: "General", level: 0, flows: [flow("Q3 Sales")] });
    expect(subtreeMatches(catalog, filter("sales"))).toBe(false);
  });

  it("matches on the namespace's own name", () => {
    expect(subtreeMatches(node({ id: 3, name: "Marketing", level: 1 }), filter("market"))).toBe(
      true,
    );
  });

  it("does not match when nothing inside matches", () => {
    const schema = node({ id: 2, name: "default", level: 1, flows: [flow("Orders")] });
    const catalog = node({ id: 1, name: "General", level: 0, children: [schema] });
    expect(subtreeMatches(catalog, filter("sales"))).toBe(false);
  });

  it("only matches an unavailable flow when unavailable items are shown", () => {
    const schema = node({ id: 2, name: "default", level: 1, flows: [flow("Q3 Sales", false)] });
    expect(subtreeMatches(schema, filter("sales"))).toBe(false);
    expect(subtreeMatches(schema, filter("sales", true))).toBe(true);
  });

  it("matches a table or visualization, not just flows", () => {
    const tables = node({ id: 2, name: "default", level: 1, tables: [table("sales_fact")] });
    expect(subtreeMatches(tables, filter("sales"))).toBe(true);
    const viz = node({
      id: 3,
      name: "default",
      level: 1,
      visualizations: [{ id: 1, name: "Sales chart" } as any],
    });
    expect(subtreeMatches(viz, filter("sales"))).toBe(true);
  });
});

describe("leaf filters", () => {
  it("hides missing files unless unavailable items are shown", () => {
    const schema = node({
      id: 2,
      name: "default",
      level: 1,
      flows: [flow("here"), flow("gone", false)],
      tables: [table("t_here"), table("t_gone", false)],
    });
    expect(visibleFlows(schema, filter("")).map((f) => f.name)).toEqual(["here"]);
    expect(visibleFlows(schema, filter("", true)).map((f) => f.name)).toEqual(["here", "gone"]);
    expect(visibleTables(schema, filter("")).map((t) => t.name)).toEqual(["t_here"]);
  });

  it("leaves visualizations and notebooks unaffected by the unavailable toggle", () => {
    const schema = node({
      id: 2,
      name: "default",
      level: 1,
      visualizations: [{ id: 1, name: "chart" } as any],
      notebooks: [{ id: 1, name: "book" } as any],
    });
    expect(visibleVisualizations(schema, filter("")).length).toBe(1);
    expect(visibleNotebooks(schema, filter("")).length).toBe(1);
  });

  it("matches case-insensitively", () => {
    const schema = node({ id: 2, name: "default", level: 1, flows: [flow("Q3 Sales")] });
    expect(visibleFlows(schema, filter("q3 sal")).length).toBe(1);
  });
});

describe("groupArtifacts", () => {
  it("groups by name, picking the highest version as latest", () => {
    const groups = groupArtifacts([
      artifact("model", 1),
      artifact("model", 3),
      artifact("other", 1),
    ]);
    const model = groups.find((g) => g.name === "model")!;
    expect(model.latest.version).toBe(3);
    expect(model.versionCount).toBe(2);
    expect(groups).toHaveLength(2);
  });
});

describe("subtreeLeafCount", () => {
  it("counts matching leaves across the subtree, skipping level-0 leaves", () => {
    const schema = node({
      id: 2,
      name: "default",
      level: 1,
      flows: [flow("Q3 Sales"), flow("Orders")],
      tables: [table("sales_fact")],
    });
    const catalog = node({
      id: 1,
      name: "General",
      level: 0,
      children: [schema],
      flows: [flow("Sales ghost")],
    });
    expect(subtreeLeafCount(catalog, filter("sales"))).toBe(2);
  });
});

describe("countMatches", () => {
  it("counts only the roots with a match", () => {
    const hit = node({
      id: 1,
      name: "General",
      level: 0,
      children: [node({ id: 2, name: "default", level: 1, flows: [flow("Q3 Sales")] })],
    });
    const miss = node({ id: 3, name: "Archive", level: 0 });
    expect(countMatches([hit, miss], filter("sales"))).toBe(1);
  });
});

describe("place and reach", () => {
  const ON_ITS_OWN_DISK =
    "The hub keeps the tables of scratch on its own disk; this Flowfile cannot read them. " +
    "Pick a catalog on the organisation's storage, or ask the hub's admin to put this one there.";
  const scratch = node({
    id: -5,
    name: "scratch",
    level: 0,
    source: "hub",
    unavailable_reason: ON_ITS_OWN_DISK,
    children: [
      node({
        id: -6,
        name: "notes",
        level: 1,
        source: "hub",
        unavailable_reason: ON_ITS_OWN_DISK,
        tables: [table("memo")],
      }),
    ],
  });
  const main = node({
    id: -7,
    name: "main",
    level: 0,
    source: "hub",
    children: [
      node({ id: -8, name: "default", level: 1, source: "hub", tables: [table("orders")] }),
    ],
  });
  const own = node({
    id: 1,
    name: "General",
    level: 0,
    offered: false,
    children: [node({ id: 2, name: "default", level: 1, offered: false, flows: [flow("draft")] })],
  });

  it("shows a hub catalog this Flowfile cannot use only under Show unavailable", () => {
    expect(namespaceShown(scratch, filter(""))).toBe(false);
    expect(namespaceShown(scratch, filter("", true))).toBe(true);
    expect(shownNamespaces([main, scratch], filter("")).map((n) => n.name)).toEqual(["main"]);
    expect(shownNamespaces([main, scratch], filter("", true)).map((n) => n.name)).toEqual([
      "main",
      "scratch",
    ]);
  });

  it("never shows a catalog core does not offer, flows and all", () => {
    expect(namespaceShown(own, filter("", true))).toBe(false);
    expect(shownNamespaces([own, main], filter("", true)).map((n) => n.name)).toEqual(["main"]);
    expect(countMatches([own], filter("draft", true))).toBe(0);
  });

  it("lets a search reach an unusable catalog only under Show unavailable", () => {
    expect(countMatches([main, scratch], filter("memo"))).toBe(0);
    expect(countMatches([main, scratch], filter("memo", true))).toBe(1);
    expect(subtreeMatches(scratch, filter("memo"))).toBe(false);
  });

  it("counts no leaves under a schema that is not shown", () => {
    const mixed = node({
      id: -9,
      name: "mixed",
      level: 0,
      children: [
        node({ id: -10, name: "ok", level: 1, tables: [table("a")] }),
        node({ id: -11, name: "far", level: 1, unavailable_reason: "x", tables: [table("b")] }),
      ],
    });
    expect(subtreeLeafCount(mixed, filter(""))).toBe(1);
    expect(subtreeLeafCount(mixed, filter("", true))).toBe(2);
  });
});

describe("a schema another catalog stopped listing", () => {
  const listed = node({ id: 41, name: "sales", level: 1, kept_elsewhere: true });
  const gone = node({
    id: 42,
    name: "marketing",
    level: 1,
    kept_elsewhere: true,
    gone_since: "2026-11-22T10:00:00",
    unavailable_reason: "No longer in polaris's own catalog since 2026-11-22 10:00 UTC.",
  });

  it("shows only under Show unavailable, as an unavailable hub catalog does", () => {
    expect(shownNamespaces([listed, gone], filter("")).map((n) => n.id)).toEqual([41]);
    expect(shownNamespaces([listed, gone], filter("", true)).map((n) => n.id)).toEqual([41, 42]);
    expect(namespaceShown(gone, filter("", true))).toBe(true);
  });
});
