// The row under a chat reply that named tables from the catalog: which tables, and what adding does.
import { describe, expect, it } from "vitest";
import { catalogTables, dashboardTables } from "./catalogTables";
import type { Sent, SentSourceSummary } from "./frame/sentLine";

const table = (name: string, over: Partial<SentSourceSummary> = {}): SentSourceSummary => ({
  name,
  kind: "table",
  columns: 3,
  rows_sampled: 0,
  columns_kept_back: 0,
  offered: true,
  ...over,
});

const reply = (sources: SentSourceSummary[]): Sent => ({
  level: "structure",
  sources,
  facts: {},
  calls: ["chat"],
});

describe("catalogTables", () => {
  it("rows only the chosen tables with an id, each once and at most six", () => {
    const many = Array.from({ length: 8 }, (_, i) =>
      table(`shop.sales.t${i}`, { id: 10 + i, chosen: true }),
    );
    const sent = reply([
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.lines", { id: 2 }),
      table("shop.crm.people", { chosen: true }),
      { ...table("This flow", { chosen: true, id: 3 }), kind: "flow" },
      ...many,
    ]);
    const rows = catalogTables(sent, [], false);
    expect(rows.map((r) => [r.id, r.label, r.name])).toEqual([
      [1, "orders", "shop.sales.orders"],
      [10, "t0", "shop.sales.t0"],
      [11, "t1", "shop.sales.t1"],
      [12, "t2", "shop.sales.t2"],
      [13, "t3", "shop.sales.t3"],
      [14, "t4", "shop.sales.t4"],
    ]);
    expect(catalogTables(null, [], false)).toEqual([]);
  });

  it("marks a table in the sources row added, and every other one full once the row holds all it may", () => {
    const sent = reply([
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.lines", { id: 2, chosen: true }),
    ]);
    expect(catalogTables(sent, [1], false).map((r) => r.state)).toEqual(["added", "add"]);
    expect(catalogTables(sent, [1, 7, 8], true).map((r) => r.state)).toEqual(["added", "full"]);
  });
});

describe("dashboardTables", () => {
  it("opens the builder with the row's tables of this install, then those the reply named, each once", () => {
    const sent = reply([
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.by_region", { id: 4, chosen: true }),
      table("shop.sales.lines", { id: 2 }),
    ]);
    expect(dashboardTables(sent, [1, -9], 12)).toEqual([1, 4]);
    expect(dashboardTables(sent, [7], 2)).toEqual([7, 1]);
    expect(dashboardTables(null, [], 12)).toEqual([]);
  });

  it("takes the tables a reply followed, named or not, but never a menu table it only looked through", () => {
    const sent = reply([
      table("shop.sales.orders", { id: 1, offered: false, followed: true }),
      table("shop.sales.lines", { id: 2, offered: false, followed: true, named: true }),
      table("shop.sales.menu", { id: 3 }),
      table("shop.sales.page", { id: 5, offered: false }),
    ]);
    expect(dashboardTables(sent, [], 12)).toEqual([1, 2, 5]);
  });

  it("puts the row first, then the reply's tables, then the trail's, each once, positive and capped", () => {
    const sent = reply([
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.lines", { id: 2, offered: false, followed: true }),
      table("hub.sales.lines", { id: -4, chosen: true }),
    ]);
    expect(dashboardTables(sent, [8, -9], 12, [2, 7, 0, -1, 7])).toEqual([8, 1, 2, 7]);
    expect(dashboardTables(sent, [8], 3, [7])).toEqual([8, 1, 2]);
    expect(dashboardTables(null, [], 12, [7, 7, 9])).toEqual([7, 9]);
  });
});
