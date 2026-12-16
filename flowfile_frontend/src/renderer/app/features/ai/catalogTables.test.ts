// The row under a chat reply that named tables from the catalog: which tables, and what adding does.
import { describe, expect, it } from "vitest";
import {
  catalogFlows,
  catalogTables,
  dashboardPrompt,
  dashboardTables,
  offersNewFlow,
} from "./catalogTables";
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

describe("catalogFlows", () => {
  it("rows only the registered flows a reply chose, each once, never a table or the open flow", () => {
    const flow = (name: string, over: Partial<SentSourceSummary> = {}): SentSourceSummary => ({
      ...table(name, over),
      kind: "flow",
      columns: 0,
    });
    const sent = reply([
      flow("nightly orders load", { id: 4, chosen: true }),
      flow("nightly orders load", { id: 4, chosen: true }),
      flow("customer cleanup", { id: 5 }),
      { ...flow("Untitled flow", { chosen: true }), offered: false, open: true },
      table("shop.sales.orders", { id: 1, chosen: true }),
    ]);
    expect(catalogFlows(sent)).toEqual([{ id: 4, name: "nightly orders load" }]);
    expect(catalogFlows(null)).toEqual([]);
    // a chosen flow is no table row
    expect(catalogTables(sent, [], false).map((r) => r.id)).toEqual([1]);
  });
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

  it("says which table is virtual, so its row can say so", () => {
    const sent = reply([
      table("shop.sales.orders", { id: 1, chosen: true }),
      table("shop.sales.top_orders", { id: 2, chosen: true, virtual: true }),
    ]);
    expect(catalogTables(sent, [], false).map((r) => [r.label, r.virtual])).toEqual([
      ["orders", false],
      ["top_orders", true],
    ]);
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

describe("dashboardPrompt", () => {
  it("keeps a wrapped line of the quote, and stops at a blank line or a new block", () => {
    const content = [
      "Use this prompt:",
      "",
      "> Create a dashboard for shop.sales with total bottles sold",
      "and volume sold by county.",
      "- Then pick the table.",
      "",
      "It needs numeric columns.",
    ].join("\n");
    expect(dashboardPrompt(content, "Write a prompt")).toBe(
      "Create a dashboard for shop.sales with total bottles sold\nand volume sold by county.",
    );
  });

  it("extracts a drafted prompt from a markdown blockquote", () => {
    const content = [
      "Use this prompt with Build a dashboard with AI below:",
      "",
      "> Create a dashboard for Demo.sales_analytics.liquor-sales showing bottles sold and volume sold by county.",
      "> Add filters for County, Category Name, and Store Name.",
    ].join("\n");
    expect(dashboardPrompt(content, "Can you create the prompt first?")).toBe(
      "Create a dashboard for Demo.sales_analytics.liquor-sales showing bottles sold and volume sold by county.\n" +
        "Add filters for County, Category Name, and Store Name.",
    );
  });

  it("extracts a drafted prompt from a plain or text fenced block, ignoring code fences", () => {
    const plainFence = [
      "Here is a prompt:",
      "```text",
      "Create a sales overview dashboard with KPIs for revenue and order count, plus a monthly trend.",
      "```",
    ].join("\n");
    expect(dashboardPrompt(plainFence, "Write a dashboard prompt")).toBe(
      "Create a sales overview dashboard with KPIs for revenue and order count, plus a monthly trend.",
    );

    const pythonFence = [
      "Clean the string column first:",
      "```python",
      'df = orders.with_columns(ff.col("amount").cast(ff.Float64))',
      "> not a blockquote",
      "```",
    ].join("\n");
    expect(dashboardPrompt(pythonFence, "Make a dashboard of orders")).toBe(
      "Make a dashboard of orders",
    );
  });

  it("ignores short quotes and GitHub callout tags, falling back to the user's question", () => {
    const callout = ["> [!NOTE]", "> Remember to pick a table first."].join("\n");
    expect(dashboardPrompt(callout, "Build a sales dashboard")).toBe("Build a sales dashboard");
    expect(dashboardPrompt("> Short note", "Build a sales dashboard")).toBe(
      "Build a sales dashboard",
    );
    expect(dashboardPrompt("Yes, Flowfile builds dashboards with AI.", "Can I build one?")).toBe(
      "Can I build one?",
    );
  });
});

describe("offersNewFlow", () => {
  it("matches replies offering to build a new flow and ignores plain answers", () => {
    expect(
      offersNewFlow('Use Formula to parse Date. Say "do it" and I\'ll build this as a new flow.'),
    ).toBe(true);
    expect(offersNewFlow("I can build it as a new flow for you.")).toBe(true);
    expect(offersNewFlow("Demo.sales_analytics.liquor-sales has 24 columns.")).toBe(false);
    expect(offersNewFlow(null)).toBe(false);
  });
});
