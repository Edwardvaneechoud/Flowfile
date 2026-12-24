// What each kind of reply was given, as pills and a few words, from core's one Sent shape.
import { describe, expect, it } from "vitest";
import { sentPills, type Sent, type SentSourceSummary } from "./sentLine";

const source = (over: Partial<SentSourceSummary>): SentSourceSummary => ({
  name: "cat.sales.orders",
  kind: "table",
  columns: 4,
  rows_sampled: 0,
  columns_kept_back: 0,
  ...over,
});

const sent = (over: Partial<Sent>): Sent => ({
  level: "structure",
  sources: [],
  facts: {},
  calls: ["chat"],
  ...over,
});

const labels = (s: Sent) => sentPills(s).pills.map((p) => [p.label, p.icon, p.mark]);

describe("sentPills", () => {
  it("says a chat given nothing from the page in a few words, with no pill, and names the chat so far", () => {
    expect(sentPills(sent({ level: "nothing", turns: 2 }))).toEqual({
      pills: [],
      words: "Nothing from the page · with the chat so far",
      looked: "",
    });
  });

  it("draws the open flow as This flow and the selected nodes as one pill", () => {
    const chat = sent({
      level: "values",
      sources: [
        source({ name: "Daily sync", kind: "flow", open: true, columns_kept_back: 1 }),
        source({ name: "Filter data", kind: "node" }),
        source({ name: "Filter data", kind: "node" }),
      ],
    });
    const shown = sentPills(chat);
    // two nodes of one type are still two nodes, as the chip above the box said
    expect(shown.pills.map((p) => [p.label, p.title, p.icon])).toEqual([
      ["This flow", "Daily sync", "fa-diagram-project"],
      ["2 nodes", "Filter data, Filter data", "fa-circle-nodes"],
    ]);
    // no row went: beyond names and types, what is typed into the steps
    expect(shown.words).toBe("Names, types and settings · 1 column kept back");
    // a canvas reply about one node, and a registered flow on a catalog page, keep their names
    expect(labels(sent({ sources: [source({ name: "Filter data", kind: "node" })] }))).toEqual([
      ["Filter data", "fa-circle-nodes", null],
    ]);
    expect(labels(sent({ sources: [source({ name: "Nightly", kind: "flow" })] }))).toEqual([
      ["Nightly", "fa-diagram-project", null],
    ]);
  });

  it("names each page item by kind, says a row count and the items left out", () => {
    const page = sent({
      level: "values",
      left_out: 1,
      sources: [
        source({ row_count: true }),
        source({ name: "cat.sales", kind: "namespace" }),
        source({ name: "Daily FX", kind: "schedule" }),
        source({ name: "Revenue board", kind: "dashboard" }),
        source({ name: "churn", kind: "artifact" }),
      ],
    });
    expect(labels(page)).toEqual([
      ["orders", "fa-table", null],
      ["sales", "fa-folder", null],
      ["Daily FX", "fa-clock", null],
      ["Revenue board", "fa-chart-column", null],
      ["churn", "fa-cube", null],
    ]);
    expect(sentPills(page).pills[0].title).toBe("cat.sales.orders");
    expect(sentPills(page).words).toBe("Names, types and row count · 1 item left out");
  });

  it("follows an answer's table with the columns it used, six at most, and says what went", () => {
    const used = ["region", "amount", "day", "store", "sku", "qty", "price", "tax"];
    const answer = sent({
      level: "values",
      turns: 1,
      calls: ["ask"],
      sources: [source({ rows_sampled: 20, used }), source({ name: "sales.csv", kind: "file" })],
      facts: { metrics: ["revenue"], descriptions: 2, examples: 2, kept_back: 1 },
    });
    const [table, file] = sentPills(answer).pills;
    expect([table.label, table.columns, table.more]).toEqual(["orders", used.slice(0, 6), 2]);
    expect([file.label, file.icon, file.columns]).toEqual(["sales.csv", "fa-file-lines", []]);
    expect(sentPills(answer).words).toBe(
      "Names, types and 20 sample rows · 3 facts from the catalog · 1 fact kept back · " +
        "2 checked answers as examples · with the chat so far",
    );
  });

  it("says how many tables the assistant looked at, where first, and marks the one it chose", () => {
    const menu = Array.from({ length: 13 }, (_, i) =>
      source({ name: `cat.sales.t${i}`, offered: true, near: i < 2 }),
    );
    const found = sent({
      calls: ["find", "ask"],
      sources: [source({ offered: true, chosen: true, used: ["amount"] }), ...menu],
      looked_first: { kind: "flow", name: "Daily sync" },
      facts: { descriptions: 4 },
    });
    const shown = sentPills(found);
    expect(shown.looked).toBe("Looked at 14 tables, this flow's first; chose orders.");
    expect(shown.pills.map((p) => [p.label, p.mark, p.columns])).toEqual([
      ["orders", "chosen", ["amount"]],
    ]);
    expect(shown.words).toBe("Names and types · 4 facts from the catalog");
    // none chosen: no pill, and the line only says how many; a follow-up keeps the mark without the line
    const none = sent({ sources: menu, looked_first: null });
    expect([sentPills(none).pills, sentPills(none).looked]).toEqual([[], "Looked at 13 tables."]);
    // a menu nothing was chosen from says what it went without: the model never saw that column
    const kept = sent({ sources: [...menu, source({ offered: true, columns_kept_back: 1 })] });
    expect(sentPills(kept).words).toBe("Names and types · 1 column kept back");
    // the catalog's registered flows are counted apart from its tables, and a chosen one is a pill
    const flow = (name: string, chosen = false) =>
      source({
        name,
        kind: "flow",
        columns: 0,
        offered: true,
        id: 7,
        ...(chosen ? { chosen } : {}),
      });
    const withFlows = sent({
      sources: [...menu, flow("nightly orders load", true), flow("customer cleanup")],
      looked_first: null,
    });
    expect(sentPills(withFlows).looked).toBe(
      "Looked at 13 tables and 2 flows; chose nightly orders load.",
    );
    expect(sentPills(withFlows).pills.map((p) => [p.label, p.mark])).toEqual([
      ["nightly orders load", "chosen"],
    ]);
    expect(sentPills(sent({ sources: [flow("customer cleanup")] })).looked).toBe(
      "Looked at 1 flow.",
    );
    const followed = sent({ turns: 1, sources: [source({ chosen: true })] });
    expect([labels(followed), sentPills(followed).looked]).toEqual([
      [["orders", "fa-table", "chosen"]],
      "",
    ]);
  });

  it("draws a table the chat was given as a pill, and counts it when the catalog listed it too", () => {
    const listed = sent({
      sources: [
        source({
          name: "cat.sales.sales",
          followed: true,
          named: true,
          offered: true,
          chosen: true,
        }),
        source({ name: "cat.sales.sales_by_region", followed: true, offered: true }),
        source({ name: "cat.parts.partsupp", offered: true, chosen: true }),
        source({ name: "cat.parts.part", offered: true }),
      ],
    });
    const shown = sentPills(listed);
    expect(shown.looked).toBe("Looked at 4 tables; chose sales and partsupp.");
    expect(shown.pills.map((p) => [p.label, p.mark])).toEqual([
      ["sales", "chosen"],
      ["sales_by_region", null],
      ["partsupp", "chosen"],
    ]);
  });

  it("shows a profile's table alone, an agent run's flow with Live's rows, and on-device values", () => {
    const profile = sent({
      level: "values",
      calls: ["profile"],
      sources: [source({ columns_kept_back: 1 })],
      facts: { roles: 1 },
    });
    expect(sentPills(profile).pills.map((p) => [p.label, p.columns])).toEqual([["orders", []]]);
    expect(sentPills(profile).words).toBe(
      "Names, types and values · 1 column kept back · 1 fact from the catalog",
    );

    const agent = sent({
      level: "values",
      calls: ["agent_live"],
      turns: 4,
      sources: [source({ name: "Daily sync", kind: "flow", open: true, rows_sampled: 5 })],
    });
    expect(labels(agent)).toEqual([["This flow", "fa-diagram-project", null]]);
    expect(sentPills(agent).words).toBe("Names, types and 5 sample rows · with the chat so far");

    const onDevice = sent({
      level: "values",
      on_device: true,
      sources: [source({ name: "Daily sync", kind: "flow", open: true })],
    });
    expect(sentPills(onDevice).words).toBe("Names, types and settings, kept on this computer");
    expect(sentPills(sent({ level: "nothing", calls: ["code"] })).words).toBe(
      "Nothing from the page",
    );
  });

  it("names the error when an explained failure's error text went whole", () => {
    const failed = (error?: boolean) =>
      sent({
        level: "values",
        calls: ["explain"],
        sources: [source({ name: "Filter data", kind: "node", error })],
      });
    expect(sentPills(failed(true)).words).toBe("Names, types, settings and the error");
    expect(sentPills(failed()).words).toBe("Names, types and settings");
  });

  it("shows the full name where two tables share a short one", () => {
    const two = sent({
      sources: [source({ name: "a.sales.orders" }), source({ name: "b.crm.orders" })],
    });
    expect(labels(two).map(([label]) => label)).toEqual(["a.sales.orders", "b.crm.orders"]);
  });
});
