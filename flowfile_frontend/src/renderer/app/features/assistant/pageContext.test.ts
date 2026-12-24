import { describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({ getTable: vi.fn(), getDashboard: vi.fn() }));

vi.mock("../../api/catalog.api", () => ({
  CatalogApi: { getTable: mocks.getTable, getDashboard: mocks.getDashboard },
}));

import { applyChecks, checkReference, type ReferenceCheck } from "./contextCheck";
import { chipKind, pageContext, refId, type PageState } from "./pageContext";

const page = (state: Partial<PageState>): PageState => ({
  routeName: null,
  query: {},
  params: {},
  flowId: -1,
  nodes: [],
  ...state,
});

const TABLE = "ref:table:12";
const DASHBOARD = "ref:dashboard:7";

describe("the assistant dock's page context", () => {
  it("takes the flow and nodes in the Designer, the item in view elsewhere, nothing on Home", () => {
    const selected = { id: 2, label: "Filter" };
    expect(
      pageContext(page({ routeName: "designer", flowId: 4, nodes: [selected, selected] })),
    ).toEqual([
      { kind: "flow", key: "flow:4", label: "This flow", flowId: 4 },
      { kind: "nodes", key: "nodes:4:2", label: "Filter", flowId: 4, nodeIds: [2] },
    ]);
    expect(pageContext(page({ routeName: "designer", flowId: -1 }))).toEqual([]);
    expect(
      pageContext(page({ routeName: "catalog", query: { tab: "catalog", tableId: "12" } })),
    ).toEqual([{ kind: "ref", key: TABLE, label: "This table", refKind: "table", id: "12" }]);
    expect(pageContext(page({ routeName: "dashboard-view", params: { id: "7" } }))).toEqual([
      { kind: "ref", key: DASHBOARD, label: "This dashboard", refKind: "dashboard", id: "7" },
    ]);
    expect(pageContext(page({ routeName: "home", flowId: 4 }))).toEqual([]);
  });

  it("takes a remote catalog's table and schema by their negative ids, and no other kind", () => {
    const catalog = (query: Record<string, string>) =>
      pageContext(page({ routeName: "catalog", query: { tab: "catalog", ...query } }));
    expect(catalog({ tableId: "-12" })).toEqual([
      { kind: "ref", key: "ref:table:-12", label: "This table", refKind: "table", id: "-12" },
    ]);
    expect(catalog({ semanticNamespaceId: "-9" }).map((c) => c.key)).toEqual(["ref:namespace:-9"]);
    expect(catalog({ namespaceId: "-9" }).map((c) => c.key)).toEqual(["ref:namespace:-9"]);
    expect(catalog({ flowId: "-3", scheduleId: "-4", artifactId: "-5", tableId: "-0" })).toEqual(
      [],
    );
    expect(pageContext(page({ routeName: "dashboard-view", params: { id: "-7" } }))).toEqual([]);
    expect([refId("table", "-12"), refId("namespace", "-9"), refId("table", "12")]).toEqual([
      -12, -9, 12,
    ]);
    expect([refId("flow", "-3"), refId("dashboard", "-7"), refId("table", "0")]).toEqual([
      null,
      null,
      null,
    ]);
  });

  it("drops and names a chip its page's route refuses, and names the ones it answers", async () => {
    mocks.getTable.mockRejectedValueOnce({ response: { status: 404 } });
    mocks.getDashboard.mockRejectedValueOnce({ response: { status: 403 } });
    const checks = new Map<string, ReferenceCheck>([
      [TABLE, await checkReference("table", "12")],
      [DASHBOARD, await checkReference("dashboard", "7")],
    ]);
    const items = [
      ...pageContext(page({ routeName: "catalog", query: { tableId: "12" } })),
      ...pageContext(page({ routeName: "dashboard-view", params: { id: "7" } })),
    ];
    expect(applyChecks(items, checks, new Set())).toEqual({
      chips: [],
      dropped: ["This table", "This dashboard"],
    });

    mocks.getTable.mockResolvedValueOnce({ name: "orders" });
    checks.set(TABLE, await checkReference("table", "12"));
    expect(mocks.getTable).toHaveBeenLastCalledWith(12);
    expect(applyChecks(items, checks, new Set()).chips).toEqual([
      { kind: "ref", key: TABLE, label: "orders", refKind: "table", id: "12" },
    ]);
  });

  it("takes the Node Designer's draft as the node chip, keyed by its draft, none for code only", () => {
    const node = { draftId: 3, name: "Trim text", status: "Unsaved" as const };
    const [chip] = pageContext(page({ routeName: "nodeDesigner", node }));
    expect(chip).toEqual({
      kind: "customNode",
      key: "customNode:3",
      label: "Trim text",
      draftId: 3,
      status: "Unsaved",
    });
    expect(chipKind(chip)).toBe("custom_node");
    expect(
      pageContext(page({ routeName: "nodeDesigner", node: { ...node, draftId: 4, name: " " } })),
    ).toEqual([expect.objectContaining({ key: "customNode:4", label: "New node" })]);
    expect(pageContext(page({ routeName: "nodeDesigner", node: null }))).toEqual([]);
    // the chip is the designer's only: another page takes none
    expect(pageContext(page({ routeName: "home", node }))).toEqual([]);
    // a removed chip stays removed for that draft only
    const removed = new Set(["customNode:3"]);
    expect(applyChecks([chip], new Map(), removed).chips).toEqual([]);
    const next = pageContext(page({ routeName: "nodeDesigner", node: { ...node, draftId: 5 } }));
    expect(applyChecks(next, new Map(), removed).chips).toHaveLength(1);
  });
});
