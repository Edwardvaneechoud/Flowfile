import { describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({ getTable: vi.fn(), getDashboard: vi.fn() }));

vi.mock("../../api/catalog.api", () => ({
  CatalogApi: { getTable: mocks.getTable, getDashboard: mocks.getDashboard },
}));

import { applyChecks, checkReference, type ReferenceCheck } from "./contextCheck";
import { pageContext, type PageState } from "./pageContext";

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
});
