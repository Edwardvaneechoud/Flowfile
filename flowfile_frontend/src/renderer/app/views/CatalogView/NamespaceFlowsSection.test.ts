// @vitest-environment happy-dom
// A catalog's page lists its flows with the summary of each description.
import { describe, expect, it, vi } from "vitest";
import { flow, ns } from "../../__fixtures__/catalogTree";
import { mountIn, settle, text } from "../../__fixtures__/mount";
import type { FlowRegistration, NamespaceTree } from "../../types/catalog.types";
import NamespaceFlowsSection from "./NamespaceFlowsSection.vue";

const schema = (id: number, name: string, flows: FlowRegistration[]) =>
  ns({ id, name, level: 1, parent_id: 1, flows });

const mount = async (namespace: NamespaceTree) => {
  const viewed = vi.fn();
  const host = await mountIn(NamespaceFlowsSection, {
    props: { namespace, onViewFlow: viewed },
  });
  const rows = () =>
    Array.from(host.querySelectorAll<HTMLElement>("[data-testid='namespace-flow']"));
  return { host, viewed, rows };
};

describe("NamespaceFlowsSection", () => {
  it("lists each flow once with its schema and summary, and opens the one clicked", async () => {
    const orders = flow({ id: 4, name: "orders", summary: "Weekly revenue per region." });
    const { rows, viewed } = await mount(
      ns({
        flows: [orders],
        children: [
          schema(2, "Unnamed Flows", [flow({ id: 5, name: "scratch" })]),
          schema(3, "sales", [orders, flow({ id: 6, name: "gone", file_exists: false })]),
        ],
      }),
    );

    expect(rows().map((row) => text(row))).toEqual([
      "orderssalesWeekly revenue per region.",
      "scratchUnnamed Flows",
    ]);
    rows()[0].click();
    expect(viewed).toHaveBeenCalledWith(4);
  });

  it("shows the first eight until asked for all, and nothing for a catalog without flows", async () => {
    const many = Array.from({ length: 11 }, (_, i) => flow({ id: i + 1, name: `f${i}` }));
    const { host, rows } = await mount(ns({ children: [schema(2, "sales", many)] }));
    expect(rows()).toHaveLength(8);
    host.querySelector<HTMLElement>("[data-testid='namespace-flows-all']")!.click();
    await settle();
    expect(rows()).toHaveLength(11);

    expect((await mount(ns())).host.querySelector("section")).toBeNull();
  });
});
