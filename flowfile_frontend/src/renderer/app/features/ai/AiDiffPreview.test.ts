// @vitest-environment happy-dom
// A staged change shows one folded row per step with what it does to the columns; opening a row
// shows only the difference.
import { describe, expect, it, vi } from "vitest";
import { ref } from "vue";
import { mountIn, settle, text } from "../../__fixtures__/mount";
import type { GraphDiffPayload, StagedAddition, StagedSchemaColumn } from "./aiDiffTypes";

vi.mock("../assistant/host", async () => {
  const { fakeAssistantHost } = await import("../../__fixtures__/assistantHost");
  const { host } = fakeAssistantHost({ flowId: 1 });
  return { assistantHost: () => host };
});
vi.mock("../../composables/useNodes", () => ({
  fetchNodeTemplates: async () => [
    { item: "catalog_reader", name: "Read from Catalog", image: "catalog_reader.svg" },
    { item: "formula", name: "Formula", image: "formula.svg" },
  ],
}));
vi.mock("../../composables/useCustomNodeIcon", () => ({
  useNodeIconUrl: () => ref("icon.svg"),
}));

import AiDiffPreview from "./AiDiffPreview.vue";

const col = (name: string, data_type = "String"): StagedSchemaColumn => ({
  name,
  data_type,
  nullable: null,
});

const BASE = ["Date", "Pack", "City"].map((name) => col(name));

const add = (
  nodeType: string,
  nodeId: number,
  upstream: number[],
  schema: StagedSchemaColumn[],
): StagedAddition => ({
  node_type: nodeType,
  settings: { node_id: nodeId },
  insertion_context: { upstream_node_ids: upstream, right_input_node_id: null, pos_x: 0, pos_y: 0 },
  predicted_output_schema: schema,
  audit_id: null,
});

const diffOf = (additions: StagedAddition[]): GraphDiffPayload => ({
  diff_id: "d1",
  session_id: "s1",
  flow_id: 1,
  rationale: null,
  additions,
  modifications: [],
  connections_added: [],
  deletions: [{ delete_node_id: 9, audit_id: null }],
  connections_removed: [],
});

const steps = (el: HTMLElement) => Array.from(el.querySelectorAll('[data-testid="ai-diff-step"]'));
const heads = (el: HTMLElement) =>
  Array.from(el.querySelectorAll<HTMLButtonElement>("button.ai-diff-preview__step-head"));

describe("AiDiffPreview", () => {
  const chain = [
    add("catalog_reader", 1, [], BASE),
    add("unknown_type", 2, [1], BASE),
    add("formula", 3, [2], [...BASE, col("Pack numeric", "Float64")]),
  ];

  it("lists each step as one folded row, named as the palette names it", async () => {
    const el = await mountIn(AiDiffPreview, { props: { diff: diffOf(chain) } });
    const rows = steps(el).map((row) =>
      ["step-name", "step-place", "badge"].map((part) =>
        text(row.querySelector(`.ai-diff-preview__${part}`)),
      ),
    );

    expect(rows).toEqual([
      ["Read from Catalog", "New source", "3 columns"],
      ["unknown_type", "After Read from Catalog", "Same columns"],
      ["Formula", "After unknown_type", "+1 column"],
      ["#9", "Leaves the flow", "Removed"],
    ]);
    expect(el.querySelector('[data-testid="ai-diff-columns"]')).toBeNull();
    expect(text(el.querySelector(".ai-diff-preview__summary"))).toBe("3 new steps, 1 step removed");
  });

  it("opens a row on the columns it changes, and the whole list on request", async () => {
    const el = await mountIn(AiDiffPreview, { props: { diff: diffOf(chain) } });

    heads(el)[2]!.click();
    await settle();
    const body = el.querySelector('[data-testid="ai-diff-columns"]')!;
    const lines = (root: Element | null) =>
      Array.from(root?.querySelectorAll(".ai-diff-columns__row") ?? []).map((row) =>
        Array.from(row.children).map((part) => text(part)),
      );
    expect(lines(body)).toEqual([["+ Pack numeric", "Float64"]]);
    expect(text(body)).toContain("3 columns unchanged");

    body.querySelector<HTMLButtonElement>(".ai-diff-columns__toggle")!.click();
    await settle();
    expect(lines(el.querySelector('[data-testid="ai-diff-all-columns"]'))).toEqual([
      ["Date", "String"],
      ["Pack", "String"],
      ["City", "String"],
      ["Pack numeric", "Float64"],
    ]);
  });

  it("expands and collapses every row at once", async () => {
    const el = await mountIn(AiDiffPreview, { props: { diff: diffOf(chain) } });
    const all = el.querySelector<HTMLButtonElement>('[data-testid="ai-diff-expand-all"]')!;

    all.click();
    await settle();
    expect(el.querySelectorAll('[data-testid="ai-diff-columns"]').length).toBe(3);
    expect(text(all)).toBe("Collapse all");

    all.click();
    await settle();
    expect(el.querySelectorAll('[data-testid="ai-diff-columns"]').length).toBe(0);
  });

  it("opens a change of one step unfolded, with no expand-all", async () => {
    const el = await mountIn(AiDiffPreview, { props: { diff: diffOf([chain[0]!]) } });

    expect(text(el.querySelector('[data-testid="ai-diff-columns"]'))).toContain(
      "3 columns, all String",
    );
    expect(el.querySelector('[data-testid="ai-diff-expand-all"]')).toBeNull();
  });
});
