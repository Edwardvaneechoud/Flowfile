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

  const reader = (nodeId: number, path: string): StagedAddition => ({
    ...add("read", nodeId, [], []),
    settings: { node_id: nodeId, received_file: { path } },
    predicted_output_schema: null,
  });
  const heading = (row: Element) => text(row.querySelector(".ai-diff-preview__step-name"));

  it("tells two readers apart by file, in words and without a line about columns it cannot predict", async () => {
    const join: StagedAddition = {
      ...add("join", 3, [1], []),
      settings: {
        node_id: 3,
        join_input: { how: "left", join_mapping: [{ left_col: "sku", right_col: "sku" }] },
      },
      insertion_context: { upstream_node_ids: [1], right_input_node_id: 2, pos_x: 0, pos_y: 0 },
    };
    const wired = {
      connection: {
        output_connection: { node_id: 1, connection_class: "output-0" },
        input_connection: { node_id: 3, connection_class: "input-0" },
      },
      audit_id: null,
    };
    const diff = {
      ...diffOf([reader(1, "/in/orders.csv"), reader(2, "/in/products.csv"), join]),
      connections_added: [wired],
    };
    const el = await mountIn(AiDiffPreview, { props: { diff } });
    const rows = steps(el);

    expect(heading(rows[0]!)).toBe("read · orders.csv");
    expect(heading(rows[1]!)).toBe("read · products.csv");
    expect(heading(rows[2]!)).toBe("join · left join on sku");
    expect(text(rows[2]!)).toContain("After read (orders.csv), right input read (products.csv)");
    // the join's own row says it already
    expect(el.querySelector('[data-testid="ai-diff-connection"]')).toBeNull();

    heads(el)[0]!.click();
    await settle();
    expect(text(el.querySelector(".ai-diff-preview__rules"))).toBe("/in/orders.csv");
    expect(text(el)).not.toContain("No predicted output");
    expect(text(el)).not.toContain("{");
  });

  it("shows a changed step's rule before and after", async () => {
    const settings = (formula: string) => ({
      node_id: 5,
      filter_input: { mode: "advanced", advanced_filter: formula },
    });
    const diff: GraphDiffPayload = {
      ...diffOf([]),
      deletions: [],
      modifications: [
        {
          node_id: 5,
          node_type: "filter",
          old_settings: settings("[a] > 1"),
          new_settings: settings("[a] > 2"),
          predicted_output_schema: null,
          audit_id: null,
        },
      ],
    };
    const el = await mountIn(AiDiffPreview, { props: { diff } });
    const rules = Array.from(el.querySelectorAll(".ai-diff-preview__rules")).map((list) =>
      text(list),
    );

    expect(rules).toEqual(["Keeps rows where [a] > 1", "Keeps rows where [a] > 2"]);
    expect(text(el.querySelector(".ai-diff-preview__step-place"))).toBe(
      "Step #5. Settings changed: [a] > 2",
    );
  });

  it("puts the warnings above the steps, the serious ones first, and opens the step one is about", async () => {
    const diff: GraphDiffPayload = {
      ...diffOf(chain),
      warnings: [
        { kind: "note", message: "Only a note.", node_id: null },
        { kind: "will_fail", message: "Formula will fail.", node_id: 3 },
      ],
    };
    const accept = vi.fn();
    const el = await mountIn(AiDiffPreview, { props: { diff, onAccept: accept } });
    const lines = Array.from(el.querySelectorAll('[data-testid="ai-diff-warning"]'));

    expect(lines.map((line) => text(line))).toEqual(["Formula will fail.", "Only a note."]);
    expect(lines[0]!.classList.contains("ai-diff-preview__warning--serious")).toBe(true);
    expect(lines[1]!.classList.contains("ai-diff-preview__warning--serious")).toBe(false);
    expect(
      lines[1]!.compareDocumentPosition(steps(el)[0]!) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    expect(lines[1]!.querySelector("button")).toBeNull();

    lines[0]!.querySelector("button")!.click();
    await settle();
    expect(steps(el)[2]!.classList.contains("is-open")).toBe(true);

    el.querySelector<HTMLButtonElement>(".ai-diff-preview__btn--primary")!.click();
    expect(accept).toHaveBeenCalledTimes(1);
  });

  it("shows the model's note without the app's list of steps, which the rows already show", async () => {
    const said = async (rationale: string) => {
      const el = await mountIn(AiDiffPreview, { props: { diff: { ...diffOf(chain), rationale } } });
      return el.querySelector('[data-testid="ai-diff-summary"]');
    };
    const steps = "Adds 1 step: Formula ([a]*[b]*2). Removes 2 steps: Sort data, Filter data.";

    expect(text(await said(`${steps}\nThe model's note: Uses **both** columns.`))).toBe(
      "The model's note: Uses both columns.",
    );
    expect(await said(steps)).toBeNull();
    expect(await said("Changes how the steps are connected.")).toBeNull();
    expect(text(await said("Adds a **formula**."))).toBe("Adds a formula.");
  });
});
