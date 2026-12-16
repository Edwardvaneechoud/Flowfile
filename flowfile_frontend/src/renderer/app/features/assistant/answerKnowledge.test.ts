// The fact form, drafted or not, the metric name it fills in, and where an assumption is kept.
import { describe, expect, it, vi } from "vitest";
import type { KnowledgeMeasure, KnowledgePlace } from "../../api/assistant.api";

vi.mock("../../api/assistant.api", () => ({ AssistantApi: {} }));
vi.mock("../../api/ai.api", () => ({ judgeRecord: vi.fn() }));

import { ASSUMED_INTRO, createFactForm, keptAsMetric, keptOn, metricName } from "./answerKnowledge";

const PLACES: KnowledgePlace[] = [
  { kind: "column", table_id: 4, column: "status", label: "orders.status" },
  { kind: "schema", table_id: 4, column: null, label: "the sales schema's instructions" },
];

const MEASURE: KnowledgeMeasure = {
  table_id: 4,
  table: "sales",
  column: "amount",
  aggregate: "sum",
  name: "Total Revenue",
  label: "sum of amount",
  expression: 'SUM("amount")',
  known: null,
  known_description: null,
  taken: [],
};

describe("createFactForm", () => {
  it("drafts the place and the words from the reason, then says it waits for review", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: 1, text: "Status P means paid." }),
      saveFact: vi.fn().mockResolvedValue({
        status: "waiting",
        label: "in the instructions for the AI of schema sales",
      }),
    };
    const form = createFactForm(api, () => PLACES);

    const opening = form.openFromReason("P is paid, not pending");
    expect(form.state.step).toBe("drafting");
    await opening;
    expect(api.draftFact).toHaveBeenCalledWith("P is paid, not pending");
    expect(form.state).toMatchObject({
      step: "editing",
      placeIndex: 1,
      text: "Status P means paid.",
    });

    form.setText("Status P means paid, never pending.");
    await form.save();
    expect(api.saveFact).toHaveBeenCalledWith({
      kind: "schema",
      table_id: 4,
      column: null,
      text: "Status P means paid, never pending.",
    });
    expect(form.state.step).toBe("saved");
    expect(form.state.saved).toBe(
      "Proposed in the instructions for the AI of schema sales. It waits for review.",
    );
    expect(form.state.intro).toBeNull();
  });

  it("tells core the words were drafted when the draft is saved unchanged", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: 0, text: "Status P means paid." }),
      saveFact: vi.fn().mockResolvedValue({ status: "accepted", label: "orders.status" }),
    };
    const form = createFactForm(api, () => PLACES);

    await form.openFromReason("P is paid");
    await form.save();
    expect(api.saveFact).toHaveBeenCalledWith({
      kind: "column",
      table_id: 4,
      column: "status",
      text: "Status P means paid.",
      drafted: true,
    });
  });

  it("leaves the place and the words to the person when no draft comes back", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: null, text: null }),
      saveFact: vi.fn().mockResolvedValue({
        status: "accepted",
        label: "as a fact on column orders.status",
      }),
    };
    const form = createFactForm(api, () => PLACES);

    await form.openFromReason("P is paid");
    expect(form.state).toMatchObject({ step: "editing", placeIndex: null, text: "" });
    expect(form.canSave.value).toBe(false);
    await form.save();
    expect(api.saveFact).not.toHaveBeenCalled();

    form.setPlace(0);
    form.setText("P means paid.");
    expect(form.canSave.value).toBe(true);
    await form.save();
    expect(form.state.saved).toBe("Saved as a fact on column orders.status.");
    expect(form.state.savedPlace).toEqual(PLACES[0]);
  });

  it("keeps an assumption with its question, cut to 200 characters, and says the model assumed it", () => {
    const api = { draftFact: vi.fn(), saveFact: vi.fn() };
    const form = createFactForm(api, () => PLACES.slice(0, 1));

    form.openWithAssumption(
      "  What product has\n the most   revenue? ",
      "product revenue is the sum of sale amounts across all statuses.",
    );
    expect(form.state).toMatchObject({
      step: "editing",
      placeIndex: 0,
      text: 'For "What product has the most revenue?": product revenue is the sum of sale amounts across all statuses.',
      intro: ASSUMED_INTRO,
    });
    expect(ASSUMED_INTRO).toBe("This is what the model assumed to answer that question.");

    form.openWithAssumption("q".repeat(250), "amounts are net.");
    expect(form.state.text).toBe(`For "${"q".repeat(199)}…": amounts are net.`);
    expect(api.draftFact).not.toHaveBeenCalled();
  });
});

describe("metricName", () => {
  it("fills in the code's name, else that name with the column, else numbered, in lower case", () => {
    const measure = MEASURE;
    const form = createFactForm(
      { draftFact: vi.fn(), saveFact: vi.fn() },
      () => PLACES,
      undefined,
      {
        measures: () => [measure],
        saveMetric: vi.fn(),
      },
    );

    form.openWithAssumption("Top product?", "product revenue is the sum of sale amounts.");
    form.setMeasure(0);

    expect(form.state).toMatchObject({
      measureIndex: 0,
      placeIndex: null,
      name: "total_revenue",
      description: "Product revenue is the sum of sale amounts.",
    });
    expect(metricName({ ...measure, taken: ["total_revenue"] })).toBe("total_revenue_amount");
    expect(metricName({ ...measure, taken: ["total_revenue", "total_revenue_amount"] })).toBe(
      "total_revenue_amount_2",
    );
    expect(metricName({ ...measure, name: "amount", taken: ["amount"] })).toBe("amount_2");
  });
});

describe("keptAsMetric", () => {
  it("counts an assumption as kept only by a metric described in its words", () => {
    const suggested = {
      ...MEASURE,
      known: "total_amount",
      known_description: "The sum of amount over sales.",
    };
    const ours = {
      ...MEASURE,
      known: "revenue",
      known_description: "Product revenue is the sum of sale amounts.",
    };

    expect(keptAsMetric([suggested], "only paid orders count")).toBeNull();
    expect(keptAsMetric([suggested, ours], "product revenue is  the sum of sale amounts")).toBe(
      "Kept as the metric revenue",
    );
  });
});

describe("keptOn", () => {
  it("names the place an assumption is kept on, compared as core compares facts, also right after a save", async () => {
    const fact = 'For "Top product?": revenue is the sum of sale amounts.';
    const places: KnowledgePlace[] = [
      {
        kind: "table",
        table_id: 4,
        column: null,
        label: "Table sales",
        kept: ["Amounts are net."],
      },
      { kind: "column", table_id: 4, column: "amount", label: "Column sales.amount", kept: [] },
      { kind: "schema", table_id: 4, column: null, label: "Instructions for schema shop" },
    ];
    const assumption = "revenue is the sum of sale amounts";
    expect(keptOn(places, "Top product?", assumption)).toBeNull();
    expect(
      keptOn([{ ...places[2], kept: [fact.toUpperCase()] }], " Top  product? ", assumption),
    ).toBe("Kept in the instructions for schema shop");

    const onSaved = vi.fn((place: KnowledgePlace, text: string) => {
      places[1] = { ...place, kept: [text] };
    });
    const api = {
      draftFact: vi.fn(),
      saveFact: vi.fn().mockResolvedValue({ status: "kept", label: "on column sales.amount" }),
    };
    const form = createFactForm(api, () => places.slice(1, 2), onSaved);
    form.openWithAssumption("Top product?", assumption);
    await form.save();

    expect(form.state.saved).toBe("Already kept on column sales.amount.");
    expect(keptOn(places, "Top product?", `${assumption}.`)).toBe("Kept on column sales.amount");
  });
});
