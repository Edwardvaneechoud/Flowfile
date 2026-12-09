// What was sent, in one line, at each of the three levels.
import { describe, expect, it } from "vitest";
import { sentLine, type Sent } from "./sentLine";

const source = (rows: number, kept = 0) => ({
  name: "sales",
  kind: "table" as const,
  columns: 4,
  rows_sampled: rows,
  columns_kept_back: kept,
});

describe("sentLine", () => {
  it("says nothing was sent, names and types, or how many sample rows", () => {
    const nothing: Sent = { level: "nothing", sources: [], facts: {}, calls: ["chat"] };
    expect(sentLine(nothing)).toBe("Nothing about your data was sent");

    const structure: Sent = {
      level: "structure",
      sources: [source(0, 1)],
      facts: { metrics: ["revenue"], descriptions: 2 },
      calls: ["ask"],
    };
    // Approved facts go with the switch off too, so the line does not claim that no value went.
    expect(sentLine(structure)).toBe(
      "Names and types sent, no values outside the approved facts · 1 column kept back · " +
        "approved facts sent: the metric revenue, 2 descriptions",
    );
    expect(sentLine({ ...structure, facts: {} })).toBe(
      "Names and types sent, no values · 1 column kept back",
    );
    // Facts left out for naming a kept-back column are counted beside the columns, never as sent.
    expect(sentLine({ ...structure, facts: { metrics: ["revenue"], kept_back: 2 } })).toBe(
      "Names and types sent, no values outside the approved facts · 1 column kept back · " +
        "2 facts kept back · approved facts sent: the metric revenue",
    );
    expect(sentLine({ ...structure, facts: { kept_back: 0 } })).toBe(
      "Names and types sent, no values · 1 column kept back",
    );

    const values: Sent = {
      level: "values",
      sources: [source(5), source(3)],
      facts: {},
      calls: ["ask"],
    };
    expect(sentLine(values)).toBe("Names, types and 8 sample rows sent");
  });

  it("says values went to the on-device model and nothing left the computer", () => {
    const onDevice: Sent = {
      level: "values",
      sources: [source(5, 1)],
      facts: {},
      calls: ["chat"],
      on_device: true,
    };
    expect(sentLine(onDevice)).toBe(
      "Sent to the on-device model, nothing left this computer · 1 column kept back",
    );
    expect(sentLine({ ...onDevice, on_device: false })).toBe(
      "Names, types and 5 sample rows sent · 1 column kept back",
    );
  });
});
