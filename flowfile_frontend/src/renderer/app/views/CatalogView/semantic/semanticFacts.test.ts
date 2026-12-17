import { describe, expect, it } from "vitest";
import { factKey, holdsFact } from "./semanticFacts";

describe("factKey", () => {
  it("compares in lower case, with runs of whitespace as one space and a closing full stop ignored", () => {
    const kept = 'For "Top product?": revenue is the sum of sale amounts.';
    expect(factKey('  for "TOP product?":\n revenue  is the sum of sale amounts ')).toBe(
      factKey(kept),
    );
    expect(
      holdsFact(
        ["Amounts are net.", kept],
        'FOR "top product?": REVENUE IS THE SUM OF SALE AMOUNTS',
      ),
    ).toBe(true);
    expect(holdsFact([kept], 'For "Top product?": revenue is the sum of paid amounts.')).toBe(
      false,
    );
    expect(factKey("v1.2")).toBe("v1.2");
  });
});
