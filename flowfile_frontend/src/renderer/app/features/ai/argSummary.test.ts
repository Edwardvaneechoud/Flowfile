import { describe, expect, it } from "vitest";
import { summarizeToolArgs } from "./argSummary";

describe("argSummary", () => {
  it("says which kind of step a lookup reads about", () => {
    const line = (args: Record<string, unknown>) =>
      summarizeToolArgs("flowfile.schema.describe_step", args);

    expect(line({ node_type: "fuzzy_match" })).toBe("Reading how to set up fuzzy match");
    expect(line({})).toBe("Reading how to set up a step");
  });
});
