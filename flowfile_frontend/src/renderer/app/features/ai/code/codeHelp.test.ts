import { describe, expect, it } from "vitest";
import type { CodeHelpAnswer } from "../../../api/ai.api";
import { changeLines, checkLine, reasonText, textParts } from "./codeHelp";

const answer = (more: Partial<CodeHelpAnswer>): CodeHelpAnswer => ({
  code: "x = 1",
  explanation: null,
  checked: "not_checked",
  problem: null,
  line: null,
  columns: [],
  reason: null,
  provider: null,
  model: null,
  recordId: null,
  sent: null,
  ...more,
});

describe("changeLines", () => {
  it("shows a line that goes above the one that replaces it", () => {
    expect(changeLines("a\nb\nc\n", "a\nB\nc\nd")).toEqual([
      { text: "a", tone: "same" },
      { text: "b", tone: "removed" },
      { text: "B", tone: "added" },
      { text: "c", tone: "same" },
      { text: "d", tone: "added" },
    ]);
  });

  it("marks nothing in an empty editor", () => {
    expect(changeLines("  \n", "a\nb")).toEqual([
      { text: "a", tone: "same" },
      { text: "b", tone: "same" },
    ]);
  });

  it("keeps every line of both texts", () => {
    const before = "one\ntwo\nthree\nfour";
    const after = "zero\ntwo\nfour\nfive";
    const lines = changeLines(before, after);
    const text = (skip: string) =>
      lines
        .filter((l) => l.tone !== skip)
        .map((l) => l.text)
        .join("\n");
    expect(text("added")).toBe(before);
    expect(text("removed")).toBe(after);
  });
});

describe("checkLine", () => {
  const columns = ["a", "b", "c", "d", "e", "f", "g", "h"].map((name) => ({
    name,
    data_type: "String",
  }));

  it("names what the code gives", () => {
    expect(checkLine(answer({ checked: "ok", columns }))).toEqual({
      tone: "ok",
      text: "Gives a, b, c, d, e, f and 2 more",
    });
  });

  it("says what is wrong and where", () => {
    const line = checkLine(answer({ checked: "problem", problem: "No column x.", line: 3 }));
    expect(line).toEqual({
      tone: "problem",
      text: "This will not work yet (line 3). No column x.",
    });
  });

  it("says nothing about code that was not checked", () => {
    expect(checkLine(answer({}))).toBeNull();
  });
});

describe("reasonText", () => {
  it("prefers the model's own words", () => {
    const declined = answer({ code: null, reason: "no_code", explanation: "There is no price." });
    expect(reasonText(declined)).toBe("There is no price.");
    expect(reasonText(answer({ code: null, reason: "unchanged" }))).toBe(
      "The code already does this.",
    );
    expect(reasonText(answer({ code: null, reason: "timeout" }))).toContain("too long");
    expect(reasonText(answer({ code: null, reason: "cut_off" }))).toContain("cut off");
  });
});

it("draws text between backticks as code", () => {
  expect(textParts("Adds `total` per `city`.")).toEqual([
    { text: "Adds ", code: false },
    { text: "total", code: true },
    { text: " per ", code: false },
    { text: "city", code: true },
    { text: ".", code: false },
  ]);
});
