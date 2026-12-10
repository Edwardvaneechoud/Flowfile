import { describe, expect, it } from "vitest";
import type { TaskSummary } from "../../api/assistant.api";
import { answersShown, filterInForce, verdictCounts, withoutAskedAgain } from "./askAnswers";

const row = (id: string, verdict: "right" | "not_right" | null): TaskSummary => ({
  id,
  kind: "ask",
  status: "done",
  outcome: "answer",
  question: `Question ${id}`,
  sentence: null,
  message: null,
  verdict: verdict ? { verdict, note: null, at: "2026-12-09T10:00:00Z" } : null,
  created_at: null,
});

describe("My answers' filter", () => {
  it("counts the verdicts, shows the answers of one, and falls back to All when it has none left", () => {
    const rows = [row("a", "right"), row("b", null), row("c", "not_right"), row("d", "right")];
    const counts = verdictCounts(rows);
    expect(counts).toEqual({ right: 2, not_right: 1 });
    expect(answersShown(rows, "right").map((r) => r.id)).toEqual(["a", "d"]);
    expect(answersShown(rows, "not_right").map((r) => r.id)).toEqual(["c"]);
    expect(answersShown(rows, "all")).toBe(rows);

    expect(filterInForce("not_right", counts)).toBe("not_right");
    // the last answer marked not right forgotten
    const left = rows.filter((r) => r.id !== "c");
    expect(filterInForce("not_right", verdictCounts(left))).toBe("all");
    expect(verdictCounts([row("b", null)])).toEqual({ right: 0, not_right: 0 });
  });

  it("lists a question that got no answer once when it was asked again", () => {
    const asked = (id: string, over: Partial<TaskSummary>): TaskSummary => ({
      ...row(id, null),
      question: "How many employees do we have?",
      outcome: "abstain",
      ...over,
    });
    // newest first, as core lists them
    const rows = [
      asked("c", {}),
      asked("b", { question: " how many employees do we have? " }),
      asked("a", {}),
      asked("j", { verdict: { verdict: "not_right", note: null, at: "2026-12-09T10:00:00Z" } }),
      asked("x", { outcome: "answer" }),
      asked("p", { kind: "profile" }),
      row("other", null),
    ];
    expect(withoutAskedAgain(rows).map((r) => r.id)).toEqual(["c", "j", "x", "p", "other"]);
  });
});
