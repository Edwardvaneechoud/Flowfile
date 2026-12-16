import { describe, expect, it } from "vitest";
import type { RecordDetail, RecordLine } from "../../api/ai.api";
import {
  byDay,
  changeFacts,
  filterInForce,
  filtersShown,
  linesShown,
  secondLine,
  withoutAskedAgain,
} from "./history";

const line = (over: Partial<RecordLine>): RecordLine => ({
  id: "r",
  kind: "ask",
  status: "done",
  outcome: "answer",
  question: "How many sales?",
  sentence: null,
  message: null,
  flow_id: null,
  flow_name: null,
  op_count: null,
  steps: null,
  change: null,
  verdict: null,
  provider: "openai",
  model: "m",
  created_at: "2026-12-10T09:00:00Z",
  ...over,
});
const judged = (verdict: "right" | "not_right") => ({
  verdict,
  note: null,
  at: "2026-12-10T10:00:00Z",
});

describe("History's second line", () => {
  it("says what came of each kind: the answer, the change and what became of it, or that it stopped", () => {
    const steps = { added: ["Group by", "Sort"], changed: 0, removed: 0 };
    const change = (over: Partial<RecordLine>) =>
      line({ kind: "agent", outcome: "proposed", flow_name: "Sales", op_count: 2, ...over });

    expect(secondLine(line({ sentence: "There are 3 sales." }))).toBe("There are 3 sales.");
    expect(secondLine(line({ outcome: "abstain", message: "No table holds sales." }))).toBe(
      "No table holds sales.",
    );
    expect(secondLine(line({ kind: "profile", sentence: "5 rows and 2 columns." }))).toBe(
      "5 rows and 2 columns.",
    );

    const accepted = secondLine(
      change({ steps, change: { action: "accepted", at: "2026-12-10T09:05:00Z" } }),
    );
    expect(accepted).toContain("2 steps added to Sales");
    expect(accepted).toContain("accepted");
    expect(secondLine(change({ steps, change: { action: "rejected", at: "x" } }))).toContain(
      "rejected",
    );
    expect(secondLine(change({ steps }))).toMatch(/not decided\.$/);
    // a record from before the steps were kept still says how many changes it staged
    expect(secondLine(change({ op_count: 3 }))).toContain("3 changes staged in Sales");
    expect(secondLine(change({ steps: { added: ["Filter"], changed: 1, removed: 0 } }))).toContain(
      "1 step added and 1 step changed in Sales",
    );

    const nothing = secondLine(change({ outcome: "answered", op_count: 0, flow_name: null }));
    expect(nothing).toContain("Nothing staged");
    expect(secondLine(change({ status: "failed", op_count: null }))).toContain("Stopped");
    expect(secondLine(change({ status: "running", op_count: null }))).toContain("Still working");
  });

  it("says an ask answered from the names and types was, and lists it once asked again", () => {
    const named = line({ id: "n", outcome: "explanation", question: "What columns do I have?" });
    expect(secondLine(named)).toBe("Answered from the names and types.");
    const asked = line({ id: "later", question: "what columns do I have?" });
    expect(withoutAskedAgain([asked, named]).map((l) => l.id)).toEqual(["later", "n"]);
  });
});

describe("History's days", () => {
  it("puts the records under Today, Yesterday and then the date, in the order they came", () => {
    const now = new Date(2026, 11, 10, 15, 0);
    const at = (d: Date) => d.toISOString();
    const lines = [
      line({ id: "a", created_at: at(new Date(2026, 11, 10, 14, 0)) }),
      line({ id: "b", created_at: at(new Date(2026, 11, 10, 0, 5)) }),
      line({ id: "c", created_at: at(new Date(2026, 11, 9, 23, 55)) }),
      line({ id: "d", created_at: at(new Date(2026, 11, 7, 12, 0)) }),
      // core sends a time without a zone, which is UTC
      line({ id: "e", created_at: "2025-06-01T12:00:00" }),
    ];

    const groups = byDay(lines, now);

    expect(groups.map((g) => g.lines.map((l) => l.id))).toEqual([["a", "b"], ["c"], ["d"], ["e"]]);
    expect(groups[0].heading).toBe("Today");
    expect(groups[1].heading).toBe("Yesterday");
    expect(groups[2].heading).not.toMatch(/Today|Yesterday/);
    expect(groups[3].heading).toContain("2025");
  });
});

describe("History's filters", () => {
  it("shows a filter only when it would change the list, and falls back to All when it no longer would", () => {
    const answers = [line({ id: "a" }), line({ id: "p", kind: "profile" })];
    expect(filtersShown(answers)).toEqual([]);

    const mixed = [
      line({ id: "a", verdict: judged("right") }),
      line({ id: "c", kind: "agent", op_count: 0 }),
      line({ id: "n", verdict: judged("not_right") }),
    ];
    expect(filtersShown(mixed)).toEqual(["all", "answers", "changes", "right", "not-right"]);
    expect(linesShown(mixed, "answers").map((l) => l.id)).toEqual(["a", "n"]);
    expect(linesShown(mixed, "changes").map((l) => l.id)).toEqual(["c"]);
    expect(linesShown(mixed, "not-right").map((l) => l.id)).toEqual(["n"]);
    expect(linesShown(mixed, "all")).toBe(mixed);

    // every row is marked right: that filter would show the same list
    const allRight = [
      line({ id: "a", verdict: judged("right") }),
      line({ id: "b", verdict: judged("right") }),
    ];
    expect(filtersShown(allRight)).toEqual([]);

    // the last flow change forgotten
    const left = mixed.filter((l) => l.id !== "c");
    expect(filterInForce("changes", filtersShown(left))).toBe("all");
    expect(filterInForce("right", filtersShown(left))).toBe("right");
  });

  it("lists a question that got no answer once when it was asked again", () => {
    const asked = (id: string, over: Partial<RecordLine>): RecordLine =>
      line({ id, question: "How many employees do we have?", outcome: "abstain", ...over });
    // newest first, as core lists them
    const rows = [
      asked("c", {}),
      asked("b", { question: " how many employees do we have? " }),
      asked("a", {}),
      asked("j", { verdict: judged("not_right") }),
      asked("x", { outcome: "answer" }),
      asked("p", { kind: "profile" }),
      asked("g", { kind: "agent" }),
      line({ id: "other" }),
    ];
    expect(withoutAskedAgain(rows).map((r) => r.id)).toEqual(["c", "j", "x", "p", "g", "other"]);
  });
});

describe("A flow change's card", () => {
  it("names the steps it added and what became of it, and copes with a record that kept neither", () => {
    const now = new Date(2026, 11, 10, 15, 0);
    const detail = (over: Partial<RecordDetail>): RecordDetail => ({
      ...line({ kind: "agent", outcome: "proposed", flow_name: "Sales", op_count: 2 }),
      sent: null,
      usage: null,
      diff_id: "d-1",
      error_code: null,
      error_message: null,
      finished_at: null,
      ...over,
    });
    const value = (facts: { label: string; value: string }[], label: string) =>
      facts.find((f) => f.label === label)?.value;

    const kept = changeFacts(
      detail({
        steps: { added: ["Group by", "Sort"], changed: 0, removed: 1 },
        change: { action: "accepted", at: new Date(2026, 11, 10, 14, 5).toISOString() },
      }),
      now,
    );
    expect(value(kept, "Steps added")).toBe("Group by, Sort");
    expect(value(kept, "Also")).toContain("1 step removed");
    expect(value(kept, "What became of it")).toMatch(/^Accepted today at /);

    const older = changeFacts(detail({ flow_name: null }), now);
    expect(value(older, "Steps added")).toBeUndefined();
    expect(value(older, "Changes")).toContain("2 changes staged");
    expect(value(older, "What became of it")).toContain("Not decided yet");
    // a change another run replaced, or one from before a restart, is no longer waiting
    expect(value(changeFacts(detail({}), now, false), "What became of it")).toContain(
      "can no longer be accepted",
    );
    expect(
      value(changeFacts(detail({ op_count: 0, outcome: "answered" }), now), "What became of it"),
    ).toContain("Nothing staged");
  });
});
