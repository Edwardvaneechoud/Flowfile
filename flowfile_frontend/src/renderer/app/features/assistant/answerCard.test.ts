// The answer card's words: the checks line, the waiting line and the chart an answer's rows draw.

import { describe, expect, it } from "vitest";
import type { AssistantTask, SentSource } from "../../api/assistant.api";
import {
  chartOf,
  checkedBeforeText,
  checksLine,
  claimsText,
  notesOf,
  numericColumns,
  waitingText,
} from "./answerCard";

const answer = (over: Partial<AssistantTask>): AssistantTask =>
  ({
    id: "t1",
    kind: "ask",
    status: "done",
    outcome: "answer",
    sentence: "Qorvath sold the most.",
    shape: null,
    facts: [{ kind: "cell", text: "120", row: 0, column: "total", node: 3 }],
    assumptions: [],
    table: null,
    code: "df = ff.read_csv('sales.csv')",
    tables: [],
    sent: null,
    usage: null,
    ...over,
  }) as AssistantTask;

const table = (columns: string[], types: string[], rows: unknown[][]) => ({
  columns,
  types,
  rows,
  truncated: false,
});

const BY_CITY = ["city", "total"];
const TEXT_INT = ["String", "Int64"];
const BY_MONTH = ["month", "total"];
const DATE_FLOAT = ["Date", "Float64"];

describe("checksLine", () => {
  it("says what was read and what was sent, and nothing that holds for every answer", () => {
    const sent: SentSource = {
      name: "sales",
      columns: ["city"],
      rows_sampled: 5,
      columns_kept_back: 1,
      facts: 1,
    };
    const rows = [
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ];
    expect(
      checksLine(
        answer({
          tables: [{ path: "/uploads/sales.csv" }, { table_id: 12, name: "orders" }],
          table: table(BY_CITY, TEXT_INT, rows),
          sent: { sources: [sent] },
          usage: { calls: 2 },
        }),
      ),
    ).toBe(
      "Read sales.csv, orders · 3 rows in the result · names, types and 5 sample rows sent · " +
        "1 column kept back · 2 model calls",
    );
    expect(
      checksLine(
        answer({
          table: { ...table(["n"], ["Int64"], [[1]]), truncated: true },
          sent: { sources: [{ ...sent, rows_sampled: 0, columns_kept_back: 0 }] },
        }),
      ),
    ).toBe("First 1 row of the result · names and types sent, no values");
  });
});

describe("notesOf and claimsText", () => {
  it("marks the notes that change what the number covers, and words the model's claims as its own", () => {
    const notes = notesOf(
      answer({
        notes: [
          { kind: "rows", text: "Covers only the first 50 rows of orders." },
          { kind: "join", text: "Joined orders to customers on cust_ref = acct." },
          { kind: "fan_out", text: "This join returns more rows than orders has." },
          { kind: "retry", text: "The first try matched no rows. Changed since: filter removed." },
          { kind: "metric_reading", text: "Read as: revenue, where region = west." },
          { kind: "ties", text: "" },
          { kind: "empty", text: "No rows are left after the filter, so the count is 0." },
          { kind: "period", text: "The orders run from 3 January 2025 to 28 June 2025." },
        ],
      }),
    );
    expect(notes.map((note) => note.warning)).toEqual([
      true,
      false,
      true,
      true,
      false,
      true,
      false,
    ]);
    expect(notesOf(answer({}))).toEqual([]);

    expect(claimsText(["revenue"])).toBe("Says it used the metric revenue");
    expect(claimsText(["revenue", "orders"])).toBe("Says it used the metrics revenue, orders");
    expect(claimsText(null)).toBe("");
  });
});

describe("waitingText", () => {
  it("says what is happening until the task ends, and nothing once it has", () => {
    expect(waitingText({ kind: "ask", status: "queued" })).toBe("Waiting to start…");
    expect(waitingText({ kind: "ask", status: "running" })).toBe("Writing a flow and running it…");
    expect(waitingText({ kind: "profile", status: "running" })).toBe("Profiling every column…");
    expect(waitingText({ kind: "ask", status: "done" })).toBe("");
    expect(waitingText({ kind: "ask", status: "failed" })).toBe("");
  });
});

describe("checkedBeforeText", () => {
  it("names the day the person checked an answer to the question, and says nothing without one", () => {
    expect(checkedBeforeText({ task_id: "t0", judged_at: "2026-03-04T12:00:00Z" })).toBe(
      "You checked an answer to this question on 4 March 2026.",
    );
    expect(checkedBeforeText({ task_id: "t0", judged_at: "not a date" })).toBe(
      "You checked an answer to this question before.",
    );
    expect(checkedBeforeText(null)).toBe("");
    expect(checkedBeforeText(undefined)).toBe("");
  });
});

describe("chartOf", () => {
  it("draws bars for a ranking, a line for a trend, and nothing it cannot read", () => {
    const ranked = [
      ["a", 40],
      ["b", 10],
    ];
    expect(chartOf(answer({ shape: "ranking", table: table(BY_CITY, TEXT_INT, ranked) }))).toEqual(
      expect.objectContaining({
        kind: "bar",
        measure: "total",
        bars: [expect.objectContaining({ share: 100 }), expect.objectContaining({ share: 25 })],
      }),
    );

    const months = [
      ["2026-01-01", 1],
      ["2026-02-01", 2],
    ];
    const trend = chartOf(answer({ shape: "trend", table: table(BY_MONTH, DATE_FLOAT, months) }));
    expect(trend?.kind).toBe("line");

    const onePoint = table(BY_MONTH, DATE_FLOAT, months.slice(0, 1));
    expect(chartOf(answer({ shape: "trend", table: onePoint }))).toBeNull();

    const twoNumbers = table(
      ["city", "orders", "total"],
      ["String", "Int64", "Int64"],
      [["a", 1, 2]],
    );
    expect(chartOf(answer({ shape: "grouping", table: twoNumbers }))).toBeNull();
  });
});

describe("numericColumns", () => {
  it("marks the columns that hold numbers, by type or else by their values", () => {
    expect(numericColumns(table(BY_CITY, TEXT_INT, [["a", 1]]))).toEqual([false, true]);
    expect(numericColumns({ ...table(BY_CITY, [], [["a", 1]]), types: [] })).toEqual([false, true]);
    expect(numericColumns(null)).toEqual([]);
  });
});
