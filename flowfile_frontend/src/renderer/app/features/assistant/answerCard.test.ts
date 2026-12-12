// @vitest-environment happy-dom
// The answer card's words: the checks line, the waiting line, the chart an answer's rows draw and
// the question it asks back with its picker's order; and the card of an ask answered from the names.

import { describe, expect, it, vi } from "vitest";
import { h } from "vue";
import { mountIn, text } from "../../__fixtures__/mount";
import type { AssistantTask, SentSource } from "../../api/assistant.api";

vi.mock("../../api/ai.api", () => ({
  judgeRecord: vi.fn(),
  AiDisabledError: class AiDisabledError extends Error {},
}));
vi.mock("../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({
    aiDisabled: false,
    canSetupLocal: false,
    loadProviders: vi.fn(),
    resolveSurface: () => ({ provider: null, model: null }),
  }),
}));
vi.mock("../../stores/catalog-store", () => ({ useCatalogStore: () => ({ allTables: [] }) }));
vi.mock("../../stores/assistant-ask-store", () => ({ ASK_MAX_SOURCES: 6 }));
vi.mock("../../components/ai/LocalModelSetupCard.vue", () => ({
  default: { render: () => h("div") },
}));
vi.mock("../../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));
vi.mock("./answerKnowledge", () => ({
  useAnswerKnowledge: () => ({
    canSave: false,
    confirmAssumption: vi.fn(),
    denyAssumption: vi.fn(),
  }),
}));
vi.mock("./AnswerKnowledge.vue", () => ({ default: { render: () => h("div") } }));
vi.mock("./AskTablePicker.vue", () => ({
  default: { render: () => h("div", { "data-testid": "ask-table-picker" }) },
}));

import AnswerCard from "./AnswerCard.vue";
import {
  askBack,
  chartOf,
  checkedBeforeText,
  checksLine,
  claimsText,
  decidedByReply,
  namesLine,
  notesOf,
  numericColumns,
  pickerOrder,
  schemasFirst,
  sentOf,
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
  it("says the rows read and in the result and the model calls; what went is the pills'", () => {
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
    ).toBe("3 rows in the result · 2 model calls");
    expect(
      checksLine(answer({ table: { ...table(["n"], ["Int64"], [[1]]), truncated: true } })),
    ).toBe("First 1 row of the result");
    // an older ask's own shape still becomes the pills' one
    expect(sentOf(answer({ sent: { sources: [sent] } }))?.sources[0]).toMatchObject({
      name: "sales",
      kind: "table",
      rows_sampled: 5,
    });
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

describe("askBack", () => {
  it("asks which table to use only for an ask that ended because the data at hand lacks the answer", () => {
    const ended = (reason: string, over: Partial<AssistantTask> = {}) =>
      answer({ outcome: "abstain", reason, sentence: null, ...over });
    expect(askBack(ended("no_table_found"), 6)).toEqual({
      kind: "table",
      text: "Which table should I use?",
      otherwise: null,
    });
    // the data may not hold it in any table, so the other way stays
    expect(askBack(ended("model_cannot"), 6)).toEqual({
      kind: "table",
      text: "Is the answer in another table?",
      otherwise: "Or ask about columns the data has.",
    });
    expect(askBack(ended("timeout"), 6)).toBeNull();
    expect(askBack(ended("model_cannot", { status: "running" }), 6)).toBeNull();
    expect(askBack(ended("no_table_found", { kind: "profile" }), 6)).toBeNull();
    expect(askBack(answer({ reason: "model_cannot" }), 6)).toBeNull();
  });

  it("asks nothing once the card holds as many files and tables as a question may read", () => {
    const tables = [1, 2, 3, 4, 5].map((id) => ({ table_id: id, name: `t${id}` }));
    const read = (more: AssistantTask["tables"]) =>
      answer({ outcome: "abstain", reason: "model_cannot", sentence: null, tables: more });
    expect(askBack(read(tables), 6)).not.toBeNull();
    expect(askBack(read([...tables, { path: "/data/sales.csv" }]), 6)).toBeNull();
  });
});

describe("decidedByReply", () => {
  it("names no model and asks no verdict for an ending no model reply decided", () => {
    const ended = (reason: string) => answer({ outcome: "abstain", reason, sentence: null });
    for (const reason of [
      "worker_unreachable",
      "source_unreadable",
      "kept_from_ai",
      "model_unavailable",
      "timeout",
    ]) {
      expect(decidedByReply(ended(reason)), reason).toBe(false);
    }
    for (const reason of ["model_cannot", "no_code", "not_built", "run_failed"]) {
      expect(decidedByReply(ended(reason)), reason).toBe(true);
    }
    expect(decidedByReply(answer({ outcome: "refused", reason: "sandbox_refused" }))).toBe(true);
    expect(decidedByReply(answer({ reason: null }))).toBe(true);
    // a profile keeps code's columns, but no model reply wrote its missing summary
    for (const reason of ["timeout", "kept_from_ai", "model_unavailable"]) {
      expect(decidedByReply(answer({ kind: "profile", reason })), reason).toBe(false);
    }
    expect(decidedByReply(answer({ kind: "profile", reason: "no_summary" }))).toBe(true);
    // no table found is the model's pick only when the model was asked; an empty menu asks none
    const notFound = (calls: number) =>
      answer({ outcome: "abstain", reason: "no_table_found", usage: { calls } });
    expect(decidedByReply(notFound(1))).toBe(true);
    expect(decidedByReply(notFound(0))).toBe(false);
  });
});

describe("the card's table picker order", () => {
  it("lists the schemas of the card's tables first, else the page's schema, then the rest by name", () => {
    const catalog = [
      { id: 1, namespace_id: 10 },
      { id: 2, namespace_id: 20 },
      { id: 3, namespace_id: null },
    ];
    expect(schemasFirst([2, 3], catalog, 30)).toEqual([20]);
    expect(schemasFirst([], catalog, 30)).toEqual([30]);
    expect(schemasFirst([9], catalog, null)).toEqual([]);

    const rows = [
      { name: "main.sales.orders", schemaId: 10 },
      { name: "main.crm.customers", schemaId: 20 },
      { name: "main.crm.accounts", schemaId: 20 },
      { name: "main.ads.clicks", schemaId: null },
    ];
    expect(pickerOrder(rows, [20]).map((r) => r.name)).toEqual([
      "main.crm.accounts",
      "main.crm.customers",
      "main.ads.clicks",
      "main.sales.orders",
    ]);
    // with no schema first it is the plain order by name the sources row has
    expect(pickerOrder(rows, []).map((r) => r.name)).toEqual([
      "main.ads.clicks",
      "main.crm.accounts",
      "main.crm.customers",
      "main.sales.orders",
    ]);
  });
});

describe("an ask answered from the names and types", () => {
  it("shows the app's line and the model's words apart, with no failure, no pick, no table and no flow", async () => {
    const said = "The sales table has order_id, region and amount.";
    const task = answer({
      outcome: "explanation",
      reason: null,
      message: null,
      next_step: null,
      sentence: null,
      code: null,
      table: null,
      model_said: { text: said, model_written: true },
      tables: [{ table_id: 7, name: "shop.sales" }],
      provider: "openai",
      model: "gpt-6-luna",
      usage: { calls: 1 },
      verdict: null,
      sent: {
        level: "structure",
        sources: [{ name: "shop.sales", kind: "table", columns: 3 }],
        facts: {},
        calls: ["ask"],
      } as unknown as AssistantTask["sent"],
    });

    const card = await mountIn(AnswerCard, {
      props: { task, canAskAgain: true, last: true, answering: false },
    });

    const line = card.querySelector("[data-testid='answer-names']");
    expect(text(line)).toBe("Read from the names and types. No rows were read.");
    expect(line?.closest(".answer-card__model")).toBeNull();
    const words = card.querySelector("[data-testid='answer-names-said']");
    expect(words?.classList.contains("answer-card__model")).toBe(true);
    expect(text(words)).toBe(`The model wrote ${said}`);
    for (const gone of [
      "answer-message",
      "answer-ask-back",
      "answer-pick-table",
      "ask-table-picker",
      "answer-table",
      "answer-open-flow",
      "answer-hint",
    ]) {
      expect(card.querySelector(`[data-testid='${gone}']`), gone).toBeNull();
    }
    expect(text(card)).not.toContain("cannot answer");
    for (const kept of ["ai-frame-model", "answer-right", "answer-not-right", "answer-forget"]) {
      expect(card.querySelector(`[data-testid='${kept}']`), kept).not.toBeNull();
    }
    expect(text(card.querySelector("[data-testid='ai-frame-footer']"))).toContain(
      "Names and types",
    );
  });

  it("says no rows were read only when no sample row went to the model", () => {
    const sent = (rows: number) =>
      ({
        level: rows ? "values" : "structure",
        sources: [{ name: "shop.sales", kind: "table", columns: 3, rows_sampled: rows }],
        facts: {},
        calls: ["ask"],
      }) as unknown as AssistantTask["sent"];
    const named = (rows: number) =>
      answer({ outcome: "explanation", reason: null, table: null, sent: sent(rows) });

    expect(namesLine(named(0))).toBe("Read from the names and types. No rows were read.");
    expect(namesLine(named(20))).toBe("Read from the names and types. No flow was run.");
  });
});
