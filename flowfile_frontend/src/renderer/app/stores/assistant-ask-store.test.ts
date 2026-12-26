// `useAssistantAskStore`: tasks followed apart, a question's sources, and when a question follows.

import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AssistantTask } from "../api/assistant.api";

const mocks = vi.hoisted(() => ({ task: vi.fn(), list: vi.fn() }));

vi.mock("../api/assistant.api", () => ({
  AssistantApi: { task: mocks.task },
}));
vi.mock("../api/fileManager.api", () => ({ FileManagerApi: { uploadFile: vi.fn() } }));
vi.mock("../api/file.api", () => ({ FileApi: { getLocalFiles: mocks.list } }));
vi.mock("./assistant-requests", () => ({
  failureLine: (_err: unknown, fallback: string) => fallback,
}));

import { followsAnswer, useAssistantAskStore } from "./assistant-ask-store";

const task = (id: string, status: AssistantTask["status"]): AssistantTask =>
  ({
    id,
    kind: "ask",
    status,
    sentence: status === "done" ? `answer ${id}` : null,
  }) as AssistantTask;

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.task.mockReset();
});

afterEach(() => {
  vi.useRealTimers();
});

describe("useAssistantAskStore", () => {
  it("asks over the page's table and the picked ones, each once, beside the files", () => {
    const store = useAssistantAskStore();
    store.files = [{ name: "sales.csv", path: "/data/sales.csv" }];
    const page = [{ key: "ref:table:3", id: 3, label: "table 3" }];
    store.addTable({ key: "picked:table:3", id: 3, label: "main.sales.orders" });
    store.addTable({ key: "picked:table:7", id: 7, label: "main.sales.customers" });
    store.addTable({ key: "picked:table:7", id: 7, label: "main.sales.customers" });

    expect(store.sourcesWith(page)).toEqual({ files: ["/data/sales.csv"], table_ids: [3, 7] });
    expect(store.sourcesWith([])).toEqual({ files: ["/data/sales.csv"], table_ids: [3, 7] });

    store.removeTable("picked:table:7");
    expect(store.sourcesWith(page).table_ids).toEqual([3]);
  });

  it("names a picked table of a remote catalog, whose id may name another table later", () => {
    const store = useAssistantAskStore();
    // the page's own table is read now, so its id is asked as it is
    const page = [{ key: "ref:table:-5", id: -5, label: "table -5" }];
    store.restoreAdded({
      files: [],
      tables: [
        { key: "picked:table:-3", id: -3, label: "lake.trade.invoices" },
        { key: "picked:table:-5", id: -5, label: "lake.trade.orders" },
        { key: "picked:table:7", id: 7, label: "main.sales.customers" },
      ],
    });

    expect(store.sourcesWith(page)).toEqual({
      files: [],
      table_ids: [-5, -3, 7],
      table_names: { "-3": "lake.trade.invoices" },
    });
  });

  it("follows two tasks at once, each to its own end", async () => {
    vi.useFakeTimers();
    const reads: Record<string, AssistantTask["status"][]> = {
      a: ["running", "done"],
      b: ["queued", "running", "running", "done"],
    };
    mocks.task.mockImplementation(async (id: string) => task(id, reads[id].shift() ?? "done"));
    const store = useAssistantAskStore();

    const a = store.followTask("a");
    const b = store.followTask("b");
    await vi.advanceTimersByTimeAsync(5000);

    expect(await a).toBeNull();
    expect(await b).toBeNull();
    expect(store.tasks.a.sentence).toBe("answer a");
    expect(store.tasks.b.sentence).toBe("answer b");
    expect(mocks.task.mock.calls.filter(([id]) => id === "a")).toHaveLength(2);
    expect(mocks.task.mock.calls.filter(([id]) => id === "b")).toHaveLength(4);
  });
});

describe("followsAnswer", () => {
  it("changes the answer shown only while every source chosen is one it read, or none is", () => {
    const done = {
      ...task("t", "done"),
      tables: [{ table_id: 3, name: "orders" }, { path: "/data/sales.csv" }],
    } as AssistantTask;
    const none = { files: [], table_ids: [] };

    expect(followsAnswer(done, none)).toBe(true);
    expect(followsAnswer(done, { files: ["/data/sales.csv"], table_ids: [3] })).toBe(true);
    // the page's own table, under an answer asked again with a picked file or table beside it
    expect(followsAnswer(done, { files: [], table_ids: [3] })).toBe(true);
    expect(followsAnswer(done, { files: ["/data/sales.csv"], table_ids: [3, 7] })).toBe(false);
    expect(followsAnswer(done, { files: [], table_ids: [7] })).toBe(false);
    expect(followsAnswer({ ...done, status: "running" }, none)).toBe(false);
    expect(followsAnswer({ ...done, tables: [] }, none)).toBe(false);
    expect(followsAnswer(null, none)).toBe(false);
  });
});

describe("the files a stored chat brings back", () => {
  it("drops the ones that are gone when used, once, and keeps those it cannot look up", async () => {
    mocks.list.mockImplementation(async (folder: string) => {
      if (folder === "/locked") throw new Error("denied");
      return [{ name: "orders.csv" }];
    });
    const store = useAssistantAskStore();
    store.restoreAdded({
      files: [
        { name: "orders.csv", path: "/up/orders.csv" },
        { name: "old.csv", path: "/up/old.csv" },
        { name: "x.csv", path: "/locked/x.csv" },
      ],
      tables: [],
    });

    expect(await store.dropGoneFiles()).toEqual(["old.csv"]);
    expect(store.files.map((f) => f.name)).toEqual(["orders.csv", "x.csv"]);
    expect(mocks.list).toHaveBeenCalledTimes(2);
    expect(await store.dropGoneFiles()).toEqual([]);
    expect(mocks.list).toHaveBeenCalledTimes(2);
  });
});
