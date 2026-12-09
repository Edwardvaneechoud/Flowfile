// `useAssistantAskStore`: the newest question's answer is the one shown, clear stops following, two
// tasks are followed apart, and a new question follows the answer shown only over its own sources.

import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AssistantTask } from "../api/assistant.api";

const mocks = vi.hoisted(() => ({ ask: vi.fn(), task: vi.fn() }));

vi.mock("../api/assistant.api", () => ({
  AssistantApi: { ask: mocks.ask, task: mocks.task },
}));
vi.mock("../api/fileManager.api", () => ({ FileManagerApi: { uploadFile: vi.fn() } }));
vi.mock("./assistant-requests", () => ({
  failureLine: (_err: unknown, fallback: string) => fallback,
}));

import { followsAnswer, useAssistantAskStore } from "./assistant-ask-store";

const body = (question: string) => ({
  question,
  files: ["/data/sales.csv"],
  table_ids: [],
  send_values: true,
  provider: "openai",
  model: null,
});

const task = (id: string, status: AssistantTask["status"]): AssistantTask =>
  ({
    id,
    kind: "ask",
    status,
    sentence: status === "done" ? `answer ${id}` : null,
  }) as AssistantTask;

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.ask.mockReset();
  mocks.task.mockReset();
});

afterEach(() => {
  vi.useRealTimers();
});

describe("useAssistantAskStore", () => {
  it("shows the newest question's answer, never an older one that started late", async () => {
    let startFirst: (value: { id: string }) => void = () => undefined;
    mocks.ask
      .mockImplementationOnce(() => new Promise((resolve) => (startFirst = resolve)))
      .mockResolvedValueOnce({ id: "second" });
    mocks.task.mockImplementation(async (id: string) => task(id, "done"));
    const store = useAssistantAskStore();

    const first = store.ask(body("Which city sold the most?"));
    await store.ask(body("Which month sold the most?"));
    expect(store.task?.id).toBe("second");

    startFirst({ id: "first" });
    await first;
    expect(store.task?.id).toBe("second");
    expect(mocks.task).not.toHaveBeenCalledWith("first");
    expect(store.waiting).toBe(false);
  });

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

  it("stops following a running answer once cleared", async () => {
    vi.useFakeTimers();
    mocks.ask.mockResolvedValue({ id: "a" });
    mocks.task.mockImplementation(async (id: string) => task(id, "running"));
    const store = useAssistantAskStore();

    const asked = store.ask(body("Which city sold the most?"));
    await vi.advanceTimersByTimeAsync(0);
    expect(store.task?.id).toBe("a");
    expect(mocks.task).toHaveBeenCalledTimes(1);

    store.clear();
    await vi.advanceTimersByTimeAsync(5000);
    await asked;
    expect(mocks.task).toHaveBeenCalledTimes(1);
    expect(store.task).toBeNull();
    expect(store.waiting).toBe(false);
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
  it("changes the answer shown only while the sources chosen are its own, or none are", () => {
    const done = {
      ...task("t", "done"),
      tables: [{ table_id: 3, name: "orders" }, { path: "/data/sales.csv" }],
    } as AssistantTask;
    const none = { files: [], table_ids: [] };

    expect(followsAnswer(done, none)).toBe(true);
    expect(followsAnswer(done, { files: ["/data/sales.csv"], table_ids: [3] })).toBe(true);
    expect(followsAnswer(done, { files: ["/data/sales.csv"], table_ids: [3, 7] })).toBe(false);
    expect(followsAnswer(done, { files: [], table_ids: [7] })).toBe(false);
    expect(followsAnswer({ ...done, status: "running" }, none)).toBe(false);
    expect(followsAnswer({ ...done, tables: [] }, none)).toBe(false);
    expect(followsAnswer(null, none)).toBe(false);
  });
});
