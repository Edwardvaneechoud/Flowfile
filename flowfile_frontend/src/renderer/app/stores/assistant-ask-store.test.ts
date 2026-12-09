// `useAssistantAskStore`: the newest question's answer is the one shown, and clear stops following.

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
  judgeTask: vi.fn(),
}));

import { useAssistantAskStore } from "./assistant-ask-store";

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
});
