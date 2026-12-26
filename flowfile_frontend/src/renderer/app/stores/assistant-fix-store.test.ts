// "Explain and fix" sends the chat so far and the files added to it.
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  fixRun: vi.fn(),
  start: vi.fn(),
  diffOf: vi.fn((): { diff_id: string } | null => null),
  context: { history: [] as object[], files: [] as string[], heldValues: false },
}));

vi.mock("../api/assistant.api", () => ({ AssistantApi: { fixRun: mocks.fixRun } }));
vi.mock("./ai-agent-store", () => ({
  useAiAgentStore: () => ({ start: mocks.start, status: "completed" }),
}));
vi.mock("./ai-diff-store", () => ({ useAiDiffStore: () => ({ diffOf: mocks.diffOf }) }));
vi.mock("./ai-settings-store", () => ({
  useAiSettingsStore: () => ({
    requestFor: () => ({ provider: "openai", model: "m", send_values: true }),
  }),
}));
vi.mock("./ai-store", () => ({
  useAiStore: () => ({ fixContext: () => mocks.context, appendMessages: vi.fn() }),
}));
vi.mock("./assistant-requests", () => ({ failureLine: () => "" }));

import { useAssistantFixStore } from "./assistant-fix-store";

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.fixRun.mockReset().mockResolvedValue({ task: {}, agent: null });
});

it("sends the chat's turns and the paths of its files, and neither key when there are none", async () => {
  await useAssistantFixStore().explainAndFix(1, 4, "Read orders", null);
  expect(mocks.fixRun.mock.calls[0][0]).not.toHaveProperty("history");
  expect(mocks.fixRun.mock.calls[0][0]).not.toHaveProperty("files");

  mocks.context = {
    history: [{ role: "user", content: "read orders.csv", elsewhere: "Sales" }],
    files: ["/up/orders.csv"],
    heldValues: true,
  };
  const { history, files } = mocks.context;
  mocks.fixRun.mockResolvedValue({ task: {}, agent: { prompt: "fix it", history } });
  await useAssistantFixStore().explainAndFix(1, 4, "Read orders", null);
  expect(mocks.fixRun.mock.calls[1][0]).toMatchObject({ history, files });
  // the run's own ending then counts as one that may hold values
  expect(mocks.start).toHaveBeenCalledWith(expect.objectContaining({ history }), {
    heldValues: true,
  });
});

it("says a fix was staged only when this run staged one on its own flow", async () => {
  mocks.fixRun.mockResolvedValue({ task: {}, agent: { prompt: "fix it" } });
  const store = useAssistantFixStore();
  mocks.diffOf.mockReturnValue({ diff_id: "waiting" });
  await store.explainAndFix(1, 4, "Read orders", null);
  expect(store.runs[1].staged).toBe(false);

  mocks.start.mockImplementationOnce(async () => {
    mocks.diffOf.mockReturnValue({ diff_id: "fix" });
  });
  await store.explainAndFix(1, 4, "Read orders", null);
  expect(store.runs[1].staged).toBe(true);
  expect(mocks.diffOf).toHaveBeenCalledWith(1);
});
