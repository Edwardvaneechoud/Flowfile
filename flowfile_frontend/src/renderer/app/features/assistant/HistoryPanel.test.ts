// @vitest-environment happy-dom
// A row opens inside History and leaves the chat as it was: its messages, its stored trail and what a
// later turn sends. Continue in the chat puts that one card in the chat as its last message.
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { createPinia, setActivePinia } from "pinia";
import { fakeAssistantHost } from "../../__fixtures__/assistantHost";
import { mountIn, settle, text } from "../../__fixtures__/mount";
import type { RecordLine } from "../../api/ai.api";
import type { AssistantTask } from "../../api/assistant.api";

const kept = vi.hoisted(() => {
  const map = new Map<string, string>();
  const storage = {
    getItem: (key: string) => map.get(key) ?? null,
    setItem: (key: string, value: string) => void map.set(key, value),
    removeItem: (key: string) => void map.delete(key),
    clear: () => map.clear(),
  };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
  return map;
});

const api = vi.hoisted(() => ({
  listRecords: vi.fn(),
  readRecord: vi.fn(),
  task: vi.fn(),
  getAllFlows: vi.fn(),
}));

vi.mock("../../api/flow.api", () => ({
  FlowApi: { getAllFlows: api.getAllFlows },
}));
vi.mock("../../api/ai.api", async (original) => ({
  ...(await original<typeof import("../../api/ai.api")>()),
  listRecords: api.listRecords,
  readRecord: api.readRecord,
}));
vi.mock("../../api/assistant.api", async (original) => ({
  ...(await original<typeof import("../../api/assistant.api")>()),
  AssistantApi: { task: api.task },
}));
vi.mock("../../services/auth.service", () => {
  const stub = { isInDesktopMode: () => true, getToken: vi.fn(async () => null) };
  return { default: stub, authService: stub };
});
vi.mock("./AnswerCardHost.vue", async () => {
  const { defineComponent, h } = await import("vue");
  return {
    default: defineComponent({
      props: { task: { type: Object, required: true } },
      setup: (props) => () =>
        h("div", { "data-testid": "answer-card" }, (props.task as AssistantTask).question ?? ""),
    }),
  };
});

import HistoryPanel from "./HistoryPanel.vue";
import { useAiStore } from "../../stores/ai-store";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { useAssistantAskStore } from "../../stores/assistant-ask-store";
import { setAssistantHost } from "./host";

const line = (over: Partial<RecordLine>): RecordLine => ({
  id: "t1",
  kind: "ask",
  status: "done",
  outcome: "answer",
  question: "Which city sold the most?",
  sentence: "Qorvath sold the most.",
  message: null,
  flow_id: null,
  flow_name: null,
  op_count: null,
  steps: null,
  change: null,
  verdict: null,
  provider: "openai",
  model: "m",
  created_at: new Date().toISOString(),
  ...over,
});

const flushed = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("History", () => {
  it("keeps an opened answer when the chat's ask store is replaced (a popped-out assistant's turn)", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    api.listRecords.mockResolvedValue({ records: [line({})], more: false });
    api.task.mockResolvedValue({
      id: "t1",
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "Which city sold the most?",
      tables: [],
      verdict: null,
    } as unknown as AssistantTask);
    const el = await mountIn(HistoryPanel, { pinia });
    el.querySelector<HTMLButtonElement>('[data-testid="history-row"]')?.click();
    await settle();
    expect(text(el.querySelector('[data-testid="answer-card"]'))).toBe("Which city sold the most?");
    useAssistantAskStore().importState({ tasks: {}, forgotten: [], files: [], pickedTables: [] });
    await settle();
    expect(text(el.querySelector('[data-testid="answer-card"]'))).toBe("Which city sold the most?");
  });

  it("opens a row inside itself, leaving the chat as it was, and Continue in the chat adds that one card", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const chat = useAiStore();
    chat.appendMessages(
      { role: "user", content: "What does this flow do?" },
      { role: "assistant", content: "It reads the sales." },
    );
    await flushed();
    const messages = JSON.stringify(chat.messages);
    const stored = JSON.stringify([...kept.entries()]);
    expect(stored).toContain("It reads the sales.");
    const sent = chat.agentRequest("And now?");

    api.listRecords.mockResolvedValue({
      records: [
        line({}),
        line({ id: "r2", kind: "agent", outcome: "proposed", op_count: 1, flow_name: "Sales" }),
      ],
      more: false,
    });
    api.task.mockResolvedValue({
      id: "t1",
      kind: "ask",
      status: "done",
      outcome: "answer",
      question: "Which city sold the most?",
      tables: [],
      verdict: null,
    } as unknown as AssistantTask);
    const closed = vi.fn();
    const el = await mountIn(HistoryPanel, { pinia, props: { onClose: closed } });
    const row = () => el.querySelector<HTMLButtonElement>('[data-testid="history-row"]');
    expect(el.querySelectorAll('[data-testid="history-row"]')).toHaveLength(2);

    row()?.click();
    await settle();
    expect(text(el.querySelector('[data-testid="answer-card"]'))).toBe("Which city sold the most?");
    await flushed();
    expect(JSON.stringify(chat.messages)).toBe(messages);
    expect(JSON.stringify([...kept.entries()])).toBe(stored);
    expect(chat.agentRequest("And now?")).toEqual(sent);
    expect(closed).not.toHaveBeenCalled();

    el.querySelector<HTMLButtonElement>('[data-testid="history-back"]')?.click();
    await settle();
    expect(el.querySelector('[data-testid="history-detail"]')).toBeNull();
    expect(JSON.stringify(chat.messages)).toBe(messages);

    row()?.click();
    await settle();
    el.querySelector<HTMLButtonElement>('[data-testid="history-continue"]')?.click();
    await settle();
    expect(closed).toHaveBeenCalledTimes(1);
    expect(chat.messages).toHaveLength(3);
    expect(chat.messages.at(-1)).toMatchObject({ role: "assistant", askTaskId: "t1" });
  });

  it("offers Go to the flow when a flow change's flow is open, and says it is no longer open otherwise", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const { host, commands } = fakeAssistantHost();
    setAssistantHost(host);
    onTestFinished(() => setAssistantHost(null));
    api.listRecords.mockResolvedValue({
      records: [
        line({ id: "r2", kind: "agent", outcome: "proposed", op_count: 1, flow_name: "Sales" }),
      ],
      more: false,
    });
    const detail = {
      id: "r2",
      kind: "agent",
      status: "done",
      outcome: "proposed",
      question: "Add a filter",
      sentence: null,
      message: null,
      flow_id: 42,
      flow_name: "Sales",
      op_count: 1,
      steps: { added: ["filter"], changed: 0, removed: 0 },
      change: { action: "accepted", at: new Date().toISOString() },
      diff_id: "d-42",
      verdict: null,
      provider: "openai",
      model: "m",
      sent: null,
      created_at: new Date().toISOString(),
    };

    // Case 1: the flow is open in core.
    api.readRecord.mockResolvedValueOnce(detail);
    api.getAllFlows.mockResolvedValueOnce([{ flow_id: 42, name: "Sales", display_name: "Sales" }]);
    const openEl = await mountIn(HistoryPanel, { pinia, props: { onClose: vi.fn() } });
    openEl.querySelector<HTMLButtonElement>('[data-testid="history-row"]')?.click();
    await settle();
    await flushed();

    const goBtn = openEl.querySelector<HTMLButtonElement>('[data-testid="history-go-to-flow"]');
    expect(text(goBtn)).toBe("Go to the flow");
    expect(openEl.querySelector('[data-testid="history-flow-closed"]')).toBeNull();
    goBtn?.click();
    await settle();
    expect(commands).toEqual([{ type: "openFlow", flowId: 42 }]);

    // Case 2: the flow is no longer open in core.
    api.readRecord.mockResolvedValueOnce(detail);
    api.getAllFlows.mockResolvedValueOnce([]);
    const closedEl = await mountIn(HistoryPanel, { pinia, props: { onClose: vi.fn() } });
    closedEl.querySelector<HTMLButtonElement>('[data-testid="history-row"]')?.click();
    await settle();
    await flushed();

    expect(closedEl.querySelector('[data-testid="history-go-to-flow"]')).toBeNull();
    expect(text(closedEl.querySelector('[data-testid="history-flow-closed"]'))).toBe(
      "This flow is no longer open.",
    );
  });

  it("says a change is not decided yet while it waits in another flow, and that it is gone after", async () => {
    const pinia = createPinia();
    setActivePinia(pinia);
    const { host } = fakeAssistantHost({ designerFlowId: 7 });
    setAssistantHost(host);
    onTestFinished(() => setAssistantHost(null));
    const diffStore = useAiDiffStore();
    const waiting = (diff_id: string, flow_id: number) => ({
      diff_id,
      session_id: `s-${diff_id}`,
      flow_id,
      rationale: null,
      additions: [],
      modifications: [],
      connections_added: [],
      deletions: [],
      connections_removed: [],
    });
    diffStore.setCurrentDiff(waiting("d-42", 42));
    diffStore.setCurrentDiff(waiting("d-7", 7));
    expect(diffStore.currentDiff?.diff_id).toBe("d-7");
    const record = line({ id: "r2", kind: "agent", outcome: "proposed", op_count: 1, flow_id: 42 });
    api.listRecords.mockResolvedValue({ records: [record], more: false });
    api.readRecord.mockResolvedValueOnce({
      ...record,
      steps: { added: ["filter"], changed: 0, removed: 0 },
      diff_id: "d-42",
      sent: null,
    });
    api.getAllFlows.mockResolvedValueOnce([]);

    const el = await mountIn(HistoryPanel, { pinia, props: { onClose: vi.fn() } });
    el.querySelector<HTMLButtonElement>('[data-testid="history-row"]')?.click();
    await settle();
    expect(text(el.querySelector(".history-change__facts"))).toContain("Not decided yet.");

    diffStore.dropFlow(42);
    await settle();
    expect(text(el.querySelector(".history-change__facts"))).toContain("can no longer be accepted");
  });
});
