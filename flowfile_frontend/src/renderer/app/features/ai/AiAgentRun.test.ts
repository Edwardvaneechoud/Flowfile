// @vitest-environment happy-dom
// An agent run that stages nothing ends with one line; its words show once, as its reply. A run
// that works out a question about the data opens the step that holds the answer once it is accepted.
import { describe, expect, it, vi } from "vitest";
import { createPinia } from "pinia";
import { mountIn, text } from "../../__fixtures__/mount";
import type { AgentEvent } from "../../stores/ai-agent-store";

// the sign-in service reads storage as it loads
vi.hoisted(() => {
  const kept = new Map<string, string>();
  const storage = {
    getItem: (key: string) => kept.get(key) ?? null,
    setItem: (key: string, value: string) => void kept.set(key, value),
    removeItem: (key: string) => void kept.delete(key),
    clear: () => kept.clear(),
  };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
});

vi.mock("../../api/ai.api", () => ({
  judgeRecord: vi.fn(),
  AiDisabledError: class AiDisabledError extends Error {},
}));
const diffs = vi.hoisted(() => ({
  accepted: [] as string[],
  staged: null as { diff_id: string } | null,
  applied: {} as Record<string, number[]>,
  replaced: [] as string[],
  undone: [] as string[],
}));
vi.mock("../../stores/ai-diff-store", () => ({
  useAiDiffStore: () => ({
    acceptedDiffIds: diffs.accepted,
    currentDiff: diffs.staged,
    appliedNodeIds: diffs.applied,
    waitingDiffs: diffs.staged ? [diffs.staged] : [],
    replacedDiffIds: diffs.replaced,
    undoneDiffIds: diffs.undone,
  }),
}));

import AiAgentRun from "./AiAgentRun.vue";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { agentEndingLine } from "../../stores/ai-store";

const WORDS = "Here is the **code**: `df = flowfile_ctx.read_input()`.";
const closing = (el: HTMLElement) => text(el.querySelector(".ai-agent-event--complete"));
const ended = (rationale: string | null): AgentEvent => ({
  kind: "complete",
  payload: { op_count: 0, rationale, stopped_early: false, applied: [] },
  at: 300,
});

describe("AiAgentRun's closing line", () => {
  it("says only Nothing to stage. when its words were shown as its reply", async () => {
    const events: AgentEvent[] = [
      { kind: "started", payload: {}, at: 100 },
      { kind: "thinking", payload: { text: WORDS }, at: 200 },
      ended(WORDS),
    ];
    const el = await mountIn(AiAgentRun, { props: { events }, pinia: createPinia() });

    expect(closing(el)).toBe("Nothing to stage.");
    expect(text(el).split("df = flowfile_ctx.read_input()").length - 1).toBe(1);
  });

  it("keeps a partial proposal visible and puts retry history inside the collapsed log", async () => {
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          { kind: "retry", payload: { attempt: 1, max: 3 }, at: 100 },
          {
            kind: "complete",
            payload: {
              stopped_early: true,
              op_count: 1,
              stopped_reason: "the last step failed validation",
            },
            at: 200,
          },
        ],
      },
      pinia: createPinia(),
    });
    const status = el.querySelector(".ai-agent-event--partial");
    expect(text(status)).toContain("Build stopped early · 1 change ready for review");
    expect(text(status)).toContain("The last step failed validation.");
    const log = el.querySelector("details.ai-frame__meta");
    expect(log?.hasAttribute("open")).toBe(false);
    expect(log?.contains(status)).toBe(false);
    expect(text(log)).toContain("Retrying step");
  });

  it("adds the model's words when nothing showed them, and says so plainly with none", async () => {
    const silent = await mountIn(AiAgentRun, {
      props: { events: [{ kind: "started", payload: {}, at: 100 }, ended(WORDS)] },
      pinia: createPinia(),
    });
    const wordless = await mountIn(AiAgentRun, {
      props: { events: [ended(null)] },
      pinia: createPinia(),
    });

    expect(closing(silent)).toContain("Nothing to stage. The model says:");
    expect(closing(wordless)).toBe("Agent finished: nothing to stage.");
  });

  it("renders the model's closing words as a reply's text, not as raw Markdown", async () => {
    const el = await mountIn(AiAgentRun, {
      props: { events: [{ kind: "started", payload: {}, at: 100 }, ended(WORDS)] },
      pinia: createPinia(),
    });
    const words = el.querySelector(".ai-agent-event--complete");

    expect(words?.querySelector("strong")?.textContent).toBe("code");
    expect(words?.querySelector("code")?.textContent).toBe("df = flowfile_ctx.read_input()");
    expect(closing(el)).not.toContain("`");
    expect(closing(el)).not.toContain("**");
  });

  it("shows the sentence a step-by-step run ends on once, and draws no bar for an event with nothing to say", async () => {
    const SAID =
      "The existing count step already holds `currency_count`; open its output to see it.";
    const answeredInWords = await mountIn(AiAgentRun, {
      props: {
        events: [
          { kind: "started", payload: { path: "staged" }, at: 100 },
          {
            kind: "stage_advanced",
            payload: { from: "plan", to: "classify", op_kind_meta: "plan", plan: "1. Reply." },
            at: 200,
          },
          {
            kind: "stage_advanced",
            payload: { from: "classify", to: "classify", op_kind: "other", rationale: SAID },
            at: 300,
          },
          { kind: "awaiting_user_input", payload: { question: SAID }, at: 400 },
        ],
      },
      pinia: createPinia(),
    });
    const repliedFirst = await mountIn(AiAgentRun, {
      props: {
        events: [
          { kind: "thinking", payload: { text: SAID }, at: 100 },
          { kind: "awaiting_user_input", payload: { question: SAID }, at: 200 },
        ],
      },
      pinia: createPinia(),
    });

    for (const el of [answeredInWords, repliedFirst]) {
      expect(text(el).split("open its output to see it").length - 1).toBe(1);
      expect(el.querySelector(".ai-agent-event code")?.textContent).toBe("currency_count");
      const bars = Array.from(el.querySelectorAll(".ai-agent-event"));
      expect(bars.length).toBeGreaterThan(0);
      expect(bars.filter((bar) => text(bar) === "")).toEqual([]);
    }
  });

  it("does not show core's own note that a follow-up read the flow again", async () => {
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          {
            kind: "info",
            payload: { message: "followup; re-snapshotted graph", previous_status: "completed" },
            at: 100,
          },
          { kind: "thinking", payload: { text: "The filter step keeps the USD rows." }, at: 200 },
        ],
      },
      pinia: createPinia(),
    });

    expect(text(el)).toContain("The filter step keeps the USD rows.");
    expect(el.querySelector(".ai-agent-event--info")).toBeNull();
  });

  it("shows the fallback sentence once when an info event already carries it, and at the bottom otherwise", async () => {
    const REASON = "The one-step change did not build, so the steps were taken one by one.";
    const done: AgentEvent = {
      kind: "complete",
      payload: { op_count: 2, path: "staged", fallback_reason: REASON, applied: [] },
      at: 300,
    };
    const withInfo = await mountIn(AiAgentRun, {
      props: {
        events: [
          { kind: "started", payload: { path: "one_call" }, at: 100 },
          { kind: "info", payload: { message: REASON }, at: 200 },
          done,
        ],
      },
      pinia: createPinia(),
    });
    const withoutInfo = await mountIn(AiAgentRun, {
      props: {
        events: [{ kind: "started", payload: { path: "one_call" }, at: 100 }, done],
      },
      pinia: createPinia(),
    });

    expect(text(withInfo).split(REASON).length - 1).toBe(1);
    expect(withInfo.querySelector('[data-testid="agent-run-fallback"]')).toBeNull();
    expect(text(withoutInfo.querySelector('[data-testid="agent-run-fallback"]'))).toBe(REASON);
  });
});

describe("AiAgentRun's tool steps", () => {
  it("shows a look at a step's columns as a look, not as a staged step", async () => {
    const step = (name: string, opKind: string, at: number): AgentEvent => ({
      kind: "tool_call_staged",
      payload: { name, op_kind: opKind, node_id: 3, arguments: { node_id: 3 } },
      at,
    });
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          step("flowfile.schema.read_node_schema", "schema", 100),
          step("flowfile.graph.add_join", "graph", 200),
          step("flowfile.codegen.generate_polars_code", "codegen", 300),
        ],
      },
      pinia: createPinia(),
    });
    const bars = Array.from(el.querySelectorAll(".ai-agent-event--tool_call_staged"));
    const [look, join, code] = bars.map((bar) =>
      text(bar.querySelector(".ai-agent-event__rationale")),
    );

    expect(look).toBe("Looked at a step's columns");
    expect(text(el)).not.toContain("Staged read_node_schema");
    expect(join).toBe("Staged join");
    expect(code).toBe("Drafted code for a step");
    expect(bars.map((bar) => bar.classList.contains("ai-agent-event--look"))).toEqual([
      true,
      false,
      true,
    ]);
  });
});

describe("AiAgentRun after a script that changed nothing", () => {
  it("says the app's own sentence, not the model's comment about a change", async () => {
    const el = await mountIn(AiAgentRun, {
      props: {
        events: [
          {
            kind: "complete",
            payload: {
              op_count: 0,
              rationale: null,
              note: "The model wrote the flow back as it stands.",
              applied: [],
            },
            at: 300,
          },
        ],
      },
      pinia: createPinia(),
    });

    expect(closing(el)).toBe("Nothing to stage. The model wrote the flow back as it stands.");
    expect(text(el)).not.toContain("The model says");
  });

  it("shows the model's reason under the app's sentence, once, and later requests get both in that order", async () => {
    const NOTE = "The model wrote the flow back as it stands.";
    const REASON = "The count step `currency_count` already reads the input.";
    const unchanged: AgentEvent = {
      kind: "complete",
      payload: { op_count: 0, note: NOTE, rationale: REASON, applied: [], stopped_early: false },
      at: 300,
    };
    const el = await mountIn(AiAgentRun, { props: { events: [unchanged] }, pinia: createPinia() });
    const saidFirst = await mountIn(AiAgentRun, {
      props: { events: [{ kind: "thinking", payload: { text: REASON }, at: 200 }, unchanged] },
      pinia: createPinia(),
    });

    expect(closing(el)).toBe(
      `Nothing to stage. ${NOTE}The model says:The count step currency_count already reads the input.`,
    );
    expect(el.querySelector(".ai-agent-event--complete code")?.textContent).toBe("currency_count");
    expect(closing(saidFirst)).toBe(`Nothing to stage. ${NOTE}`);
    expect(text(saidFirst).split("already reads the input").length - 1).toBe(1);
    expect(agentEndingLine(unchanged.payload)).toBe(
      `I staged no change to the flow. ${NOTE} The model says: ${REASON}`,
    );
  });
});

describe("AiAgentRun for a question about the data", () => {
  const addition = (id: number, upstream: number[]) => ({
    node_type: "filter",
    settings: { node_id: id },
    insertion_context: { upstream_node_ids: upstream, right_input_node_id: null },
  });
  // a filter, a join on it and a second filter the join reads as its right input: the join answers
  const joined = {
    flow_id: 1,
    additions: [addition(7, [1]), addition(8, [7]), addition(9, [1])],
    connections_added: [
      {
        connection: {
          output_connection: { node_id: 9, connection_class: "output-0" },
          input_connection: { node_id: 8, connection_class: "input-1" },
        },
      },
    ],
  };
  // two steps on the source that nothing added reads from: the last one answers
  const side = { flow_id: 1, additions: [addition(7, [1]), addition(8, [1])] };
  const staged = (diffId: string, change: object): AgentEvent => ({
    kind: "complete",
    payload: { op_count: 3, rationale: "Counts it.", diff_id: diffId, diff_payload: change },
    at: 300,
  });
  const run = (diffId: string, change: object, more: Record<string, unknown> = {}) =>
    mountIn(AiAgentRun, {
      props: {
        events: [staged(diffId, change)],
        answersQuestion: true,
        designerFlowId: 1,
        ...more,
      },
      pinia: createPinia(),
    });
  const hint = (el: HTMLElement) => text(el.querySelector('[data-testid="agent-run-answer-hint"]'));
  const button = (el: HTMLElement) =>
    el.querySelector<HTMLButtonElement>('[data-testid="agent-run-show-answer"]');

  it("opens the last step its change added, once the change is in the flow the Designer shows", async () => {
    diffs.staged = { diff_id: "d-1" };
    const pending = await run("d-1", joined);
    diffs.staged = null;
    const untold = await run("d-1", joined);
    diffs.accepted = ["d-1", "d-2"];
    // the join's id was taken before the accept, so core put it on 12
    diffs.applied = { "d-1": [7, 12, 9], "d-2": [7, 8] };
    const opened = vi.fn();
    const accepted = await run("d-1", joined, { onShowAnswer: opened });
    const lastOfTwo = vi.fn();
    const sideBySide = await run("d-2", side, { onShowAnswer: lastOfTwo });
    const busy = vi.fn();
    const running = await run("d-1", joined, { onShowAnswer: busy, flowRunning: true });
    const elsewhere = await run("d-1", joined, { designerFlowId: 2 });
    const notAnswering = await run("d-1", joined, { answersQuestion: false });
    diffs.accepted = [];
    diffs.applied = {};

    expect(hint(pending)).toBe("Accept the change to see the answer.");
    expect(button(pending)).toBeNull();
    const untoldLine =
      "If you accepted the change, right-click the last step it added, choose View Data and press Fetch Data.";
    expect(hint(untold)).toBe(untoldLine);
    expect(button(untold)).toBeNull();

    expect(text(button(accepted))).toBe("Show the answer");
    expect(accepted.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    button(accepted)?.click();
    button(sideBySide)?.click();
    expect(opened).toHaveBeenCalledWith(12);
    expect(lastOfTwo).toHaveBeenCalledWith(8);

    expect(button(running)?.disabled).toBe(true);
    button(running)?.click();
    expect(busy).not.toHaveBeenCalled();
    expect(button(elsewhere)).toBeNull();
    expect(hint(elsewhere)).toBe(untoldLine);
    expect(notAnswering.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    expect(button(notAnswering)).toBeNull();
  });

  // the run's ending as the chat stores it, with what became of its change
  const keptEnding = (marks: Record<string, unknown>) => ({
    id: 9,
    role: "assistant",
    content: "",
    createdAt: 300,
    agentRunAt: 300,
    agentDiffId: "d-1",
    ...marks,
  });

  it("still offers Show the answer after a reload and after a restart, from the ending the chat kept", async () => {
    // a reload keeps the run's events and loses what this session knew of the accept
    const reloaded = vi.fn();
    const afterReload = await run("d-1", joined, {
      kept: keptEnding({ agentChange: "accepted", agentAnswerStep: 12 }),
      onShowAnswer: reloaded,
    });
    // a restart loses the events too, so the run shows from its kept ending
    const restarted = vi.fn();
    const afterRestart = await mountIn(AiAgentRun, {
      props: {
        events: [],
        ending: keptEnding({ agentChange: "accepted", agentAnswerStep: 12 }),
        answersQuestion: true,
        designerFlowId: 1,
        onShowAnswer: restarted,
      },
      pinia: createPinia(),
    });
    // an ending stored before its change was marked says nothing of an answer, as before
    const older = await mountIn(AiAgentRun, {
      props: { events: [], ending: keptEnding({}), answersQuestion: true, designerFlowId: 1 },
      pinia: createPinia(),
    });

    button(afterReload)?.click();
    button(afterRestart)?.click();
    expect(reloaded).toHaveBeenCalledWith(12);
    expect(restarted).toHaveBeenCalledWith(12);
    expect(text(afterRestart)).toContain("Accepted");
    expect(button(older)).toBeNull();
    expect(older.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
  });

  it("says nothing about seeing an answer once its change was rejected", async () => {
    const rejected = keptEnding({ agentChange: "rejected" });
    const afterReload = await run("d-1", joined, { kept: rejected });
    const afterRestart = await mountIn(AiAgentRun, {
      props: { events: [], ending: rejected, answersQuestion: true, designerFlowId: 1 },
      pinia: createPinia(),
    });

    for (const el of [afterReload, afterRestart]) {
      expect(el.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
      expect(button(el)).toBeNull();
    }
  });

  it("still reads taken back after a reload and after a restart, from the ending the chat kept", async () => {
    const takenBack = keptEnding({ agentWithdrawn: true });
    const afterReload = await run("d-1", joined, { kept: takenBack });
    const afterRestart = await mountIn(AiAgentRun, {
      props: { events: [], ending: takenBack, answersQuestion: true, designerFlowId: 1 },
      pinia: createPinia(),
    });

    for (const el of [afterReload, afterRestart]) {
      expect(text(el.querySelector('[data-testid="agent-run-withdrawn"]'))).toBe(
        "Taken back: answered in the chat instead.",
      );
      expect(text(el)).not.toContain("staged for review");
      expect(el.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    }
  });

  it("offers to answer from the tables only after a run that staged nothing and asked nothing back", async () => {
    const tables = (el: HTMLElement) =>
      el.querySelector<HTMLButtonElement>('[data-testid="agent-run-ask-tables"]');
    const nothing = (more: Record<string, unknown> = {}) =>
      mountIn(AiAgentRun, {
        props: {
          events: [ended("The flow reads FX rates, not sales.")],
          answersQuestion: true,
          canAskTables: true,
          ...more,
        },
        pinia: createPinia(),
      });
    const asked = vi.fn();
    const offered = await nothing({ onAskTables: asked });
    const notNow = await nothing({ canAskTables: false });
    const notAData = await nothing({ answersQuestion: false });
    const takenBack = await nothing({ withdrawn: true });
    const running = await nothing({ isRunning: true });
    const stagedOne = await run("d-1", joined, { canAskTables: true });
    const askedBack = await mountIn(AiAgentRun, {
      props: {
        events: [{ kind: "awaiting_user_input", payload: { question: "Which table?" }, at: 300 }],
        answersQuestion: true,
        canAskTables: true,
      },
      pinia: createPinia(),
    });
    // after a restart the run shows from its kept ending
    const keptNothing = keptEnding({
      agentDiffId: null,
      wireContent: "I staged no change to the flow.",
    });
    const restarted = await mountIn(AiAgentRun, {
      props: { events: [], ending: keptNothing, answersQuestion: true, canAskTables: true },
      pinia: createPinia(),
    });
    const keptQuestion = keptEnding({ agentDiffId: null, wireContent: "I asked: Which table?" });
    const restartedAsked = await mountIn(AiAgentRun, {
      props: { events: [], ending: keptQuestion, answersQuestion: true, canAskTables: true },
      pinia: createPinia(),
    });

    expect(text(tables(offered))).toBe("Answer from the tables instead");
    tables(offered)?.click();
    expect(asked).toHaveBeenCalledTimes(1);
    expect(tables(restarted)).not.toBeNull();
    for (const el of [notNow, notAData, takenBack, running, stagedOne, askedBack, restartedAsked]) {
      expect(tables(el)).toBeNull();
    }
  });

  it("says in one line that Keep this as chat took it back, with no answer line or button", async () => {
    const el = await run("d-1", joined, { withdrawn: true });

    expect(text(el.querySelector('[data-testid="agent-run-withdrawn"]'))).toBe(
      "Taken back: answered in the chat instead.",
    );
    expect(text(el)).not.toContain("staged for review");
    expect(el.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
    expect(button(el)).toBeNull();
  });

  it("names the flow and offers Go to the flow when the run's flow is open but not on screen", async () => {
    const opened = vi.fn();
    diffs.accepted = ["d-1"];
    diffs.applied = { "d-1": [7, 12, 9] };
    const offPage = await run("d-1", joined, {
      designerFlowId: null,
      flowName: "Sales",
      flowOpen: true,
      onOpenFlow: opened,
    });
    const otherTab = await run("d-1", joined, {
      designerFlowId: 2,
      flowName: "Sales",
      flowOpen: true,
      onOpenFlow: opened,
    });
    const onSameFlow = await run("d-1", joined, {
      designerFlowId: 1,
      flowName: "Sales",
      flowOpen: true,
    });
    diffs.accepted = [];
    diffs.applied = {};

    for (const el of [offPage, otherTab]) {
      expect(text(el.querySelector('[data-testid="agent-run-flow"]'))).toBe("on Sales");
      expect(button(el)).toBeNull();
      expect(el.querySelector('[data-testid="agent-run-answer-hint"]')).toBeNull();
      const go = el.querySelector<HTMLButtonElement>('[data-testid="agent-run-go-to-flow"]');
      expect(text(go)).toBe("Go to the flow");
      go?.click();
    }
    expect(opened).toHaveBeenCalledTimes(2);
    expect(opened).toHaveBeenNthCalledWith(1, 1);
    expect(opened).toHaveBeenNthCalledWith(2, 1);

    // When the run's flow is on screen, Show the answer works and no redundant flow badge/button shows.
    expect(onSameFlow.querySelector('[data-testid="agent-run-flow"]')).toBeNull();
    expect(onSameFlow.querySelector('[data-testid="agent-run-go-to-flow"]')).toBeNull();
    expect(text(button(onSameFlow))).toBe("Show the answer");
  });

  it("says in one sentence when the run's flow is no longer open, both live and from a kept ending", async () => {
    const live = await run("d-1", joined, {
      designerFlowId: null,
      flowName: "Draft 1",
      flowOpen: false,
    });
    const afterRestart = await mountIn(AiAgentRun, {
      props: {
        events: [],
        ending: keptEnding({
          agentFlowId: 1109889794,
          agentFlowName: "Draft 1",
          agentChange: "accepted",
          agentAnswerStep: 12,
        }),
        answersQuestion: true,
        designerFlowId: null,
        flowOpen: false,
      },
      pinia: createPinia(),
    });

    for (const el of [live, afterRestart]) {
      expect(text(el.querySelector('[data-testid="agent-run-flow"]'))).toBe("on Draft 1");
      expect(button(el)).toBeNull();
      expect(el.querySelector('[data-testid="agent-run-go-to-flow"]')).toBeNull();
      expect(text(el.querySelector('[data-testid="agent-run-flow-closed"]'))).toBe(
        "This flow is no longer open.",
      );
    }
  });
});

describe("AiAgentRun on what became of its change", () => {
  const events = (): AgentEvent[] => [
    { kind: "complete", payload: { op_count: 6, diff_id: "d-1" }, at: 300 },
  ];
  const card = () => mountIn(AiAgentRun, { props: { events: events() }, pinia: createPinia() });

  it("offers it for review only while it waits", async () => {
    diffs.staged = { diff_id: "d-1" };
    expect(closing(await card())).toBe("6 changes ready for review");
    diffs.staged = { diff_id: "d-2" };
    diffs.replaced = ["d-1"];
    expect(closing(await card())).toBe("Replaced by a newer proposal");
    diffs.replaced = [];
    expect(closing(await card())).toBe("6 changes, no longer waiting for review");
    diffs.accepted = ["d-1"];
    expect(closing(await card())).toBe("6 changes accepted");
    diffs.undone = ["d-1"];
    const undone = await card();
    expect(closing(undone)).toBe("6 changes undone");
    expect(undone.querySelector('[data-testid="agent-run-accepted"]')).toBeNull();
    Object.assign(diffs, { staged: null, accepted: [], undone: [] });
  });
});

describe("AiAgentRun of a stopped run", () => {
  const boundary = (at: number): AgentEvent => ({
    kind: "info",
    payload: { message: "── new agent run ──" },
    at,
  });
  const begun = (at: number): AgentEvent => ({ kind: "started", payload: {}, at });
  const stoppedLine = (el: HTMLElement) =>
    text(el.querySelector('[data-testid="agent-run-stopped"]'));
  const show = async (mine: AgentEvent[], all: AgentEvent[], status: "aborted" | "failed") => {
    const pinia = createPinia();
    const store = useAiAgentStore(pinia);
    store.events = all;
    store.status = status;
    return mountIn(AiAgentRun, { props: { events: mine }, pinia });
  };

  it("says Stopped, not only that a run began", async () => {
    const mine = [boundary(1), begun(2)];
    const el = await show(mine, mine, "aborted");

    expect(stoppedLine(el)).toBe("Stopped");
    expect(text(el)).not.toContain("new agent run");
  });

  it("still says so once a newer run began, and not for a failed run or one that ends in a later card", async () => {
    const mine = [begun(2)];
    expect(stoppedLine(await show(mine, [...mine, boundary(3), begun(4)], "failed"))).toBe(
      "Stopped",
    );
    expect(stoppedLine(await show(mine, mine, "failed"))).toBe("");
    const later: AgentEvent = { kind: "complete", payload: { op_count: 0 }, at: 5 };
    expect(stoppedLine(await show(mine, [...mine, later], "aborted"))).toBe("");
  });
});
