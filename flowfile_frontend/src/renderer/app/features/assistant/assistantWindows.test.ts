// @vitest-environment happy-dom
// The main window and the AI window, each with its own module graph, Pinia and sessionStorage over one
// shared localStorage, wired through their real bridges: exactly one writer of the conversation, and
// nothing lost or duplicated when it moves to the AI window and back, or when that window dies.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Pinia } from "pinia";
import type { Ref } from "vue";
import { POPOUT_ROUTES, type PopoutCommand, type PopoutMessage } from "../../../lib/popoutWindow";
import type { AssistantTask } from "../../api/assistant.api";
import type { ChatMessage } from "../../stores/ai-store";
import type { GraphDiffPayload } from "../ai/aiDiffTypes";

type WindowName = "main" | "ai";

const h = vi.hoisted(() => {
  const local = new Map<string, string>();
  const sessions: Record<string, Map<string, string>> = { main: new Map(), ai: new Map() };
  const state = {
    current: "main" as "main" | "ai",
    writes: [] as string[],
    toAi: null as ((message: unknown) => void) | null,
  };
  const storage = (pick: () => Map<string, string>) => ({
    getItem: (key: string) => pick().get(key) ?? null,
    setItem: (key: string, value: string) => {
      state.writes.push(`${state.current}:${key}`);
      pick().set(key, value);
    },
    removeItem: (key: string) => {
      state.writes.push(`${state.current}:-${key}`);
      pick().delete(key);
    },
    clear: () => pick().clear(),
    get length() {
      return pick().size;
    },
    key: (i: number) => [...pick().keys()][i] ?? null,
  });
  Object.defineProperty(globalThis, "localStorage", {
    value: storage(() => local),
    configurable: true,
  });
  Object.defineProperty(globalThis, "sessionStorage", {
    value: storage(() => sessions[state.current]),
    configurable: true,
  });
  return { local, sessions, state };
});

const api = vi.hoisted(() => ({
  task: vi.fn(),
  explain: vi.fn(),
  getAllFlows: vi.fn(async () => []),
}));

vi.mock("../../api/flow.api", () => ({ FlowApi: { getAllFlows: api.getAllFlows } }));
vi.mock("../../api/assistant.api", async (original) => ({
  ...(await original<typeof import("../../api/assistant.api")>()),
  AssistantApi: { task: api.task },
}));
vi.mock("../../services/aiStreamClient", async (original) => ({
  ...(await original<typeof import("../../services/aiStreamClient")>()),
  streamRunFailureExplanation: api.explain,
}));
vi.mock("../../services/auth.service", () => {
  const stub = { isInDesktopMode: () => true, getToken: vi.fn(async () => null) };
  return { default: stub, authService: stub };
});
vi.mock("element-plus", () => ({ ElMessage: vi.fn() }));
vi.mock("../../../lib/desktop", () => ({
  isDesktop: true,
  desktop: {
    postToPopoutWindow: vi.fn(async (_kind: string, _flowId: number, message: unknown) => {
      if (!h.state.toAi) throw new Error("no AI window");
      h.state.toAi(message);
    }),
    focusPopoutWindow: vi.fn(async () => undefined),
  },
}));

type Mods = Awaited<ReturnType<typeof loadModules>>;

const loadModules = async () => {
  vi.resetModules();
  return {
    pinia: await import("pinia"),
    vue: await import("vue"),
    parking: await import("./assistantParking"),
    state: await import("./assistantState"),
    busy: await import("./assistantBusy"),
    delivery: await import("./assistantDelivery"),
    host: await import("./host"),
    mainBridge: await import("./host/mainBridge"),
    mainAssistant: await import("./host/mainAssistant"),
    remoteHost: await import("./host/remoteHost"),
    session: await import("./host/aiWindowSession"),
    chat: await import("../../stores/ai-store"),
    agent: await import("../../stores/ai-agent-store"),
    diff: await import("../../stores/ai-diff-store"),
    ask: await import("../../stores/assistant-ask-store"),
    settings: await import("../../stores/ai-settings-store"),
    sessionScoped: await import("../../stores/sessionScoped"),
    fixture: await import("../../__fixtures__/assistantHost"),
  };
};

interface Win {
  name: WindowName;
  m: Mods;
  pinia: Pinia;
}

const AI_REF = { kind: "ai" as const, flowId: 0 };

/** Runs `fn` as window `w`: its Pinia active, its address and its sessionStorage the ones used. */
const as = <T>(w: Win, fn: () => T): T => {
  const before = h.state.current;
  const beforePinia = w.m.pinia.getActivePinia();
  h.state.current = w.name;
  const beforeHash = window.location.hash;
  window.location.hash = w.name === "ai" ? `#${POPOUT_ROUTES.ai}` : "";
  w.m.pinia.setActivePinia(w.pinia);
  try {
    return fn();
  } finally {
    h.state.current = before;
    window.location.hash = beforeHash;
    if (beforePinia) w.m.pinia.setActivePinia(beforePinia);
  }
};

/** Lets `w`'s promises and due timers run, as that window. */
const settle = async (w: Win, ms = 0): Promise<void> => {
  for (let i = 0; i < 8; i++) {
    as(w, () => vi.advanceTimersByTime(i === 0 ? ms : 0));
    await Promise.resolve();
  }
};

const stores = (w: Win) =>
  as(w, () => ({
    chat: w.m.chat.useAiStore(),
    agent: w.m.agent.useAiAgentStore(),
    diff: w.m.diff.useAiDiffStore(),
    ask: w.m.ask.useAssistantAskStore(),
    settings: w.m.settings.useAiSettingsStore(),
  }));

/** A chat as compared: an import spells out `pending: false` and `error: null`, which mean the same as absent. */
const plainChat = <T extends { messages: ChatMessage[] }>(chat: T): T => ({
  ...chat,
  messages: chat.messages.map(({ pending, error, ...rest }) => ({
    ...rest,
    ...(pending ? { pending } : {}),
    ...(error ? { error } : {}),
  })),
});

const exported = (w: Win) =>
  as(w, () => {
    const blob = w.m.state.exportAssistantState();
    return { ...blob, chat: plainChat(blob.chat) };
  });
const liveChat = (w: Win) => as(w, () => plainChat(stores(w).chat.exportState("live")));

let main: Win;
let ai: Win | null;
let mainOut: Ref<boolean>;
let mainReady: ((ref: typeof AI_REF) => void) | null;
let mainCommand: ((event: { ref: typeof AI_REF; message: PopoutCommand }) => void) | null;
let signedOut: (() => void) | null;
let stopMain: () => void;
let mainHost: ReturnType<Mods["fixture"]["fakeAssistantHost"]>;
let aiSession: ReturnType<Mods["session"]["startAssistantWindow"]> | null;
let aiRemote: ReturnType<Mods["remoteHost"]["createRemoteAssistantHost"]> | null;
let aiBusy: Ref<boolean> | null;
let toMainLog: string[];
let toAiLog: string[];

const toMain = (message: PopoutCommand): void => {
  toMainLog.push(message.type);
  as(main, () => mainCommand?.({ ref: AI_REF, message }));
};

const toAi = (message: unknown): void => {
  const w = ai;
  if (!w || !aiRemote) throw new Error("no AI window");
  toAiLog.push(String((message as PopoutMessage & { body: { kind: unknown } }).body.kind));
  as(w, () => aiRemote!.receive(message as PopoutMessage));
};

/** A main window: its stores, its bridge over the transport to the AI window. */
const openMain = async (poppedOut = false): Promise<void> => {
  const m = await loadModules();
  const pinia = m.pinia.createPinia();
  main = { name: "main", m, pinia };
  mainOut = m.vue.ref(poppedOut);
  as(main, () => {
    mainHost = m.fixture.fakeAssistantHost();
    m.host.setAssistantHost(mainHost.host);
    stores(main);
    stopMain = m.mainBridge.startAssistantBridge({
      host: mainHost.host,
      poppedOut: () => mainOut.value,
      assistant: m.mainAssistant.mainAssistant(),
      endPopOut: () => {
        mainOut.value = false;
        closeAi();
      },
      onSignedOut: (handler) => {
        signedOut = handler;
        return () => (signedOut = null);
      },
      transport: {
        post: async (message) => toAi(message),
        onReady: async (handler) => {
          mainReady = handler as never;
          return () => (mainReady = null);
        },
        onCommand: async (handler) => {
          mainCommand = handler as never;
          return () => (mainCommand = null);
        },
      },
    });
  });
  await settle(main);
};

/** The AI window: its own host and session, then it reports ready. */
const openAi = async (): Promise<void> => {
  const m = await loadModules();
  const pinia = m.pinia.createPinia();
  const w: Win = { name: "ai", m, pinia };
  ai = w;
  h.state.toAi = toAi;
  as(w, () => {
    aiRemote = m.remoteHost.createRemoteAssistantHost({
      post: async (message) => toMain(message),
      focusSelf: () => undefined,
    });
    m.host.setAssistantHost(aiRemote.host);
    aiBusy = m.busy.useAssistantBusy() as unknown as Ref<boolean>;
    aiSession = m.session.startAssistantWindow({
      remote: aiRemote,
      ...m.session.assistantWindowParts(aiBusy),
    });
  });
  await settle(w);
  as(main, () => mainReady?.(AI_REF));
  await settle(main);
  await settle(w);
};

const closeAi = (): void => {
  if (ai && aiSession) as(ai, () => aiSession!.stop());
  aiRemote?.dispose();
  ai = null;
  aiRemote = null;
  aiSession = null;
  h.state.toAi = null;
};

/** The user pops the assistant out of the main window, as `useAssistantPopout` does. */
const popOut = async (): Promise<void> => {
  as(main, () => {
    mainOut.value = true;
    main.m.mainBridge.holdAssistantHandoff();
  });
  await settle(main);
  await openAi();
};

/** The AI window is gone (docked back or closed): the shell's report clears the mark, as
 * `usePopout`'s listeners do. */
const windowGone = (): void => {
  closeAi();
  as(main, () => (mainOut.value = false));
};

const task = (id: string): AssistantTask =>
  ({ id, kind: "ask", status: "done", question: "Which city?", tables: [] }) as never;

const diff = (id = "d1"): GraphDiffPayload => ({
  diff_id: id,
  session_id: "s1",
  flow_id: 3,
  rationale: null,
  additions: [],
  modifications: [],
  connections_added: [],
  deletions: [],
  connections_removed: [],
});

/** The main window's conversation before popping out: a turn, a card, an agent run, a staged change,
 * a send mode and a picked table. */
const converse = (): void => {
  const s = stores(main);
  as(main, () => {
    s.ask.putTask(task("t1"));
    s.ask.addTable({ key: "picked:table:7", id: 7, label: "sales" });
    s.chat.appendMessages({ role: "user", content: "Build it" });
    s.chat.appendMessages({ role: "assistant", content: "Built two steps." });
    s.chat.messages.push({
      id: 90,
      createdAt: 1,
      role: "assistant",
      content: "",
      askTaskId: "t1",
    } as ChatMessage);
    s.chat.setMode("chat");
    s.agent.importState({
      ...s.agent.exportState(),
      events: [{ kind: "started", payload: { flow_id: 3 }, at: 1 }],
      currentSessionId: "s1",
      status: "completed",
      runFlowId: 3,
    });
    s.diff.setCurrentDiff(diff());
  });
};

const ids = (messages: ChatMessage[]) => messages.map((m) => m.id);
const writesBy = (name: WindowName) => h.state.writes.filter((w) => w.startsWith(`${name}:`));

beforeEach(async () => {
  vi.useFakeTimers();
  h.local.clear();
  h.sessions.main.clear();
  h.sessions.ai.clear();
  h.state.writes = [];
  h.state.current = "main";
  h.state.toAi = null;
  api.task.mockReset();
  api.task.mockImplementation(async (id: string) => task(id));
  api.explain.mockReset();
  ai = null;
  aiRemote = null;
  aiSession = null;
  mainReady = null;
  mainCommand = null;
  signedOut = null;
  toMainLog = [];
  toAiLog = [];
  await openMain();
});

afterEach(() => {
  closeAi();
  stopMain?.();
  vi.useRealTimers();
});

describe("the assistant across the main window and the AI window", () => {
  it("hands the conversation to the AI window on pop out, and parks the main window", async () => {
    converse();
    await settle(main);
    const before = exported(main);
    await popOut();

    const aiStores = stores(ai!);
    expect(exported(ai!)).toEqual(before);
    expect(liveChat(ai!)).toEqual(before.chat);
    expect(aiStores.chat.mode).toBe("chat");
    expect(aiStores.agent.events).toHaveLength(1);
    expect(aiStores.diff.currentDiff?.diff_id).toBe("d1");
    expect(aiStores.ask.pickedTables).toEqual([{ key: "picked:table:7", id: 7, label: "sales" }]);
    expect(as(ai!, () => ai!.m.parking.isAssistantParked())).toBe(false);
    expect(as(main, () => main.m.parking.isAssistantParked())).toBe(true);
    expect(aiSession!.started.value).toBe(true);

    h.state.writes = [];
    as(main, () => stores(main).chat.appendMessages({ role: "user", content: "stray" }));
    await settle(main);
    expect(writesBy("main")).toEqual([]);
  });

  it("keeps the main window's mirror on each settled turn, while the main window writes nothing", async () => {
    converse();
    await popOut();
    h.state.writes = [];
    const s = stores(ai!);
    as(ai!, () => {
      s.chat.appendMessages({ role: "user", content: "And the totals?" });
      s.chat.streamingState = "streaming";
    });
    await settle(ai!);
    expect(stores(main).chat.messages).toHaveLength(3);
    as(ai!, () => {
      s.chat.appendMessages({ role: "assistant", content: "Totals are 12." });
      s.chat.streamingState = "idle";
    });
    await settle(ai!);
    expect(liveChat(main)).toEqual(liveChat(ai!));
    expect(writesBy("main")).toEqual([]);
    expect(writesBy("ai").length).toBeGreaterThan(0);

    as(ai!, () => s.diff.clear());
    await settle(ai!);
    expect(stores(main).diff.currentDiff?.diff_id).toBe("d1");
    await settle(ai!, 500);
    expect(stores(main).diff.currentDiff).toBeNull();
    expect(writesBy("main")).toEqual([]);
  });

  it("keeps the mirror on a chat change with no busy cycle, such as Clear", async () => {
    converse();
    await popOut();
    as(ai!, () => stores(ai!).chat.clearMessages());
    await settle(ai!, 500);
    expect(stores(main).chat.messages).toEqual([]);
    expect(liveChat(main)).toEqual(liveChat(ai!));
  });

  it("gives an entry made while the AI window is still opening to it after the conversation", async () => {
    converse();
    as(main, () => {
      mainOut.value = true;
      main.m.mainBridge.holdAssistantHandoff();
    });
    await settle(main);
    const went = as(main, () =>
      main.m.delivery.deliverToAssistant({ kind: "stageDiff", diff: diff("d9") }),
    );
    await settle(main);
    expect(await went).toBe(true);
    expect(toAiLog).toEqual([]);
    await openAi();
    expect(toAiLog.filter((kind) => kind !== "ack")).toEqual(["context", "handoff", "entry"]);
    expect(stores(ai!).diff.currentDiff?.diff_id).toBe("d9");
    expect(stores(ai!).chat.messages.map((m) => m.content)).toContain("Built two steps.");
  });

  it("takes the conversation back on Dock back, each message once, the agent trail kept here", async () => {
    converse();
    await popOut();
    const s = stores(ai!);
    as(ai!, () => {
      s.chat.appendMessages({ role: "user", content: "Last one" });
      s.chat.appendMessages({ role: "assistant", content: "Done." });
      s.agent.importState({
        ...s.agent.exportState(),
        events: [...s.agent.events, s.agent.events[0]],
      });
      s.chat.setMode("agent");
    });
    await settle(ai!);
    const shown = exported(ai!);
    h.sessions.main.clear();
    h.state.writes = [];

    const docked = as(ai!, () => aiSession!.dockBack(async () => windowGone()));
    await settle(main);
    expect(await docked).toBe(true);

    const back = stores(main);
    expect(as(main, () => main.m.parking.isAssistantParked())).toBe(false);
    expect(exported(main)).toEqual(shown);
    expect(ids(back.chat.messages)).toEqual(ids(shown.chat.messages));
    expect(new Set(ids(back.chat.messages)).size).toBe(back.chat.messages.length);
    expect(back.chat.mode).toBe("agent");
    expect(back.diff.currentDiff?.diff_id).toBe("d1");
    expect(back.ask.pickedTables).toHaveLength(1);
    expect(toMainLog.filter((t) => t === "assistant.state").length).toBeGreaterThan(0);
    const agentKey = [...h.sessions.main.keys()].find((k) => k.includes("agent"));
    expect(agentKey).toBeDefined();
    expect(JSON.parse(h.sessions.main.get(agentKey!)!).events).toHaveLength(2);

    h.state.writes = [];
    as(main, () => back.chat.appendMessages({ role: "user", content: "Back here" }));
    await settle(main);
    expect(writesBy("main").length).toBeGreaterThan(0);
  });

  const LABEL = "AI diff: Adds a filter";
  const acceptedRun = (w: Win): void =>
    as(w, () => {
      const { chat } = stores(w);
      chat.keepAgentEnding(3, 100, { diff_id: "a", op_count: 1 }, "Sales");
      chat.noteRunChange("a", "accepted", 4, LABEL);
    });
  const runChange = (w: Win) =>
    stores(w).chat.messages.find((m) => m.agentDiffId === "a")?.agentChange;
  const stepInMain = (action: "undo" | "redo", seq: number): void =>
    as(main, () => {
      (mainHost.host.context as { historyStep: unknown }).historyStep = {
        flowId: 3,
        action,
        description: LABEL,
        seq,
      };
    });
  const undoInMain = (): void => stepInMain("undo", 1);

  it("marks a change undone in the AI window when the undo came while it was opening", async () => {
    acceptedRun(main);
    as(main, () => {
      mainOut.value = true;
      main.m.mainBridge.holdAssistantHandoff();
    });
    await settle(main);
    undoInMain();
    await openAi();
    expect(runChange(ai!)).toBe("undone");
  });

  it("marks a change undone in the app window when the undo came during Dock back", async () => {
    acceptedRun(main);
    await popOut();
    const docked = as(ai!, () =>
      aiSession!.dockBack(async () => {
        undoInMain();
        windowGone();
      }),
    );
    await settle(main);
    expect(await docked).toBe(true);
    expect(runChange(main)).toBe("undone");
  });

  const changeOf = (w: Win, diffId: string) =>
    stores(w).chat.messages.find((m) => m.agentDiffId === diffId)?.agentChange;
  /** Two accepted changes under one label, known only from the chat, as after a page reload. */
  const acceptedTwins = (): void => {
    acceptedRun(main);
    as(main, () => {
      const { chat } = stores(main);
      chat.keepAgentEnding(3, 200, { diff_id: "b", op_count: 1 }, "Sales");
      chat.noteRunChange("b", "accepted", 4, LABEL);
    });
  };

  it.each([
    ["before it sent a newer state", false, 100],
    ["in the middle of a reply", true, 2000],
  ])("marks an undo the AI window took once when that window goes %s", async (_, replying, ms) => {
    acceptedTwins();
    await popOut();
    if (replying) as(ai!, () => (stores(ai!).chat.streamingState = "streaming"));
    await settle(ai!);
    undoInMain();
    await settle(ai!, ms);
    expect([changeOf(ai!, "a"), changeOf(ai!, "b")]).toEqual(["accepted", "undone"]);
    windowGone();
    await settle(main);
    expect([changeOf(main, "a"), changeOf(main, "b")]).toEqual(["accepted", "undone"]);
    expect(stores(main).diff.undoneDiffIds).toEqual(["b"]);
  });

  it("marks the change the AI window undid, not an older one the last state knew", async () => {
    acceptedRun(main);
    await popOut();
    as(ai!, () => {
      const { chat } = stores(ai!);
      chat.streamingState = "streaming";
      chat.keepAgentEnding(3, 200, { diff_id: "b", op_count: 1 }, "Sales");
      chat.noteRunChange("b", "accepted", 4, LABEL);
    });
    await settle(ai!);
    undoInMain();
    await settle(ai!, 2000);
    windowGone();
    await settle(main);
    expect([changeOf(main, "a"), changeOf(main, "b")]).toEqual(["accepted", "undone"]);
    expect(stores(main).diff.undoneDiffIds).toEqual(["b"]);
  });

  const marks = (w: Win) => [changeOf(w, "a"), changeOf(w, "b")];

  it("marks an undo the window was already gone for, before the app window noticed", async () => {
    acceptedRun(main);
    await popOut();
    await settle(ai!, 600);
    aiRemote!.receive = () => undefined;
    undoInMain();
    await settle(main);
    windowGone();
    await settle(main);
    expect(changeOf(main, "a")).toBe("undone");
    expect(stores(main).diff.undoneDiffIds).toEqual(["a"]);
  });

  it("marks an undo the window took but closed on before its chat was saved", async () => {
    acceptedTwins();
    await popOut();
    undoInMain();
    windowGone();
    await settle(main);
    expect(marks(main)).toEqual(["accepted", "undone"]);
    expect(stores(main).diff.undoneDiffIds).toEqual(["b"]);
  });

  it("marks only the undos the saved chat lacks when the window closes between two", async () => {
    acceptedTwins();
    await popOut();
    undoInMain();
    await settle(ai!, 100);
    expect(marks(ai!)).toEqual(["accepted", "undone"]);
    stepInMain("undo", 2);
    windowGone();
    await settle(main);
    expect(marks(main)).toEqual(["undone", "undone"]);
    stepInMain("redo", 3);
    as(main, () => stores(main).diff.noteHistoryStep(3, "redo", LABEL));
    expect(marks(main)).toEqual(["accepted", "undone"]);
  });

  it("marks the newest change of the saved chat when no window took the undo", async () => {
    acceptedRun(main);
    as(main, () => {
      stores(main).diff.acceptedChanges = [{ diffId: "a", flowId: 3, label: LABEL, answerStep: 4 }];
    });
    await popOut();
    as(ai!, () => {
      const { chat } = stores(ai!);
      chat.streamingState = "streaming";
      chat.keepAgentEnding(3, 200, { diff_id: "b", op_count: 1 }, "Sales");
      chat.noteRunChange("b", "accepted", 4, LABEL);
    });
    await settle(ai!, 2000);
    aiRemote!.receive = () => undefined;
    undoInMain();
    windowGone();
    await settle(main);
    expect(marks(main)).toEqual(["accepted", "undone"]);
    expect(stores(main).diff.undoneDiffIds).toEqual(["b"]);
  });

  it("marks the newest change after the window closed, not an older one known only from the chat", async () => {
    acceptedTwins();
    as(main, () => {
      stores(main).diff.acceptedChanges = [{ diffId: "b", flowId: 3, label: LABEL, answerStep: 4 }];
    });
    await popOut();
    await settle(ai!, 2000);
    windowGone();
    await settle(main);
    as(main, () => stores(main).diff.noteHistoryStep(3, "undo", LABEL));
    expect(marks(main)).toEqual(["accepted", "undone"]);
  });

  it("marks an undo made while the last state of a Dock back was on its way", async () => {
    acceptedTwins();
    await popOut();
    await settle(ai!, 600);
    const take = mainCommand!;
    mainCommand = (event) => {
      if (event.message.final === true) undoInMain();
      take(event);
    };
    const docked = as(ai!, () => aiSession!.dockBack(async () => windowGone()));
    await settle(main);
    expect(await docked).toBe(true);
    expect(marks(main)).toEqual(["accepted", "undone"]);
  });

  it("marks nothing again on Dock back for an undo the last state holds", async () => {
    acceptedTwins();
    await popOut();
    undoInMain();
    await settle(ai!, 600);
    const docked = as(ai!, () => aiSession!.dockBack(async () => windowGone()));
    await settle(main);
    expect(await docked).toBe(true);
    expect(marks(main)).toEqual(["accepted", "undone"]);
    expect(stores(main).diff.undoneDiffIds).toEqual(["b"]);
  });

  it("marks an undo once when the window dies with a message still unanswered", async () => {
    acceptedTwins();
    await popOut();
    as(ai!, () => {
      const { chat } = stores(ai!);
      chat.streamingState = "streaming";
      chat.appendMessages({ role: "user", content: "And the totals?" });
    });
    await settle(ai!);
    undoInMain();
    await settle(ai!, 2000);
    windowGone();
    await settle(main);
    expect(stores(main).chat.messages.at(-1)?.content).toBe("[cancelled]");
    expect(marks(main)).toEqual(["accepted", "undone"]);
  });

  it("refuses Dock back while a response is under way", async () => {
    await popOut();
    as(ai!, () => (stores(ai!).chat.streamingState = "streaming"));
    await settle(ai!);
    const returnWindow = vi.fn(async () => undefined);
    expect(await as(ai!, () => aiSession!.dockBack(returnWindow))).toBe(false);
    expect(returnWindow).not.toHaveBeenCalled();
  });

  it("makes the main window's busy predicate follow the AI window's response", async () => {
    await popOut();
    const mainBusy = as(main, () => main.m.busy.useAssistantBusy());
    expect(mainBusy.value).toBe(false);
    as(ai!, () => (stores(ai!).chat.streamingState = "streaming"));
    await settle(ai!);
    expect(mainBusy.value).toBe(true);
    as(ai!, () => (stores(ai!).chat.streamingState = "idle"));
    await settle(ai!);
    expect(mainBusy.value).toBe(false);
  });

  it("when the AI window dies mid-response: unparked, the chat from storage, the reply stopped", async () => {
    converse();
    await popOut();
    api.explain.mockImplementation(() => new Promise(() => undefined));
    const s = stores(ai!);
    as(ai!, () => {
      s.settings.selectedProvider = "anthropic";
      void s.chat.explainRunFailure(3, 4, "boom", "Orders");
    });
    await settle(ai!);
    expect(aiBusy!.value).toBe(true);

    windowGone();
    await settle(main);

    const back = stores(main);
    expect(as(main, () => main.m.parking.isAssistantParked())).toBe(false);
    const last = back.chat.messages[back.chat.messages.length - 1];
    expect(back.chat.messages[back.chat.messages.length - 2].content).toContain("Orders");
    expect(last).toMatchObject({ role: "assistant", content: "[cancelled]", pending: false });
    expect(back.chat.messages.some((m) => m.pending)).toBe(false);
    expect(back.chat.streamingState).toBe("idle");
    expect(back.agent.status).not.toBe("running");
    expect(back.chat.messages.filter((m) => m.content === "Built two steps.")).toHaveLength(1);
  });

  it("when the AI window dies mid-upload: no stopped reply, and the mode and banner it sent are kept", async () => {
    converse();
    await popOut();
    const s = stores(ai!);
    as(ai!, () => {
      s.chat.setMode("agent");
      s.chat.appendMessages({ role: "user", content: "Mine" });
      s.chat.appendMessages({ role: "assistant", content: "Yours." });
    });
    await settle(ai!, 500);
    as(ai!, () => (s.ask.uploading = 1));
    await settle(ai!);
    expect(aiBusy!.value).toBe(true);

    windowGone();
    await settle(main);

    const back = stores(main);
    expect(back.chat.messages.map((m) => m.content)).not.toContain("[cancelled]");
    expect(back.chat.messages[back.chat.messages.length - 1].content).toBe("Yours.");
    expect(back.chat.mode).toBe("agent");
  });

  it("when a response stopped before its reply was kept, a stopped reply follows the person's message", () => {
    const user = {
      id: 1,
      createdAt: 1,
      role: "user",
      content: "[Agent] add a filter",
    } as ChatMessage;
    const trail = main.m.mainAssistant.stoppedTrail([user], 5);
    expect(trail).toEqual([
      user,
      {
        id: 2,
        createdAt: 5,
        role: "assistant",
        content: "[cancelled]",
        pending: false,
        error: null,
      },
    ]);
    const card = {
      id: 3,
      createdAt: 1,
      role: "assistant",
      content: "",
      askTaskId: "t",
    } as ChatMessage;
    expect(main.m.mainAssistant.stoppedTrail([user, card])).toEqual([user, card]);
    const partial = { id: 4, createdAt: 1, role: "assistant", content: "Half" } as ChatMessage;
    expect(main.m.mainAssistant.stoppedTrail([partial])).toEqual([partial]);
  });

  it("gives a reloaded main window its mirror after the full context, with no second handoff", async () => {
    converse();
    await popOut();
    as(ai!, () => stores(ai!).chat.appendMessages({ role: "user", content: "after the move" }));
    await settle(ai!);
    stopMain();
    toMainLog = [];
    toAiLog = [];
    await openMain(true);
    await settle(main);
    // nothing but a request to report ready
    expect(toAiLog).toEqual(["hello"]);
    // the window answers the reloaded page's announcement
    as(main, () => mainReady?.(AI_REF));
    await settle(main);
    await settle(ai!);

    expect(as(main, () => main.m.parking.isAssistantParked())).toBe(true);
    expect(toAiLog).toContain("context");
    expect(toAiLog).not.toContain("handoff");
    expect(toMainLog).toContain("assistant.state");
    expect(liveChat(main)).toEqual(liveChat(ai!));

    // the window reports ready again (its own reload): it keeps its own conversation
    as(ai!, () => stores(ai!).chat.appendMessages({ role: "user", content: "mine" }));
    as(main, () => mainReady?.(AI_REF));
    await settle(ai!);
    expect(toAiLog).not.toContain("handoff");
    expect(stores(ai!).chat.messages[stores(ai!).chat.messages.length - 1].content).toBe("mine");
  });

  it("runs the main window's assistant work in the AI window while popped out, here while docked", async () => {
    const local = stores(main);
    await as(main, () =>
      main.m.delivery.deliverToAssistant({ kind: "stageDiff", diff: diff("d7") }),
    );
    expect(local.diff.currentDiff?.diff_id).toBe("d7");
    expect(mainHost.commands).toEqual([{ type: "revealAssistant" }]);

    await popOut();
    mainHost.commands.length = 0;
    const sent = await as(main, () =>
      main.m.delivery.deliverToAssistant({ kind: "stageDiff", diff: diff("d8") }),
    );
    await settle(ai!);
    expect(sent).toBe(true);
    expect(stores(ai!).diff.currentDiff?.diff_id).toBe("d8");
    expect(mainHost.commands).toEqual([{ type: "revealAssistant" }]);

    await as(main, () => main.m.delivery.deliverToAssistant({ kind: "showAnswer", taskId: "t5" }));
    await settle(ai!);
    const card = stores(ai!).chat.messages.find((m) => m.askTaskId === "t5");
    expect(card).toBeDefined();
    expect(stores(ai!).ask.tasks.t5).toBeDefined();
    expect(mainHost.commands).toHaveLength(2);

    await as(main, () =>
      main.m.delivery.deliverToAssistant({ kind: "forgetAnswer", taskId: "t5" }),
    );
    await settle(ai!);
    expect(stores(ai!).ask.forgotten).toContain("t5");
    expect(mainHost.commands).toHaveLength(2);

    // the mirror follows once the AI window settles, never by running the work itself
    await settle(ai!);
    await settle(ai!, 500);
    expect(stores(main).diff.currentDiff?.diff_id).toBe("d8");
    expect(api.task).toHaveBeenCalledTimes(1);

    const before = exported(ai!);
    as(main, () =>
      h.state.toAi?.({ type: "assistant", body: { kind: "entry", entry: { kind: "showAnswer" } } }),
    );
    await settle(ai!);
    expect(exported(ai!)).toEqual(before);
  });

  it("follows AI settings changed in either window, without echoing them back", async () => {
    await popOut();
    toMainLog = [];
    toAiLog = [];
    const settingsTo = (log: string[]) => log.filter((t) => t.endsWith("settings")).length;
    as(ai!, () => stores(ai!).settings.setSelectedModel("model-a"));
    await settle(ai!);
    await settle(main);
    expect(settingsTo(toMainLog)).toBe(1);
    expect(stores(main).settings.selectedModel).toBe("model-a");
    expect(settingsTo(toAiLog)).toBe(0);

    as(main, () => (stores(main).settings.selectedModel = "model-b"));
    await settle(main);
    await settle(ai!);
    expect(stores(ai!).settings.selectedModel).toBe("model-b");
    expect(settingsTo(toAiLog)).toBe(1);
    expect(settingsTo(toMainLog)).toBe(1);
  });

  it("closes the AI window and unparks before the session's stores reset", async () => {
    converse();
    await popOut();
    let parkedAtReset: boolean | null = null;
    as(main, () =>
      main.m.sessionScoped.onSessionEnd(() => {
        parkedAtReset = main.m.parking.isAssistantParked();
      }),
    );
    as(main, () => signedOut?.());
    expect(ai).toBeNull();
    expect(mainOut.value).toBe(false);
    as(main, () => main.m.sessionScoped.endSession());
    expect(parkedAtReset).toBe(false);
    h.state.writes = [];
    as(main, () => stores(main).chat.appendMessages({ role: "user", content: "next user" }));
    await settle(main);
    expect(writesBy("main").length).toBeGreaterThan(0);
  });
});
