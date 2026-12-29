/**
 * A node built from the AI window: the node store there reaches the draft only through the remote host,
 * the wire and the main window's bridge, which carries each call out on the real stores of the Node Designer.
 */
import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { reactive, ref } from "vue";

const mocks = vi.hoisted(() => ({
  nodeDesignTurn: vi.fn(),
  openAiDrawer: vi.fn(),
  openNewNode: vi.fn(),
  chat: null as unknown as {
    messages: { id: number; role: string; content: string; [key: string]: unknown }[];
    chatCleared: number;
    appendMessages: (...turns: Record<string, unknown>[]) => unknown[];
    nodeTurns: () => { role: string; content: string }[];
    noteNodeOffer: (id: number) => void;
  },
  tables: null as unknown as { value: unknown[] },
}));

vi.mock("../../../api/ai.api", () => ({ nodeDesignTurn: mocks.nodeDesignTurn }));
vi.mock("../../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({
    requestFor: () => ({ provider: "openai", model: "gpt-test", send_values: false }),
  }),
}));
vi.mock("../../../stores/editor-store", () => ({
  useEditorStore: () => ({ openAiDrawer: mocks.openAiDrawer, isRunning: false }),
}));
vi.mock("../../../stores/ai-store", () => ({ useAiStore: () => mocks.chat }));
vi.mock("../../../pages/nodeDesigner/startNode", () => ({ openNewNode: mocks.openNewNode }));
vi.mock("../../../pages/nodeDesigner/composables/useDryRunTest", () => ({
  useDryRunTest: () => ({ tables: mocks.tables }),
}));
vi.mock("../../../stores/flow-store", () => ({ useFlowStore: () => ({ flowId: 0 }) }));
vi.mock("../../../stores/node-store", () => ({ useNodeStore: () => ({}) }));
vi.mock("../../../stores/results-store", () => ({ useResultsStore: () => ({}) }));
vi.mock("../../../stores/flow-sync-store", () => ({
  useFlowSyncStore: () => ({ closeCount: 0, rekeyedTo: null }),
}));
vi.mock("../../../services/auth.service", () => ({ default: {} }));
vi.mock("../../../../lib/desktop", () => ({ desktop: {} }));
vi.mock("./mainAssistant", () => ({ mainAssistant: vi.fn() }));

import type { NodeDesignTurnResponse } from "../../../api/ai.api";
import type { PopoutCommand, PopoutMessage } from "../../../../lib/popoutWindow";
import type { DesignerState } from "../../../pages/nodeDesigner/designerState";
import { emptyTable } from "../../../pages/nodeDesigner/sampleData";
import { useAiNodeDesignerStore } from "../../../stores/ai-node-designer-store";
import { useAiNodeDraftStore } from "../../../stores/ai-node-draft-store";
import { useNodeDesignerStore } from "../../../stores/node-designer-store";
import { setAssistantHost } from "./index";
import { createLocalAssistantHost } from "./localHost";
import { startAssistantBridge } from "./mainBridge";
import { createRemoteAssistantHost, type RemoteAssistantHost } from "./remoteHost";

const AI = { kind: "ai" as const, flowId: 0 };

/** A message as the desktop shell relays it between the windows: every object's keys sorted. */
const relayed = <T>(value: T): T => {
  if (Array.isArray(value)) return value.map(relayed) as T;
  if (value === null || typeof value !== "object") return value;
  const fields = value as Record<string, unknown>;
  return Object.fromEntries(
    Object.keys(fields)
      .sort()
      .map((key) => [key, relayed(fields[key])]),
  ) as T;
};

function fakeChat() {
  let id = 0;
  const chat = reactive({
    messages: [] as { id: number; role: string; content: string; [key: string]: unknown }[],
    chatCleared: 0,
    appendMessages: (...turns: Record<string, unknown>[]) => {
      for (const turn of turns) chat.messages.push({ ...turn, id: ++id } as never);
      return chat.messages.slice(-turns.length);
    },
    nodeTurns: () => [],
    noteNodeOffer: vi.fn(),
  });
  return chat;
}

function withOutputColumn(state: DesignerState): DesignerState {
  const candidate = JSON.parse(JSON.stringify(state)) as DesignerState;
  candidate.sections[0].components.push({
    component_type: "TextInput",
    name: "output_column",
    label: "Output column",
    default: "clean_code",
    placeholder: null,
  } as DesignerState["sections"][0]["components"][0]);
  return candidate;
}

function proposing() {
  mocks.nodeDesignTurn.mockImplementation(
    async (body: {
      request_id: string;
      draft_id: string;
      revision: number;
      design: DesignerState;
    }) =>
      ({
        request_id: body.request_id,
        draft_id: body.draft_id,
        revision: body.revision,
        kind: "proposal",
        message: "",
        questions: [],
        matches: [],
        proposal: {
          candidate: withOutputColumn(body.design),
          summary: "Adds an Output column.",
          warnings: [],
          capabilities: [],
          review: {
            form: [],
            code: [],
            process_lines: [],
            controls: [{ section: "options", control: "output_column" }],
          },
          operations: 1,
        },
        base_fingerprint: "fp",
        reason: null,
        record_id: "rec-1",
        provider: "openai",
        model: "gpt-test",
        sent: null,
      }) as unknown as NodeDesignTurnResponse,
  );
}

let remote: RemoteAssistantHost;
let stop: () => void;
let toMain: string[];
let toAi: string[];

const settle = async () => {
  for (let i = 0; i < 20; i++) await Promise.resolve();
};

beforeEach(async () => {
  const pinia = createPinia();
  setActivePinia(pinia);
  mocks.nodeDesignTurn.mockReset();
  mocks.openNewNode.mockReset();
  mocks.openAiDrawer.mockReset();
  mocks.chat = fakeChat();
  mocks.tables = ref([emptyTable()]);
  toMain = [];
  toAi = [];

  const designer = useNodeDesignerStore();
  designer.beginDraft();
  designer.designerState.node_name = "Clean codes";
  designer.designerState.sections = [
    {
      name: "options",
      title: "Options",
      description: null,
      hidden: false,
      layout: "vertical",
      components: [
        {
          component_type: "ColumnSelector",
          name: "column",
          label: "Column",
          required: true,
          multiple: false,
          data_types: "ALL",
        },
      ],
    },
  ] as DesignerState["sections"];

  // The main window: the local host over the Node Designer's stores, behind its bridge.
  const local = createLocalAssistantHost(pinia, () => null);
  let ready: ((popout: typeof AI) => void) | null = null;
  let command: ((event: { ref: typeof AI; message: PopoutCommand }) => void) | null = null;
  // The AI window: all the node store there has is this host.
  remote = createRemoteAssistantHost({
    post: async (message) => {
      toMain.push(`${message.type}:${(message.call as { op?: string } | undefined)?.op ?? ""}`);
      command?.({
        ref: AI,
        message: relayed(JSON.parse(JSON.stringify(message)) as PopoutCommand),
      });
    },
    focusSelf: () => mocks.openAiDrawer(),
  });
  stop = startAssistantBridge({
    host: local,
    poppedOut: () => true,
    assistant: {
      setParked: () => undefined,
      exportState: () => ({}),
      mirror: () => true,
      takeBack: () => undefined,
      noteHistoryStep: () => undefined,
      rehydrateSettings: () => undefined,
      onSettingsSaved: () => () => undefined,
      setRemoteBusy: () => undefined,
      runEntry: async () => undefined,
    },
    endPopOut: () => undefined,
    onSignedOut: () => () => undefined,
    transport: {
      post: async (message) => {
        toAi.push(String(message.body.kind));
        remote.receive(relayed(JSON.parse(JSON.stringify(message)) as PopoutMessage));
      },
      onReady: async (handler) => {
        ready = handler as never;
        return () => undefined;
      },
      onCommand: async (handler) => {
        command = handler as never;
        return () => undefined;
      },
    },
    debounceMs: 0,
  });
  await settle();
  ready!(AI);
  await settle();
  setAssistantHost(remote.host);
});

afterEach(() => {
  stop();
  remote.dispose();
  setAssistantHost(null);
});

describe("building a node from the AI window", () => {
  it("shows the app window's draft", () => {
    expect(remote.host.context.nodeDraft).toMatchObject({
      name: "Clean codes",
      controls: 1,
      dirty: true,
      undoable: false,
    });
  });

  it("sends the app window's draft, applies the proposal there, and undoes it", async () => {
    proposing();
    const designer = useNodeDesignerStore();
    const state = designer.designerState;
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    const body = mocks.nodeDesignTurn.mock.calls[0][0];
    expect(body.draft_id).toBe(String(designer.draftId));
    expect(body.design.node_name).toBe("Clean codes");
    // the draft reaches core with its keys as the designer holds them, not as the shell sorted them
    expect(Object.keys(body.design)).toEqual(Object.keys(JSON.parse(JSON.stringify(state))));
    expect(body.unsaved).toBe(true);
    expect(body.replaceable_test_settings).toEqual(["options.column"]);
    expect(toMain).toEqual(["assistant.draft:turnInput", "assistant.draft:stamp"]);
    const entryId = ai.pending!.entryId;
    expect(ai.cards[entryId].stale).toBe(false);
    expect(state.sections[0].components).toHaveLength(1);

    expect(await ai.apply(entryId)).toBe(true);

    expect(designer.designerState).toBe(state);
    expect(state.sections[0].components.map((c) => c.name)).toEqual(["column", "output_column"]);
    expect(useAiNodeDraftStore().highlight?.controls).toEqual([
      { section: "options", control: "output_column" },
    ]);
    expect(ai.cards[entryId].applied).toBe(true);
    // The draft's new state reached the AI window before the answer did.
    expect(toAi.slice(-2)).toEqual(["context", "draft"]);
    expect(remote.host.context.nodeDraft).toMatchObject({ controls: 2, undoable: true });
    expect(ai.undoCurrent()).toBe(true);

    expect(await ai.undo()).toBe(true);

    expect(state.sections[0].components.map((c) => c.name)).toEqual(["column"]);
    expect(ai.cards[entryId].undone).toBe(true);
    expect(remote.host.context.nodeDraft).toMatchObject({ controls: 1, undoable: false });
    expect(mocks.chat.messages.at(-1)!.content).toBe("Undid the AI change.");
  });

  it("does not apply over an edit made in the app window since the proposal", async () => {
    proposing();
    const designer = useNodeDesignerStore();
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const entryId = ai.pending!.entryId;

    designer.designerState.sections[0].components[0].label = "Code column";

    expect(await ai.apply(entryId)).toBe(false);
    expect(designer.designerState.sections[0].components).toHaveLength(1);
    expect(ai.cards[entryId].stale).toBe(true);
    expect(ai.pending).toBeNull();
  });

  it("marks a reply stale when the draft changed in the app window while it was asked", async () => {
    const designer = useNodeDesignerStore();
    proposing();
    const answer = mocks.nodeDesignTurn.getMockImplementation()!;
    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      designer.designerState.node_name = "Renamed meanwhile";
      return answer(body);
    });
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    const card = Object.values(ai.cards)[0];
    expect(card.stale).toBe(true);
    expect(ai.pending).toBeNull();
  });

  it("starts a new node in the app window and answers the request on that draft", async () => {
    proposing();
    const designer = useNodeDesignerStore();
    const before = designer.draftId;
    mocks.openNewNode.mockImplementation(async () => {
      designer.beginDraft();
      return "new";
    });
    const ai = useAiNodeDesignerStore();

    expect(await ai.startBuild("a node that trims text", 9)).toBe(true);

    expect(toMain).toEqual(["assistant.draft:startNew"]);
    expect(remote.host.context.nodeDraft?.draftId).toBe(before + 1);
    expect(ai.handed).toBe("a node that trims text");
    expect(mocks.openAiDrawer).toHaveBeenCalled();
    expect(mocks.chat.noteNodeOffer).toHaveBeenCalledWith(9);

    await ai.send(ai.take()!, { shown: null });
    expect(mocks.nodeDesignTurn.mock.calls[0][0].draft_id).toBe(String(before + 1));
  });

  it("hands no request when the person keeps the unsaved node", async () => {
    mocks.openNewNode.mockResolvedValue("kept");
    const ai = useAiNodeDesignerStore();
    expect(await ai.startBuild("a node that trims text", 9)).toBe(false);
    expect(ai.handed).toBeNull();
    expect(mocks.openAiDrawer).toHaveBeenCalled();
    expect(mocks.chat.noteNodeOffer).not.toHaveBeenCalled();
  });

  it("selects a control in the app window's form", async () => {
    const designer = useNodeDesignerStore();
    designer.activeTab = "code";
    await remote.host.run({ type: "showNodeControl", section: "options", control: "column" });
    expect(designer.activeTab).toBe("form");
    expect(designer.selectedSectionIndex).toBe(0);
    expect(designer.selectedComponentIndex).toBe(0);
  });
});
