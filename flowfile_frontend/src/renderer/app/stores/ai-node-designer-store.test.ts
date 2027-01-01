/**
 * `useAiNodeDesignerStore`: node replies go into the one chat, a proposal applies in place only to the
 * draft it was made for, a stale or foreign reply changes nothing, Undo puts back only what it replaced,
 * sample data reaches the Test dock, and a new draft or a cleared chat leaves no card to act on.
 */

import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick, reactive, ref } from "vue";

const mocks = vi.hoisted(() => ({
  nodeDesignTurn: vi.fn(),
  requestFor: vi.fn(() => ({ provider: "openai", model: "gpt-test", send_values: false })),
  openAiDrawer: vi.fn(),
  chat: null as unknown as {
    messages: { id: number; role: string; content: string; [key: string]: unknown }[];
    chatCleared: number;
    appendMessages: (...turns: Record<string, unknown>[]) => unknown[];
    nodeTurns: () => { role: string; content: string }[];
  },
  tables: null as unknown as { value: unknown[] },
  openNewNode: vi.fn(),
}));

vi.mock("../api/ai.api", () => ({ nodeDesignTurn: mocks.nodeDesignTurn }));
vi.mock("./ai-settings-store", () => ({
  useAiSettingsStore: () => ({ requestFor: mocks.requestFor }),
}));
vi.mock("./editor-store", () => ({ useEditorStore: () => ({ openAiDrawer: mocks.openAiDrawer }) }));
vi.mock("./ai-store", () => ({ useAiStore: () => mocks.chat }));
vi.mock("../pages/nodeDesigner/startNode", () => ({ openNewNode: mocks.openNewNode }));
// The stores the local host reads for a flow, which no node turn touches.
vi.mock("./flow-store", () => ({ useFlowStore: () => ({}) }));
vi.mock("./node-store", () => ({ useNodeStore: () => ({}) }));
vi.mock("./results-store", () => ({ useResultsStore: () => ({}) }));
vi.mock("./flow-sync-store", () => ({ useFlowSyncStore: () => ({}) }));
vi.mock("../pages/nodeDesigner/composables/useDryRunTest", () => ({
  useDryRunTest: () => ({ tables: mocks.tables }),
}));

import type { NodeDesignTurnResponse } from "../api/ai.api";
import type { DesignerState } from "../pages/nodeDesigner/designerState";
import { emptyTable, tableToColumnData, type SampleTable } from "../pages/nodeDesigner/sampleData";
import { useAiNodeDesignerStore } from "./ai-node-designer-store";
import { useAiNodeDraftStore } from "./ai-node-draft-store";
import { useNodeDesignerStore } from "./node-designer-store";

/** A stand-in for the chat: a reactive list the store writes through, with the ai-store's id rule. */
function fakeChat() {
  let id = 0;
  const chat = reactive({
    messages: [] as { id: number; role: string; content: string; [key: string]: unknown }[],
    chatCleared: 0,
    appendMessages: (...turns: Record<string, unknown>[]) => {
      for (const turn of turns) chat.messages.push({ ...turn, id: ++id } as never);
      return chat.messages.slice(-turns.length);
    },
    nodeTurns: () =>
      chat.messages
        .filter((m) => !m.pending && m.content.trim() && m.wireContent !== "")
        .map((m) => ({ role: m.role, content: m.content })),
  });
  return chat;
}

function seed(): DesignerState {
  const designer = useNodeDesignerStore();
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
  return designer.designerState;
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

function reply(
  body: { request_id: string; draft_id: string; revision: number },
  extra: Partial<NodeDesignTurnResponse>,
): NodeDesignTurnResponse {
  return {
    request_id: body.request_id,
    draft_id: body.draft_id,
    revision: body.revision,
    kind: "answer",
    message: "",
    questions: [],
    matches: [],
    proposal: null,
    base_fingerprint: "fp",
    reason: null,
    record_id: "rec-1",
    provider: "openai",
    model: "gpt-test",
    sent: null,
    ...extra,
  };
}

function proposing(candidate: (state: DesignerState) => DesignerState) {
  mocks.nodeDesignTurn.mockImplementation(async (body) =>
    reply(body, {
      kind: "proposal",
      proposal: {
        candidate: candidate(body.design),
        summary: "Adds an Output column.",
        warnings: [],
        capabilities: [],
        review: {
          form: [],
          code: [],
          process_lines: [3],
          controls: [{ section: "options", control: "output_column" }],
        },
        operations: 1,
      },
    }),
  );
}

const lastBody = () => mocks.nodeDesignTurn.mock.calls.at(-1)![0];

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.nodeDesignTurn.mockReset();
  mocks.chat = fakeChat();
  mocks.tables = ref([emptyTable()]);
});

describe("a node reply in the chat", () => {
  it("adds the person's words and a reply the view reads, filled through the list", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    proposing(withOutputColumn);
    const seen: string[] = [];
    const { watch } = await import("vue");
    const stop = watch(
      () => mocks.chat.messages.map((m) => `${m.role}:${m.pending ? "…" : m.content}`).join("|"),
      (value) => seen.push(value),
    );

    await ai.send("Write the result to a new column.");
    await nextTick();
    stop();

    expect(seen.at(-1)).toBe(
      "user:Write the result to a new column.|assistant:Adds an Output column.",
    );
    const message = mocks.chat.messages[1];
    expect(message.nodeDesign).toBe(true);
    expect(message.recordId).toBe("rec-1");
    expect(ai.cards[message.id].state).toBe("done");
  });

  it("sends the chat's earlier turns, read before its own words, and adds no bubble when shown is null", async () => {
    seed();
    mocks.chat.appendMessages({ role: "user", content: "create a custom node that trims text" });
    mocks.chat.appendMessages({
      role: "assistant",
      content: "I asked whether to build this as a custom node.",
    });
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, { message: "Sure." }));
    const ai = useAiNodeDesignerStore();

    await ai.send("create a custom node that trims text", { shown: null });

    expect(lastBody().turns).toEqual([
      { role: "user", content: "create a custom node that trims text" },
      { role: "assistant", content: "I asked whether to build this as a custom node." },
    ]);
    expect(mocks.chat.messages.filter((m) => m.role === "user")).toHaveLength(1);
    expect(mocks.requestFor).toHaveBeenCalledWith("node_code");
  });

  it("is sent with the draft as it is, the model the task uses and no file name for a new node", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    const body = lastBody();
    expect(body.design.node_name).toBe("Clean codes");
    expect(body.file_name).toBeNull();
    expect(body.provider).toBe("openai");
    expect(body.send_values).toBe(false);
  });

  it("stops a request without touching the draft, and the stopped line goes in no request", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementation(
      (_body, signal: AbortSignal) =>
        new Promise((_resolve, reject) =>
          signal.addEventListener("abort", () => reject(new Error("aborted"))),
        ),
    );
    const sent = ai.send("Add an output column.");
    ai.cancel();
    await sent;

    const message = mocks.chat.messages[1];
    expect(ai.cards[message.id].state).toBe("error");
    expect(message.pending).toBe(false);
    expect(message.wireContent).toBe("");
    expect(ai.busy).toBe(false);
  });
});

describe("a proposal", () => {
  it("applies in place, keeps the draft object and its test values, and marks what changed", async () => {
    const state = seed();
    const designer = useNodeDesignerStore();
    designer.previewValues = { options: { column: "code" } };
    await nextTick();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();

    await ai.send("Write the result to a new column.");
    const entryId = ai.pending!.entryId;
    expect(designer.designerState.sections[0].components).toHaveLength(1);

    expect(await ai.apply(entryId)).toBe(true);

    expect(designer.designerState).toBe(state);
    expect(designer.designerState.sections[0].components.map((c) => c.name)).toEqual([
      "column",
      "output_column",
    ]);
    expect(designer.previewValues.options.column).toBe("code");
    expect(useAiNodeDraftStore().highlight?.controls).toEqual([
      { section: "options", control: "output_column" },
    ]);
    expect(ai.pending).toBeNull();
  });

  it("is recorded as applied when it was discarded while the draft took it", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const entryId = ai.pending!.entryId;

    const applying = ai.apply(entryId);
    ai.discard(entryId);
    expect(await applying).toBe(true);

    expect(designer.designerState.sections[0].components).toHaveLength(2);
    expect(ai.cards[entryId]).toMatchObject({ applied: true, discarded: false });
    expect(ai.lastApplied?.entryId).toBe(entryId);
    expect(ai.undoCurrent()).toBe(true);
    expect(mocks.chat.messages.find((m) => m.id === entryId)!.wireContent).toMatch(/applied/);
  });

  it("drops its cards on reset and leaves the draft as it is", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const entryId = ai.pending!.entryId;
    await ai.apply(entryId);
    ai.hand("another request");

    ai.reset();

    expect(Object.keys(ai.cards)).toEqual([]);
    expect(ai.pending).toBeNull();
    expect(ai.lastApplied).toBeNull();
    expect(ai.handed).toBeNull();
    expect(designer.designerState.sections[0].components).toHaveLength(2);
  });

  it("is not applied over an edit made after it came", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const entryId = ai.pending!.entryId;

    useNodeDesignerStore().designerState.title = "Edited by hand";

    expect(await ai.apply(entryId)).toBe(false);
    expect(useNodeDesignerStore().designerState.sections[0].components).toHaveLength(1);
  });

  it("that comes after the draft changed is marked stale and never pending", async () => {
    seed();
    const designer = useNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      designer.designerState.title = "Typed while waiting";
      await nextTick();
      return reply(body, {
        kind: "proposal",
        proposal: {
          candidate: withOutputColumn(body.design),
          summary: "x",
          warnings: [],
          capabilities: [],
          review: { form: [], code: [], process_lines: [], controls: [] },
          operations: 1,
        },
      });
    });
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    expect(ai.cards[mocks.chat.messages[1].id].stale).toBe(true);
    expect(ai.pending).toBeNull();
  });

  it("supersedes the one before it", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const first = ai.pending!.entryId;

    await ai.send("Call it result.");

    expect(ai.cards[first].superseded).toBe(true);
    expect(ai.pending!.entryId).not.toBe(first);
    expect(lastBody().pending?.summary).toBe("Adds an Output column.");
  });

  it("for another draft is dropped, and the cards of the draft before go inert", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const card = ai.cards[mocks.chat.messages[1].id];

    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      designer.beginDraft();
      return reply(body, { kind: "answer", message: "for the old draft" });
    });
    await ai.send("Explain this node.");

    const dropped = mocks.chat.messages.at(-1)!;
    expect(dropped.pending).toBe(false);
    expect(dropped.content).not.toBe("for the old draft");
    expect(card.inert).toBe(true);
    expect(ai.pending).toBeNull();
    expect(ai.liveCard(card.id)).toBeNull();
    expect(await ai.apply(card.id)).toBe(false);
  });
});

describe("what later turns read of a proposal", () => {
  const SUMMARY = "Adds an Output column.";
  const wire = (id: number) => mocks.chat.messages.find((m) => m.id === id)?.wireContent;

  it("says it waits while it waits, and the bubble keeps the summary", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;

    expect(wire(id)).toBe(`I proposed, not applied yet: ${SUMMARY}`);
    expect(mocks.chat.messages.find((m) => m.id === id)?.content).toBe(SUMMARY);
  });

  it("says it was applied, then undone", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;

    await ai.apply(id);
    expect(wire(id)).toBe(`I proposed and the person applied: ${SUMMARY}`);
    expect(await ai.undo()).toBe(true);
    expect(wire(id)).toBe(`I proposed, the person applied it and then undid it: ${SUMMARY}`);
  });

  it("says it was discarded", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;

    ai.discard(id);
    expect(wire(id)).toBe(`I proposed, and the person discarded it: ${SUMMARY}`);
  });

  it("says it was not applied when Apply finds the draft changed", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;
    useNodeDesignerStore().designerState.title = "Edited by hand";

    expect(await ai.apply(id)).toBe(false);
    expect(wire(id)).toBe(`I proposed, and it was not applied: ${SUMMARY}`);
  });

  it("says it was not applied when it came stale", async () => {
    seed();
    const designer = useNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      designer.designerState.title = "Typed while waiting";
      await nextTick();
      return reply(body, {
        kind: "proposal",
        proposal: {
          candidate: withOutputColumn(body.design),
          summary: SUMMARY,
          warnings: [],
          capabilities: [],
          review: { form: [], code: [], process_lines: [], controls: [] },
          operations: 1,
        },
      });
    });
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");

    expect(wire(mocks.chat.messages[1].id)).toBe(`I proposed, and it was not applied: ${SUMMARY}`);
  });

  it("says the one before was not applied once a newer proposal takes its place", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const first = ai.pending!.entryId;

    await ai.send("Call it result.");

    expect(wire(first)).toBe(`I proposed, and it was not applied: ${SUMMARY}`);
    expect(wire(ai.pending!.entryId)).toBe(`I proposed, not applied yet: ${SUMMARY}`);
  });

  it("says a waiting proposal was not applied once another draft opens", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;

    useNodeDesignerStore().beginDraft();

    expect(wire(id)).toBe(`I proposed, and it was not applied: ${SUMMARY}`);
  });

  it("leaves an applied proposal applied when another draft opens", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const id = ai.pending!.entryId;
    await ai.apply(id);

    useNodeDesignerStore().beginDraft();

    expect(wire(id)).toBe(`I proposed and the person applied: ${SUMMARY}`);
  });
});

describe("sample data", () => {
  const withSamples = (state: DesignerState): DesignerState => ({
    ...withOutputColumn(state),
    example_inputs: [{ data: { code: [" a ", "b "] } }],
  });

  it("names the inputs the AI may fill, then shows its table in the Test dock and Undo puts the old one back", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing(withSamples);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add sample data.");
    expect(lastBody().replaceable_test_inputs).toEqual([0]);
    await ai.apply(ai.pending!.entryId);

    expect(mocks.tables.value[0]).toEqual({
      columns: [{ name: "code", dtype: "str" }],
      rows: [{ code: " a " }, { code: "b " }],
    });
    expect(designer.designerState.example_inputs).toEqual([{ data: { code: [" a ", "b "] } }]);
    // the AI's own table, untouched, may be replaced again
    await ai.send("More rows.");
    expect(lastBody().replaceable_test_inputs).toEqual([0]);
    ai.discard(ai.pending!.entryId);

    expect(await ai.undo()).toBe(true);
    expect(mocks.tables.value[0]).toEqual(emptyTable());
    expect(designer.designerState.example_inputs).toBeNull();
  });

  it("keeps a table the person filled", async () => {
    seed();
    const own = { columns: [{ name: "id", dtype: "int" }], rows: [{ id: "7" }] };
    mocks.tables.value = [own];
    proposing(withSamples);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add sample data.");
    expect(lastBody().replaceable_test_inputs).toEqual([]);
    // the draft keeps no test setup, so the turn gets the person's table from the Test dock
    expect(lastBody().design.example_inputs).toEqual([{ data: { id: [7] } }]);
    await ai.apply(ai.pending!.entryId);

    expect(mocks.tables.value[0]).toEqual(own);
    expect(useNodeDesignerStore().designerState.example_inputs).toEqual([{ data: { id: [7] } }]);
  });

  it("leaves the draft without a test setup when a change sets none over the person's table", async () => {
    seed();
    const own = { columns: [{ name: "id", dtype: "int" }], rows: [{ id: "7" }] };
    mocks.tables.value = [own];
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");
    expect(lastBody().design.example_inputs).toEqual([{ data: { id: [7] } }]);
    await ai.apply(ai.pending!.entryId);

    expect(mocks.tables.value[0]).toEqual(own);
    expect(useNodeDesignerStore().designerState.example_inputs).toBeNull();
  });
});

describe("test settings", () => {
  const withPickerAndSamples = (state: DesignerState): DesignerState => {
    const candidate = JSON.parse(JSON.stringify(state)) as DesignerState;
    candidate.sections[0].components.push({
      component_type: "ColumnSelector",
      name: "name_column",
      label: "Name column",
      required: true,
      multiple: false,
      data_types: "ALL",
    } as DesignerState["sections"][0]["components"][0]);
    candidate.example_inputs = [{ data: { name: ["Ada", "Ben", "Cleo", "Dev"] } }];
    candidate.example_settings = { options: { name_column: "name", column: "name" } };
    return candidate;
  };

  it("names the controls still on their default, and Apply puts the AI's values in the Test dock's settings", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    proposing(withPickerAndSamples);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add a name column picker and sample data.");
    expect(lastBody().replaceable_test_settings).toEqual(["options.column"]);
    await ai.apply(ai.pending!.entryId);

    expect(designer.previewValues.options).toEqual({ column: "name", name_column: "name" });
    // the AI's own value, untouched, may be set again
    await ai.send("Pick another column.");
    expect(lastBody().replaceable_test_settings).toEqual(["options.column", "options.name_column"]);
    ai.discard(ai.pending!.entryId);

    expect(await ai.undo()).toBe(true);
    expect(designer.previewValues.options).toEqual({ column: null });
  });

  it("leaves a test value the person set", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.previewValues = { options: { column: "code" } };
    proposing(withPickerAndSamples);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add a name column picker and sample data.");
    expect(lastBody().replaceable_test_settings).toEqual([]);
    await ai.apply(ai.pending!.entryId);

    expect(designer.previewValues.options).toEqual({ column: "code", name_column: "name" });
    expect(await ai.undo()).toBe(true);
    expect(designer.previewValues.options).toEqual({ column: "code" });
  });
});

describe("the last Run test's error", () => {
  const ran = (over: object) => ({
    success: false,
    outputs: [],
    logs: [],
    error: "column 'iban' not found",
    error_kind: "runtime",
    traceback: "Traceback\n  line 9",
    duration_ms: 1,
    executed_in: "worker",
    ...over,
  });
  const run = (result: object | null, error: string | null = null) => {
    const designer = useNodeDesignerStore();
    designer.dryRun.running = true;
    designer.dryRun.result = result as never;
    designer.dryRun.error = error;
    designer.dryRun.running = false;
  };

  it("goes with a turn until the test passes or the draft changes", async () => {
    seed();
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, {}));
    const ai = useAiNodeDesignerStore();
    await ai.send("mask the iban");
    expect(lastBody()).not.toHaveProperty("test_error");

    run(ran({}));
    await ai.send("the test fails, fix it");
    expect(lastBody().test_error).toBe("column 'iban' not found\nTraceback\n  line 9");

    run(ran({ error: "x".repeat(5000) }));
    await ai.send("fix it");
    expect(lastBody().test_error).toHaveLength(4000);

    run(ran({ success: true, error: null, traceback: null }));
    await ai.send("and now?");
    expect(lastBody()).not.toHaveProperty("test_error");

    run(null, "Dry run failed");
    await ai.send("fix it");
    expect(lastBody().test_error).toBe("Dry run failed");
    useNodeDesignerStore().designerState.node_name = "Another name";
    await ai.send("fix it");
    expect(lastBody()).not.toHaveProperty("test_error");
  });
});

describe("a test run while a proposal waits", () => {
  // What Run test does with "Save test setup with node" on (useDryRunTest's persistExampleInputs).
  const testRun = () => {
    const designer = useNodeDesignerStore();
    designer.designerState.example_inputs = mocks.tables.value.map((t) => ({
      data: tableToColumnData(t as SampleTable),
    }));
    designer.designerState.example_settings = JSON.parse(JSON.stringify(designer.previewValues));
  };
  const withNameSamples = (state: DesignerState): DesignerState => {
    const candidate = withOutputColumn(state);
    candidate.number_of_inputs = 2;
    candidate.example_inputs = [{ data: { name: ["Ada", "Ben"] } }, { data: { name: ["Cleo"] } }];
    candidate.example_settings = { options: { column: "name", output_column: "clean" } };
    return candidate;
  };

  it("leaves it current, and Apply keeps what the run wrote for the person and takes the AI's tables and values for the rest", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.designerState.number_of_inputs = 2;
    mocks.tables.value = [emptyTable(), emptyTable()];
    designer.resetPreviewValues();
    proposing(withNameSamples);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column with sample data.");

    const own = { columns: [{ name: "id", dtype: "int" }], rows: [{ id: "7" }] };
    mocks.tables.value[0] = own;
    designer.previewValues.options.column = "id";
    testRun();
    await nextTick();

    expect(await ai.apply(ai.pending!.entryId)).toBe(true);

    expect(mocks.tables.value[0]).toEqual(own);
    expect(mocks.tables.value[1]).toEqual({
      columns: [{ name: "name", dtype: "str" }],
      rows: [{ name: "Cleo" }],
    });
    expect(designer.designerState.example_inputs).toEqual([
      { data: { id: [7] } },
      { data: { name: ["Cleo"] } },
    ]);
    expect(designer.previewValues.options).toEqual({ column: "id", output_column: "clean" });
    expect(designer.designerState.example_settings).toEqual({
      options: { column: "id", output_column: "clean" },
    });
  });

  it("applies as it would without the run when the run wrote what the draft held", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    proposing((state) => ({
      ...withOutputColumn(state),
      example_inputs: [{ data: { code: [" a "] } }],
      example_settings: { options: { column: "code" } },
    }));
    const ai = useAiNodeDesignerStore();
    await ai.send("Add sample data.");

    testRun();
    await nextTick();

    expect(await ai.apply(ai.pending!.entryId)).toBe(true);
    expect(mocks.tables.value[0]).toEqual({
      columns: [{ name: "code", dtype: "str" }],
      rows: [{ code: " a " }],
    });
    expect(designer.designerState.example_inputs).toEqual([{ data: { code: [" a "] } }]);
    expect(designer.previewValues.options.column).toBe("code");
    expect(designer.designerState.example_settings).toEqual({ options: { column: "code" } });
  });

  it("does not make a reply that comes after it stale", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      testRun();
      await nextTick();
      return reply(body, {
        kind: "proposal",
        proposal: {
          candidate: withOutputColumn(body.design),
          summary: "x",
          warnings: [],
          capabilities: [],
          review: { form: [], code: [], process_lines: [], controls: [] },
          operations: 1,
        },
      });
    });
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    expect(ai.cards[mocks.chat.messages[1].id].stale).toBe(false);
    expect(ai.pending).not.toBeNull();
    expect(await ai.apply(ai.pending!.entryId)).toBe(true);
    expect(designer.designerState.example_inputs).toEqual([
      { data: tableToColumnData(emptyTable()) },
    ]);
  });

  it("carries the proposal into the next turn on the test setup as it is now, naming no hand edit", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    proposing((state) => ({
      ...withOutputColumn(state),
      example_settings: { options: { output_column: "clean" } },
      example_inputs: [],
    }));
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    await ai.apply(ai.pending!.entryId);
    proposing((state) => ({ ...state, title: "Clean" }));
    await ai.send("Give it a title.");

    designer.previewValues.options.column = "code";
    testRun();
    await ai.send("Also a description.");

    const body = lastBody();
    expect(body.hand_edits).toEqual([]);
    expect(body.pending.candidate.title).toBe("Clean");
    expect(body.pending.candidate.example_settings).toEqual(body.design.example_settings);
    expect(body.pending.candidate.example_inputs).toEqual(body.design.example_inputs);
  });

  it("still leaves a proposal stale after a form edit", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");

    testRun();
    designer.designerState.sections[0].components[0].label = "Code column";
    await nextTick();

    expect(await ai.apply(ai.pending!.entryId)).toBe(false);
    expect(designer.designerState.sections[0].components).toHaveLength(1);
  });
});

describe("Undo", () => {
  it("is noted in the chat as the app's line and lands in the decisions", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    await ai.apply(ai.pending!.entryId);
    await ai.undo();
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, { message: "ok" }));

    await ai.send("Explain it.");

    expect(mocks.chat.messages).toContainEqual(
      expect.objectContaining({ role: "assistant", content: "Undid the AI change." }),
    );
    expect(lastBody().decisions.at(-1)).toBe("Undone by the person: Adds an Output column.");
  });

  it("puts back exactly what the change replaced", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    await ai.apply(ai.pending!.entryId);

    expect(await ai.undo()).toBe(true);

    expect(useNodeDesignerStore().designerState.sections[0].components.map((c) => c.name)).toEqual([
      "column",
    ]);
    expect(ai.lastApplied).toBeNull();
  });

  it("brings a control the change removed back with the test value it had", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.previewValues = { options: { column: "code" } };
    proposing((state) => {
      const candidate = withOutputColumn(state);
      candidate.sections[0].components.shift();
      return candidate;
    });
    const ai = useAiNodeDesignerStore();
    await ai.send("Replace the column picker with an output column.");
    await ai.apply(ai.pending!.entryId);
    expect(designer.previewValues.options).not.toHaveProperty("column");

    expect(await ai.undo()).toBe(true);

    expect(designer.previewValues.options).toEqual({ column: "code" });
  });

  it("moves the node into a kernel with its packages on Apply, and puts it back to local", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing((state) => ({
      ...withOutputColumn(state),
      environment: { kind: "kernel", dependencies: ["scikit-learn"], default_kernel_id: null },
    }));
    const ai = useAiNodeDesignerStore();
    await ai.send("Vectorize the text with scikit-learn.");

    await ai.apply(ai.pending!.entryId);

    expect(designer.environment.kind).toBe("kernel");
    expect(designer.environment.dependencies).toEqual(["scikit-learn"]);
    expect(designer.designerState.environment).toBe(designer.environment);

    expect(await ai.undo()).toBe(true);

    expect(designer.environment.kind).toBe("local");
    expect(designer.environment.dependencies).toEqual([]);
  });

  it("stays possible after a test run writes the test setup into the draft", async () => {
    seed();
    const designer = useNodeDesignerStore();
    designer.resetPreviewValues();
    proposing((state) => ({
      ...withOutputColumn(state),
      example_inputs: [{ data: { code: [1.5, 2] } }],
      example_settings: { options: { column: "code" } },
    }));
    const ai = useAiNodeDesignerStore();
    await ai.send("Add sample data.");
    await ai.apply(ai.pending!.entryId);

    // what Run test does with "Save test setup with node" on (useDryRunTest's persistExampleInputs)
    designer.designerState.example_inputs = mocks.tables.value.map((t) => ({
      data: tableToColumnData(t as SampleTable),
    }));
    designer.designerState.example_settings = JSON.parse(JSON.stringify(designer.previewValues));
    await nextTick();

    expect(ai.undoCurrent()).toBe(true);
    expect(await ai.undo()).toBe(true);
    expect(designer.designerState.sections[0].components).toHaveLength(1);
    expect(designer.designerState.example_inputs).toBeNull();
  });

  it("does not run over a test table edited by hand after the change", async () => {
    seed();
    proposing((state) => ({
      ...withOutputColumn(state),
      example_inputs: [{ data: { code: [" a "] } }],
    }));
    const ai = useAiNodeDesignerStore();
    await ai.send("Add sample data.");
    await ai.apply(ai.pending!.entryId);

    mocks.tables.value[0] = { columns: [{ name: "code", dtype: "str" }], rows: [{ code: "mine" }] };

    expect(ai.undoCurrent()).toBe(false);
    expect(await ai.undo()).toBe(false);
  });

  it("does not run over an edit made after the change", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    await ai.apply(ai.pending!.entryId);
    useNodeDesignerStore().designerState.title = "Mine";
    await nextTick();

    expect(await ai.undo()).toBe(false);
    expect(useNodeDesignerStore().designerState.title).toBe("Mine");
    expect(useNodeDesignerStore().designerState.sections[0].components).toHaveLength(2);
  });
});

describe("the conversation", () => {
  it("names the hand edits made since a stale proposal when it is reworked, once", async () => {
    seed();
    const designer = useNodeDesignerStore();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    const entryId = ai.pending!.entryId;
    designer.designerState.intro = "Typed by hand.";
    expect(await ai.apply(entryId)).toBe(false);

    await ai.rework(entryId);

    expect(lastBody().hand_edits).toEqual(["intro"]);
    expect(lastBody().rework).toBe(true);
    expect(ai.cards[entryId].reworked).toBe(true);
  });

  it("answers a question card with the original request", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementationOnce(async (body) =>
      reply(body, {
        kind: "question",
        message: "One thing first.",
        questions: [
          {
            id: "where",
            text: "Where should it go?",
            type: "single",
            options: [
              { id: "replace", label: "Replace", default: false },
              { id: "new", label: "New column", default: true },
            ],
            free_text: null,
            destructive: false,
          },
        ],
      }),
    );
    await ai.send("Clean product codes.");
    const card = ai.cards[mocks.chat.messages[1].id];
    expect(mocks.chat.messages[1].content).toBe("One thing first. Where should it go?");
    proposing(withOutputColumn);

    await ai.answer(card.id, card.response!.questions, { where: { options: ["new"], text: "" } });

    const second = lastBody();
    expect(second.prompt).toBe("Clean product codes.");
    expect(second.answers).toEqual([
      { question: "Where should it go?", choices: ["New column"], text: null },
    ]);
    expect(second.decisions).toEqual(["Where should it go? New column"]);
    expect(mocks.chat.messages.at(-2)).toEqual(
      expect.objectContaining({ role: "user", content: "New column" }),
    );
  });

  it("offers nodes that exist on the draft's first node turn only, and again on the next draft", async () => {
    seed();
    const designer = useNodeDesignerStore();
    mocks.chat.appendMessages({ role: "user", content: "an earlier question" });
    mocks.chat.appendMessages({ role: "assistant", content: "an earlier answer" });
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, { message: "ok" }));
    const ai = useAiNodeDesignerStore();

    await ai.send("Build a node that trims text.");
    expect(lastBody().turns).toHaveLength(2);
    expect(lastBody().offer_matches).toBe(true);

    await ai.send("Also lowercase it.");
    expect(lastBody().offer_matches).toBe(false);

    designer.beginDraft();
    await ai.send("Build a node that pads text.");
    expect(lastBody().offer_matches).toBe(true);
  });

  it("still offers them after a stopped first turn, and offers nothing after Start new", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementationOnce(
      (_body, signal: AbortSignal) =>
        new Promise((_resolve, reject) =>
          signal.addEventListener("abort", () => reject(new Error("aborted"))),
        ),
    );
    const stopped = ai.send("Build a node that trims text.");
    await vi.waitFor(() => expect(mocks.nodeDesignTurn).toHaveBeenCalledOnce());
    ai.cancel();
    await stopped;
    mocks.nodeDesignTurn.mockImplementation(async (body) =>
      reply(body, { kind: "match", message: "These exist.", matches: [] }),
    );

    await ai.send("Build a node that trims text.");
    expect(lastBody().offer_matches).toBe(true);

    await ai.startNew(mocks.chat.messages.at(-1)!.id);
    expect(lastBody().offer_matches).toBe(false);
  });

  it("carries a handed request once", () => {
    const ai = useAiNodeDesignerStore();
    ai.hand("  build a trim node ");
    expect(ai.take()).toBe("build a trim node");
    expect(ai.take()).toBeNull();
  });

  it("drops every card when the chat is cleared", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");

    mocks.chat.chatCleared++;
    await nextTick();

    expect(Object.keys(ai.cards)).toEqual([]);
    expect(ai.pending).toBeNull();
  });
});

describe("a request for another node", () => {
  const ANOTHER = "Create another node that removes @ from a string.";

  async function askedAnother() {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementationOnce(async (body) =>
      reply(body, { kind: "new_node", message: "A node that removes @ from text." }),
    );
    await ai.send(ANOTHER);
    const id = mocks.chat.messages.at(-1)!.id;
    return { ai, id };
  }

  it("shows a card that leaves the open node alone and offers no Apply", async () => {
    const { ai, id } = await askedAnother();

    expect(ai.cards[id].response?.kind).toBe("new_node");
    expect(ai.cards[id].choice).toBeNull();
    expect(ai.pending).toBeNull();
    expect(mocks.chat.messages.at(-1)!.content).toBe(
      "A node that removes @ from text. I asked whether to start a new node.",
    );
    expect(useNodeDesignerStore().designerState.node_name).toBe("Clean codes");
  });

  it("starts a new node with the card's own request", async () => {
    const { ai, id } = await askedAnother();
    mocks.openNewNode.mockResolvedValueOnce("new");

    expect(await ai.startAnother(id)).toBe(true);

    expect(ai.handed).toBe(ANOTHER);
    expect(mocks.openAiDrawer).toHaveBeenCalled();
    expect(ai.cards[id].choice).toBe("another");
  });

  it("keeps its buttons when the person keeps the open node", async () => {
    const { ai, id } = await askedAnother();
    mocks.openNewNode.mockResolvedValueOnce("kept");

    expect(await ai.startAnother(id)).toBe(false);

    expect(ai.handed).toBeNull();
    expect(mocks.openAiDrawer).toHaveBeenCalled();
    expect(ai.cards[id].choice).toBeNull();
    expect(ai.liveCard(id)).not.toBeNull();
  });

  it("changes nothing when the unsaved-work question is closed", async () => {
    const { ai, id } = await askedAnother();
    mocks.openAiDrawer.mockClear();
    mocks.openNewNode.mockResolvedValueOnce("none");

    expect(await ai.startAnother(id)).toBe(false);

    expect(ai.handed).toBeNull();
    expect(mocks.openAiDrawer).not.toHaveBeenCalled();
    expect(ai.cards[id].choice).toBeNull();
  });

  it("changes this node instead by asking again with change_this", async () => {
    const { ai, id } = await askedAnother();
    proposing(withOutputColumn);

    await ai.changeThis(id);

    const body = lastBody();
    expect(body.prompt).toBe(ANOTHER);
    expect(body.change_this).toBe(true);
    expect(ai.cards[id].choice).toBe("this");
    expect(mocks.chat.messages.filter((m) => m.role === "user").at(-1)!.content).toBe(
      "Change this node instead",
    );
    expect(ai.pending?.entryId).toBe(mocks.chat.messages.at(-1)!.id);
  });

  it("sends no change_this on an ordinary turn", async () => {
    seed();
    proposing(withOutputColumn);
    await useAiNodeDesignerStore().send("Add an output column.");
    expect("change_this" in lastBody()).toBe(false);
  });
});
