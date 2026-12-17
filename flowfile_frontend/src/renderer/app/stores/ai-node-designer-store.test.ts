// `useAiNodeDesignerStore`: a proposal applies in place only to the draft it was made for, a stale or
// foreign reply changes nothing, Undo puts back only what it replaced, test values survive.

import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick } from "vue";

const mocks = vi.hoisted(() => ({
  nodeDesignTurn: vi.fn(),
  requestFor: vi.fn(() => ({ provider: "openai", model: "gpt-test", send_values: false })),
  openAiDrawer: vi.fn(),
}));

vi.mock("../api/ai.api", () => ({ nodeDesignTurn: mocks.nodeDesignTurn }));
vi.mock("./ai-settings-store", () => ({
  useAiSettingsStore: () => ({ requestFor: mocks.requestFor }),
}));
vi.mock("./editor-store", () => ({ useEditorStore: () => ({ openAiDrawer: mocks.openAiDrawer }) }));

import type { NodeDesignTurnResponse } from "../api/ai.api";
import type { DesignerState } from "../pages/nodeDesigner/designerState";
import { useAiNodeDesignerStore } from "./ai-node-designer-store";
import { useNodeDesignerStore } from "./node-designer-store";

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
    record_id: null,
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

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.nodeDesignTurn.mockReset();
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
    expect(ai.highlight?.controls).toEqual([{ section: "options", control: "output_column" }]);
    expect(ai.pending).toBeNull();
  });

  it("is sent with the draft as it is, the model the task uses and no file name for a new node", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();

    await ai.send("Add an output column.");

    const body = mocks.nodeDesignTurn.mock.calls[0][0];
    expect(body.design.node_name).toBe("Clean codes");
    expect(body.file_name).toBeNull();
    expect(body.provider).toBe("openai");
    expect(body.send_values).toBe(false);
    expect(mocks.requestFor).toHaveBeenCalledWith("node_code");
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

    const card = ai.entries[1];
    expect(card.role === "assistant" && card.stale).toBe(true);
    expect(ai.pending).toBeNull();
  });

  it("for another draft is dropped", async () => {
    seed();
    const designer = useNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementation(async (body) => {
      designer.beginDraft();
      return reply(body, { kind: "answer", message: "for the old draft" });
    });
    const ai = useAiNodeDesignerStore();

    await ai.send("Explain this node.");

    expect(ai.entries).toEqual([]);
  });
});

describe("Undo", () => {
  it("is noted in the trail and never sent as the person's words", async () => {
    seed();
    proposing(withOutputColumn);
    const ai = useAiNodeDesignerStore();
    await ai.send("Add an output column.");
    await ai.apply(ai.pending!.entryId);
    await ai.undo();
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, { message: "ok" }));

    await ai.send("Explain it.");

    const body = mocks.nodeDesignTurn.mock.calls.at(-1)![0];
    expect(ai.entries.some((e) => e.role === "note")).toBe(true);
    expect(body.turns.some((t: { content: string }) => t.content.includes("Undo"))).toBe(false);
    expect(body.decisions.at(-1)).toBe("Undone by the person: Adds an Output column.");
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
    expect(ai.canUndo).toBe(false);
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

    expect(mocks.nodeDesignTurn.mock.calls.at(-1)![0].hand_edits).toEqual(["intro"]);
    expect(mocks.nodeDesignTurn.mock.calls.at(-1)![0].rework).toBe(true);
    const card = ai.entries.find((e) => e.id === entryId);
    expect(card?.role === "assistant" && card.reworked).toBe(true);
  });

  it("updates the reply the view reads, not a copy of it", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementation(async (body) => reply(body, { message: "Done." }));
    const seen: string[] = [];
    const { watch } = await import("vue");
    const stop = watch(
      () => ai.entries.map((e) => (e.role === "assistant" ? e.state : "user")).join(","),
      (value) => seen.push(value),
    );

    await ai.send("Explain this node.");
    await nextTick();
    stop();

    expect(seen.at(-1)).toBe("user,done");
  });

  it("sends a follow-up with the pending proposal and keeps the original request on a question", async () => {
    seed();
    const ai = useAiNodeDesignerStore();
    mocks.nodeDesignTurn.mockImplementationOnce(async (body) =>
      reply(body, {
        kind: "question",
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
    const card = ai.entries[1];
    proposing(withOutputColumn);

    await ai.answer(card.id, (card as { response: NodeDesignTurnResponse }).response.questions, {
      where: { options: ["new"], text: "" },
    });

    const second = mocks.nodeDesignTurn.mock.calls[1][0];
    expect(second.prompt).toBe("Clean product codes.");
    expect(second.answers).toEqual([
      { question: "Where should it go?", choices: ["New column"], text: null },
    ]);
    expect(second.decisions).toEqual(["Where should it go? New column"]);

    await ai.send("Make it optional.");
    const third = mocks.nodeDesignTurn.mock.calls[2][0];
    expect(third.pending?.summary).toBe("Adds an Output column.");
  });

  it("stops a request without touching the draft", async () => {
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

    const card = ai.entries[1];
    expect(card.role === "assistant" && card.state).toBe("error");
    expect(ai.busy).toBe(false);
  });
});
