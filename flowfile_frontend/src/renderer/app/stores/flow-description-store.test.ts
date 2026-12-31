// @vitest-environment happy-dom
// What the designer knows of its flows' descriptions, and the text being written for each.
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { deferred, httpError } from "../__fixtures__/promises";
import { fakeStorage } from "../__fixtures__/mount";
import type { FlowSettings } from "../types";

const mocks = vi.hoisted(() => ({
  get: vi.fn(),
  post: vi.fn(),
  generation: 0,
  ai: { aiDisabled: false },
}));

vi.stubGlobal("sessionStorage", fakeStorage());
vi.stubGlobal("localStorage", fakeStorage());
vi.mock("../services/auth.service", () => ({ default: {} }));
vi.mock("../services/axios.config", () => ({
  default: { get: mocks.get, post: mocks.post },
  mutationGeneration: () => mocks.generation,
}));
vi.mock("./ai-settings-store", () => ({
  useAiSettingsStore: () =>
    Object.assign(mocks.ai, {
      requestFor: (surface: string) => ({ provider: "openai", model: surface, send_values: true }),
    }),
}));

import { useFlowStore } from "./flow-store";
import { PANEL_OPEN_KEY, flowKey, useFlowDescriptionStore } from "./flow-description-store";

const settings = (
  flow_id: number,
  description: string | null,
  registration: number | null = null,
) => ({ flow_id, description, source_registration_id: registration }) as FlowSettings;

const key = flowKey(7);

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.get.mockReset();
  mocks.post.mockReset();
  mocks.generation = 0;
  mocks.ai.aiDisabled = false;
  localStorage.clear();
});

describe("what is stored", () => {
  it("shows the open flow's text and follows a tab switch", () => {
    const store = useFlowDescriptionStore();
    const flows = useFlowStore();
    store.note(settings(7, "Seven", 12));
    store.note(settings(8, null));

    flows.flowId = 7;
    const kept = { workingCopyNote: null };
    expect(store.current).toEqual({ description: "Seven", registrationId: 12, ...kept });
    flows.flowId = 8;
    expect(store.current).toEqual({ description: "", registrationId: null, ...kept });
  });

  it("never lets a slow read put back an older text", () => {
    const store = useFlowDescriptionStore();
    const slow = store.startRead();
    store.note(settings(7, "New"));
    store.note(settings(7, "Old"), slow);
    expect(store.flows[7].description).toBe("New");
  });

  it("saves to the open flow through the exact route and shows the undo step", async () => {
    const store = useFlowDescriptionStore();
    const flows = useFlowStore();
    flows.flowId = 7;
    mocks.post.mockResolvedValue({ data: settings(7, "Text", 12) });
    mocks.get.mockResolvedValue({ data: { flow_id: 7, can_undo: true } });

    await store.saveToFlow(7, "Text");
    expect(mocks.post.mock.calls[0].slice(0, 2)).toEqual([
      "/editor/flow_description/",
      { flow_id: 7, description: "Text" },
    ]);
    expect(store.current?.description).toBe("Text");
    expect(flows.canUndo).toBe(true);
  });

  it("leaves the history alone when another change was sent meanwhile", async () => {
    const store = useFlowDescriptionStore();
    const flows = useFlowStore();
    flows.flowId = 7;
    mocks.post.mockResolvedValue({ data: settings(7, "Text") });
    mocks.get.mockImplementation(async () => {
      mocks.generation += 1;
      return { data: { flow_id: 7, can_undo: true } };
    });
    await store.saveToFlow(7, "Text");
    expect(flows.canUndo).toBe(false);
  });

  it("hands a catalog edit to the open flow of that registration only", () => {
    const store = useFlowDescriptionStore();
    const slow = store.startRead();
    store.note(settings(7, "Seven", 12));
    store.note(settings(8, "Eight", 13));
    store.noteRegistration(12, null);
    store.note(settings(7, "Seven", 12), slow);
    expect(store.flows[7].description).toBe("");
    expect(store.flows[8].description).toBe("Eight");
  });

  it("remembers whether the panel is open", () => {
    expect(useFlowDescriptionStore().panelOpen).toBe(false);
    useFlowDescriptionStore().panelOpen = true;
    expect(localStorage.getItem(PANEL_OPEN_KEY)).toBe("true");
    setActivePinia(createPinia());
    expect(useFlowDescriptionStore().panelOpen).toBe(true);
  });
});

describe("what is being written", () => {
  it("keeps the text per flow, so a switch away and back loses nothing", () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "Stored").text = "Typed";
    store.startEdit(flowKey(8), "").text = "Other";
    expect(store.startEdit(key, "Stored").text).toBe("Typed");
  });

  it("closes on a save and keeps the text with the reason on a refusal", async () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "").text = "  Typed  ";
    const save = vi
      .fn()
      .mockRejectedValueOnce(httpError(422, "Too long."))
      .mockResolvedValue(undefined);

    expect(await store.applyEdit(key, save)).toBe(false);
    expect(store.edits[key]).toMatchObject({
      text: "  Typed  ",
      error: "Too long.",
      saving: false,
    });
    expect(await store.applyEdit(key, save)).toBe(true);
    expect(save).toHaveBeenLastCalledWith("Typed");
    expect(store.edits[key]).toBeUndefined();
  });

  it("says whether a save or a close would leave text out, and applies it with the reason on a refusal", async () => {
    const store = useFlowDescriptionStore();
    expect(store.unapplied(7)).toBe(false);
    store.startEdit(key, "Stored");
    expect(store.unapplied(7)).toBe(false);
    store.edits[key].text = "Typed";
    expect(store.unapplied(7)).toBe(true);

    mocks.post.mockRejectedValueOnce(httpError(422, "Too long."));
    expect(await store.applyToFlow(7)).toBe("Too long.");
    mocks.post.mockResolvedValueOnce({ data: settings(7, "Typed") });
    mocks.get.mockResolvedValue({ data: null });
    expect(await store.applyToFlow(7)).toBeNull();
    expect(store.unapplied(7)).toBe(false);
  });

  it("moves along when a Save As gives the flow a new id", () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "").text = "Typed";
    store.rekey(7, 9);
    expect(store.edits[key]).toBeUndefined();
    expect(store.edits[flowKey(9)].text).toBe("Typed");
  });
});

describe("a draft from the AI", () => {
  const draft = (text: string) => mocks.post.mockResolvedValueOnce({ data: { description: text } });

  it("fills the text, stores nothing and names its own surface's model", async () => {
    const store = useFlowDescriptionStore();
    draft("Drafted.\n");
    await store.draftWithAi(key, { flowId: 7 }, "Stored");
    expect(mocks.post.mock.calls.map((call) => call.slice(0, 2))).toEqual([
      ["/ai/flow_description", { flow_id: 7, provider: "openai", model: "flow_description" }],
    ]);
    expect(store.edits[key]).toMatchObject({ text: "Drafted.", base: "Stored", replaced: [] });
  });

  it("names the registration when it drafts from a saved flow", async () => {
    draft("Drafted.");
    await useFlowDescriptionStore().draftWithAi(key, { registrationId: 4 }, "");
    expect(mocks.post.mock.calls[0][1]).toEqual({
      registration_id: 4,
      provider: "openai",
      model: "flow_description",
    });
  });

  it("keeps the person's own text one click away, also after a second draft", async () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "Stored").text = "My own words";
    draft("First");
    await store.draftWithAi(key, { flowId: 7 }, "Stored");
    draft("Second");
    await store.draftWithAi(key, { flowId: 7 }, "Stored");
    expect(store.edits[key]).toMatchObject({ text: "Second", replaced: ["My own words"] });
    store.putBack(key);
    expect(store.edits[key]).toMatchObject({ text: "My own words", replaced: [] });
  });

  it("gives back every text a draft replaced, the newest first", async () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "").text = "My own first text";
    draft("Draft 1");
    await store.draftWithAi(key, { flowId: 7 }, "");
    store.edits[key].text += "!";
    draft("Draft 2");
    await store.draftWithAi(key, { flowId: 7 }, "");
    store.putBack(key);
    expect(store.edits[key].text).toBe("Draft 1!");
    store.putBack(key);
    expect(store.edits[key]).toMatchObject({ text: "My own first text", replaced: [] });
  });

  it("drops an answer that comes after Cancel", async () => {
    const store = useFlowDescriptionStore();
    const answer = deferred<{ data: { description: string } }>();
    mocks.post.mockReturnValueOnce(answer.promise);
    const drafting = store.draftWithAi(key, { flowId: 7 }, "");
    store.cancelEdit(key);
    store.startEdit(key, "").text = "Typed since";
    answer.resolve({ data: { description: "Late" } });
    await drafting;
    expect(store.edits[key]).toMatchObject({ text: "Typed since", drafting: false });
  });

  it("keeps the text and the error of a failed draft, and marks AI off when it is", async () => {
    const store = useFlowDescriptionStore();
    store.startEdit(key, "").text = "Typed";
    const refused = httpError(409, { code: "AI_NOT_SET_UP" });
    mocks.post.mockRejectedValueOnce(refused);
    await store.draftWithAi(key, { flowId: 7 }, "");
    expect(store.edits[key]).toMatchObject({ text: "Typed", drafting: false, error: refused });
    expect(mocks.ai.aiDisabled).toBe(false);

    mocks.post.mockRejectedValueOnce(Object.assign(new Error(), { name: "AiDisabledError" }));
    await store.draftWithAi(key, { flowId: 7 }, "");
    expect(mocks.ai.aiDisabled).toBe(true);
  });
});
