// @vitest-environment happy-dom
// A flow's description read, written and missing, with the buttons on the left in every state.
import { h, type FunctionalComponent } from "vue";
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import "../../__fixtures__/domPurifyNodeName";
import { deferred, httpError } from "../../__fixtures__/promises";
import { fakeStorage, mountIn, settle, text } from "../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  draft: vi.fn(),
  ai: { aiDisabled: false, notAllowed: false, canSetupLocal: false },
}));

vi.stubGlobal("localStorage", fakeStorage());
vi.stubGlobal("sessionStorage", fakeStorage());
vi.mock("../../services/auth.service", () => ({ default: {} }));
vi.mock("../../services/axios.config", () => ({ default: {}, mutationGeneration: () => 0 }));
vi.mock("../../api/ai.api", () => ({
  AiDisabledError: class AiDisabledError extends Error {},
  FLOW_DESCRIPTION_SURFACE: "flow_description",
  draftFlowDescription: mocks.draft,
}));
vi.mock("../../features/assistant/host", async () => {
  const { fakeAssistantHost } = await import("../../__fixtures__/assistantHost");
  const { host } = fakeAssistantHost();
  return { assistantHost: () => host };
});
vi.mock("../../views/AiSettingsView/localModelApi", () => ({ LOCAL_PROVIDER_ID: "local" }));
vi.mock("../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () =>
    Object.assign(mocks.ai, {
      ensureLoaded: async () => undefined,
      requestFor: () => ({ provider: null, model: null, send_values: true }),
    }),
}));

import FlowDescriptionEditor from "./FlowDescriptionEditor.vue";

const Textarea: FunctionalComponent<{ modelValue?: string }, ["update:modelValue"]> = (
  props,
  { emit, attrs },
) =>
  h("textarea", {
    ...attrs,
    value: props.modelValue ?? "",
    onInput: (e: Event) => emit("update:modelValue", (e.target as HTMLTextAreaElement).value),
  });
Textarea.props = ["modelValue"];
Textarea.emits = ["update:modelValue"];
Textarea.inheritAttrs = false;

const mount = async (props: Record<string, unknown> = {}) => {
  const pinia = createPinia();
  setActivePinia(pinia);
  const save = vi.fn().mockResolvedValue(undefined);
  const host = await mountIn(FlowDescriptionEditor, {
    props: { editKey: "flow:1", description: "", draftFrom: { flowId: 1 }, save, ...props },
    pinia,
    stubs: { "el-input": Textarea as unknown as FunctionalComponent },
  });
  const find = (id: string) =>
    host.querySelector<HTMLElement>(`[data-testid="flow-description-${id}"]`);
  const click = async (id: string) => {
    find(id)!.click();
    await settle();
  };
  const type = async (value: string) => {
    const box = find("input") as HTMLTextAreaElement;
    box.value = value;
    box.dispatchEvent(new Event("input"));
    await settle();
  };
  // Without the icon's name, which is a font ligature.
  const buttons = () =>
    Array.from(host.querySelectorAll("button")).map((b) =>
      text(b).replace(/^(edit|auto_awesome|stop) /, ""),
    );
  return { host, save, find, click, type, buttons };
};

beforeEach(() => {
  mocks.draft.mockReset().mockResolvedValue("A draft.");
  mocks.ai.aiDisabled = false;
  mocks.ai.notAllowed = false;
});

describe("FlowDescriptionEditor", () => {
  it("shows the Markdown, sanitised, with Edit right after the heading", async () => {
    const { host, find, buttons } = await mount({
      description: "Counts **orders**.<img src=x onerror=alert(1)>",
    });
    expect(find("text")!.innerHTML.trim()).toBe("<p>Counts <strong>orders</strong>.</p>");
    expect(buttons()).toEqual(["Edit"]);
    expect(host.querySelector("h3")!.nextElementSibling).toBe(find("edit"));
  });

  it("offers to write one where there is none, and Apply only for a change", async () => {
    const { find, click, type, buttons, save } = await mount();
    expect(text(find("empty"))).toContain("No description yet");
    expect(buttons()).toEqual(["Write one", "Draft with AI"]);

    await click("write");
    expect(buttons()).toEqual(["Apply", "Cancel", "Draft with AI"]);
    expect((find("apply") as HTMLButtonElement).disabled).toBe(true);
    await type("  What it does.  ");
    await click("apply");
    expect(save).toHaveBeenCalledWith("What it does.");
    expect(find("input")).toBeNull();
  });

  it("goes back to the stored text on Cancel", async () => {
    const { find, click, type, save } = await mount({ description: "Stored" });
    await click("edit");
    await type("Typed");
    await click("cancel");
    expect(text(find("text"))).toBe("Stored");
    await click("edit");
    expect((find("input") as HTMLTextAreaElement).value).toBe("Stored");
    expect(save).not.toHaveBeenCalled();
  });

  it("refuses a text over core's limit, counted in characters", async () => {
    const { find, click, type } = await mount();
    await click("write");
    await type("😀".repeat(10_000));
    expect(find("long")).toBeNull();
    await type("a".repeat(10_001));
    expect(text(find("long"))).toBe(
      "A flow description can hold at most 10,000 characters. This one has 10,001.",
    );
    expect((find("apply") as HTMLButtonElement).disabled).toBe(true);
  });

  it("fills the text with a draft, and gives the person's own back", async () => {
    const { find, click, type, buttons, save } = await mount();
    await click("write");
    await type("Mine");
    const answer = deferred<string>();
    mocks.draft.mockReturnValueOnce(answer.promise);
    await click("draft");
    expect(buttons()).toEqual(["Apply", "Cancel", "Stop"]);
    find("stop")!.focus();
    await click("stop");
    expect(document.activeElement).toBe(find("input"));
    mocks.draft.mockReturnValueOnce(answer.promise);
    await click("draft");
    answer.resolve("A draft.");
    await settle();
    expect((find("input") as HTMLTextAreaElement).value).toBe("A draft.");
    expect(save).not.toHaveBeenCalled();
    find("put-back")!.focus();
    await click("put-back");
    expect(document.activeElement).toBe(find("input"));
    expect((find("input") as HTMLTextAreaElement).value).toBe("Mine");
  });

  it("says how to set AI up when nothing can answer", async () => {
    mocks.draft.mockRejectedValueOnce(httpError(409, { code: "AI_NOT_SET_UP" }));
    const { host, click } = await mount();
    await click("draft");
    expect(host.querySelector('[data-testid="ai-not-set-up"]')).not.toBeNull();
  });

  it("offers no draft with AI off, for a person left out of it, or without a flow to read", async () => {
    mocks.ai.aiDisabled = true;
    expect((await mount()).buttons()).toEqual(["Write one"]);
    mocks.ai.aiDisabled = false;
    mocks.ai.notAllowed = true;
    expect((await mount()).buttons()).toEqual(["Write one"]);
    mocks.ai.notAllowed = false;
    expect((await mount({ draftFrom: null })).buttons()).toEqual(["Write one"]);
  });

  it("is only read where the person may not edit", async () => {
    expect((await mount({ editable: false, description: "Stored" })).buttons()).toEqual([]);
    const empty = await mount({ editable: false });
    expect(empty.buttons()).toEqual([]);
    expect(text(empty.find("empty"))).toBe("No description yet");
  });
});
