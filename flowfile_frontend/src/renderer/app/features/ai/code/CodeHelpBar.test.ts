// @vitest-environment happy-dom
// The AI bar of a code editor: what it sends, what it puts in the editor, and late or refused answers.
import { createApp, h, reactive, type FunctionalComponent } from "vue";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { createPinia } from "pinia";
import { deferred } from "../../../__fixtures__/promises";
import "../../../__fixtures__/domPurifyNodeName";
import { settle, text } from "../../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  codeHelp: vi.fn(),
  ai: { aiUsable: true, aiDisabled: false },
}));

vi.mock("../../assistant/host", async () => {
  const { fakeAssistantHost } = await import("../../../__fixtures__/assistantHost");
  const { host } = fakeAssistantHost();
  return { assistantHost: () => host };
});
vi.mock("../../../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));
vi.mock("../../../api/ai.api", () => ({
  AiDisabledError: class AiDisabledError extends Error {},
  codeHelp: mocks.codeHelp,
}));
vi.mock("../../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({
    ...mocks.ai,
    ensureLoaded: async () => undefined,
    requestFor: () => ({ provider: "openai", model: "m", send_values: true }),
  }),
}));
vi.mock("./CodeChangeView.vue", () => ({
  default: {
    props: ["before", "after", "language"],
    render(this: { before: string; after: string }) {
      return h("pre", { "data-testid": "change", "data-before": this.before }, this.after);
    },
  },
}));

import CodeHelpBar from "./CodeHelpBar.vue";

const answer = (more: object = {}) => ({
  code: "new code",
  explanation: "Adds `total`.",
  checked: "ok",
  problem: null,
  line: null,
  columns: [{ name: "total", data_type: "Float64" }],
  reason: null,
  provider: "openai",
  model: "m",
  recordId: "r1",
  sent: null,
  ...more,
});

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

async function bar(given: Record<string, unknown> = {}) {
  const used: string[] = [];
  const closed: number[] = [];
  const props = reactive<Record<string, unknown>>({ code: "old code", ...given });
  const host = document.createElement("div");
  document.body.appendChild(host);
  const app = createApp({
    render: () =>
      h(CodeHelpBar as never, {
        context: () => ({
          place: "polars_code",
          flowId: 1,
          nodeId: 2,
          code: props.code,
          error: props.error,
        }),
        ...props,
        onUse: (code: string) => used.push(code),
        onClose: () => closed.push(1),
      }),
  });
  app.use(createPinia());
  app.component("ElInput", Textarea);
  app.mount(host);
  onTestFinished(() => {
    app.unmount();
    host.remove();
  });
  await settle();
  const find = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`);
  const click = async (id: string) => {
    find(id)!.click();
    await settle();
  };
  const type = async (value: string) => {
    const box = find("code-help-input") as HTMLTextAreaElement;
    box.value = value;
    box.dispatchEvent(new Event("input"));
    await settle();
  };
  const press = async (init: KeyboardEventInit) => {
    find("code-help-input")!.dispatchEvent(
      new KeyboardEvent("keydown", { bubbles: true, cancelable: true, ...init }),
    );
    await settle();
  };
  return { host, props, used, closed, find, click, type, press };
}

beforeEach(() => {
  mocks.codeHelp.mockReset().mockResolvedValue(answer());
  mocks.ai.aiUsable = true;
});

describe("CodeHelpBar", () => {
  it("shows nothing where no AI is set up", async () => {
    mocks.ai.aiUsable = false;
    const { find } = await bar();
    expect(find("code-help")).toBeNull();
  });

  it("puts code in the editor only when it is used", async () => {
    const b = await bar();
    await b.type("add a total");
    await b.press({ key: "Enter" });
    expect(mocks.codeHelp.mock.calls[0][0]).toMatchObject({
      place: "polars_code",
      action: "write",
      prompt: "add a total",
      code: "old code",
      sendValues: true,
    });
    expect(b.used).toEqual([]);
    expect(text(b.find("change"))).toBe("new code");
    expect(b.find("change")!.dataset.before).toBe("old code");
    expect(text(b.find("code-help-check"))).toContain("Gives total");
    await b.click("code-help-use");
    expect(b.used).toEqual(["new code"]);
    expect(b.find("change")).toBeNull();
  });

  it("Shift+Enter makes a new line and an empty question asks nothing", async () => {
    const b = await bar();
    await b.press({ key: "Enter" });
    await b.type("x");
    await b.press({ key: "Enter", shiftKey: true });
    expect(mocks.codeHelp).not.toHaveBeenCalled();
  });

  it("offers Explain with code and Fix with an error", async () => {
    const b = await bar({ code: "" });
    expect(b.find("code-help-explain")).toBeNull();
    b.props.code = "x";
    await settle();
    expect(b.find("code-help-explain")).not.toBeNull();
    expect(b.find("code-help-fix")).toBeNull();
    b.props.error = "NameError";
    await settle();
    await b.click("code-help-fix");
    expect(mocks.codeHelp.mock.calls[0][0]).toMatchObject({ action: "fix", error: "NameError" });
  });

  it("sends an untouched editor as empty", async () => {
    const b = await bar({ untouched: true });
    expect(b.find("code-help-explain")).toBeNull();
    await b.type("x");
    await b.click("code-help-write");
    expect(mocks.codeHelp.mock.calls[0][0].code).toBe("");
    expect(b.find("change")!.dataset.before).toBe("");
  });

  it("shows only the words of an explanation or a refusal", async () => {
    mocks.codeHelp.mockResolvedValue(
      answer({ code: null, reason: "no_code", explanation: "There is no price." }),
    );
    const b = await bar();
    await b.type("x");
    await b.click("code-help-write");
    expect(text(b.find("code-help-said"))).toBe("There is no price.");
    expect(b.find("code-help-use")).toBeNull();
  });

  it("drops the answer of a question that was stopped", async () => {
    const late = deferred<ReturnType<typeof answer>>();
    mocks.codeHelp.mockReturnValue(late.promise);
    const b = await bar();
    await b.type("x");
    await b.click("code-help-write");
    await b.click("code-help-stop");
    late.resolve(answer());
    await settle();
    expect(b.find("change")).toBeNull();
  });

  it("says when the code changed after asking", async () => {
    const b = await bar();
    await b.type("x");
    await b.click("code-help-write");
    expect(b.find("code-help-moved")).toBeNull();
    b.props.code = "typed on";
    await settle();
    expect(b.find("code-help-moved")).not.toBeNull();
  });

  it("asks what the host's own button started, once for every press", async () => {
    let waiting: "fix" | null = "fix";
    const takeStart = () => {
      const action = waiting;
      waiting = null;
      return action;
    };
    const given = { start: { action: "fix", token: 1 }, takeStart, error: "boom" };
    const b = await bar(given);
    await bar(given);
    expect(mocks.codeHelp).toHaveBeenCalledTimes(1);
    waiting = "fix";
    b.props.start = { action: "fix", token: 2 };
    await settle();
    expect(mocks.codeHelp).toHaveBeenCalledTimes(2);
  });

  it("sends the starting text when its error is to be fixed", async () => {
    await bar({
      untouched: true,
      start: { action: "fix", token: 1 },
      takeStart: () => "fix",
      error: "boom",
    });
    expect(mocks.codeHelp.mock.calls[0][0]).toMatchObject({ action: "fix", code: "old code" });
  });

  it("keeps its keys from the cell around it", async () => {
    const b = await bar();
    const outside = vi.fn();
    // Vue drops an event of the very millisecond its listener was added.
    await new Promise((resolve) => setTimeout(resolve, 5));
    b.host.addEventListener("keydown", outside);
    await b.press({ key: "Backspace" });
    expect(outside).not.toHaveBeenCalled();
  });

  it("marks the bar and the code it offers as the AI's, and nothing once the code is used", async () => {
    mocks.codeHelp.mockResolvedValue(answer());
    const { find, click, type } = await bar();
    expect(find("code-help-mark")!.textContent).toContain("AI");
    expect(find("code-help-suggested")).toBeNull();

    await type("Add a total");
    await click("code-help-write");
    expect(text(find("code-help-suggested"))).toBe("AI suggestion");

    await click("code-help-use");
    expect(find("code-help-suggested")).toBeNull();
  });

  it("names an explanation as the AI's, and never one of the app's own sentences", async () => {
    mocks.codeHelp.mockResolvedValue(answer({ code: null, columns: [] }));
    const { find, click } = await bar();
    await click("code-help-explain");
    expect(text(find("code-help-explained"))).toBe("AI explanation");
    expect(text(find("code-help-said"))).toBe("Adds total.");

    mocks.codeHelp.mockResolvedValue(answer({ code: null, reason: "timeout", explanation: null }));
    await click("code-help-explain");
    expect(find("code-help-said")).not.toBeNull();
    expect(find("code-help-explained")).toBeNull();
  });

  it("fills one button at a time: using the code, or asking again once the question changed", async () => {
    mocks.codeHelp.mockResolvedValue(answer());
    const { find, click, type } = await bar();
    const main = (id: string) => find(id)!.classList.contains("btn-ai");
    await type("Add a total");
    expect(main("code-help-write")).toBe(true);
    await click("code-help-write");
    expect([main("code-help-write"), main("code-help-use")]).toEqual([false, true]);
    await type("Add a total per city");
    expect([main("code-help-write"), main("code-help-use")]).toEqual([true, false]);
  });

  it("does not push code that will not work yet", async () => {
    mocks.codeHelp.mockResolvedValue(answer({ checked: "problem", problem: "No column `amont`." }));
    const { find, click, type } = await bar();
    await type("Add a total");
    await click("code-help-write");
    expect(find("code-help-use")!.classList.contains("btn-ai")).toBe(false);
    expect(find("code-help-check")!.querySelector("code")!.textContent).toBe("amont");
  });

  it("keeps the focus when the pressed button makes way, so Escape still stops the request", async () => {
    const late = deferred<object>();
    mocks.codeHelp.mockReturnValue(late.promise);
    const { find } = await bar();
    find("code-help-explain")!.focus();
    find("code-help-explain")!.click();
    await settle();
    expect(document.activeElement).toBe(find("code-help"));

    document.activeElement!.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Escape", bubbles: true }),
    );
    await settle();
    expect(find("code-help-stop")).toBeNull();
    late.resolve(answer());
    await settle();
    expect(find("code-help-said")).toBeNull();
  });
});
