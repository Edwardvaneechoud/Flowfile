// @vitest-environment happy-dom
// "New chat" asks before it empties the conversation.
import { computed } from "vue";
import { expect, it, vi } from "vitest";
import { mountIn, settle } from "../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  confirm: vi.fn(),
  clearMessages: vi.fn(),
  clearAgent: vi.fn(),
}));

vi.mock("element-plus", () => ({ ElMessageBox: { confirm: mocks.confirm } }));
vi.mock("../../stores/ai-store", () => ({
  useAiStore: () => ({
    messages: [{}],
    isStreaming: false,
    clearMessages: mocks.clearMessages,
  }),
}));
vi.mock("../../stores/ai-agent-store", () => ({
  useAiAgentStore: () => ({ status: "idle", events: [], clear: mocks.clearAgent }),
}));
vi.mock("../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({ aiDisabled: false, modelsForProvider: () => [], providers: [] }),
}));
vi.mock("../ai/assistantModes", () => ({
  useAssistantModes: () => ({ isLocalSelected: computed(() => false), modes: computed(() => []) }),
}));
vi.mock("../../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));
vi.mock("./host", () => ({ assistantHost: () => ({ run: vi.fn() }) }));

import AssistantHeader from "./AssistantHeader.vue";

it("keeps the chat when the question is closed, and empties it when it is confirmed", async () => {
  const el = await mountIn(AssistantHeader);
  const button = el.querySelector<HTMLButtonElement>("[data-testid='chat-new']")!;
  expect(button.getAttribute("aria-label")).toBe("New chat");
  expect(button.querySelector(".assistant-header__new-chat-label")?.textContent).toBe("New chat");

  mocks.confirm.mockRejectedValueOnce("cancel");
  button.click();
  await settle();
  expect(mocks.clearMessages).not.toHaveBeenCalled();

  mocks.confirm.mockResolvedValueOnce("confirm");
  button.click();
  await settle();
  expect(mocks.clearMessages).toHaveBeenCalledTimes(1);
  expect(mocks.clearAgent).toHaveBeenCalledTimes(1);
});
