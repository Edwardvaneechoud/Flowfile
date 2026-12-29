// @vitest-environment happy-dom
// The palette names what the AI was refused in the word the rest of the screen uses: a change.
import { afterEach, expect, it, vi } from "vitest";
import { createApp, nextTick, type App } from "vue";
import { createPinia, setActivePinia } from "pinia";

vi.mock("../../services/auth.service", () => {
  const stub = { isInDesktopMode: () => true, getToken: vi.fn(async () => null) };
  return { default: stub, authService: stub };
});

import { useAiCommandPaletteStore } from "../../stores/ai-command-palette-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import AiCommandPalette from "./AiCommandPalette.vue";

let app: App | null = null;

afterEach(() => {
  app?.unmount();
  app = null;
});

it("lists what was refused as changes", async () => {
  const pinia = createPinia();
  setActivePinia(pinia);
  useAiSettingsStore().loadProviders = async () => undefined;
  const palette = useAiCommandPaletteStore();
  palette.isOpen = true;
  palette.refused = [
    { toolName: "add_filter", refusalReason: "invalid", refusalDetail: "No column city." },
  ] as never;
  app = createApp(AiCommandPalette);
  app.use(pinia);
  app.mount(document.createElement("div"));
  await nextTick();

  const refused = document.querySelector(".ai-cmdk__refused")?.textContent ?? "";
  expect(refused).toContain("Some changes were refused:");
  expect(refused).toContain("No column city.");
  expect(document.body.textContent).not.toMatch(/proposal/i);
});
