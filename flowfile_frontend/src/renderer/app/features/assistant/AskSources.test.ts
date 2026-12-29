// @vitest-environment happy-dom
// "What's in this table?" in the sources row: a picked table of a remote catalog goes with its name, since
// a pick stays with the chat and its id may name another table under another sign-in; any other by its id.
import { describe, expect, it, vi } from "vitest";
import { createPinia, setActivePinia } from "pinia";
import { mountIn } from "../../__fixtures__/mount";

vi.hoisted(() => {
  const nothing = () => null;
  const storage = { getItem: nothing, setItem: nothing, removeItem: nothing, clear: nothing };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: storage, configurable: true });
});
vi.mock("../../services/auth.service", () => {
  const stub = { isInDesktopMode: () => true, getToken: vi.fn(async () => null) };
  return { default: stub, authService: stub };
});

import AskSources from "./AskSources.vue";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAssistantAskStore } from "../../stores/assistant-ask-store";

const table = (id: number, label: string) => ({ key: `ref:table:${id}`, id, label });

describe("What's in this table?", () => {
  it.each([
    ["a picked remote table", [], [table(-3, "lake.trade.invoices")], "lake.trade.invoices"],
    ["a picked table of this install", [], [table(7, "shop.sales.orders")], undefined],
    ["the page's own remote table", [table(-3, "invoices")], [], undefined],
  ])("profiles %s", async (_what, page, picked, name) => {
    const pinia = createPinia();
    setActivePinia(pinia);
    vi.spyOn(useAiSettingsStore(), "aiUsable", "get").mockReturnValue(true);
    picked.forEach(useAssistantAskStore().addTable);
    const onProfile = vi.fn();

    const el = await mountIn(AskSources, {
      pinia,
      props: { chips: [], tables: page, canAdd: true, onProfile },
    });
    el.querySelector<HTMLButtonElement>('[data-testid="chat-profile"]')?.click();

    const id = [...page, ...picked][0].id;
    expect(onProfile.mock.calls).toEqual([
      [{ file: null, table_id: id, ...(name ? { table_name: name } : {}) }],
    ]);
  });
});
