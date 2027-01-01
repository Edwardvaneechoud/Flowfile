// @vitest-environment happy-dom
// The panel's last line says where the description is kept, for each kind of flow.
import { createPinia, setActivePinia } from "pinia";
import { expect, it, vi } from "vitest";
import { fakeStorage, mountIn, settle, text } from "../../__fixtures__/mount";
import type { FlowSettings } from "../../types";

vi.stubGlobal("localStorage", fakeStorage());
vi.stubGlobal("sessionStorage", fakeStorage());
vi.mock("../../services/auth.service", () => ({ default: {} }));
vi.mock("../../services/axios.config", () => ({
  default: { get: async () => ({ data: null }) },
  mutationGeneration: () => 0,
}));
vi.mock("./OpenFlowDescription.vue", () => ({ default: { render: () => null } }));

import { useFlowDescriptionStore } from "../../stores/flow-description-store";
import { useFlowStore } from "../../stores/flow-store";
import AboutFlowPanel from "./AboutFlowPanel.vue";

it("says where the description is kept", async () => {
  const pinia = createPinia();
  setActivePinia(pinia);
  useFlowStore().flowId = 7;
  const store = useFlowDescriptionStore();
  const host = await mountIn(AboutFlowPanel, { pinia });
  const where = async (settings: Partial<FlowSettings>) => {
    store.note({ flow_id: 7, ...settings } as FlowSettings);
    await settle();
    return text(host.querySelector('[data-testid="about-flow-where"]'));
  };

  expect(await where({ source_registration_id: 12 })).toBe(
    "Saved with the flow and shown in the catalog.",
  );
  expect(await where({})).toBe("Saved in the flow's file. This flow is not in the catalog.");
  expect(await where({ working_copy: true, save_note: "Saves go to Retail / sales." })).toBe(
    "Saved with the flow. Saves go to Retail / sales.",
  );
  expect(await where({ working_copy: true })).toBe("Saved with the flow.");
});
