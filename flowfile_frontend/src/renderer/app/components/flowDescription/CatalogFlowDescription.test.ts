// @vitest-environment happy-dom
// The description on a flow's catalog page: saved to the registration, drafted from its file.
import { h } from "vue";
import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { flow, ns } from "../../__fixtures__/catalogTree";
import { fakeStorage, mountIn } from "../../__fixtures__/mount";
import type { FlowSettings } from "../../types";

const mocks = vi.hoisted(() => ({
  updateFlow: vi.fn(),
  warn: vi.fn(),
  shown: {} as Record<string, any>,
}));

vi.stubGlobal("localStorage", fakeStorage());
vi.stubGlobal("sessionStorage", fakeStorage());
vi.mock("element-plus", () => ({ ElMessage: { warning: mocks.warn } }));
vi.mock("../../services/auth.service", () => ({ default: {} }));
vi.mock("../../services/axios.config", () => ({ default: {}, mutationGeneration: () => 0 }));
vi.mock("../../api/catalog.api", () => ({ CatalogApi: { updateFlow: mocks.updateFlow } }));
vi.mock("../../api/flow.api", () => ({ FlowApi: {} }));
vi.mock("./FlowDescriptionEditor.vue", () => ({
  default: {
    props: ["editKey", "description", "editable", "draftFrom", "save"],
    render() {
      mocks.shown = { ...(this as any).$props };
      return h("div");
    },
  },
}));

import CatalogFlowDescription from "./CatalogFlowDescription.vue";
import { useCatalogStore } from "../../stores/catalog-store";
import { useFlowDescriptionStore } from "../../stores/flow-description-store";

const row = () => flow({ id: 4, description: "Old", summary: "Old" });
const session = { flow_id: 70, description: "Old", source_registration_id: 4 } as FlowSettings;

const mount = async (shown = row()) => {
  const pinia = createPinia();
  setActivePinia(pinia);
  await mountIn(CatalogFlowDescription, { props: { flow: shown, editable: true }, pinia });
};

beforeEach(() => {
  mocks.updateFlow.mockReset();
  mocks.warn.mockReset();
});

describe("CatalogFlowDescription", () => {
  it("lets the AI draft from the saved flow, unless its file is gone", async () => {
    await mount();
    expect(mocks.shown.draftFrom).toEqual({ registrationId: 4 });
    await mount({ ...row(), file_exists: false });
    expect(mocks.shown.draftFrom).toBeNull();
  });

  it("sends only the description, and shows it in every list and in the open flow", async () => {
    await mount();
    const catalog = useCatalogStore();
    const descriptions = useFlowDescriptionStore();
    catalog.allFlows = [row()];
    catalog.tree = [ns({ children: [ns({ id: 2, level: 1, flows: [row()] })] })];
    descriptions.note(session);
    mocks.updateFlow.mockResolvedValue(
      flow({ id: 4, name: "renamed", description: "New\n\nMore", summary: "New" }),
    );

    await mocks.shown.save("New\n\nMore");
    expect(mocks.updateFlow).toHaveBeenCalledWith(4, { description: "New\n\nMore" });
    for (const shown of [catalog.allFlows[0], catalog.tree[0].children[0].flows[0]]) {
      expect(shown).toMatchObject({ description: "New\n\nMore", summary: "New" });
    }
    expect(descriptions.flows[70].description).toBe("New\n\nMore");
  });

  it("says when only the catalog took the text", async () => {
    await mount();
    for (const [inFile, warnings] of [
      [true, 0],
      [undefined, 0],
      [false, 1],
    ] as const) {
      mocks.updateFlow.mockResolvedValue({ ...row(), description_in_file: inFile });
      await mocks.shown.save("New");
      expect(mocks.warn).toHaveBeenCalledTimes(warnings);
    }
    expect(mocks.warn.mock.calls[0][0]).toContain("the flow's file could not be changed");
  });
});
