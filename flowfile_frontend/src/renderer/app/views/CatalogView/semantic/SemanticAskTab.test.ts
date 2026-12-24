// @vitest-environment happy-dom
// A question no metric answers shows no table of the question before; someone the policy leaves out reads why.
import { h, reactive, type FunctionalComponent } from "vue";
import { describe, expect, it, vi } from "vitest";
import { element, mountIn, settle } from "../../../__fixtures__/mount";
import { NOT_ALLOWED_TEXT } from "../../../features/ai/frame/aiError";
import type { SemanticModel } from "../../../types/semantic.types";

vi.mock("element-plus", () => ({ ElMessage: { success: vi.fn(), error: vi.fn() } }));
vi.mock("../../../services/axios.config", () => ({ default: {} }));
const held = vi.hoisted(() => ({
  store: null as unknown,
  ai: { notAllowed: false },
  usable: true,
}));
vi.mock("../../../stores/semantic-model-store", () => ({
  useSemanticModelStore: () => held.store,
}));
vi.mock("../../../composables/useSemanticAi", async () => {
  const { ref } = await import("vue");
  return {
    answerOf: () => null,
    useSemanticAi: () => ({
      aiSettings: held.ai,
      usable: ref(held.usable),
      canOfferLocal: ref(false),
      pick: () => ({}),
    }),
  };
});
vi.mock("../../../composables/useTaskModels", () => ({ SEMANTIC_ASK_SURFACE: "semantic_ask" }));
vi.mock("../../../api/semanticModel.api", () => ({ SemanticModelApi: {} }));
const nothing = vi.hoisted(() => ({ default: { render: () => null } }));
vi.mock("../../../features/ai/frame/AiNotSetUp.vue", () => nothing);
vi.mock("../../../features/ai/frame/AiResultFrame.vue", () => nothing);
vi.mock("../../../components/ai/TaskModelPicker.vue", () => nothing);

import SemanticAskTab from "./SemanticAskTab.vue";

const stubs: Record<string, FunctionalComponent> = {
  "el-tooltip": (_, { slots }) => h("span", slots.default?.()),
  "el-input": element("input"),
  "el-select": element("select"),
  "el-option": element("option"),
};
const metric = { name: "revenue", table: "cat.sales.orders", status: "accepted", dimensions: [] };
const model = {
  level: 1,
  key: "cat.sales",
  joins: [],
  tables: [{ key: "cat.sales.orders", name: "orders", fields: [], metrics: [metric] }],
} as unknown as SemanticModel;
const answered = {
  notes: ["Read as: revenue."],
  partial: false,
  no_metric_fits: false,
  degraded: false,
  answer: "The revenue is 12.",
  query: { metric: "revenue", dimensions: [], filters: [], grain: null, preview: false },
  result: { columns: ["revenue"], rows: [[12]], total_rows: 1, metric, sql: "", tables: [] },
};
const noMetric = { ...answered, no_metric_fits: true, answer: null, query: null, result: null };

describe("the Ask tab", () => {
  it("shows no table of the question before under an answer that no metric fits", async () => {
    held.usable = true;
    const askQuestion = vi.fn().mockResolvedValueOnce(answered).mockResolvedValueOnce(noMetric);
    held.store = reactive({ namespaceId: 7, askQuestion });
    const host = await mountIn(SemanticAskTab, { props: { model }, stubs });
    const ask = async () => {
      host.querySelector<HTMLAnchorElement>(".examples a")?.click();
      await settle();
    };

    await ask();
    expect(host.querySelector('[data-testid="ask-result"]')).not.toBeNull();
    await ask();
    expect(host.querySelector('[data-testid="ask-no-metric"]')).not.toBeNull();
    expect(host.querySelector('[data-testid="ask-result"]')).toBeNull();
  });

  it("tells someone the server's policy leaves out why they cannot ask", async () => {
    held.usable = false;
    held.ai.notAllowed = true;
    held.store = reactive({ namespaceId: 7 });
    const host = await mountIn(SemanticAskTab, { props: { model }, stubs });

    expect(host.querySelector('[data-testid="ask-needs-ai"]')?.textContent).toContain(
      NOT_ALLOWED_TEXT,
    );
  });
});
