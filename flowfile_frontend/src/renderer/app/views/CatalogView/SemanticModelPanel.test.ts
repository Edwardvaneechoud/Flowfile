// @vitest-environment happy-dom
// A reader is offered only Re-sync and the export; a writer every action.
import { h, reactive, type FunctionalComponent } from "vue";
import { describe, expect, it, vi } from "vitest";
import { element, mountIn, settle } from "../../__fixtures__/mount";
import type { SemanticModel } from "../../types/semantic.types";

vi.mock("element-plus", () => ({
  ElMessage: { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() },
  ElMessageBox: { confirm: vi.fn() },
}));
vi.mock("../../services/axios.config", () => ({ default: {} }));
vi.mock("vue-router", () => ({ useRouter: () => ({ push: vi.fn() }) }));
const held = vi.hoisted(() => ({ store: null as unknown }));
vi.mock("../../stores/semantic-model-store", () => ({ useSemanticModelStore: () => held.store }));
vi.mock("../../stores/catalog-store", () => ({
  useCatalogStore: () => ({ getNamespaceName: () => "sales", findNamespaceInTree: () => null }),
}));
vi.mock("../../composables/useSemanticAi", async () => {
  const { ref } = await import("vue");
  return {
    answerOf: vi.fn(),
    useSemanticAi: () => ({
      aiSettings: { loadProviders: vi.fn() },
      usable: ref(false),
      canOfferLocal: ref(false),
      pick: vi.fn(),
    }),
  };
});
vi.mock("../../composables/useSemanticActivity", async () => {
  const { reactive, ref } = await import("vue");
  return {
    SUGGEST_BUSY_TEXT: "busy",
    useSemanticActivity: () => ({
      activity: reactive({ running: null, last: null }),
      busy: ref(false),
      statusLine: ref(""),
      result: ref(null),
      attach: vi.fn(),
      detach: vi.fn(),
      track: vi.fn(),
      dismiss: vi.fn(),
    }),
  };
});
vi.mock("../../composables/useSemanticSuggest", async () => {
  const { ref } = await import("vue");
  return {
    countsText: () => "",
    ruleCounts: () => ({}),
    useSemanticSuggest: () => ({
      usable: ref(false),
      running: ref(false),
      busy: ref(false),
      outcome: ref(null),
      error: ref(""),
      suggestMore: vi.fn(),
    }),
  };
});
vi.mock("../../composables/useTaskModels", () => ({
  SEMANTIC_SUGGEST_SURFACE: "semantic_suggest",
  useTaskModels: () => ({ describe: () => "" }),
}));
const nothing = vi.hoisted(() => ({ default: { render: () => null } }));
vi.mock("../../features/ai/frame/AiNotSetUp.vue", () => nothing);
vi.mock("../../features/ai/frame/AiResultFrame.vue", () => nothing);
vi.mock("./semantic/MetricEditorDialog.vue", () => nothing);
vi.mock("./semantic/SemanticJoinDialog.vue", () => nothing);
vi.mock("./semantic/SemanticJoinsTab.vue", () => nothing);
vi.mock("./semantic/SemanticAskTab.vue", () => nothing);
vi.mock("./semantic/SemanticReviewTab.vue", () => nothing);
vi.mock("./semantic/SemanticHistoryTab.vue", () => nothing);

import SemanticModelPanel from "./SemanticModelPanel.vue";

const stubs: Record<string, FunctionalComponent> = {
  "el-tooltip": (_, { slots }) => h("span", slots.default?.()),
  "el-progress": element("div"),
  "el-input": element("input"),
  "el-button": element("button"),
  "el-popover": (_, { slots }) => h("span", slots.reference?.()),
  "el-select": element("select"),
  "el-option": element("option"),
};

const fact = { value: "Orders placed", status: "accepted" };

const modelOf = (canWrite: boolean): SemanticModel =>
  ({
    namespace_id: 7,
    level: 1,
    key: "cat.sales",
    name: "Sales",
    description: "What sells",
    ai_instructions: null,
    can_manage: false,
    can_write: canWrite,
    review_mode: "team",
    progress: { accepted: 2, pending: 0, stale: 0 },
    joins: [],
    tables: [
      {
        table_id: 1,
        key: "cat.sales.orders",
        name: "orders",
        description: "One order",
        ai_instructions: null,
        notes: [],
        facts: { description: fact },
        pending: [],
        fields: [
          { name: "id", dtype: "Int64", ai_instructions: null, notes: [], facts: {}, pending: [] },
        ],
        metrics: [
          {
            key: "metric:cat.sales.orders/order_count",
            name: "order_count",
            table: "cat.sales.orders",
            table_id: 1,
            expression: "COUNT(*)",
            description: null,
            aggregate: null,
            filter: null,
            time_column: null,
            dimensions: [],
            format: null,
            status: "accepted",
            version: 1,
            approved_by: null,
            approved_at: null,
            group: null,
            pending_group: null,
            can_remove: false,
          },
        ],
      },
    ],
  }) as unknown as SemanticModel;

const mount = async (
  canWrite: boolean,
  extra: Partial<SemanticModel> = {},
): Promise<HTMLElement> => {
  held.store = reactive({
    model: { ...modelOf(canWrite), ...extra },
    loading: false,
    error: null,
    busy: false,
    reviewQueue: [],
    focusTableId: null,
    ruleResults: {},
    rulesRunning: [],
    load: vi.fn(),
    reloadAfterChange: vi.fn(() => Promise.resolve()),
  });
  return mountIn(SemanticModelPanel, { props: { namespaceId: 7 }, stubs });
};

const buttons = (host: HTMLElement): string[] =>
  Array.from(host.querySelectorAll("button")).map(
    (b) => b.textContent?.replace(/\s+/g, " ").trim() ?? "",
  );

const openMetrics = async (host: HTMLElement) => {
  host.querySelector<HTMLButtonElement>('[data-testid="semantic-tab-metrics"]')?.click();
  await settle();
};

describe("the model panel's write controls", () => {
  it("are not offered to someone who may only read the model, but Re-sync is", async () => {
    const host = await mount(false);

    expect(buttons(host)).not.toContain("Suggest");
    expect(host.querySelector('[data-testid="semantic-resync"]')).not.toBeNull();
    expect(host.querySelector('[data-testid="suggest-more-description-role"]')).toBeNull();
    const texts = Array.from(host.querySelectorAll<HTMLButtonElement>(".inline-display"));
    expect(texts.length).toBeGreaterThan(0);
    expect(texts.every((b) => b.disabled)).toBe(true);
    expect(buttons(host)).toContain("Export YAML");

    await openMetrics(host);
    expect(buttons(host).some((t) => t.includes("Add metric"))).toBe(false);
    expect(host.querySelector('[data-testid="suggest-more-metric"]')).toBeNull();
    expect(host.querySelector('button[title="Edit metric"]')).toBeNull();
  });

  it("leave a reader no Review to do and no empty box to fill", async () => {
    const waiting = {
      value: "What sells",
      status: "proposed",
      source_kind: "human",
      confidence: null,
    };
    const host = await mount(false, {
      ai_instructions: null,
      facts: { description: waiting },
    } as unknown as Partial<SemanticModel>);

    expect(host.querySelector('[data-testid="semantic-tab-review"]')).toBeNull();
    expect(host.querySelector(".panel-header .status-chip")?.textContent).toBe("pending");
    expect(host.querySelector(".panel-header")?.textContent).not.toContain(
      "Instructions for the AI",
    );
    expect((await mount(true)).querySelector('[data-testid="semantic-tab-review"]')).not.toBeNull();
  });

  it("reads the model again when the window comes back", async () => {
    await mount(false);
    const store = held.store as { reloadAfterChange: ReturnType<typeof vi.fn> };

    window.dispatchEvent(new Event("focus"));
    window.dispatchEvent(new Event("focus"));

    expect(store.reloadAfterChange).toHaveBeenCalledTimes(1);
  });

  it("are offered to someone who may write", async () => {
    const host = await mount(true);

    expect(buttons(host)).toContain("Suggest");
    expect(host.querySelector('[data-testid="semantic-resync"]')).not.toBeNull();
    expect(host.querySelector('[data-testid="suggest-more-description-role"]')).not.toBeNull();
    const texts = Array.from(host.querySelectorAll<HTMLButtonElement>(".inline-display"));
    expect(texts.some((b) => !b.disabled)).toBe(true);

    await openMetrics(host);
    expect(buttons(host).some((t) => t.includes("Add metric"))).toBe(true);
    expect(host.querySelector('button[title="Edit metric"]')).not.toBeNull();
  });
});
