<template>
  <div class="semantic-panel">
    <button class="back-btn" @click="emit('close')">
      <i class="fa-solid fa-arrow-left"></i> Back
    </button>

    <div v-if="store.loading && !model" class="state">Loading the semantic model…</div>
    <div v-else-if="store.error && !model" class="state error" role="alert">
      <span>{{ store.error }}</span>
      <button class="btn btn-secondary btn-sm" @click="store.load(namespaceId)">Retry</button>
    </div>

    <template v-else-if="model">
      <header class="panel-header">
        <div class="header-main">
          <div class="header-title">
            <i class="fa-solid fa-sitemap header-icon"></i>
            <SemanticInlineText
              class="title-edit"
              :value="displayName"
              placeholder="Name this model"
              :disabled="!writes"
              @commit="saveModel({ name: $event })"
            />
            <SemanticStatusChip :fact="model.facts?.name" />
            <el-tooltip :content="modeHint" placement="top">
              <span
                class="mode-chip"
                :class="`mode-${model.review_mode}`"
                data-testid="review-mode"
              >
                {{ model.review_mode === "team" ? "Team review" : "Solo" }}
              </span>
            </el-tooltip>
          </div>
          <SemanticInlineText
            :value="model.description ?? ''"
            placeholder="Describe what this data is about"
            :disabled="!writes"
            multiline
            @commit="saveModel({ description: $event })"
          />
          <SemanticStatusChip :fact="model.facts?.description" />
          <SemanticInlineText
            class="ai-instructions"
            :value="model.ai_instructions ?? ''"
            placeholder="Instructions for the AI"
            :disabled="!writes"
            multiline
            data-testid="semantic-ai-instructions"
            @commit="saveModel({ ai_instructions: $event })"
          />
          <SemanticStatusChip :fact="model.facts?.ai_instructions" />
        </div>
        <div class="header-actions">
          <button
            v-if="writes && (!isEmpty || started)"
            class="btn btn-secondary btn-sm"
            :class="{ active: showSuggestBox }"
            :aria-expanded="showSuggestBox"
            data-testid="semantic-suggest-small"
            @click="showSuggestBox = !showSuggestBox"
          >
            <i class="fa-solid fa-wand-magic-sparkles"></i> Suggest
          </button>
          <button
            class="btn btn-secondary btn-sm"
            data-testid="semantic-resync"
            :disabled="store.busy"
            @click="resync"
          >
            <i class="fa-solid fa-rotate"></i> Re-sync
          </button>
          <button class="btn btn-secondary btn-sm" @click="exportYaml">
            <i class="fa-solid fa-file-export"></i> Export YAML
          </button>
        </div>
      </header>

      <SemanticSuggestBox
        v-if="writes && showSuggestBox && (!isEmpty || started)"
        class="ask-box"
        :pending="suggesting || store.busy"
        @suggest-model="suggest()"
        @review="openTab('review')"
      />

      <div class="progress" data-testid="semantic-progress">
        <el-progress
          :percentage="percentAccepted"
          :stroke-width="8"
          :show-text="false"
          status="success"
        />
        <div class="progress-legend">
          <span v-for="count in PROGRESS" :key="count"
            ><strong>{{ model.progress[count] }}</strong> {{ count }}</span
          >
        </div>
      </div>

      <p v-if="statusText" class="suggest-status" role="status" data-testid="suggest-status">
        <i class="fa-solid fa-spinner fa-spin"></i> {{ statusText }}
      </p>
      <div
        v-else-if="activityResult"
        class="suggest-notice"
        :class="{ failed: !activityResult.ok }"
        data-testid="suggest-notice"
      >
        <div class="notice-row">
          <p>
            {{ activityResult.text }}
            <a v-if="activityResult.ok && reviews" href="#" @click.prevent="openTab('review')"
              >Review</a
            >
          </p>
          <button
            type="button"
            class="icon-btn"
            title="Dismiss"
            data-testid="suggest-notice-dismiss"
            @click="dismissResult"
          >
            <i class="fa-solid fa-xmark"></i>
          </button>
        </div>
        <template v-if="warningsRun === activity.last?.finished_at">
          <p v-for="line in suggestWarnings" :key="line" class="note suggest-warning">{{ line }}</p>
          <AiResultFrame
            v-if="draftAnswer"
            state="done"
            :record-id="draftAnswer.recordId"
            :model="draftAnswer.model"
            :sent="draftAnswer.sent"
            testid="draft"
          />
        </template>
      </div>

      <AiNotSetUp v-if="writes && canOfferLocal" class="local-offer" @installed="suggest(true)" />

      <section v-if="isEmpty && !started" class="empty-state" data-testid="semantic-empty">
        <h3>What is a semantic model?</h3>
        <p>
          It records what your data means: what each column describes, how tables join, and which
          metrics (like total revenue) everyone should calculate the same way. Every fact is
          reviewed before it counts, so you always know who said what.
        </p>
        <div class="empty-actions">
          <button class="btn btn-secondary" @click="openTab('tables')">
            <i class="fa-solid fa-table"></i> Describe your tables
          </button>
          <el-tooltip v-if="writes" :content="SUGGEST_BUSY_TEXT" :disabled="!busy" placement="top">
            <span>
              <button
                class="btn btn-primary"
                :disabled="suggesting || busy"
                data-testid="semantic-suggest"
                @click="suggest()"
              >
                <i class="fa-solid fa-wand-magic-sparkles"></i> Suggest a model
              </button>
            </span>
          </el-tooltip>
        </div>
      </section>

      <template v-else>
        <nav class="tab-bar" role="tablist">
          <button
            v-for="tab in tabs"
            :key="tab.key"
            class="tab"
            :class="{ active: activeTab === tab.key }"
            role="tab"
            :aria-selected="activeTab === tab.key"
            :data-testid="`semantic-tab-${tab.key}`"
            @click="activeTab = tab.key"
          >
            <i :class="tab.icon"></i>
            {{ tab.label }}
            <span v-if="tab.count" class="tab-count">{{ tab.count }}</span>
          </button>
        </nav>
        <div class="tab-body">
          <component :is="activeComponent" :model="model" @open-tab="activeTab = $event" />
        </div>
      </template>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch, type Component } from "vue";
import { ElMessage } from "element-plus";
import AiNotSetUp from "../../features/ai/frame/AiNotSetUp.vue";
import AiResultFrame from "../../features/ai/frame/AiResultFrame.vue";
import { SUGGEST_BUSY_TEXT, useSemanticActivity } from "../../composables/useSemanticActivity";
import { answerOf, useSemanticAi, type SemanticAnswer } from "../../composables/useSemanticAi";
import { countsText, ruleCounts } from "../../composables/useSemanticSuggest";
import { SEMANTIC_SUGGEST_SURFACE } from "../../composables/useTaskModels";
import { useCatalogStore } from "../../stores/catalog-store";
import { useSemanticModelStore } from "../../stores/semantic-model-store";
import { saveFile } from "../../utils/tableExport";
import {
  errorText,
  isAiNotSetUp,
  isSuggestRunning,
  type SemanticDraftOut,
  type SemanticModelUpdate,
  type SuggestOut,
} from "../../types/semantic.types";
import SemanticAskTab from "./semantic/SemanticAskTab.vue";
import SemanticHistoryTab from "./semantic/SemanticHistoryTab.vue";
import SemanticInlineText from "./semantic/SemanticInlineText.vue";
import SemanticJoinsTab from "./semantic/SemanticJoinsTab.vue";
import SemanticMetricsTab from "./semantic/SemanticMetricsTab.vue";
import SemanticReviewTab from "./semantic/SemanticReviewTab.vue";
import SemanticStatusChip from "./semantic/SemanticStatusChip.vue";
import SemanticSuggestBox from "./semantic/SemanticSuggestBox.vue";
import SemanticTablesTab from "./semantic/SemanticTablesTab.vue";
import { mayWrite } from "./semantic/semanticFormat";

const props = defineProps<{ namespaceId: number }>();
const emit = defineEmits<{ close: [] }>();

interface SemanticTabDef {
  key: string;
  label: string;
  icon: string;
  component: Component;
  count?: number;
}

const PROGRESS = ["accepted", "pending", "stale"] as const;

const store = useSemanticModelStore();
const catalogStore = useCatalogStore();
const model = computed(() => store.model);
// Someone who may not propose here gets no Suggest and no editable text; Re-sync is offered to every reader.
const writes = computed(() => mayWrite(model.value));
// Review is offered to someone who decides or proposes here; its count is a task for those who decide.
const reviews = computed(() => writes.value || model.value?.can_manage === true);

const { aiSettings, usable, canOfferLocal, pick } = useSemanticAi();

const {
  activity,
  busy,
  statusLine,
  result: activityResult,
  attach,
  detach,
  track,
  dismiss,
} = useSemanticActivity();

const activeTab = ref("tables");
const started = ref(false);
const suggesting = ref(false);
const suggestWarnings = ref<string[]>([]);
const warningsRun = ref<string | null>(null);
// The AI draft behind the last result: its record and the model that wrote it.
const draftAnswer = ref<SemanticAnswer | null>(null);
const statusText = computed(
  () => statusLine.value || (suggesting.value ? "Suggesting a model…" : ""),
);
const showSuggestBox = ref(false);

const allTabs = computed<SemanticTabDef[]>(() => [
  { key: "tables", label: "Tables", icon: "fa-solid fa-table", component: SemanticTablesTab },
  { key: "ask", label: "Ask", icon: "fa-solid fa-circle-question", component: SemanticAskTab },
  { key: "joins", label: "Joins", icon: "fa-solid fa-link", component: SemanticJoinsTab },
  {
    key: "metrics",
    label: "Metrics",
    icon: "fa-solid fa-chart-line",
    component: SemanticMetricsTab,
  },
  {
    key: "review",
    label: "Review",
    icon: "fa-solid fa-list-check",
    component: SemanticReviewTab,
    count: model.value?.can_manage ? store.reviewQueue.length : 0,
  },
  {
    key: "history",
    label: "History",
    icon: "fa-solid fa-clock-rotate-left",
    component: SemanticHistoryTab,
  },
]);

const tabs = computed(() => allTabs.value.filter((t) => t.key !== "review" || reviews.value));

const activeComponent = computed(
  () => tabs.value.find((t) => t.key === activeTab.value)?.component ?? SemanticTablesTab,
);

const displayName = computed(
  () => model.value?.name || catalogStore.getNamespaceName(props.namespaceId) || "Semantic model",
);

const total = computed(() =>
  PROGRESS.reduce((sum, count) => sum + (model.value?.progress[count] ?? 0), 0),
);

const isEmpty = computed(
  () =>
    !!model.value &&
    total.value === 0 &&
    model.value.joins.length === 0 &&
    model.value.tables.every((t) => t.metrics.length === 0),
);

const percentAccepted = computed(
  () => total.value && Math.round(((model.value?.progress.accepted ?? 0) / total.value) * 100),
);

const modeHint = computed(() =>
  model.value?.review_mode === "team"
    ? "Changes wait for a reviewer before they count."
    : "You are the only person here, so your changes count right away.",
);

function summarize(out: SuggestOut): string {
  const found = countsText(ruleCounts(out));
  return found
    ? `Proposed ${found}.`
    : "Nothing new to propose: the model already holds every suggestion.";
}

function warningsFor(out: SuggestOut | SemanticDraftOut): string[] {
  const lines: string[] = [];
  if (!out.stats_available) {
    lines.push("No column statistics: roles come from names and types only.");
  }
  if ("table_outcomes" in out) {
    const failed = out.table_outcomes.filter((t) => !t.ok).map((t) => t.table);
    if (failed.length) {
      lines.push(
        `The model could not describe ${failed.join(", ")}; those keep their rule-based suggestions.`,
      );
    }
  }
  return lines;
}

async function suggest(withNewModel = false) {
  if (suggesting.value || busy.value) return;
  suggesting.value = true;
  suggestWarnings.value = [];
  warningsRun.value = null;
  draftAnswer.value = null;
  const useAi = usable.value;
  try {
    const out = await track(async (): Promise<SuggestOut | SemanticDraftOut> => {
      try {
        if (useAi) return await store.draftModel(pick(SEMANTIC_SUGGEST_SURFACE));
      } catch (e) {
        if (!isAiNotSetUp(e)) throw e;
      }
      return store.suggestModel();
    });
    const ready = withNewModel ? ["AI on this computer is ready and wrote the descriptions."] : [];
    suggestWarnings.value = [...ready, ...warningsFor(out)];
    draftAnswer.value = "provider" in out ? answerOf(out) : null;
    warningsRun.value = activity.last?.finished_at ?? null;
    if (!activity.last?.finished_at) ElMessage.success(summarize(out));
    openTab("review");
  } catch (e) {
    if (isSuggestRunning(e)) ElMessage.warning(SUGGEST_BUSY_TEXT);
    else ElMessage.error(errorText(e, "Could not suggest a model"));
  } finally {
    suggesting.value = false;
  }
}

function dismissResult() {
  dismiss();
  suggestWarnings.value = [];
}

function openTab(tab: string) {
  started.value = true;
  activeTab.value = tab;
}

async function saveModel(body: SemanticModelUpdate) {
  try {
    await store.updateModel(body);
  } catch (e) {
    ElMessage.error(errorText(e, "Could not save the change"));
  }
}

async function resync() {
  try {
    const r = await store.sync();
    ElMessage.success(
      r.new.length + r.changed.length + r.gone.length === 0
        ? "Already up to date"
        : `Synced: ${r.new.length} new, ${r.changed.length} changed, ${r.gone.length} removed`,
    );
  } catch (e) {
    ElMessage.error(errorText(e, "Could not re-sync"));
  }
}

async function exportYaml() {
  try {
    const yaml = await store.exportYaml();
    const file = `${displayName.value.replace(/[^\w.-]+/g, "_")}.semantic-model.yaml`;
    await saveFile(new Blob([yaml], { type: "application/yaml" }), file, {
      name: "YAML",
      extensions: ["yaml"],
    });
  } catch (e) {
    ElMessage.error(errorText(e, "Could not export the model"));
  }
}

let lastRead = 0;

/** Reads the model again when the window or the tab comes back: someone may have approved elsewhere. */
function readAgain() {
  const quiet = document.visibilityState === "visible" && !store.busy && !store.loading;
  if (!quiet || !model.value || Date.now() - lastRead < 5000) return;
  lastRead = Date.now();
  void store.reloadAfterChange().catch(() => undefined);
}

onMounted(() => {
  void aiSettings.loadProviders();
  window.addEventListener("focus", readAgain);
  document.addEventListener("visibilitychange", readAgain);
});

onUnmounted(() => {
  detach();
  window.removeEventListener("focus", readAgain);
  document.removeEventListener("visibilitychange", readAgain);
});

watch(
  () => store.focusTableId,
  (id) => {
    if (id !== null) openTab("tables");
  },
  { immediate: true },
);

watch(
  () => props.namespaceId,
  (id, old) => {
    started.value = store.focusTableId !== null;
    activeTab.value = "tables";
    suggestWarnings.value = [];
    warningsRun.value = null;
    showSuggestBox.value = false;
    void store.load(id);
    if (old !== undefined) detach();
    attach(id);
  },
  { immediate: true },
);
</script>

<style scoped src="./semantic/semantic.css"></style>

<style scoped>
.semantic-panel {
  max-width: 1800px;
  margin: 0 auto;
}

.state {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  padding: var(--spacing-6) 0;
  color: var(--color-text-secondary);
}

.state.error {
  color: var(--color-danger);
}

.panel-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: var(--spacing-4);
  margin-bottom: var(--spacing-4);
}

.header-main {
  flex: 1;
  min-width: 0;
}

.header-title {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
}

.header-icon {
  font-size: 20px;
  color: var(--color-primary);
}

.title-edit {
  flex: 0 1 auto;
}

.title-edit :deep(.inline-display) {
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
}

.ai-instructions {
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}

.mode-chip {
  padding: 0 var(--spacing-2);
  border-radius: 999px;
  border: 1px solid var(--color-border-primary);
  font-size: var(--font-size-xs);
  line-height: 20px;
  color: var(--color-text-secondary);
}

.mode-team {
  color: var(--color-primary);
  border-color: var(--color-primary);
}

.header-actions {
  display: flex;
  gap: var(--spacing-2);
  flex-shrink: 0;
}

.header-actions .btn.active {
  border-color: var(--color-primary);
  color: var(--color-primary);
}

.ask-box {
  margin-bottom: var(--spacing-4);
}

.progress {
  margin-bottom: var(--spacing-5, var(--spacing-4));
}

.progress-legend {
  display: flex;
  gap: var(--spacing-4);
  margin-top: var(--spacing-1);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.suggest-status,
.suggest-notice {
  margin: 0 0 var(--spacing-4);
  padding: var(--spacing-3) var(--spacing-4);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  font-size: var(--font-size-sm);
}

.suggest-notice p,
.suggest-status {
  margin: 0;
}

.notice-row {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--spacing-3);
}

.notice-row .icon-btn:hover {
  color: var(--color-text-primary);
}

.suggest-notice.failed {
  color: var(--color-warning-dark);
}

.local-offer {
  margin-bottom: var(--spacing-4);
}

.empty-state {
  padding: var(--spacing-6);
  border: 1px dashed var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
}

.empty-state h3 {
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-lg);
}

.empty-state p {
  max-width: 640px;
  margin: 0 0 var(--spacing-4);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  line-height: 1.5;
}

.empty-actions {
  display: flex;
  gap: var(--spacing-2);
}

.tab-bar {
  display: flex;
  gap: var(--spacing-1);
  margin-bottom: var(--spacing-4);
  border-bottom: 1px solid var(--color-border-light);
}

.tab {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  border: none;
  border-bottom: 2px solid transparent;
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  cursor: pointer;
}

.tab:hover {
  color: var(--color-text-primary);
}

.tab.active {
  color: var(--color-primary);
  border-bottom-color: var(--color-primary);
  font-weight: var(--font-weight-medium);
}

.tab-count {
  min-width: 18px;
  padding: 0 var(--spacing-1);
  border-radius: 9px;
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
  font-size: var(--font-size-xs);
  text-align: center;
}
</style>
