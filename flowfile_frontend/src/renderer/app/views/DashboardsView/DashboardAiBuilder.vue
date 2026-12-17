<template>
  <el-dialog
    :model-value="modelValue"
    title="Build a page with AI"
    width="640px"
    append-to-body
    :close-on-click-modal="false"
    :close-on-press-escape="!running"
    :before-close="onBeforeClose"
    @opened="onOpened"
  >
    <div class="dash-ai" data-testid="dashboard-ai-builder">
      <template v-if="!result">
        <div class="dash-ai__label-row">
          <label class="dash-ai__label" for="dash-ai-sources">Tables and saved queries</label>
          <div v-if="showScope" class="dash-ai__scope">
            <span class="dash-ai__scope-label" aria-hidden="true">Show</span>
            <el-select
              v-model="scope"
              size="small"
              clearable
              filterable
              :disabled="running"
              placeholder="All catalogs"
              aria-label="Show tables from"
              class="dash-ai__scope-select"
              data-testid="dashboard-ai-scope"
            >
              <el-option-group
                v-for="group in scopeOptions"
                :key="group.label"
                :label="group.label"
              >
                <el-option
                  v-for="option in group.options"
                  :key="option.value"
                  :label="option.label"
                  :value="option.value"
                >
                  <span>{{ option.label }}</span>
                  <span class="dash-ai__option-path">{{ option.count }}</span>
                </el-option>
              </el-option-group>
            </el-select>
            <el-button
              v-if="addable.length"
              size="small"
              link
              type="primary"
              :disabled="running || !addableFits"
              :title="addableFits ? undefined : `Up to ${MAX_SOURCES} in one page`"
              data-testid="dashboard-ai-add-scope"
              @click="addScope"
            >
              Add all {{ addable.length }}
            </el-button>
          </div>
        </div>
        <el-select
          id="dash-ai-sources"
          v-model="tableIds"
          multiple
          filterable
          :multiple-limit="MAX_SOURCES"
          :disabled="running"
          :placeholder="sources.length ? 'Select what the page reads' : 'No catalog tables yet'"
          class="dash-ai__sources"
          data-testid="dashboard-ai-sources"
        >
          <el-option-group v-for="group in listedGroups" :key="group.key" :label="group.label">
            <el-option
              v-for="table in group.tables"
              :key="table.id"
              :label="table.name"
              :value="table.id"
            >
              <span>{{ table.name }}</span>
              <span v-if="isSavedQuery(table)" class="dash-ai__option-path">saved query</span>
            </el-option>
          </el-option-group>
        </el-select>
        <p class="dash-ai__hint">
          Up to {{ MAX_SOURCES }}. Each chart reads one; to combine two, select a saved query that
          joins them.
        </p>

        <label class="dash-ai__label" for="dash-ai-question">Question</label>
        <textarea
          id="dash-ai-question"
          ref="questionBox"
          v-model="prompt"
          class="dash-ai__question"
          rows="3"
          :maxlength="MAX_PROMPT"
          :disabled="running"
          placeholder="What should this page answer?"
          data-testid="dashboard-ai-question"
          @keydown="onKeydown"
        ></textarea>
        <p class="dash-ai__hint" data-testid="dashboard-ai-data-line">
          {{ aiSettings.sendsData ? SENDS_LINE : NAMES_ONLY_LINE }}
          {{ aiSettings.sendsData ? READS_LINE : NO_READS_LINE }}
        </p>
        <p class="dash-ai__hint" data-testid="dashboard-ai-models">
          {{ modelsLine }} Change them in Settings → AI.
        </p>
        <p v-if="usesLocal" class="dash-ai__hint is-warning">
          The on-device model is small: expect a simpler page and some failed charts.
        </p>

        <ol v-if="running" class="dash-ai__steps" data-testid="dashboard-ai-progress">
          <li
            v-for="step in steps"
            :key="step.key"
            class="dash-ai__step"
            :class="`is-${step.state}`"
            :data-state="step.state"
          >
            <span class="material-icons dash-ai__step-icon" aria-hidden="true">{{
              stepIcon(step.state)
            }}</span>
            <span>{{ step.label }}</span>
            <ul v-if="step.key === 'building' && store.checks.length" class="dash-ai__checks">
              <li
                v-for="item in store.checks"
                :key="item.id"
                class="dash-ai__check"
                :class="`is-${item.status}`"
                :data-status="item.status"
              >
                <span class="material-icons dash-ai__step-icon" aria-hidden="true">{{
                  checkIcon(item.status)
                }}</span>
                <span>{{ item.title }}</span>
                <span v-if="item.message" class="dash-ai__detail">{{ item.message }}</span>
              </li>
            </ul>
          </li>
        </ol>

        <AiNotSetUp
          v-if="notSetUp"
          :local-available="notSetUp.localAvailable"
          @installed="notSetUp = null"
        />
        <div
          v-if="message"
          class="dash-ai__message"
          :class="`is-${message.tone}`"
          role="status"
          data-testid="dashboard-ai-message"
        >
          <span>{{ message.text }}</span>
          <span v-if="message.detail" class="dash-ai__detail">{{ message.detail }}</span>
        </div>

        <DashboardAiBuildLog v-if="store.log.length" :entries="store.log" />

        <div class="dash-ai__actions">
          <el-button v-if="running" data-testid="dashboard-ai-cancel" @click="onCancel">
            Cancel
          </el-button>
          <el-button v-else data-testid="dashboard-ai-close" @click="close">Close</el-button>
          <el-button
            type="primary"
            :disabled="!canBuild"
            :loading="running"
            data-testid="dashboard-ai-build"
            @click="onBuild"
          >
            Build page
          </el-button>
        </div>
      </template>

      <template v-else>
        <AiResultFrame
          class="dash-ai__result"
          data-testid="dashboard-ai-result"
          state="done"
          :record-id="result.page.answer?.recordId ?? null"
          :model="result.page.answer?.model ?? null"
          :sent="result.page.answer?.sent ?? null"
          testid="dashboard-ai"
        >
          <p class="dash-ai__headline">{{ headline }}</p>
          <p v-if="!result.page.grounded" class="dash-ai__hint">
            Written without numbers read from the data: it describes the charts and draws no
            conclusions.
          </p>
          <p v-if="result.placed.filters.length" data-testid="dashboard-ai-filters">
            {{ result.placed.filters.length === 1 ? "Filter" : "Filters" }} in the strip above the
            page: {{ listPhrases(result.placed.filters) }}.
          </p>
          <section v-if="result.page.relations.length" data-testid="dashboard-ai-relations">
            <h4 class="dash-ai__section">Relations tested</h4>
            <ul class="dash-ai__notes">
              <li v-for="(note, i) in result.page.relations" :key="i">
                <strong>{{ note.title }}</strong
                >: {{ note.reason }}
              </li>
            </ul>
          </section>
          <section v-if="result.page.leftOut.length" data-testid="dashboard-ai-left-out">
            <h4 class="dash-ai__section">Built, then left off the page</h4>
            <ul class="dash-ai__notes">
              <li v-for="(note, i) in result.page.leftOut" :key="i">
                <strong>{{ note.title }}</strong
                >: {{ note.reason }}
              </li>
            </ul>
          </section>
          <section v-if="notBuilt.length" data-testid="dashboard-ai-failed">
            <h4 class="dash-ai__section">Could not be built</h4>
            <ul class="dash-ai__notes">
              <li v-for="(note, i) in notBuilt" :key="i">
                <strong>{{ note.title }}</strong
                >: {{ note.reason }}
              </li>
            </ul>
          </section>
          <section v-if="result.page.warnings.length" data-testid="dashboard-ai-warnings">
            <h4 class="dash-ai__section">Notes</h4>
            <ul class="dash-ai__notes">
              <li v-for="(warning, i) in result.page.warnings" :key="i">{{ warning }}</li>
            </ul>
          </section>
          <DashboardAiBuildLog :entries="store.log" />
          <p class="dash-ai__hint">
            Undo takes the whole page back; the charts stay in the library.
          </p>
        </AiResultFrame>
        <div class="dash-ai__actions">
          <el-button type="primary" data-testid="dashboard-ai-done" @click="close">Done</el-button>
        </div>
      </template>
    </div>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from "vue";

import { useAiDashboardStore, type CheckStatus } from "../../stores/ai-dashboard-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import AiNotSetUp from "../../features/ai/frame/AiNotSetUp.vue";
import AiResultFrame from "../../features/ai/frame/AiResultFrame.vue";
import { useCatalogStore } from "../../stores/catalog-store";
import type { CatalogTable } from "../../types";
import {
  AI_OFF_MESSAGE,
  NAMES_ONLY_LINE,
  SENDS_LINE,
  listPhrases,
  type ChartPromptMessage,
} from "../CatalogView/chartPrompt";
import { isHubRow } from "../CatalogView/hubRows";
import { BUILD_CANCELLED_MESSAGE, type BuiltPage, type PageNote } from "./aiDashboard";
import { createChartConverter } from "./aiDashboardCharts";
import {
  MAX_AI_SOURCES,
  placesByNamespace,
  scopeGroups,
  sourceGroups,
  unselectedInScope,
  type SourceScope,
} from "./aiSourceScope";
import DashboardAiBuildLog from "./DashboardAiBuildLog.vue";

/** What the editor did with a built page. */
export interface PlacedPage {
  charts: number;
  kpis: number;
  /** The names of the filters that were added to the dashboard's filter strip. */
  filters: string[];
  /** Kept charts that could not be saved, so are not on the page. */
  failed: PageNote[];
}

const props = defineProps<{
  modelValue: boolean;
  /** Saves the page's charts and puts its tiles on the dashboard; rejects when nothing was placed. */
  place: (page: BuiltPage) => Promise<PlacedPage>;
  /** Tables selected when the dialog opens. */
  initialTableIds?: number[];
}>();
const emit = defineEmits<{ (e: "update:modelValue", open: boolean): void }>();

const MAX_SOURCES = MAX_AI_SOURCES;
const MAX_PROMPT = 2000;
const READS_LINE = "It also reads what each chart returns, to write the text.";
const NO_READS_LINE = "The text then describes the charts, not what they show.";
const LOCAL_PROVIDER = "local";

type StepKey = "planning" | "building" | "writing" | "placing";
type StepState = "done" | "active" | "todo";

const store = useAiDashboardStore();
const aiSettings = useAiSettingsStore();
const catalogStore = useCatalogStore();

const tableIds = ref<number[]>([]);
const prompt = ref("");
const questionBox = ref<HTMLTextAreaElement | null>(null);
// Words handed over from the chat, selected once the dialog shows so typing replaces them.
const selectQuestion = ref(false);
const message = ref<ChartPromptMessage | null>(null);
const notSetUp = ref<{ localAvailable: boolean } | null>(null);
const placing = ref(false);
const result = ref<{ page: BuiltPage; placed: PlacedPage } | null>(null);

const sources = computed<CatalogTable[]>(() => catalogStore.allTables.filter((t) => !isHubRow(t)));
const isSavedQuery = (t: CatalogTable) => t.table_type === "virtual" && Boolean(t.sql_query);

// Narrows the list to one catalog or schema; selected tables stay listed whatever it shows.
const scope = ref<SourceScope>(undefined);
const places = computed(() => placesByNamespace(catalogStore.tree ?? []));
const scopeOptions = computed(() => scopeGroups(sources.value, places.value));
const showScope = computed(
  () => scopeOptions.value.length > 1 || scopeOptions.value.some((g) => g.options.length > 2),
);
const listedGroups = computed(() =>
  sourceGroups(sources.value, places.value, scope.value, tableIds.value),
);
const addable = computed(() =>
  unselectedInScope(sources.value, places.value, scope.value, tableIds.value),
);
const addableFits = computed(() => tableIds.value.length + addable.value.length <= MAX_SOURCES);
const addScope = () => {
  if (addableFits.value) tableIds.value = [...tableIds.value, ...addable.value];
};

/** Drops ids that name no table here (a hub's are negative), which would show as bare numbers. */
const readable = (ids: number[]): number[] => {
  const known = new Set(sources.value.map((t) => t.id));
  return ids.filter((id) => id > 0 && (!known.size || known.has(id)));
};
const seedIds = (ids: readonly number[]): number[] => readable([...ids]).slice(0, MAX_SOURCES);
tableIds.value = seedIds(props.initialTableIds ?? []);
watch(
  sources,
  () => {
    const kept = readable(tableIds.value);
    if (kept.length !== tableIds.value.length) tableIds.value = kept;
  },
  { immediate: true },
);

const running = computed(() => store.busy || placing.value);
const canBuild = computed(
  () =>
    !running.value &&
    store.available &&
    tableIds.value.length > 0 &&
    tableIds.value.length <= MAX_SOURCES &&
    prompt.value.trim().length > 0,
);

const targetLabel = (target: { provider: string | null; model: string | null }): string =>
  target.provider ? `${target.provider}${target.model ? ` (${target.model})` : ""}` : "no provider";
const modelsLine = computed(
  () =>
    `Page by ${targetLabel(store.dashboardTarget)}; charts by ${targetLabel(store.chartTarget)}.`,
);
const usesLocal = computed(
  () =>
    store.dashboardTarget.provider === LOCAL_PROVIDER ||
    store.chartTarget.provider === LOCAL_PROVIDER,
);

const ORDER: StepKey[] = ["planning", "building", "writing", "placing"];
const current = computed<StepKey | null>(() => {
  if (placing.value) return "placing";
  return store.stage === "idle" ? null : store.stage;
});
const steps = computed(() => {
  const at = current.value ? ORDER.indexOf(current.value) : -1;
  const settled = store.checks.filter((c) => c.status === "built" || c.status === "failed").length;
  const labels: Record<StepKey, string> = {
    planning: "Planning the page",
    building: store.checks.length
      ? `Building the charts (${settled} of ${store.checks.length})`
      : "Building the charts",
    writing: aiSettings.sendsData ? "Reading the charts and writing the page" : "Writing the page",
    placing: "Adding the page to the dashboard",
  };
  return ORDER.map((key, i) => ({
    key,
    label: labels[key],
    state: (i < at ? "done" : i === at ? "active" : "todo") as StepState,
  }));
});
const stepIcon = (state: StepState): string =>
  state === "done" ? "check_circle" : state === "active" ? "autorenew" : "radio_button_unchecked";
const checkIcon = (status: CheckStatus): string =>
  status === "built"
    ? "check"
    : status === "failed"
      ? "close"
      : status === "building"
        ? "autorenew"
        : "more_horiz";

const plural = (n: number, word: string): string => `${n} ${word}${n === 1 ? "" : "s"}`;
const headline = computed(() => {
  if (!result.value) return "";
  const { page, placed } = result.value;
  const parts = [plural(placed.charts, "chart")];
  if (placed.kpis) parts.push(plural(placed.kpis, "KPI"));
  if (placed.filters.length) parts.push(plural(placed.filters.length, "filter"));
  return `“${page.title}” was added with ${listPhrases(parts)}.`;
});
const notBuilt = computed<PageNote[]>(() =>
  result.value ? [...result.value.page.failed, ...result.value.placed.failed] : [],
);

/** What placing did, as the log's note on it. */
const placedDetail = (placed: PlacedPage): string => {
  const parts = [plural(placed.charts, "chart"), plural(placed.kpis, "KPI")];
  if (placed.filters.length) parts.push(plural(placed.filters.length, "filter"));
  const saved = `Added ${listPhrases(parts)}.`;
  return placed.failed.length
    ? `${saved} ${plural(placed.failed.length, "chart")} could not be saved.`
    : saved;
};

const close = () => emit("update:modelValue", false);

const onCancel = () => store.cancel();

const onBeforeClose = (done: () => void) => {
  if (store.busy) store.cancel();
  done();
  close();
};

const onBuild = async () => {
  if (!canBuild.value) return;
  message.value = null;
  notSetUp.value = null;
  const outcome = await store.build({
    tableIds: [...tableIds.value],
    prompt: prompt.value.trim(),
    convert: createChartConverter(),
  });
  if (outcome.status === "cancelled") {
    message.value = BUILD_CANCELLED_MESSAGE;
    return;
  }
  if (outcome.status === "disabled") {
    message.value = AI_OFF_MESSAGE;
    return;
  }
  if (outcome.status === "not-set-up") {
    notSetUp.value = { localAvailable: outcome.localAvailable };
    return;
  }
  if (outcome.status === "failed") {
    message.value = outcome.message;
    return;
  }
  placing.value = true;
  store.beginPlacing(outcome.page.title);
  try {
    const placed = await props.place(outcome.page);
    store.endPlacing({
      status: placed.failed.length ? "warning" : "ok",
      detail: placedDetail(placed),
    });
    result.value = { page: outcome.page, placed };
  } catch (error) {
    const detail = error instanceof Error && error.message ? error.message : undefined;
    store.endPlacing({ status: "failed", detail: detail ?? "The page could not be added." });
    message.value = {
      tone: "error",
      text: "The page was built, but it could not be added to the dashboard.",
      ...(detail ? { detail } : {}),
    };
  } finally {
    placing.value = false;
  }
};

// After the dialog's own focus has settled, so the selection is not taken away again.
const onOpened = () => {
  if (!selectQuestion.value) return;
  selectQuestion.value = false;
  questionBox.value?.focus();
  questionBox.value?.select();
};

const onKeydown = (event: KeyboardEvent) => {
  if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
    event.preventDefault();
    void onBuild();
  }
};

watch(
  () => props.modelValue,
  (open) => {
    if (!open) return;
    if (props.initialTableIds?.length) {
      tableIds.value = seedIds(props.initialTableIds);
      scope.value = undefined;
    }
    const handed = store.takeQuestion();
    if (handed) {
      prompt.value = handed.slice(0, MAX_PROMPT);
      selectQuestion.value = true;
    }
    result.value = null;
    message.value = null;
    store.clearLog();
    aiSettings.loadProviders().catch(() => undefined);
    if (!catalogStore.allTables.length) void catalogStore.loadAllTables();
  },
  { immediate: true },
);

onBeforeUnmount(() => store.cancel());
</script>

<style scoped>
.dash-ai {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.dash-ai__label {
  font-size: 13px;
  font-weight: 600;
  color: var(--color-text-primary);
}
.dash-ai__label-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.dash-ai__scope {
  display: flex;
  align-items: center;
  gap: 8px;
}
.dash-ai__scope-label {
  font-size: 12px;
  color: var(--color-text-muted);
}
.dash-ai__scope-select {
  width: 220px;
}
.dash-ai__sources {
  width: 100%;
}
.dash-ai__option-path {
  margin-left: 8px;
  font-size: 12px;
  color: var(--color-text-muted);
}
.dash-ai__question {
  width: 100%;
  box-sizing: border-box;
  padding: 6px 10px;
  font: inherit;
  font-size: 13px;
  line-height: 20px;
  color: var(--color-text-primary);
  background: var(--el-fill-color-blank);
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  resize: vertical;
}
.dash-ai__question:focus-visible {
  outline: 2px solid var(--color-focus-ring-accent, var(--color-accent));
  outline-offset: 1px;
}
.dash-ai__hint {
  margin: 0;
  font-size: 12px;
  line-height: 18px;
  color: var(--color-text-muted);
}
.dash-ai__hint.is-warning {
  color: var(--el-color-warning-dark-2);
}
.dash-ai__steps,
.dash-ai__checks,
.dash-ai__notes {
  margin: 0;
  padding: 0;
  list-style: none;
}
.dash-ai__steps {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 10px 12px;
  border: 1px dashed var(--el-border-color);
  border-radius: 6px;
  font-size: 13px;
}
.dash-ai__step,
.dash-ai__check {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  color: var(--color-text-muted);
}
.dash-ai__step.is-active,
.dash-ai__step.is-done,
.dash-ai__check.is-built,
.dash-ai__check.is-building {
  color: var(--color-text-primary);
}
.dash-ai__step-icon {
  font-size: 16px;
}
.dash-ai__step.is-done .dash-ai__step-icon,
.dash-ai__check.is-built .dash-ai__step-icon {
  color: var(--el-color-success);
}
.dash-ai__step.is-active > .dash-ai__step-icon,
.dash-ai__check.is-building .dash-ai__step-icon {
  color: var(--color-accent);
}
.dash-ai__check.is-failed {
  color: var(--el-color-danger);
}
.dash-ai__checks {
  flex-basis: 100%;
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding-left: 22px;
  font-size: 12px;
}
.dash-ai__detail {
  flex-basis: 100%;
  font-size: 12px;
  color: var(--color-text-muted);
  white-space: pre-wrap;
}
.dash-ai__message {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  padding: 8px 10px;
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 6px;
  font-size: 13px;
  line-height: 18px;
}
.dash-ai__message.is-error {
  color: var(--el-color-danger);
  background: var(--el-color-danger-light-9);
  border-color: var(--el-color-danger-light-7);
}
.dash-ai__message.is-warning {
  background: var(--el-color-warning-light-9);
  border-color: var(--el-color-warning-light-5);
}
.dash-ai__actions {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
  margin-top: 6px;
}
.dash-ai__result {
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.dash-ai__headline {
  margin: 0;
  font-size: 14px;
  font-weight: 600;
  color: var(--color-text-primary);
}
.dash-ai__section {
  margin: 0 0 4px;
  font-size: 12px;
  font-weight: 600;
  text-transform: none;
  color: var(--color-text-secondary);
}
.dash-ai__notes {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font-size: 13px;
  line-height: 18px;
  color: var(--color-text-primary);
}
</style>
