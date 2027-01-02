<template>
  <div>
    <div class="mb-3">
      <h2 class="page-title">Assistant</h2>
      <p class="page-description">Models for every AI feature, and how the agent changes flows.</p>
    </div>

    <!-- Models: pick the provider + model AI features run on. Optionally
         give a task (charts, dashboards, schedules, settings) its own model. -->
    <div class="card mb-3">
      <button
        type="button"
        class="card-header card-toggle"
        :aria-expanded="isOpen('card-models')"
        data-testid="ai-card-toggle-card-models"
        @click="toggleGroup('card-models')"
      >
        <i
          class="fa-solid card-toggle__caret"
          :class="isOpen('card-models') ? 'fa-chevron-down' : 'fa-chevron-right'"
        ></i>
        <h3 class="card-title">Models</h3>
      </button>
      <div v-show="isOpen('card-models')" class="card-content">
        <AiPolicyNote
          v-if="!aiSettings.hasConfiguredProvider && setBy"
          :set-by="setBy"
          :note="aiSettings.policy?.note ?? null"
        >
          <button type="button" class="btn btn-secondary" @click="emit('navigate', 'providers')">
            Open Providers
          </button>
        </AiPolicyNote>
        <div v-else-if="!aiSettings.hasConfiguredProvider" class="info-box">
          <i class="fa-solid fa-circle-info"></i>
          <div class="info-body">
            <p><strong>No provider configured yet</strong></p>
            <p>
              Add a key under
              <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                Providers
              </button>
              or set up
              <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                On-device AI</button
              >, then pick the model here.
            </p>
          </div>
        </div>

        <template v-else>
          <span class="option-group__label">Main model</span>
          <p class="hint-text models-intro">
            Used by the assistant and every task below without its own model.
          </p>

          <div class="model-row">
            <div class="model-field">
              <label class="model-field__label" for="ai-main-provider"> Provider </label>
              <el-select
                id="ai-main-provider"
                size="default"
                popper-class="model-select-dropdown"
                :model-value="aiSettings.selectedProvider ?? ''"
                @change="onMainProviderChange"
              >
                <el-option
                  v-for="opt in providerOptions"
                  :key="opt.value"
                  :value="opt.value"
                  :label="opt.label"
                  :disabled="opt.disabled"
                />
              </el-select>
              <template v-if="setBy">
                <p
                  v-if="mainAnswer.provider !== aiSettings.selectedProvider"
                  class="model-field__sub model-field__sub--warn"
                >
                  <i class="fa-solid fa-triangle-exclamation"></i>
                  {{ providerLabel(aiSettings.selectedProvider ?? "") }} does not answer on this
                  server. {{ providerLabel(mainAnswer.provider ?? "") }} answers instead.
                </p>
              </template>
              <p
                v-else-if="mainProviderUnconfigured"
                class="model-field__sub model-field__sub--warn"
              >
                <i class="fa-solid fa-triangle-exclamation"></i>
                {{ providerLabel(aiSettings.selectedProvider ?? "") }} has no API key, so calls
                fail.
                <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                  Add one under Providers
                </button>
                or pick another.
              </p>
              <p v-else class="model-field__sub">
                Greyed-out providers need a key.
                <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                  Add a provider
                </button>
              </p>
            </div>
            <div class="model-field">
              <label class="model-field__label" for="ai-main-model">Model</label>
              <!-- Local runs a single loaded model — show it read-only and point
                   to the On-device tab rather than offer a duplicate picker. -->
              <div v-if="isLocalComplex" id="ai-main-model" class="model-static">
                <i class="fa-solid fa-microchip"></i>
                <span>{{ localActiveModelName }}</span>
              </div>
              <el-select
                v-else
                id="ai-main-model"
                size="default"
                popper-class="model-select-dropdown"
                :model-value="aiSettings.selectedModel ?? ''"
                @change="onMainModelChange"
              >
                <el-option value="" label="Provider default" />
                <el-option v-for="m in mainModels" :key="m" :value="m" :label="m" />
              </el-select>
            </div>
          </div>
          <span class="option-group__label option-group__label--spaced">Models per task</span>
          <p class="hint-text models-intro">Pick a provider to give a task its own model.</p>

          <div class="task-table" role="table" aria-label="Models per task">
            <div class="task-row task-row--head" role="row">
              <span role="columnheader">Task</span>
              <span role="columnheader">Provider</span>
              <span role="columnheader">Model</span>
            </div>
            <template v-for="group in TASK_GROUPS" :key="group.key">
              <div class="task-group" role="row">
                <button
                  type="button"
                  class="task-group__toggle"
                  role="cell"
                  :aria-expanded="isOpen(group.key)"
                  :data-testid="`ai-task-group-${group.key}`"
                  @click="toggleGroup(group.key)"
                >
                  <i
                    class="fa-solid task-group__caret"
                    :class="isOpen(group.key) ? 'fa-chevron-down' : 'fa-chevron-right'"
                  ></i>
                  <span>{{ group.name }}</span>
                  <span v-if="!isOpen(group.key)" class="task-group__summary">
                    {{ groupSummary(group) }}
                  </span>
                </button>
              </div>
              <div
                v-for="task in group.tasks"
                v-show="isOpen(group.key)"
                :key="task.surface"
                class="task-row"
                role="row"
                :data-testid="`ai-task-row-${task.surface}`"
              >
                <div class="task-name" role="cell">
                  <span class="task-name__label">{{ task.label }}</span>
                  <span class="task-name__hint">{{ task.hint }}</span>
                </div>
                <div class="model-field" role="cell">
                  <el-select
                    :id="`ai-task-provider-${task.surface}`"
                    size="default"
                    placeholder="Same as main"
                    popper-class="model-select-dropdown"
                    :aria-label="`${group.name}, ${task.label}: provider`"
                    :model-value="ownPick(task.surface)?.provider ?? ''"
                    @change="(value: string) => setTaskProvider(task.surface, value)"
                  >
                    <el-option value="" label="Same as main" />
                    <el-option
                      v-for="opt in providerOptionsFor(task.surface)"
                      :key="opt.value"
                      :value="opt.value"
                      :label="opt.label"
                      :disabled="opt.disabled"
                    />
                  </el-select>
                  <p
                    v-if="isUnconfigured(ownPick(task.surface)?.provider ?? null)"
                    class="model-field__sub model-field__sub--warn"
                  >
                    <i class="fa-solid fa-triangle-exclamation"></i>
                    Not set up, so this task uses the main model until it is.
                  </p>
                </div>
                <div class="model-field" role="cell">
                  <el-select
                    v-if="ownPick(task.surface)"
                    :id="`ai-task-model-${task.surface}`"
                    size="default"
                    placeholder="Provider default"
                    popper-class="model-select-dropdown"
                    :aria-label="`${group.name}, ${task.label}: model`"
                    :model-value="ownPick(task.surface)?.model ?? ''"
                    @change="(value: string) => setTaskModel(task.surface, value)"
                  >
                    <el-option value="" label="Provider default" />
                    <el-option
                      v-for="m in taskModels(task.surface)"
                      :key="m"
                      :value="m"
                      :label="m"
                    />
                  </el-select>
                  <span v-else class="task-follows">{{
                    sameAsMainText(task.surface) ?? mainModelText
                  }}</span>
                </div>
              </div>
            </template>
          </div>
        </template>
      </div>
    </div>

    <div class="card mb-3" data-testid="ai-data-sharing">
      <button
        type="button"
        class="card-header card-toggle"
        :aria-expanded="isOpen('card-data')"
        data-testid="ai-card-toggle-card-data"
        @click="toggleGroup('card-data')"
      >
        <i
          class="fa-solid card-toggle__caret"
          :class="isOpen('card-data') ? 'fa-chevron-down' : 'fa-chevron-right'"
        ></i>
        <h3 class="card-title">Data sent to the AI</h3>
      </button>
      <div v-show="isOpen('card-data')" class="card-content">
        <p class="hint-text models-intro">
          On: models also get data values (counts, statistics, sample values; emails and card
          numbers masked). Off: names and types only.
          <template v-if="localGetsValues">The on-device model gets values either way. </template>
          Approved semantic facts are always sent.
        </p>
        <div class="option-list">
          <label class="option" :class="{ 'option--disabled': !aiSettings.sendDataAllowed }">
            <input
              type="checkbox"
              name="ai-share-data"
              data-testid="ai-share-data"
              :checked="aiSettings.sendsData"
              :disabled="!aiSettings.sendDataAllowed"
              @change="aiSettings.setShareData(($event.target as HTMLInputElement).checked)"
            />
            <span class="option__body">
              <span class="option__name">Send data values</span>
              <span v-if="!aiSettings.sendDataAllowed" class="option__desc">
                {{
                  setBy
                    ? `Off on this server for every model. Set by ${setBy}.`
                    : "Off on this server, for every model: its administrator switched it off."
                }}
              </span>
            </span>
          </label>
        </div>
      </div>
    </div>

    <!-- How the assistant builds flows: Simple build's output and the agent's behaviour. -->
    <div class="card mb-3" data-testid="ai-flow-building">
      <button
        type="button"
        class="card-header card-toggle"
        :aria-expanded="isOpen('card-flows')"
        data-testid="ai-card-toggle-card-flows"
        @click="toggleGroup('card-flows')"
      >
        <i
          class="fa-solid card-toggle__caret"
          :class="isOpen('card-flows') ? 'fa-chevron-down' : 'fa-chevron-right'"
        ></i>
        <h3 class="card-title">Building flows</h3>
      </button>
      <div v-show="isOpen('card-flows')" class="card-content">
        <h4 class="block-title">Build mode</h4>
        <p class="hint-text models-intro">
          Choose how Build changes an open flow. Auto always stages changes for review.
        </p>
        <p v-if="isLocalComplex" class="agent-note">
          On-device AI uses Simple build. Select a cloud provider or Ollama for other options.
        </p>
        <div class="option-list">
          <label
            v-for="variant in AGENT_VARIANTS"
            :key="variant.value"
            class="option"
            :class="{ 'option--disabled': isLocalComplex }"
          >
            <input
              type="radio"
              name="ai-agent-surface"
              :value="variant.value"
              :checked="
                !isLocalComplex &&
                !aiSettings.simpleBuildPreferred &&
                aiSettings.selectedAgentSurface === variant.value
              "
              :disabled="isLocalComplex"
              @change="aiSettings.setSelectedAgentSurface(variant.value)"
            />
            <span class="option__body">
              <span class="option__name">{{ variant.name }}</span>
              <span class="option__desc">{{ variant.description }}</span>
            </span>
          </label>
          <label class="option">
            <input
              type="radio"
              name="ai-agent-surface"
              value="simple"
              :checked="isLocalComplex || aiSettings.simpleBuildPreferred"
              :disabled="isLocalComplex"
              @change="aiSettings.simpleBuildPreferred = true"
            />
            <span class="option__body">
              <span class="option__name">Simple build</span>
              <span class="option__desc"
                >Generate a whole flow in one reply and choose whether to add it to the
                canvas.</span
              >
            </span>
          </label>
        </div>

        <h4 class="block-title block-title--spaced">Simple build output</h4>
        <p class="hint-text models-intro">
          What the model writes for Simple build. Flowfile turns it into nodes without running it.
        </p>
        <div class="option-list">
          <label v-for="output in SIMPLE_BUILD_OUTPUTS" :key="output.value" class="option">
            <input
              type="radio"
              name="ai-simple-build-output"
              :value="output.value"
              :checked="aiSettings.simpleBuildOutput === output.value"
              @change="aiSettings.setSimpleBuildOutput(output.value)"
            />
            <span class="option__body">
              <span class="option__name">{{ output.name }}</span>
              <span class="option__desc">{{ output.description }}</span>
            </span>
          </label>
        </div>

        <span class="option-group__label option-group__label--spaced">Verification</span>
        <div class="option-list">
          <label class="option" :class="{ 'option--disabled': isLocalComplex }">
            <input
              type="checkbox"
              name="ai-agent-verify-plan"
              :checked="aiSettings.verifyPlanCompletion"
              :disabled="isLocalComplex"
              @change="onVerifyChange"
            />
            <span class="option__body">
              <span class="option__name">Verify plan completion</span>
              <span class="option__desc">
                Checks that every plan step was applied: one more model call per run. Helps when
                plans stop after step 1.
              </span>
            </span>
          </label>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed } from "vue";
import { ElOption, ElSelect } from "element-plus";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import type {
  PersistedAgentSurface,
  PersistedSimpleBuildOutput,
} from "../../stores/ai-store-persistence";
import { useSectionToggle } from "../../components/common/CollapsibleSection/useSectionToggle";
import { useTaskModels, withSelected } from "../../composables/useTaskModels";
import AiPolicyNote from "./AiPolicyNote.vue";
import { LOCAL_PROVIDER_ID } from "./localModelApi";

const emit = defineEmits<{
  (e: "navigate", tab: string): void;
}>();

const aiSettings = useAiSettingsStore();

// Who set the server's AI policy when it is not its administrator.
const setBy = computed(() => aiSettings.policy?.setBy ?? null);
const localGetsValues = computed(
  () => !setBy.value || (aiSettings.localAllowed && aiSettings.sendDataAllowed),
);
/** What the main pick comes down to: itself, or there the first provider that answers when it does not. */
const mainAnswer = computed(() =>
  setBy.value
    ? aiSettings.resolveSurface("main")
    : { provider: aiSettings.selectedProvider, model: aiSettings.selectedModel },
);

const SIMPLE_BUILD_OUTPUTS: ReadonlyArray<{
  value: PersistedSimpleBuildOutput;
  name: string;
  description: string;
}> = [
  {
    value: "code",
    name: "FlowFrame code",
    description:
      "Flowfile's Python code, shown in the chat. Faster and more reliable, most of all on small models. The default.",
  },
  {
    value: "json",
    name: "Node settings",
    description: "Each node's settings. Checked only when you add the flow to the canvas.",
  },
];

const AGENT_VARIANTS: ReadonlyArray<{
  value: PersistedAgentSurface;
  name: string;
  description: string;
}> = [
  {
    value: "agent_live",
    name: "Live",
    description:
      "Applies each step to the canvas at once, runs it and retries on failure. Nothing is staged.",
  },
  {
    value: "agent_staged",
    name: "Staged",
    description:
      "Checks each step, then stages the change for you to accept. Reliable on small models. The default.",
  },
  {
    value: "agent_complex",
    name: "Single-shot full",
    description: "Gives the model every tool at once. For large models.",
  },
];

const {
  providerLabel,
  providerOptions,
  providerOptionsFor,
  sameAsMainText,
  isUnconfigured,
  ownPick,
  taskModels,
  setTaskProvider,
  setTaskModel,
} = useTaskModels();

const mainModels = computed(() =>
  withSelected(aiSettings.modelsForProvider(aiSettings.selectedProvider), aiSettings.selectedModel),
);

// When a tier's provider is On-device AI, its model isn't a separate pick — it's
// whatever the single local server has loaded (chosen on the On-device tab).
const isLocalComplex = computed(() => aiSettings.selectedProvider === LOCAL_PROVIDER_ID);
const localActiveModelName = computed(
  () => aiSettings.localModelStatus?.modelName ?? "the on-device model",
);
const mainProviderUnconfigured = computed(() => isUnconfigured(aiSettings.selectedProvider));

const onMainProviderChange = (value: string): void => {
  if (value) aiSettings.setSelectedProvider(value);
};

const onMainModelChange = (value: string): void => {
  aiSettings.setSelectedModel(value || null);
};

interface TaskModel {
  surface: string;
  label: string;
  hint: string;
}

// Tasks that can run on their own model, by where they are used; `surface` goes to `resolveSurface`.
interface TaskGroup {
  key: string;
  name: string;
  tasks: ReadonlyArray<TaskModel>;
}

const TASK_GROUPS: ReadonlyArray<TaskGroup> = [
  {
    key: "assistant",
    name: "Assistant",
    tasks: [
      { surface: "chat", label: "Chat", hint: "Answers questions about the open flow." },
      {
        surface: "intent_classifier",
        label: "Auto: chat or agent",
        hint: "Tells a question from a change in Auto.",
      },
      {
        surface: "assistant_ask",
        label: "Questions about data",
        hint: "Answers data questions by writing and running a flow.",
      },
      {
        surface: "agent",
        label: "Agent",
        hint: "Changes the flow step by step, staged for review.",
      },
      {
        surface: "simple_build",
        label: "Simple build",
        hint: "Writes a whole flow from one request.",
      },
      {
        surface: "assistant_paste",
        label: "Paste",
        hint: "Turns pasted SQL or Python into a flow.",
      },
      {
        surface: "assistant_fix",
        label: "Failed runs",
        hint: "Explains a failed run and stages a fix.",
      },
    ],
  },
  {
    key: "flows",
    name: "Flows",
    tasks: [
      {
        surface: "settings_autocomplete",
        label: "Node settings",
        hint: "Suggestions in a node's settings.",
      },
      { surface: "cron", label: "Schedules", hint: "Turns a schedule in words into cron." },
      {
        surface: "explain",
        label: "Node actions",
        hint: "Explains a node, rewrites its code or writes its description.",
      },
      { surface: "docgen", label: "Documentation", hint: "Writes a flow's documentation." },
      {
        surface: "flow_description",
        label: "Flow descriptions",
        hint: "Drafts a flow's description from its steps.",
      },
      { surface: "lineage", label: "Lineage", hint: "Answers questions about a flow's runs." },
      { surface: "ghost_node", label: "Next node", hint: "Suggests the next node." },
      {
        surface: "cmd_k",
        label: "Quick command",
        hint: "Stages a short instruction on the canvas.",
      },
      {
        surface: "node_code",
        label: "Code",
        hint: "Writes, fixes and explains the code in steps and notebooks.",
      },
    ],
  },
  {
    key: "semantic",
    name: "Semantic models",
    tasks: [
      {
        surface: "semantic_ask",
        label: "Questions",
        hint: "Answers by picking an approved metric.",
      },
      {
        surface: "semantic_suggest",
        label: "Suggestions",
        hint: "Writes descriptions and proposes metrics, joins and column roles.",
      },
    ],
  },
  {
    key: "dashboards",
    name: "Dashboards",
    tasks: [
      { surface: "chart", label: "Charts", hint: "Builds a chart from a description." },
      {
        surface: "dashboard",
        label: "Dashboard pages",
        hint: "Plans and writes a page; the Charts model builds its charts.",
      },
    ],
  },
];

// Open or folded per card and per task group, remembered in this browser.
const SECTION_KEYS = ["card-models", "card-data", "card-flows", ...TASK_GROUPS.map((g) => g.key)];
const groupToggles = new Map(
  SECTION_KEYS.map((key) => [key, useSectionToggle(`ai-assistant.${key}`, true)]),
);
const isOpen = (key: string): boolean => groupToggles.get(key)?.open.value ?? true;
const toggleGroup = (key: string): void => groupToggles.get(key)?.toggle();

/** A folded group in a few words: how many of its tasks have a model of their own. */
const groupSummary = (group: TaskGroup): string => {
  const own = group.tasks.filter((t) => ownPick(t.surface)).length;
  if (own === 0) return "Same as main";
  return own === group.tasks.length ? "Own models" : `${own} of ${group.tasks.length} on own model`;
};

/** What a task on "Same as main" runs on, shown in its Model column. */
const mainModelText = computed(() => {
  const provider = providerLabel(mainAnswer.value.provider ?? "");
  const model =
    mainAnswer.value.provider === LOCAL_PROVIDER_ID
      ? localActiveModelName.value
      : mainAnswer.value.model;
  return model ? `${provider} · ${model}` : provider;
});

const onVerifyChange = (event: Event): void => {
  aiSettings.setVerifyPlanCompletion((event.target as HTMLInputElement).checked);
};
</script>

<style scoped>
.models-intro {
  margin-top: 0;
  margin-bottom: var(--spacing-4);
}

.model-row {
  display: flex;
  gap: var(--spacing-4);
  flex-wrap: wrap;
}

.card-toggle {
  display: flex;
  align-items: center;
  justify-content: flex-start;
  gap: var(--spacing-2);
  width: 100%;
  border-top: none;
  border-left: none;
  border-right: none;
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.card-toggle .card-title {
  margin: 0;
}

.card-toggle[aria-expanded="false"] {
  border-bottom: none;
}

.card-toggle__caret {
  width: 12px;
  font-size: 11px;
  color: var(--color-text-tertiary);
}

.block-title {
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.block-title--spaced {
  margin-top: var(--spacing-5);
  padding-top: var(--spacing-5);
  border-top: 1px solid var(--color-border-light);
}

.task-table {
  display: flex;
  flex-direction: column;
}

.task-row {
  display: grid;
  grid-template-columns: minmax(200px, 1.3fr) minmax(160px, 1fr) minmax(160px, 1fr);
  gap: var(--spacing-4);
  align-items: start;
  padding: var(--spacing-2) 0;
}

.task-row .model-field {
  max-width: none;
  min-width: 0;
}

.task-row--head {
  padding-bottom: var(--spacing-1);
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.task-group {
  margin-top: var(--spacing-3);
  padding-top: var(--spacing-1);
  border-top: 1px solid var(--color-border-light);
}

.task-group__toggle {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  padding: var(--spacing-2) 0;
  border: none;
  background: transparent;
  cursor: pointer;
  text-align: left;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.task-group__toggle:hover .task-group__caret {
  color: var(--color-text-primary);
}

.task-group__caret {
  width: 12px;
  font-size: 10px;
  color: var(--color-text-tertiary);
}

.task-group__summary {
  margin-left: auto;
  font-size: var(--font-size-xs);
  font-weight: normal;
  color: var(--color-text-tertiary);
}

.task-name {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding-top: var(--spacing-1);
}

.task-name__label {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.task-name__hint {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.task-follows {
  display: flex;
  align-items: center;
  min-height: 32px;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}

@media (max-width: 720px) {
  .task-row {
    grid-template-columns: 1fr;
    gap: var(--spacing-2);
  }

  .task-row--head {
    display: none;
  }
}

.model-field {
  display: flex;
  flex-direction: column;
  flex: 1 1 240px;
  min-width: 180px;
  max-width: 340px;
}

.model-field__label {
  margin-bottom: var(--spacing-2);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

/* Theme Element Plus's select trigger to the app tokens (it ignores plain
   class styles): a soft filled control that lifts to a teal focus ring. */
.model-field :deep(.el-select__wrapper) {
  background-color: var(--color-background-secondary);
  border-radius: var(--border-radius-md);
  box-shadow: inset 0 0 0 1px var(--color-border-primary);
  transition:
    box-shadow 0.15s ease,
    background-color 0.15s ease;
}

.model-field :deep(.el-select__wrapper:hover) {
  background-color: var(--color-background-primary);
  box-shadow: inset 0 0 0 1px var(--color-border-secondary);
}

.model-field :deep(.el-select__wrapper.is-focused) {
  background-color: var(--color-background-primary);
  box-shadow:
    inset 0 0 0 1px var(--color-accent),
    0 0 0 3px var(--color-accent-subtle);
}

.model-field :deep(.el-select__placeholder:not(.is-transparent)) {
  color: var(--color-text-primary);
  font-weight: 300;
}

.model-field :deep(.el-select__caret) {
  color: var(--color-text-tertiary);
}

/* Read-only model value shown when a tier's provider is On-device AI. Mirrors
   the select trigger's shape so the row stays aligned with cloud tiers. */
.model-static {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  min-height: 32px;
  padding: var(--spacing-2) var(--spacing-3);
  background-color: var(--color-background-secondary);
  border-radius: var(--border-radius-md);
  box-shadow: inset 0 0 0 1px var(--color-border-primary);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.model-static i {
  color: var(--color-accent);
}

.model-field__sub {
  margin: var(--spacing-1) 0 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.model-field__sub--warn {
  color: var(--color-warning, #ca8a04);
}

.model-field__sub--warn i {
  margin-right: 2px;
}

.agent-note {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
  margin: 0 0 var(--spacing-4);
  padding: var(--spacing-2) var(--spacing-3);
  border-radius: var(--border-radius-md);
  background-color: var(--color-background-muted);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.agent-note i {
  color: var(--color-accent);
  margin-top: 2px;
}

.option-group__label {
  display: block;
  margin-bottom: var(--spacing-2);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--color-text-tertiary);
}

.option-group__label--spaced {
  margin-top: var(--spacing-4);
  padding-top: var(--spacing-4);
  border-top: 1px solid var(--color-border-light);
}

.option-list {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.option {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
  padding: var(--spacing-3) var(--spacing-4);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background-color: var(--color-background-primary);
  cursor: pointer;
  transition: border-color var(--transition-fast);
}

.option:hover {
  border-color: var(--color-border-secondary);
}

.option:has(input:checked) {
  border-color: var(--color-accent);
  background-color: var(--color-accent-subtle);
}

/* Inert while On-device AI is the provider: visible, but clearly not in play. */
.option--disabled,
.option--disabled:hover {
  opacity: 0.5;
  cursor: not-allowed;
  border-color: var(--color-border-light);
}

.option--disabled:has(input:checked) {
  background-color: var(--color-background-secondary);
  border-color: var(--color-border-light);
}

.option--disabled input {
  cursor: not-allowed;
}

.option input {
  flex-shrink: 0;
  margin-top: 3px;
  cursor: pointer;
}

.option__body {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}

.option__name {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.option__desc {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  line-height: 1.45;
}
</style>
