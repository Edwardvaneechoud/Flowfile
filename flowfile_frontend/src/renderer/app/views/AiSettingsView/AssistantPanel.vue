<template>
  <div>
    <div class="mb-3">
      <h2 class="page-title">Assistant</h2>
      <p class="page-description">
        Which models Flowfile's AI features run on, and how the agent applies changes to your flow.
        These settings apply everywhere: the assistant, next-node suggestions, schedule text and
        code generation.
      </p>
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
        <div v-if="!aiSettings.hasConfiguredProvider" class="info-box">
          <i class="fa-solid fa-circle-info"></i>
          <div class="info-body">
            <p><strong>No provider configured yet</strong></p>
            <p>
              Add an API key under
              <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                Providers</button
              >, or set up
              <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                On-device AI</button
              >, then choose the model here.
            </p>
          </div>
        </div>

        <template v-else>
          <span class="option-group__label">Main model</span>
          <p class="hint-text models-intro">
            Used by the assistant on the canvas and by every task below that has no model of its
            own. The assistant's model switcher changes this same selection.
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
              <p v-if="mainProviderUnconfigured" class="model-field__sub model-field__sub--warn">
                <i class="fa-solid fa-triangle-exclamation"></i>
                {{ providerLabel(aiSettings.selectedProvider ?? "") }} has no API key, so AI calls
                will fail.
                <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
                  Add one under Providers
                </button>
                or pick another provider.
              </p>
              <p v-else class="model-field__sub">
                Greyed-out providers need a key first.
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
          <p class="hint-text models-intro">
            A task on "Same as main" follows the main model. Give it a provider to use another.
          </p>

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
                      v-for="opt in providerOptions"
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
                    This provider has no API key, so these calls will fail.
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
                  <span v-else class="task-follows">{{ mainModelText }}</span>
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
          This applies to every AI place in Flowfile. The AI always gets names: tables, columns and
          their types, plus your prompt. With this on it also gets data values: row counts, summary
          statistics and some of the values, masked for emails and card numbers. With it off, only
          the on-device model gets your data's values, because it runs on this computer and nothing
          leaves it; no other model does.
        </p>
        <p class="hint-text models-intro">
          What people approved in the semantic model, such as descriptions, instructions and metric
          definitions, is always sent, because the assistant needs it to answer.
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
              <span class="option__desc">
                {{
                  aiSettings.sendDataAllowed
                    ? "Saved on this computer."
                    : "Turned off on this server (FLOWFILE_AI_SEND_DATA)."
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
        <h4 class="block-title">Simple build</h4>
        <p class="hint-text models-intro">
          What the model writes when the assistant's Simple build generates a flow from one message.
          Flowfile turns either form into nodes for you to add to the canvas; nothing the model
          writes is executed.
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

        <!-- Agent behaviour. Used whenever Send dispatches an agent run (Auto-agent
             or Agent mode), including auto-promotion from chat. -->
        <h4 class="block-title block-title--spaced">Agent</h4>
        <p class="hint-text models-intro">
          How the agent plans and executes changes when a message runs as an agent (Auto-agent or
          Agent mode in the assistant).
        </p>
        <!-- The agent can't run on the local model at all (no tool calling), so
             its controls are greyed out rather than pretending to apply. -->
        <p v-if="isLocalComplex" class="agent-note">
          <i class="fa-solid fa-circle-info"></i>
          Not available with On-device AI. The Agent builds step by step through tool calls, which
          this small model doesn't support, so the chat offers only Chat and Simple build. The
          options below are greyed out until a cloud provider or Ollama is the provider above.
        </p>

        <span class="option-group__label">Agent variant</span>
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
              :checked="aiSettings.selectedAgentSurface === variant.value"
              :disabled="isLocalComplex"
              @change="aiSettings.setSelectedAgentSurface(variant.value)"
            />
            <span class="option__body">
              <span class="option__name">{{ variant.name }}</span>
              <span class="option__desc">{{ variant.description }}</span>
            </span>
          </label>
        </div>

        <!-- Verify completion is an orthogonal post-run check, not a fourth
             variant — hence its own group. -->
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
                After the agent finishes, double-check that every plan step was applied. Adds one
                LLM round per agent run. Useful when multi-step plans (e.g. add a node mid-flow plus
                the rewires) sometimes terminate after step 1.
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
import { LOCAL_PROVIDER_ID } from "./localModelApi";

const emit = defineEmits<{
  (e: "navigate", tab: string): void;
}>();

const aiSettings = useAiSettingsStore();

const SIMPLE_BUILD_OUTPUTS: ReadonlyArray<{
  value: PersistedSimpleBuildOutput;
  name: string;
  description: string;
}> = [
  {
    value: "code",
    name: "FlowFrame code",
    description:
      "The model writes the flow as Flowfile's Python dialect (the same code the Notebook pane shows) and Flowfile reads it into nodes without running it. The code shows in the chat bubble. Faster and more reliable, especially on small and on-device models. The default.",
  },
  {
    value: "json",
    name: "Node settings",
    description:
      "The model writes each node's settings directly, as in earlier releases. Nothing is validated until you add the flow to the canvas.",
  },
];

const AGENT_VARIANTS: ReadonlyArray<{
  value: PersistedAgentSurface;
  name: string;
  description: string;
}> = [
  {
    value: "agent_live",
    name: "Live (REPL)",
    description:
      "Applies each step live to the canvas, runs the affected subgraph, retries on failure. Every step commits immediately, no staged diff.",
  },
  {
    value: "agent_staged",
    name: "Staged",
    description:
      "Multi-stage planner. Reviews each step before staging a diff for you to accept. Reliable on small / local models. The default.",
  },
  {
    value: "agent_complex",
    name: "Single-shot full",
    description:
      "Exposes the entire tool catalog at once. Best for large models that handle complex prompts well.",
  },
];

const {
  providerLabel,
  providerOptions,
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
        hint: "Decides whether a message sent in Auto-agent is a question or a change to build.",
      },
      {
        surface: "assistant_ask",
        label: "Questions about data",
        hint: "Answers a question about a table or file by writing and running a flow.",
      },
      {
        surface: "agent",
        label: "Agent",
        hint: "Builds or changes the flow step by step, staged for you to accept.",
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
        hint: "Explains why a run failed, and the dock's card stages a fix.",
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
        hint: "Suggestions inside a node's settings, such as join keys.",
      },
      { surface: "cron", label: "Schedules", hint: "Turns a schedule in words into cron." },
      {
        surface: "explain",
        label: "Node actions",
        hint: "Explains a node, rewrites its code or writes its description.",
      },
      { surface: "docgen", label: "Documentation", hint: "Writes a flow's documentation." },
      { surface: "lineage", label: "Lineage", hint: "Answers questions about a flow's runs." },
      { surface: "ghost_node", label: "Next node", hint: "Suggests the node to add after one." },
      {
        surface: "cmd_k",
        label: "Quick command",
        hint: "Stages a short instruction on the canvas.",
      },
      {
        surface: "node_code",
        label: "Code from words",
        hint: "Writes a Polars Code, SQL or Python Script node's code.",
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
        hint: "Answers a question about your data by picking an approved metric.",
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
        hint: "Plans and writes a page; each chart on it is built by the Charts model.",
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
  const provider = providerLabel(aiSettings.selectedProvider ?? "");
  const model = isLocalComplex.value ? localActiveModelName.value : aiSettings.selectedModel;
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
