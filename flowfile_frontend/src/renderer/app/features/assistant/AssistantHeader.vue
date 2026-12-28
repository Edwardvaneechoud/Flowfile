<script setup lang="ts">
/** Pop-ups anchor to the host, the nearest positioned ancestor, so a clipping panel keeps them. */
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { ElMessageBox } from "element-plus";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import type { AiSettingsTabKey } from "../../views/AiSettingsView/aiSettingsTabs";
import { LOCAL_PROVIDER_ID, LOCAL_PROVIDER_LABEL } from "../../views/AiSettingsView/localModelApi";
import { useAssistantModes } from "../ai/assistantModes";
import { assistantHost } from "./host";

defineSlots<{ actions?(): unknown }>();

const host = assistantHost();
const aiStore = useAiStore();
const aiSettings = useAiSettingsStore();
const agentStore = useAiAgentStore();
const { isLocalSelected, modes } = useAssistantModes();

// Info and Model never show together; a click outside or Esc closes either.
const infoOpen = ref(false);
const infoAnchorRef = ref<HTMLElement | null>(null);
const settingsOpen = ref(false);
const settingsAnchorRef = ref<HTMLElement | null>(null);

const isDisabledByFlag = computed(() => aiSettings.aiDisabled);
const isAgentRunning = computed(
  () => agentStore.status === "running" || agentStore.status === "paused_drift",
);
const busy = computed(() => aiStore.isStreaming || isAgentRunning.value);
const hasConversation = computed(() => aiStore.messages.length > 0 || agentStore.events.length > 0);

// The wire id stays "local"; people see "On-device AI".
const providerLabel = (id: string): string =>
  id === LOCAL_PROVIDER_ID ? LOCAL_PROVIDER_LABEL : id;
const availableModels = computed<string[]>(() =>
  aiSettings.modelsForProvider(aiSettings.selectedProvider),
);
const showModelPicker = computed(() => availableModels.value.length >= 1);

const isMacPlatform =
  typeof navigator !== "undefined" && /Mac|iPhone|iPad|iPod/.test(navigator.platform);
const modKeyLabel = isMacPlatform ? "⌘" : "Ctrl";

const toggleInfo = (): void => {
  infoOpen.value = !infoOpen.value;
  if (infoOpen.value) settingsOpen.value = false;
};

const toggleSettings = (): void => {
  settingsOpen.value = !settingsOpen.value;
  if (settingsOpen.value) infoOpen.value = false;
};

const handleDocumentClick = (event: MouseEvent): void => {
  const target = event.target as Node | null;
  if (target === null) return;
  if (settingsOpen.value && !settingsAnchorRef.value?.contains(target)) settingsOpen.value = false;
  if (infoOpen.value && !infoAnchorRef.value?.contains(target)) infoOpen.value = false;
};

const handleDocumentKeydown = (event: KeyboardEvent): void => {
  if (event.key !== "Escape") return;
  settingsOpen.value = false;
  infoOpen.value = false;
};

onMounted(() => {
  document.addEventListener("click", handleDocumentClick);
  document.addEventListener("keydown", handleDocumentKeydown);
});

onBeforeUnmount(() => {
  document.removeEventListener("click", handleDocumentClick);
  document.removeEventListener("keydown", handleDocumentKeydown);
});

const handleProviderChange = (event: Event): void => {
  aiSettings.setSelectedProvider((event.target as HTMLSelectElement).value);
};

const handleModelChange = (event: Event): void => {
  aiSettings.setSelectedModel((event.target as HTMLSelectElement).value || null);
};

// The popover closes first, so it does not flash open during the route change.
const openAiSettings = (tab: AiSettingsTabKey): void => {
  settingsOpen.value = false;
  void host.run({ type: "openAiSettings", tab });
};

// The agent's trail and kept state go too, so the conversation is empty from any page.
const startNewChat = async (): Promise<void> => {
  try {
    await ElMessageBox.confirm(
      "The messages and the files and tables added to this chat are removed. Your flows stay as they are.",
      "Start a new chat?",
      { confirmButtonText: "New chat", cancelButtonText: "Keep this chat", type: "warning" },
    );
  } catch {
    return;
  }
  // a run may have started while the question was open
  if (busy.value) return;
  aiStore.clearMessages();
  agentStore.clear();
};
</script>

<template>
  <header class="assistant-header">
    <span class="material-icons assistant-header__icon" aria-hidden="true">auto_awesome</span>
    <h2 class="assistant-header__title">Assistant</h2>
    <div class="assistant-header__tools">
      <div ref="infoAnchorRef">
        <button
          v-if="!isDisabledByFlag"
          type="button"
          class="btn btn-ghost btn-icon btn-sm assistant-header__tool"
          :class="{ 'is-open': infoOpen }"
          aria-haspopup="dialog"
          :aria-expanded="infoOpen"
          aria-label="About the AI assistant"
          title="About the AI assistant"
          @click.stop="toggleInfo"
        >
          <i class="fa-solid fa-circle-info" aria-hidden="true"></i>
        </button>
        <div
          v-if="infoOpen"
          class="assistant-header__popover assistant-header__popover--info"
          role="dialog"
          aria-label="AI assistant use cases"
        >
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">About</h4>
            <p class="assistant-header__info-paragraph">
              Ask about your data and flow, or describe a change to review.
            </p>
          </div>
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">Modes</h4>
            <ul class="assistant-header__info-list">
              <li v-for="mode in modes" :key="mode.value">
                <strong>{{ mode.label }}</strong> — {{ mode.hint }}
              </li>
            </ul>
            <p class="assistant-header__info-note">
              Choose how Build works in <strong>Settings → AI → Assistant</strong>.
            </p>
          </div>
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">On-device AI</h4>
            <p class="assistant-header__info-paragraph">
              Runs on this computer. Good for questions, explanations and simple builds. No Agent,
              and more wrong column names than a cloud model. For bigger flows, add a provider in
              <strong>Settings → AI</strong>.
            </p>
          </div>
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">Mention with @</h4>
            <ul class="assistant-header__info-list">
              <li><code>@flow</code>: the whole flow</li>
              <li><code>@name</code> or <code>@id</code>: one node</li>
            </ul>
          </div>
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">Try asking</h4>
            <ul class="assistant-header__info-list">
              <li>"Group by city, count unique customers"</li>
              <li>"Filter to the last 30 days"</li>
              <li>"Why is this filter dropping all rows?"</li>
            </ul>
          </div>
          <div class="assistant-header__info-section">
            <h4 class="assistant-header__info-heading">Tips</h4>
            <ul class="assistant-header__info-list">
              <li><kbd>↑</kbd> recalls your last prompt.</li>
              <li>
                <kbd>{{ modKeyLabel }}</kbd> + <kbd>⇧</kbd> + <kbd>M</kbd> cycles available modes.
              </li>
              <li>Your conversation stays open across pages, flows and reloads.</li>
              <li>
                <strong>New chat</strong> empties the conversation; use it when you change task.
              </li>
            </ul>
          </div>
        </div>
      </div>
      <div ref="settingsAnchorRef">
        <button
          v-if="!isDisabledByFlag"
          type="button"
          class="btn btn-ghost btn-icon btn-sm assistant-header__tool"
          :class="{ 'is-open': settingsOpen }"
          :disabled="busy"
          aria-haspopup="dialog"
          :aria-expanded="settingsOpen"
          aria-label="Model and AI settings"
          title="Model and AI settings"
          @click.stop="toggleSettings"
        >
          <i class="fa-solid fa-gear" aria-hidden="true"></i>
        </button>
        <div
          v-if="settingsOpen"
          class="assistant-header__popover assistant-header__popover--settings"
          role="dialog"
          aria-label="Model and AI settings"
        >
          <div v-if="aiSettings.providers.length > 0" class="assistant-header__settings-section">
            <label class="assistant-header__settings-label" for="ai-settings-provider">
              Provider
            </label>
            <select
              id="ai-settings-provider"
              class="assistant-header__select"
              :value="aiSettings.selectedProvider ?? ''"
              :disabled="busy"
              @change="handleProviderChange"
            >
              <option value="" disabled>Pick a provider</option>
              <option
                v-for="provider in aiSettings.providers"
                :key="provider.provider"
                :value="provider.provider"
                :disabled="provider.status === 'unconfigured' || provider.allowed === false"
              >
                {{ providerLabel(provider.provider) }}
                <template v-if="provider.allowed === false"> (not allowed here)</template>
                <template v-else-if="provider.status === 'env_fallback'"> (env)</template>
                <template v-else-if="provider.status === 'server'"> (this server's)</template>
                <template v-else-if="provider.status === 'unconfigured'">
                  (not configured)
                </template>
              </option>
            </select>
          </div>
          <div v-if="showModelPicker" class="assistant-header__settings-section">
            <label class="assistant-header__settings-label" for="ai-settings-model">Model</label>
            <select
              id="ai-settings-model"
              class="assistant-header__select"
              :value="aiSettings.selectedModel ?? ''"
              :disabled="busy"
              :title="aiSettings.selectedModel ?? 'Pick a model'"
              @change="handleModelChange"
            >
              <option v-for="model in availableModels" :key="model" :value="model">
                {{ model }}
              </option>
            </select>
            <p v-if="isLocalSelected" class="assistant-header__settings-hint">
              Best for simple tasks; a cloud provider or Ollama does more.
            </p>
          </div>
          <p class="assistant-header__settings-hint">
            Used by every AI feature without its own model.
          </p>
          <div class="assistant-header__settings-footer">
            <button
              type="button"
              class="assistant-header__settings-link"
              @click="openAiSettings('assistant')"
            >
              All AI settings
              <i class="fa-solid fa-arrow-right" aria-hidden="true"></i>
            </button>
          </div>
        </div>
      </div>
      <button
        v-if="aiSettings.hasConfiguredProvider && !isDisabledByFlag"
        type="button"
        class="btn btn-ghost btn-icon btn-sm assistant-header__tool"
        aria-label="History"
        title="History, on the AI page"
        data-testid="chat-history"
        @click="openAiSettings('history')"
      >
        <i class="fa-solid fa-clock-rotate-left" aria-hidden="true"></i>
      </button>
      <div v-if="hasConversation" class="assistant-header__new-chat-slot">
        <button
          type="button"
          class="header-btn assistant-header__new-chat"
          :disabled="busy"
          aria-label="New chat"
          title="New chat: removes this conversation"
          data-testid="chat-new"
          @click="startNewChat"
        >
          <span class="material-icons" aria-hidden="true">maps_ugc</span>
          <span class="assistant-header__new-chat-label">New chat</span>
        </button>
      </div>
    </div>
    <div class="assistant-header__actions">
      <slot name="actions" />
    </div>
  </header>
</template>

<style scoped>
/* Not positioned itself, so the pop-ups size against the host panel rather than this row. */
.assistant-header {
  display: flex;
  flex-shrink: 0;
  flex-wrap: nowrap;
  align-items: center;
  gap: var(--spacing-1);
  height: 38px;
  padding: 0 var(--spacing-2) 0 var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
  box-sizing: border-box;
}

.assistant-header__icon {
  flex-shrink: 0;
  margin-right: var(--spacing-1);
  font-size: var(--font-size-xl);
  color: var(--color-accent);
}

/* Too narrow for the whole word, the word wraps onto a hidden second line instead of showing cut. */
.assistant-header__title {
  display: flex;
  flex: 0 1000 auto;
  flex-wrap: wrap;
  align-self: center;
  min-width: 0;
  height: 1.5em;
  margin: 0 var(--spacing-1) 0 0;
  overflow: hidden;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  line-height: 1.5em;
  color: var(--color-text-primary);
  white-space: nowrap;
}

.assistant-header__title::before {
  content: "";
  height: 100%;
}

.assistant-header__tools,
.assistant-header__actions {
  display: flex;
  flex-shrink: 0;
  align-items: center;
  gap: 2px;
}

.assistant-header__actions {
  margin-left: auto;
}

/* The tools give way only once the title is gone, and all they can lose is the label of New chat. */
.assistant-header__tools {
  flex-shrink: 1;
  min-width: 0;
}

.assistant-header__tool {
  color: var(--color-text-tertiary);
}

.assistant-header__tool i {
  font-size: var(--font-size-sm);
  line-height: 1;
}

/* A slot of the labelled button's width that the panel can squeeze; squeezed, the button is its icon alone. */
.assistant-header__new-chat-slot {
  container-type: inline-size;
  flex: 0 1 auto;
  width: 8em;
  min-width: 28px;
  margin-left: var(--spacing-1);
  font-size: var(--font-size-xs);
}

.assistant-header__new-chat {
  gap: var(--spacing-1);
  height: 28px;
  min-width: 28px;
  padding: 0 var(--spacing-2);
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-xs);
  color: var(--color-accent-dark);
  background: var(--color-accent-subtle);
}

.assistant-header__new-chat:hover:not(:disabled) {
  color: var(--color-text-inverse);
  background: var(--color-accent);
}

.assistant-header__new-chat > .material-icons {
  font-size: 16px;
}

@container (max-width: 7.6em) {
  .assistant-header__new-chat {
    width: 28px;
    padding: 0;
  }

  .assistant-header__new-chat-label {
    display: none;
  }
}

.assistant-header__tool.is-open {
  border-color: var(--color-accent-purple, #667eea);
  color: var(--color-accent-purple, #667eea);
  background-color: var(--color-background-primary);
}

/* 42px is this row and a gap; the width and height stay inside the host panel. */
.assistant-header__popover {
  position: absolute;
  top: 42px;
  right: 10px;
  z-index: 50;
  max-height: calc(100% - 52px);
  overflow-y: auto;
  padding: 14px;
  border-radius: 8px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
  box-shadow: var(--shadow-md, 0 4px 12px rgba(0, 0, 0, 0.12));
  display: flex;
  flex-direction: column;
  gap: 12px;
  cursor: auto;
  user-select: text;
}

.assistant-header__popover--info {
  min-width: min(360px, calc(100% - 20px));
  max-width: min(420px, calc(100% - 20px));
}

.assistant-header__popover--settings {
  min-width: min(300px, calc(100% - 20px));
  max-width: min(360px, calc(100% - 20px));
}

.assistant-header__info-section {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.assistant-header__info-heading {
  margin: 0;
  font-size: 10px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  color: var(--color-text-tertiary, #6b7280);
}

.assistant-header__info-paragraph {
  margin: 0;
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  line-height: 1.5;
}

.assistant-header__info-note {
  margin: 4px 0 0;
  font-size: 11px;
  color: var(--color-text-tertiary, #a0aec0);
  line-height: 1.4;
  font-style: italic;
}

.assistant-header__info-list {
  margin: 0;
  padding: 0;
  list-style: none;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.assistant-header__info-list li {
  font-size: 12px;
  color: var(--color-text-secondary, #4a5568);
  line-height: 1.5;
}

.assistant-header__info-list code {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  background-color: var(--color-background-tertiary, #f1f3f5);
  color: var(--color-text-primary, #24292e);
}

.assistant-header__info-list kbd {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  padding: 1px 5px;
  border-radius: 4px;
  border: 1px solid var(--color-border-primary, #e2e8f0);
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
  box-shadow: 0 1px 0 var(--color-border-primary, #e2e8f0);
}

.assistant-header__settings-section {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.assistant-header__settings-label {
  font-size: 10px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  color: var(--color-text-tertiary, #6b7280);
}

.assistant-header__select {
  flex: 1 1 0;
  min-width: 0;
  padding: 4px 6px;
  border-radius: 4px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-size: 11px;
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
}

.assistant-header__select:disabled {
  opacity: 0.6;
  cursor: not-allowed;
}

.assistant-header__settings-hint {
  margin: 0 0 2px;
  font-size: 11px;
  color: var(--color-text-tertiary, #6b7280);
  line-height: 1.4;
}

.assistant-header__settings-footer {
  display: flex;
  flex-direction: column;
  padding-top: 4px;
  margin-top: 2px;
  border-top: 1px solid var(--color-border-primary, #e2e8f0);
}

.assistant-header__settings-link {
  display: inline-flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  padding: 8px 6px 4px;
  border: none;
  background: transparent;
  color: var(--color-accent-purple, #667eea);
  font-size: 12px;
  font-weight: 500;
  font-family: inherit;
  cursor: pointer;
  text-align: left;
  transition: color var(--transition-fast, 120ms ease);
}

.assistant-header__settings-link:hover {
  color: var(--color-accent-purple-hover, #4f5fcc);
}

.assistant-header__settings-link i {
  font-size: inherit;
  line-height: 1;
}
</style>
