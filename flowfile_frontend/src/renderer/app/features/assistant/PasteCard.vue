<script setup lang="ts">
// The dock's "Paste SQL or Python": a pasted query or script rewritten as a flow and staged for review in the diff
// preview below, on the open flow or a new one, with what did not become a node of its own listed, and Right or
// Not right.
import { computed, ref } from "vue";
import { useRoute, useRouter } from "vue-router";
import type { Verdict } from "../../api/assistant.api";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantPasteStore } from "../../stores/assistant-paste-store";
import { useFlowStore } from "../../stores/flow-store";

const emit = defineEmits<{ (e: "staged"): void }>();

const route = useRoute();
const router = useRouter();
const aiStore = useAiStore();
const agentStore = useAiAgentStore();
const flowStore = useFlowStore();
const pasteStore = useAssistantPasteStore();

const expanded = ref(false);
// The input folds away once a change is staged, so the change below has room; the outcome stays.
const composing = ref(true);
const target = ref<"open" | "new">("open");

const onFlow = computed(() => route.name === "designer" && flowStore.flowId > 0);
const working = computed(() => pasteStore.phase === "working");
const busy = computed(
  () => working.value || agentStore.status === "running" || aiStore.isStreaming,
);
const canStart = computed(
  () => pasteStore.text.trim().length > 0 && aiStore.hasConfiguredProvider && !busy.value,
);
const verdict = computed(() => pasteStore.task?.verdict?.verdict ?? null);

const doneText = computed(() => {
  const task = pasteStore.task;
  if (!task) return "";
  if (!pasteStore.staged) return task.message ?? "Nothing could be staged from this paste.";
  return `${task.message ?? "Staged for review."} Accept or reject it in the Assistant below.`;
});

const start = async (): Promise<void> => {
  if (!canStart.value) return;
  const flowId = onFlow.value && target.value === "open" ? flowStore.flowId : null;
  const stagedOn = await pasteStore.paste(flowId);
  if (stagedOn === null) return;
  composing.value = false;
  if (stagedOn !== flowStore.flowId || route.name !== "designer") {
    flowStore.setFlowId(stagedOn);
    await router.push({ name: "designer" });
  }
  emit("staged");
};

const judge = (value: Verdict): void => {
  void pasteStore.judge(value);
};
</script>

<template>
  <section v-if="!aiStore.aiDisabled" class="paste-card" data-testid="paste-card">
    <button
      v-if="!expanded"
      type="button"
      class="paste-card__open"
      data-testid="paste-open"
      @click="expanded = true"
    >
      <span class="material-icons" aria-hidden="true">content_paste</span>
      Paste SQL or Python
    </button>
    <template v-else>
      <div class="paste-card__head">
        <span class="paste-card__title">Paste SQL or Python</span>
        <button
          type="button"
          class="paste-card__fold"
          aria-label="Fold the paste box"
          data-testid="paste-fold"
          @click="expanded = false"
        >
          <span class="material-icons" aria-hidden="true">expand_less</span>
        </button>
      </div>
      <template v-if="composing">
        <textarea
          v-model="pasteStore.text"
          class="paste-card__text"
          rows="6"
          spellcheck="false"
          placeholder="A SQL query, or a Polars or pandas script"
          aria-label="The query or script to turn into a flow"
          data-testid="paste-text"
          :disabled="working"
        ></textarea>
        <div
          v-if="onFlow"
          class="paste-card__target"
          role="radiogroup"
          aria-label="Where to stage it"
        >
          <label>
            <input v-model="target" type="radio" value="open" :disabled="working" />
            Add to this flow
          </label>
          <label>
            <input v-model="target" type="radio" value="new" :disabled="working" />
            New flow
          </label>
        </div>
        <p v-else class="paste-card__hint">It opens as a new flow in the Designer.</p>
        <button
          type="button"
          class="paste-card__start"
          data-testid="paste-start"
          :disabled="!canStart"
          @click="start"
        >
          <span class="material-icons" aria-hidden="true">account_tree</span>
          Make a flow
        </button>
        <p v-if="!aiStore.hasConfiguredProvider" class="paste-card__hint">
          Set up a provider in Settings → AI to use this.
        </p>
      </template>
      <button
        v-else
        type="button"
        class="paste-card__show"
        data-testid="paste-show"
        @click="composing = true"
      >
        Show the paste
      </button>
      <p v-if="working" class="paste-card__status" data-testid="paste-status">
        Rewriting the paste as a flow…
      </p>
      <template v-else-if="pasteStore.phase === 'done' && pasteStore.task">
        <p class="paste-card__status" data-testid="paste-status">{{ doneText }}</p>
        <p v-if="!pasteStore.staged && pasteStore.task.detail" class="paste-card__hint">
          {{ pasteStore.task.detail }}
        </p>
        <p v-if="!pasteStore.staged && pasteStore.task.next_step" class="paste-card__hint">
          {{ pasteStore.task.next_step }}
        </p>
        <div
          v-if="pasteStore.notTranslated.length > 0"
          class="paste-card__list"
          data-testid="paste-not-translated"
        >
          <p class="paste-card__hint">Not turned into nodes of their own:</p>
          <ul>
            <li v-for="(line, index) in pasteStore.notTranslated" :key="index">{{ line }}</li>
          </ul>
        </div>
        <div class="paste-card__verdict">
          <span>{{ verdict ? "Thanks, kept." : "Was this right?" }}</span>
          <button
            type="button"
            class="paste-card__thumb"
            :class="{ 'is-on': verdict === 'right' }"
            aria-label="Right"
            title="Right"
            :aria-pressed="verdict === 'right'"
            data-testid="paste-right"
            @click="judge('right')"
          >
            <span class="material-icons" aria-hidden="true">thumb_up</span>
          </button>
          <button
            type="button"
            class="paste-card__thumb"
            :class="{ 'is-on': verdict === 'not_right' }"
            aria-label="Not right"
            title="Not right"
            :aria-pressed="verdict === 'not_right'"
            data-testid="paste-not-right"
            @click="judge('not_right')"
          >
            <span class="material-icons" aria-hidden="true">thumb_down</span>
          </button>
        </div>
      </template>
      <p v-if="pasteStore.error" class="paste-card__error" data-testid="paste-error">
        {{ pasteStore.error }}
      </p>
    </template>
  </section>
</template>

<style scoped>
.paste-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  margin: var(--spacing-2) var(--spacing-3);
  padding: var(--spacing-2) var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
}

.paste-card__open,
.paste-card__start {
  display: inline-flex;
  align-items: center;
  align-self: flex-start;
  gap: var(--spacing-1);
  padding: 2px var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.paste-card__open .material-icons,
.paste-card__start .material-icons {
  font-size: 16px;
  color: var(--color-accent);
}

.paste-card__open:hover,
.paste-card__open:focus-visible,
.paste-card__start:hover:not(:disabled),
.paste-card__start:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.paste-card__start:disabled {
  cursor: default;
  opacity: 0.6;
}

.paste-card__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.paste-card__title {
  font-weight: var(--font-weight-semibold);
}

.paste-card__fold {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 24px;
  height: 24px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
}

.paste-card__fold:hover,
.paste-card__fold:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.paste-card__text {
  width: 100%;
  min-height: 96px;
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-family: var(--font-family-mono, monospace);
  font-size: var(--font-size-xs);
  resize: vertical;
}

.paste-card__show {
  align-self: flex-start;
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-accent);
  font: inherit;
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.paste-card__target {
  display: flex;
  gap: var(--spacing-3);
  font-size: var(--font-size-xs);
}

.paste-card__target label {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
}

.paste-card__status,
.paste-card__hint {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.paste-card__list ul {
  margin: 2px 0 0;
  padding-left: var(--spacing-4);
  font-size: var(--font-size-xs);
}

.paste-card__error {
  margin: 0;
  color: var(--color-danger);
  font-size: var(--font-size-xs);
}

.paste-card__verdict {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.paste-card__thumb {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
}

.paste-card__thumb .material-icons {
  font-size: 16px;
}

.paste-card__thumb:hover,
.paste-card__thumb:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.paste-card__thumb.is-on {
  border-color: var(--color-border-primary);
  color: var(--color-accent);
}
</style>
