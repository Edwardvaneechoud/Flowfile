<script setup lang="ts">
// The dock's "Paste SQL or Python": a pasted query or script rewritten as a flow and staged for review in the diff
// preview below, on the open flow or a new one, with what did not become a node of its own listed, and Right or
// Not right.
import { computed, ref } from "vue";
import { useRoute, useRouter } from "vue-router";
import type { Verdict } from "../../api/assistant.api";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantPasteStore } from "../../stores/assistant-paste-store";
import { useFlowStore } from "../../stores/flow-store";
import VerdictThumbs from "./VerdictThumbs.vue";

const emit = defineEmits<{ (e: "staged"): void }>();

const route = useRoute();
const router = useRouter();
const aiStore = useAiStore();
const settings = useAiSettingsStore();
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
  () => pasteStore.text.trim().length > 0 && settings.hasConfiguredProvider && !busy.value,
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
  <section v-if="!settings.aiDisabled" class="assistant-card" data-testid="paste-card">
    <button
      v-if="!expanded"
      type="button"
      class="btn btn-sm btn-secondary assistant-action"
      data-testid="paste-open"
      @click="expanded = true"
    >
      <span class="material-icons" aria-hidden="true">content_paste</span>
      Paste SQL or Python
    </button>
    <template v-else>
      <div class="assistant-card__head">
        <span class="paste-card__title">Paste SQL or Python</span>
        <button
          type="button"
          class="btn btn-ghost btn-icon btn-sm"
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
        <p v-else class="assistant-status">It opens as a new flow in the Designer.</p>
        <button
          type="button"
          class="btn btn-sm btn-secondary assistant-action"
          data-testid="paste-start"
          :disabled="!canStart"
          @click="start"
        >
          <span class="material-icons" aria-hidden="true">account_tree</span>
          Make a flow
        </button>
      </template>
      <button
        v-else
        type="button"
        class="assistant-link assistant-action"
        data-testid="paste-show"
        @click="composing = true"
      >
        Show the paste
      </button>
      <p v-if="working" class="assistant-status" data-testid="paste-status">
        Rewriting the paste as a flow…
      </p>
      <template v-else-if="pasteStore.phase === 'done' && pasteStore.task">
        <p class="assistant-status" data-testid="paste-status">{{ doneText }}</p>
        <p v-if="!pasteStore.staged && pasteStore.task.detail" class="assistant-status">
          {{ pasteStore.task.detail }}
        </p>
        <p v-if="!pasteStore.staged && pasteStore.task.next_step" class="assistant-status">
          {{ pasteStore.task.next_step }}
        </p>
        <div
          v-if="pasteStore.notTranslated.length > 0"
          class="paste-card__list"
          data-testid="paste-not-translated"
        >
          <p class="assistant-status">Not turned into nodes of their own:</p>
          <ul>
            <li v-for="(line, index) in pasteStore.notTranslated" :key="index">{{ line }}</li>
          </ul>
        </div>
        <div class="assistant-verdict">
          <span>{{ verdict ? "Thanks, kept." : "Was this right?" }}</span>
          <VerdictThumbs :verdict="verdict" testid="paste" @judge="judge" />
        </div>
      </template>
      <p v-if="pasteStore.error" class="assistant-error" data-testid="paste-error">
        {{ pasteStore.error }}
      </p>
    </template>
  </section>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.paste-card__title {
  font-weight: var(--font-weight-semibold);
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

.paste-card__list ul {
  margin: 2px 0 0;
  padding-left: var(--spacing-4);
  font-size: var(--font-size-xs);
}
</style>
