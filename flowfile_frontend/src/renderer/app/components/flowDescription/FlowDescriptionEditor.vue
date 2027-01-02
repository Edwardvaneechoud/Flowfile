<template>
  <div class="flow-desc nokey" data-testid="flow-description">
    <div class="flow-desc__head">
      <slot name="heading"><h3 class="flow-desc__heading">Description</h3></slot>
      <button
        v-if="editable && !edit && description"
        ref="editButton"
        type="button"
        class="btn btn-secondary btn-sm"
        data-testid="flow-description-edit"
        @click="startEditing"
      >
        <span class="material-icons" aria-hidden="true">edit</span>
        Edit
      </button>
    </div>

    <div v-if="edit" class="flow-desc__form">
      <el-input
        ref="input"
        v-model="edit.text"
        type="textarea"
        :autosize="{ minRows: 6, maxRows: 18 }"
        :disabled="edit.saving"
        resize="none"
        class="flow-desc__input"
        aria-label="Description"
        :aria-describedby="hintId"
        data-testid="flow-description-input"
      />
      <p :id="hintId" class="flow-desc__note">
        The first paragraph is the summary shown in lists and read by the AI. Markdown works.
      </p>
      <p v-if="tooLong" class="flow-desc__error" role="alert" data-testid="flow-description-long">
        {{ DESCRIPTION_TOO_LONG }} This one has {{ length.toLocaleString("en-US") }}.
      </p>
      <p v-if="changedElsewhere" class="flow-desc__note" data-testid="flow-description-changed">
        The saved description changed while you were writing. Cancel shows the new one.
      </p>
      <div class="flow-desc__actions">
        <button
          type="button"
          class="btn btn-primary btn-sm"
          :disabled="!canApply"
          data-testid="flow-description-apply"
          @click="apply"
        >
          {{ edit.saving ? "Applying…" : "Apply" }}
        </button>
        <button
          type="button"
          class="btn btn-secondary btn-sm"
          :disabled="edit.saving"
          data-testid="flow-description-cancel"
          @click="cancel"
        >
          Cancel
        </button>
        <button
          v-if="edit.drafting"
          type="button"
          class="btn btn-ai-soft btn-sm"
          data-testid="flow-description-stop"
          @click="stop"
        >
          <span class="material-icons" aria-hidden="true">stop</span>
          Stop
        </button>
        <button
          v-else-if="offersDraft"
          type="button"
          class="btn btn-ai-soft btn-sm"
          :disabled="edit.saving"
          data-testid="flow-description-draft"
          @click="draft"
        >
          <span class="material-icons" aria-hidden="true">auto_awesome</span>
          Draft with AI
        </button>
        <button
          v-if="edit.replaced.length && !edit.drafting"
          type="button"
          class="btn btn-secondary btn-sm"
          data-testid="flow-description-put-back"
          @click="putBack"
        >
          Put my text back
        </button>
      </div>
      <div aria-live="polite">
        <AiResultFrame
          v-if="edit.drafting || edit.error"
          :state="edit.drafting ? 'waiting' : 'error'"
          :error="edit.error"
          waiting-text="Writing a draft from the flow's steps…"
        />
      </div>
    </div>

    <!-- eslint-disable vue/no-v-html -- html is renderSafeMarkdown's sanitised output -->
    <div
      v-else-if="description"
      class="flow-desc__text"
      data-testid="flow-description-text"
      v-html="html"
    ></div>
    <!-- eslint-enable vue/no-v-html -->

    <div v-else class="flow-desc__empty" data-testid="flow-description-empty">
      <p class="flow-desc__empty-title">No description yet</p>
      <template v-if="editable">
        <p class="flow-desc__note">
          Say what this flow does and which questions it answers, so people and the AI can find it.
        </p>
        <div class="flow-desc__actions">
          <button
            ref="editButton"
            type="button"
            class="btn btn-secondary btn-sm"
            data-testid="flow-description-write"
            @click="startEditing"
          >
            <span class="material-icons" aria-hidden="true">edit</span>
            Write one
          </button>
          <button
            v-if="offersDraft"
            type="button"
            class="btn btn-ai-soft btn-sm"
            data-testid="flow-description-draft"
            @click="draft"
          >
            <span class="material-icons" aria-hidden="true">auto_awesome</span>
            Draft with AI
          </button>
        </div>
      </template>
    </div>
  </div>
</template>

<script setup lang="ts">
/** A flow's description: read, written or not there yet. The host says how it is stored. */
import { computed, nextTick, ref, useId, watch } from "vue";
import type { DraftSource } from "../../api/ai.api";
import AiResultFrame from "../../features/ai/frame/AiResultFrame.vue";
import { renderSafeMarkdown } from "../../lib/markdown";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import {
  DESCRIPTION_TOO_LONG,
  MAX_DESCRIPTION_LENGTH,
  useFlowDescriptionStore,
} from "../../stores/flow-description-store";

const props = withDefaults(
  defineProps<{
    /** Names the text being written in the store (`flowKey`, `registrationKey`). */
    editKey: string;
    /** The stored text; empty when there is none. */
    description: string;
    /** Stores the text; a rejection keeps it in the field and shows why. */
    save: (text: string) => Promise<void>;
    editable?: boolean;
    /** The flow the AI drafts from; without one there is no draft. */
    draftFrom?: DraftSource | null;
  }>(),
  { editable: true, draftFrom: null },
);

const store = useFlowDescriptionStore();
const aiSettings = useAiSettingsStore();
const hintId = `flow-description-hint-${useId()}`;

const input = ref<{ focus?: () => void } | null>(null);
const editButton = ref<HTMLButtonElement | null>(null);

const edit = computed(() => (props.editable ? (store.edits[props.editKey] ?? null) : null));
const html = computed(() => renderSafeMarkdown(props.description));

// Core counts characters, not the UTF-16 units of `length`.
const length = computed(() => [...(edit.value?.text.trim() ?? "")].length);
const tooLong = computed(() => length.value > MAX_DESCRIPTION_LENGTH);
const changedElsewhere = computed(
  () => edit.value !== null && !edit.value.saving && edit.value.base !== props.description,
);
const canApply = computed(
  () =>
    edit.value !== null &&
    !edit.value.saving &&
    !tooLong.value &&
    edit.value.text.trim() !== props.description.trim(),
);

const aiRead = ref(false);
watch(
  () => props.editable && props.draftFrom !== null,
  async (mayDraft) => {
    if (!mayDraft || aiRead.value) return;
    await aiSettings.ensureLoaded();
    aiRead.value = true;
  },
  { immediate: true },
);
const offersDraft = computed(
  () =>
    aiRead.value && props.draftFrom !== null && !aiSettings.aiDisabled && !aiSettings.notAllowed,
);

const focusInput = () => nextTick(() => input.value?.focus?.());
const focusButton = () => nextTick(() => editButton.value?.focus());

function startEditing() {
  store.startEdit(props.editKey, props.description);
  void focusInput();
}

function cancel() {
  store.cancelEdit(props.editKey);
  void focusButton();
}

async function apply() {
  if (await store.applyEdit(props.editKey, props.save)) void focusButton();
  else void focusInput();
}

// These buttons go away when pressed; focus left on the page would send the next key to the canvas.
function stop() {
  store.stopDraft(props.editKey);
  void focusInput();
}

function putBack() {
  store.putBack(props.editKey);
  void focusInput();
}

function draft() {
  if (props.draftFrom === null) return;
  void store.draftWithAi(props.editKey, props.draftFrom, props.description);
  void focusInput();
}
</script>

<style scoped>
.flow-desc {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  min-width: 0;
  cursor: auto;
  text-align: left;
}

.flow-desc__head,
.flow-desc__actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: flex-start;
  gap: var(--spacing-2);
}

.flow-desc__head {
  min-height: 28px;
}

.flow-desc__heading {
  margin: 0;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.flow-desc .btn .material-icons {
  font-size: 15px;
}

.flow-desc__form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.flow-desc__input :deep(.el-textarea__inner) {
  border-radius: var(--border-radius-md);
}

.flow-desc__note,
.flow-desc__error,
.flow-desc__empty-title {
  margin: 0;
  font-size: var(--font-size-xs);
  line-height: 1.5;
  color: var(--color-text-secondary);
}

.flow-desc__error {
  color: var(--color-danger);
}

.flow-desc__empty {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: var(--spacing-2);
}

.flow-desc__empty-title {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.flow-desc__text {
  max-width: 80ch;
  font-size: var(--font-size-sm);
  line-height: 1.55;
  color: var(--color-text-primary);
  overflow-wrap: anywhere;
}

.flow-desc__text :deep(> *) {
  margin: 0 0 var(--spacing-2);
}

.flow-desc__text :deep(> *:last-child) {
  margin-bottom: 0;
}

.flow-desc__text :deep(:is(h1, h2, h3, h4, h5, h6)) {
  margin-top: var(--spacing-3);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
  line-height: 1.4;
  color: var(--color-text-primary);
}

.flow-desc__text :deep(:is(h1, h2)) {
  font-size: var(--font-size-md);
}

.flow-desc__text :deep(> *:first-child) {
  margin-top: 0;
}

.flow-desc__text :deep(:is(ul, ol)) {
  padding-left: var(--spacing-5);
}

.flow-desc__text :deep(code) {
  padding: 1px 4px;
  border-radius: var(--border-radius-sm);
  background: var(--color-background-tertiary);
  font-family: var(--font-family-mono);
  font-size: 0.92em;
}

.flow-desc__text :deep(pre) {
  padding: var(--spacing-2) var(--spacing-3);
  border-radius: var(--border-radius-md);
  background: var(--color-background-tertiary);
  overflow-x: auto;
}

.flow-desc__text :deep(pre code) {
  padding: 0;
  background: none;
}

.flow-desc__text :deep(blockquote) {
  padding-left: var(--spacing-3);
  border-left: 3px solid var(--color-border-primary);
  color: var(--color-text-secondary);
}

.flow-desc__text :deep(table) {
  display: block;
  overflow-x: auto;
  border-collapse: collapse;
}

.flow-desc__text :deep(:is(th, td)) {
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-border-light);
}
</style>
