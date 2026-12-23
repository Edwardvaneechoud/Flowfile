<script setup lang="ts">
// Right and Not right on one AI record, kept by core, with "why" asked on Not right. Pressing the
// lit thumb again takes the verdict back.
import { computed, ref, watch } from "vue";
import { AiDisabledError, judgeRecord, type AiVerdict } from "../../../api/ai.api";
import { aiErrorText } from "./aiError";

const props = defineProps<{
  recordId: string;
  verdict: AiVerdict | null;
  note?: string | null;
  /** The verdict was given before the result was run again, so it does not cover the one shown. */
  beforeRerun?: boolean;
  /** One quiet line saying what the thumbs do, shown until a verdict is given. */
  hint?: string | null;
  testid: string;
}>();
const emit = defineEmits<{
  (e: "judged", verdict: AiVerdict | null, note: string | null): void;
}>();

const THUMBS: { value: AiVerdict; label: string; icon: string; suffix: string }[] = [
  { value: "right", label: "Right", icon: "fa-thumbs-up", suffix: "right" },
  { value: "not_right", label: "Not right", icon: "fa-thumbs-down", suffix: "not-right" },
];

const current = ref<AiVerdict | null>(props.verdict);
const currentNote = ref<string | null>(props.note ?? null);
const stale = ref(props.beforeRerun === true);
const asking = ref(false);
const why = ref("");
const saving = ref(false);
const error = ref<string | null>(null);

watch(
  () => [props.recordId, props.verdict, props.note, props.beforeRerun] as const,
  ([, verdict, note, beforeRerun]) => {
    current.value = verdict;
    currentNote.value = note ?? null;
    stale.value = beforeRerun === true;
  },
);
watch(
  () => props.recordId,
  () => {
    asking.value = false;
    why.value = "";
    error.value = null;
  },
);

const label = computed(() => {
  if (stale.value && current.value === "right") return "Judged right before the last run.";
  if (stale.value && current.value === "not_right") return "Judged not right before the last run.";
  if (current.value === "right") return "You marked this right.";
  if (current.value === "not_right") return "You marked this not right.";
  return "Was this right?";
});

// A verdict from before the last run is not shown as a pressed thumb: it does not cover this result.
const pressed = computed(() => (stale.value ? null : current.value));

const keep = async (verdict: AiVerdict | null, note: string | null): Promise<boolean> => {
  saving.value = true;
  error.value = null;
  try {
    await judgeRecord(props.recordId, verdict, note);
    current.value = verdict;
    currentNote.value = note;
    stale.value = false;
    emit("judged", verdict, note);
    return true;
  } catch (err) {
    error.value =
      err instanceof AiDisabledError ? aiErrorText(err) : "Your verdict could not be kept.";
    return false;
  } finally {
    saving.value = false;
  }
};

const press = async (value: AiVerdict): Promise<void> => {
  if (saving.value) return;
  if (pressed.value === value) {
    asking.value = false;
    await keep(null, null);
    return;
  }
  if (value === "not_right") {
    if (!(await keep("not_right", null))) return;
    why.value = "";
    asking.value = true;
    return;
  }
  asking.value = false;
  await keep("right", null);
};

const saveWhy = async (): Promise<void> => {
  if (await keep("not_right", why.value.trim() || null)) asking.value = false;
};
</script>

<template>
  <div class="verdict-thumbs" :class="{ 'is-judged': current !== null }">
    <span class="verdict-thumbs__label" :data-testid="`${testid}-verdict`">
      {{ label }}
      <span v-if="current === 'not_right' && currentNote && !asking" class="verdict-thumbs__note"
        >“{{ currentNote }}”</span
      >
    </span>
    <span class="verdict-thumbs__buttons">
      <button
        v-for="thumb in THUMBS"
        :key="thumb.value"
        type="button"
        class="btn btn-ghost btn-icon btn-sm verdict-thumbs__thumb"
        :class="{ 'is-on': pressed === thumb.value }"
        :aria-label="thumb.label"
        :title="pressed === thumb.value ? `${thumb.label}: press again to undo` : thumb.label"
        :aria-pressed="pressed === thumb.value"
        :disabled="saving"
        :data-testid="`${testid}-${thumb.suffix}`"
        @click="press(thumb.value)"
      >
        <i
          :class="[pressed === thumb.value ? 'fa-solid' : 'fa-regular', thumb.icon]"
          aria-hidden="true"
        ></i>
      </button>
    </span>
    <p v-if="hint && current === null" class="verdict-thumbs__hint" :data-testid="`${testid}-hint`">
      {{ hint }}
    </p>
    <div v-if="asking" class="verdict-thumbs__why">
      <textarea
        v-model="why"
        class="verdict-thumbs__why-input"
        rows="2"
        maxlength="1000"
        placeholder="What was wrong? (optional)"
        aria-label="Why it was not right"
        :data-testid="`${testid}-why`"
      ></textarea>
      <span class="verdict-thumbs__why-buttons">
        <button
          type="button"
          class="btn btn-sm btn-secondary"
          :disabled="saving"
          :data-testid="`${testid}-why-save`"
          @click="saveWhy"
        >
          Save
        </button>
        <button type="button" class="btn btn-sm btn-ghost" @click="asking = false">Skip</button>
      </span>
    </div>
    <p v-if="error" class="verdict-thumbs__error" role="alert">{{ error }}</p>
  </div>
</template>

<style scoped>
.verdict-thumbs {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1) var(--spacing-2);
}

.verdict-thumbs__label {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.verdict-thumbs__note {
  font-style: italic;
}

.verdict-thumbs__buttons {
  display: inline-flex;
  gap: var(--spacing-1);
}

.verdict-thumbs__thumb {
  font-size: var(--font-size-sm);
}

.verdict-thumbs__thumb.is-on {
  border-color: var(--color-border-primary);
  color: var(--color-accent);
}

.verdict-thumbs__hint {
  flex-basis: 100%;
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.verdict-thumbs__why {
  display: flex;
  flex-basis: 100%;
  flex-direction: column;
  gap: var(--spacing-1);
}

.verdict-thumbs__why-input {
  padding: var(--spacing-1-5) var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
  resize: vertical;
}

.verdict-thumbs__why-input:focus {
  border-color: var(--color-accent);
  outline: none;
}

.verdict-thumbs__why-buttons {
  display: inline-flex;
  gap: var(--spacing-2);
}

.verdict-thumbs__error {
  flex-basis: 100%;
  margin: 0;
  color: var(--color-danger);
  font-size: var(--font-size-sm);
}
</style>
