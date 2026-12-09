<script setup lang="ts">
// Any AI result: its waiting, error or not-set-up line, the result, what was sent and by whom, the thumbs.
import { computed } from "vue";
import type { AiVerdict } from "../../../api/ai.api";
import AiNotSetUp from "./AiNotSetUp.vue";
import VerdictThumbs from "./VerdictThumbs.vue";
import { NOT_SET_UP_TEXT, aiErrorText, aiNotSetUp } from "./aiError";
import { modelLine } from "./modelLine";
import { sentLine, type Sent } from "./sentLine";

export type AiResultState = "waiting" | "done" | "error" | "not-set-up";

const props = withDefaults(
  defineProps<{
    state: AiResultState;
    recordId?: string | null;
    model?: { provider: string | null; model: string | null } | null;
    sent?: Sent | null;
    /** A failed request (axios or stream) or a sentence already made. */
    error?: object | string | null;
    verdict?: AiVerdict | null;
    note?: string | null;
    /** The verdict was given before the result was run again. */
    judgedBeforeRerun?: boolean;
    /** What the thumbs do, said under them until a verdict is given. */
    verdictHint?: string | null;
    /** Prefix of the thumbs' test ids. */
    testid?: string;
    /** Empty when the slot shows its own waiting sign. */
    waitingText?: string;
    localAvailable?: boolean;
    /** The staged change this answer made was accepted: said in place of the thumbs. */
    change?: "accepted" | null;
  }>(),
  {
    recordId: null,
    model: null,
    sent: null,
    error: null,
    verdict: null,
    note: null,
    judgedBeforeRerun: false,
    verdictHint: null,
    testid: "ai",
    waitingText: "Working on it…",
    localAvailable: false,
    change: null,
  },
);
const emit = defineEmits<{
  (e: "judged", verdict: AiVerdict | null, note: string | null): void;
}>();

// A chat reply keeps its error as the sentence already, so the not-set-up one is told by its text.
const notSetUp = computed(() => {
  if (props.state !== "error") return null;
  return (
    aiNotSetUp(props.error) ?? (props.error === NOT_SET_UP_TEXT ? { localAvailable: false } : null)
  );
});
const shown = computed<AiResultState>(() => (notSetUp.value ? "not-set-up" : props.state));

const errorText = computed(() =>
  typeof props.error === "string" && props.error ? props.error : aiErrorText(props.error),
);

const modelText = computed(() => modelLine(props.model));
const sentText = computed(() => (props.sent ? sentLine(props.sent) : ""));
const hasThumbs = computed(() => Boolean(props.recordId || props.change));
</script>

<template>
  <div class="ai-frame" :data-state="shown">
    <p
      v-if="shown === 'waiting' && waitingText"
      class="ai-frame__waiting"
      data-testid="ai-frame-waiting"
    >
      {{ waitingText }}
    </p>
    <AiNotSetUp
      v-else-if="shown === 'not-set-up'"
      :local-available="localAvailable || notSetUp?.localAvailable === true"
    />
    <p
      v-else-if="shown === 'error'"
      class="ai-frame__error"
      role="alert"
      data-testid="ai-frame-error"
    >
      {{ errorText }}
    </p>
    <slot />
    <footer
      v-if="shown === 'done' && ($slots.meta || modelText || sentText || hasThumbs)"
      class="ai-frame__footer"
      data-testid="ai-frame-footer"
    >
      <div v-if="$slots.meta || modelText || sentText" class="ai-frame__meta">
        <slot name="meta" />
        <span v-if="sentText" class="ai-frame__sent" data-testid="ai-frame-sent">{{
          sentText
        }}</span>
        <span v-if="modelText" class="ai-frame__model" data-testid="ai-frame-model">{{
          modelText
        }}</span>
      </div>
      <span
        v-if="change === 'accepted'"
        class="ai-frame__thumbs ai-frame__change"
        :data-testid="`${testid}-accepted`"
        >Accepted</span
      >
      <VerdictThumbs
        v-else-if="recordId"
        class="ai-frame__thumbs"
        :record-id="recordId"
        :verdict="verdict"
        :note="note"
        :before-rerun="judgedBeforeRerun"
        :hint="verdictHint"
        :testid="testid"
        @judged="(v, n) => emit('judged', v, n)"
      />
    </footer>
    <slot name="after" />
  </div>
</template>

<style scoped>
.ai-frame {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
}

.ai-frame__waiting,
.ai-frame__error {
  margin: 0;
  font-size: var(--font-size-sm);
}

.ai-frame__waiting {
  color: var(--color-text-secondary);
}

.ai-frame__error {
  color: var(--color-danger);
}

.ai-frame__footer {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
}

.ai-frame__change {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.ai-frame__meta {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
</style>
