<script setup lang="ts">
/**
 * A checked proposal: what it changes on the form, the code's diff, warnings and capabilities, and
 * Apply / Discard while it waits. Nothing on the draft changes until Apply.
 */
import { computed, ref } from "vue";
import type { NodeDesignProposal } from "../../../api/ai.api";
import { ROW_VERBS, rowTarget } from "./nodeDesign";

const props = defineProps<{
  proposal: NodeDesignProposal;
  /** Waiting for Apply or Discard. */
  waiting: boolean;
  applied: boolean;
  discarded: boolean;
  superseded: boolean;
  undone?: boolean;
  /** Made for another draft: nothing on it points at the form on screen. */
  inert?: boolean;
}>();
const emit = defineEmits<{
  (e: "apply"): void;
  (e: "discard"): void;
  (e: "show-form", target: { section: string; control: string | null }): void;
  (e: "show-code"): void;
}>();

const codeOpen = ref(false);
const changedLines = computed(
  () => props.proposal.review.code.filter((line) => line.kind === "+" || line.kind === "-").length,
);

function showCode() {
  codeOpen.value = true;
  emit("show-code");
}
</script>

<template>
  <div class="nd-review" data-testid="nd-review">
    <p class="nd-review__summary">{{ proposal.summary }}</p>
    <ul v-if="proposal.warnings.length" class="nd-review__warnings">
      <li v-for="(warning, i) in proposal.warnings" :key="i">{{ warning }}</li>
    </ul>
    <div v-if="proposal.capabilities.length" class="nd-review__capabilities">
      <p>This code uses:</p>
      <ul>
        <li v-for="(cap, i) in proposal.capabilities" :key="i">
          <strong>{{ cap.capability }}</strong> (line {{ cap.line }}): {{ cap.message }}
        </li>
      </ul>
    </div>
    <ul v-if="proposal.review.form.length" class="nd-review__rows" data-testid="nd-review-form">
      <li
        v-for="(row, i) in proposal.review.form"
        :key="i"
        class="nd-review__row"
        :data-kind="row.kind"
      >
        <div class="nd-review__row-head">
          <span class="nd-review__verb">{{ ROW_VERBS[row.kind] }}</span>
          <span class="nd-review__label">{{ row.label }}</span>
          <button
            v-if="rowTarget(row) && !undone && !inert && (applied || row.kind === 'changed')"
            type="button"
            class="btn btn-ghost btn-xs nd-review__show"
            @click="emit('show-form', rowTarget(row)!)"
          >
            Show in form
          </button>
        </div>
        <ul v-if="row.details.length" class="nd-review__details">
          <li v-for="(detail, j) in row.details" :key="j">{{ detail }}</li>
        </ul>
      </li>
    </ul>
    <div v-if="changedLines" class="nd-review__code">
      <button
        type="button"
        class="btn btn-ghost btn-xs"
        :aria-expanded="codeOpen"
        data-testid="nd-review-code-toggle"
        @click="codeOpen = !codeOpen"
      >
        {{ codeOpen ? "Hide" : "Show" }} the code change ({{ changedLines }} lines)
      </button>
      <button v-if="!inert" type="button" class="btn btn-ghost btn-xs" @click="showCode">
        Show code
      </button>
      <div v-if="codeOpen" class="nd-review__diff" data-testid="nd-review-diff">
        <div
          v-for="(line, i) in proposal.review.code"
          :key="i"
          class="nd-review__line"
          :data-kind="line.kind"
        >
          <span class="nd-review__mark" aria-hidden="true">{{
            line.kind === "@" || line.kind === " " ? "" : line.kind
          }}</span>
          <span class="nd-review__text">{{ line.text }}</span>
        </div>
      </div>
    </div>
    <template v-if="waiting">
      <p class="nd-review__note">Not applied yet. Run test and Save use the draft as it is now.</p>
      <div class="nd-review__actions">
        <button
          type="button"
          class="btn btn-primary btn-sm"
          data-testid="nd-apply"
          @click="emit('apply')"
        >
          Apply changes
        </button>
        <button
          type="button"
          class="btn btn-secondary btn-sm"
          data-testid="nd-discard"
          @click="emit('discard')"
        >
          Discard
        </button>
      </div>
    </template>
    <p v-else-if="applied" class="nd-review__status" data-testid="nd-applied">
      Applied to the draft. Save when you are happy with it.
    </p>
    <p v-else-if="undone" class="nd-review__status" data-testid="nd-undone">
      Undone. The draft is as it was before this change.
    </p>
    <p v-else-if="discarded" class="nd-review__status">Discarded.</p>
    <p v-else-if="superseded" class="nd-review__status">Replaced by the proposal below.</p>
    <p v-else-if="inert" class="nd-review__status">Made for a draft that is no longer open.</p>
  </div>
</template>

<style scoped>
.nd-review {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  font-size: var(--font-size-sm);
}
.nd-review__summary {
  margin: 0;
  color: var(--color-text-primary);
}
.nd-review__warnings,
.nd-review__capabilities {
  margin: 0;
  padding: var(--spacing-2);
  border-radius: var(--border-radius-md);
  background: var(--color-warning-light);
  color: var(--color-warning-darker);
  font-size: var(--font-size-xs);
}
.nd-review__warnings {
  padding-left: var(--spacing-5, 20px);
}
.nd-review__capabilities p,
.nd-review__capabilities ul {
  margin: 0;
}
.nd-review__rows {
  list-style: none;
  margin: 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}
.nd-review__row {
  border-left: 3px solid var(--color-border-primary);
  padding-left: var(--spacing-2);
}
.nd-review__row[data-kind="added"] {
  border-left-color: var(--color-success);
}
.nd-review__row[data-kind="removed"] {
  border-left-color: var(--color-danger);
}
.nd-review__row[data-kind="changed"] {
  border-left-color: var(--color-accent);
}
.nd-review__row-head {
  display: flex;
  align-items: baseline;
  gap: var(--spacing-1);
}
.nd-review__verb {
  color: var(--color-text-secondary);
}
.nd-review__label {
  font-weight: var(--font-weight-medium);
  flex: 1;
  min-width: 0;
}
.nd-review__details {
  margin: 2px 0 0;
  padding-left: var(--spacing-4, 16px);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}
.nd-review__code {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-1);
}
.nd-review__diff {
  flex-basis: 100%;
  margin: 0;
  max-height: 280px;
  overflow: auto;
  padding: var(--spacing-2);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  font-family: var(--font-family-mono);
  font-size: var(--font-size-xs);
  line-height: 1.5;
}
/* A wrapped line keeps its +/- column and its indent, so it still reads as one line. */
.nd-review__line {
  display: flex;
}
.nd-review__mark {
  flex: 0 0 1.5ch;
}
.nd-review__text {
  flex: 1;
  min-width: 0;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.nd-review__line[data-kind="+"] {
  color: var(--color-success-dark);
}
.nd-review__line[data-kind="-"] {
  color: var(--color-danger-dark);
}
.nd-review__line[data-kind="@"] {
  color: var(--color-text-tertiary);
}
.nd-review__note,
.nd-review__status {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}
.nd-review__actions {
  display: flex;
  gap: var(--spacing-2);
}
</style>
