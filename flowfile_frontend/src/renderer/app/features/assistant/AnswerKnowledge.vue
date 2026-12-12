<script setup lang="ts">
// Under a judged answer: what it can keep, the form that keeps a fact or a metric, or why nothing.
import { computed, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { CatalogApi } from "../../api/catalog.api";
import { useSemanticModelStore } from "../../stores/semantic-model-store";
import { semanticModelLocation } from "../../views/CatalogView/semantic/semanticFormat";
import {
  METRIC_NAME_MAX,
  keepMeasureLine,
  measureChoice,
  measureWhat,
  type AnswerKnowledgeState,
} from "./answerKnowledge";

const props = defineProps<{ k: AnswerKnowledgeState }>();
const router = useRouter();
const semanticStore = useSemanticModelStore();

// The form opens below the card's footer, so a press brings it into view.
const opened = ref<HTMLElement | null>(null);
watch(opened, (el) => el?.scrollIntoView({ block: "nearest" }), { flush: "post" });

const openError = ref<string | null>(null);
watch(
  () => props.k.form.state.step,
  () => (openError.value = null),
);

// The schema's semantic model of `tableId`, on that table's card when `focus` (a fact on a table or a column).
const openModel = async (tableId: number, focus: boolean): Promise<void> => {
  openError.value = null;
  let namespaceId: number | null = null;
  try {
    namespaceId = (await CatalogApi.getTable(tableId)).namespace_id;
  } catch {
    namespaceId = null;
  }
  if (namespaceId === null) {
    openError.value = "The semantic model could not be opened.";
    return;
  }
  semanticStore.focusTableId = focus ? tableId : null;
  // An open panel does not reload on the same location, and its model predates the save.
  if (semanticStore.namespaceId === namespaceId) void semanticStore.load(namespaceId);
  void router.push(semanticModelLocation(namespaceId));
};

// No link opens the panel on its Metrics tab, so a metric opens the model itself.
const openSaved = (): void => {
  const { savedPlace, savedMeasure } = props.k.form.state;
  if (savedMeasure) void openModel(savedMeasure.table_id, false);
  else if (savedPlace) void openModel(savedPlace.table_id, savedPlace.kind !== "schema");
};

// Where it belongs: a measure ("m0") or a place for a fact ("p1").
const choice = computed(() => {
  const { measureIndex, placeIndex } = props.k.form.state;
  if (measureIndex !== null) return `m${measureIndex}`;
  return placeIndex !== null ? `p${placeIndex}` : "";
});

const chosenMeasure = computed(() => {
  const index = props.k.form.state.measureIndex;
  return index === null ? null : (props.k.form.measures[index] ?? null);
});

const onChoice = (event: Event): void => {
  const value = (event.target as HTMLSelectElement).value;
  if (value.startsWith("m")) props.k.form.setMeasure(Number(value.slice(1)));
  else props.k.form.setPlace(value.startsWith("p") ? Number(value.slice(1)) : null);
};

const onText = (event: Event): void => {
  props.k.form.setText((event.target as HTMLTextAreaElement).value);
};

const onName = (event: Event): void => {
  props.k.form.setName((event.target as HTMLInputElement).value);
};

const onDescription = (event: Event): void => {
  props.k.form.setDescription((event.target as HTMLTextAreaElement).value);
};
</script>

<template>
  <div v-if="k.shows" class="answer-knowledge" data-testid="answer-knowledge">
    <p v-if="k.verdictError" class="assistant-error">{{ k.verdictError }}</p>
    <p v-if="k.whyNot" class="assistant-status" data-testid="answer-knowledge-why-not">
      {{ k.whyNot }}
    </p>

    <p
      v-for="join in k.joinsToRemember"
      :key="join.index"
      class="answer-knowledge__line"
      data-testid="answer-knowledge-join"
    >
      <template v-if="k.joinLines[join.index]?.sentence">
        <span class="assistant-status">{{ k.joinLines[join.index]?.sentence }}</span>
      </template>
      <template v-else>
        <span>Remember this join: {{ join.label }}</span>
        <button
          type="button"
          class="assistant-link"
          :disabled="k.joinLines[join.index]?.busy"
          data-testid="answer-knowledge-remember"
          @click="k.remember(join.index)"
        >
          Remember
        </button>
        <span v-if="k.joinLines[join.index]?.error" class="assistant-error">
          {{ k.joinLines[join.index]?.error }}
        </span>
      </template>
    </p>

    <p
      v-for="item in k.measuresToKeep"
      :key="`measure-${item.index}`"
      class="answer-knowledge__line"
      data-testid="answer-knowledge-measure"
    >
      <button
        type="button"
        class="assistant-link"
        data-testid="answer-knowledge-keep-measure"
        @click="k.keepMeasure(item.index)"
      >
        {{ keepMeasureLine(item.measure) }}
      </button>
    </p>

    <p
      v-if="k.reasonToKeep && k.form.state.step === 'closed'"
      class="answer-knowledge__line"
      data-testid="answer-knowledge-reason"
    >
      <button
        type="button"
        class="assistant-link"
        data-testid="answer-knowledge-keep"
        @click="k.keepReason()"
      >
        Save as a fact
      </button>
    </p>

    <p v-if="k.form.state.step === 'drafting'" ref="opened" class="assistant-status">Drafting…</p>
    <form
      v-else-if="k.form.state.step === 'editing' || k.form.state.step === 'saving'"
      ref="opened"
      class="answer-knowledge__form"
      data-testid="answer-knowledge-form"
      @submit.prevent="k.form.save()"
    >
      <label class="answer-knowledge__field">
        <span>Where it belongs</span>
        <select
          class="assistant-field answer-knowledge__input"
          :value="choice"
          data-testid="answer-knowledge-place"
          @change="onChoice"
        >
          <option value="" disabled>Choose a place</option>
          <option v-for="(measure, i) in k.form.measures" :key="`m${i}`" :value="`m${i}`">
            {{ measureChoice(measure) }}
          </option>
          <option v-for="(place, i) in k.knowledge?.places ?? []" :key="`p${i}`" :value="`p${i}`">
            {{ place.label }}
          </option>
        </select>
      </label>
      <p
        v-if="k.form.state.intro"
        class="answer-knowledge__note"
        data-testid="answer-knowledge-intro"
      >
        {{ k.form.state.intro }}
      </p>
      <template v-if="chosenMeasure">
        <label class="answer-knowledge__field">
          <span>Name</span>
          <input
            class="assistant-field answer-knowledge__input"
            :value="k.form.state.name"
            :maxlength="METRIC_NAME_MAX"
            data-testid="answer-knowledge-metric-name"
            @input="onName"
          />
        </label>
        <label class="answer-knowledge__field">
          <span>Description</span>
          <textarea
            class="assistant-field answer-knowledge__input"
            :value="k.form.state.description"
            rows="2"
            maxlength="1000"
            data-testid="answer-knowledge-metric-description"
            @input="onDescription"
          ></textarea>
        </label>
        <div class="answer-knowledge__field">
          <span>What it is</span>
          <p class="answer-knowledge__what" data-testid="answer-knowledge-metric-what">
            {{ measureWhat(chosenMeasure) }}
          </p>
        </div>
      </template>
      <label v-else class="answer-knowledge__field">
        <span>The fact</span>
        <textarea
          class="assistant-field answer-knowledge__input"
          :value="k.form.state.text"
          rows="2"
          maxlength="1000"
          data-testid="answer-knowledge-text"
          @input="onText"
        ></textarea>
      </label>
      <p v-if="k.form.state.error" class="assistant-error">{{ k.form.state.error }}</p>
      <span class="answer-knowledge__buttons">
        <button
          type="submit"
          class="btn btn-sm btn-secondary assistant-btn"
          :disabled="!k.form.canSave"
          data-testid="answer-knowledge-save"
        >
          Save
        </button>
        <button type="button" class="btn btn-sm btn-ghost" @click="k.form.close()">Cancel</button>
      </span>
      <p v-if="!chosenMeasure" class="answer-knowledge__note" data-testid="answer-knowledge-sent">
        The fact is sent to the model with later questions that use it.
      </p>
    </form>
    <p v-else-if="k.form.state.step === 'saved'" class="answer-knowledge__line">
      <span class="assistant-status" data-testid="answer-knowledge-saved">
        {{ k.form.state.saved }}
      </span>
      <button
        v-if="k.form.state.savedPlace || k.form.state.savedMeasure"
        type="button"
        class="assistant-link"
        data-testid="answer-knowledge-open-model"
        @click="openSaved"
      >
        Open in the semantic model
      </button>
      <span v-if="openError" class="assistant-error">{{ openError }}</span>
    </p>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.answer-knowledge {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.answer-knowledge__line {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: var(--spacing-1) var(--spacing-2);
  margin: 0;
}

.answer-knowledge__form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
}

.answer-knowledge__field {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
}

.answer-knowledge__field > span {
  font-size: var(--font-size-xs);
}

.answer-knowledge__input {
  resize: vertical;
}

.answer-knowledge__buttons {
  display: inline-flex;
  gap: var(--spacing-2);
}

.answer-knowledge__note {
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}

.answer-knowledge__what {
  margin: 0;
  color: var(--color-text-primary);
}
</style>
