<template>
  <div class="grid" role="table">
    <div class="grid-row grid-head" role="row">
      <span>Column</span>
      <span>Type</span>
      <span>Description</span>
      <span v-for="choice in CHOICES" :key="choice.attribute" class="head-with-info">
        {{ choice.title }}
        <el-tooltip
          :content="choice.help"
          placement="top"
          :show-after="200"
          popper-class="semantic-help-tooltip"
        >
          <span class="head-info" tabindex="0"><i class="fa-solid fa-circle-info"></i></span>
        </el-tooltip>
      </span>
      <span class="head-with-info">
        Rules
        <el-tooltip
          :content="RULES_HELP"
          placement="top"
          :show-after="200"
          popper-class="semantic-help-tooltip"
        >
          <span class="head-info" tabindex="0"><i class="fa-solid fa-circle-info"></i></span>
        </el-tooltip>
      </span>
    </div>
    <div v-for="field in table.fields" :key="field.name" class="grid-row" role="row">
      <span class="col-name" :title="field.name">{{ field.name }}</span>
      <span
        v-if="field.dtype && shortDtype(field.dtype) !== field.dtype"
        class="col-type has-more"
        tabindex="0"
        role="note"
        :aria-label="field.dtype"
        @mouseenter="showType($event, field.dtype)"
        @focus="showType($event, field.dtype)"
        @mouseleave="hideType"
        @blur="hideType"
        >{{ shortDtype(field.dtype) }}</span
      >
      <span v-else class="col-type">{{ field.dtype ?? "" }}</span>
      <div class="cell description-cell">
        <SemanticInlineText
          :value="factText(field.facts.description)"
          :disabled="!editable"
          @commit="saveField(field.name, 'description', $event)"
        />
        <SemanticStatusChip :fact="field.facts.description" />
        <SemanticSynonyms
          :words="wordsOf(field.facts.synonyms?.value)"
          :disabled="!editable"
          @commit="saveField(field.name, 'synonyms', splitWords($event))"
        />
        <SemanticStatusChip :fact="field.facts.synonyms" />
        <div
          v-if="field.ai_instructions"
          class="ai-note column-note"
          :data-testid="`column-ai-note-${field.name}`"
        >
          <span class="ai-note-label">For the AI</span>
          <SemanticInlineText
            class="ai-note-text"
            :value="field.ai_instructions"
            placeholder="Note for the AI"
            :disabled="!editable"
            multiline
            @commit="saveField(field.name, 'ai_instructions', $event)"
          />
          <SemanticStatusChip :fact="field.facts.ai_instructions" />
        </div>
        <div v-if="field.notes.length" class="column-facts">
          <SemanticFactsBadge
            :notes="field.notes"
            :where="`column ${table.name}.${field.name}`"
            :disabled="!editable"
            @save="saveField(field.name, 'notes', $event)"
          />
          <SemanticStatusChip :fact="field.facts.notes" />
        </div>
      </div>
      <div v-for="choice in CHOICES" :key="choice.attribute" class="cell">
        <SemanticChoice
          :model-value="factText(field.facts[choice.attribute]) || undefined"
          :options="choice.options"
          :disabled="!editable"
          @update:model-value="saveField(field.name, choice.attribute, $event)"
        />
        <SemanticStatusChip :fact="field.facts[choice.attribute]" />
      </div>
      <div class="cell rules-cell" data-testid="column-rules">
        <div class="rule-chips">
          <el-tooltip
            v-for="rule in rulesOf(field.facts.checks?.value)"
            :key="ruleKey(field.name, rule)"
            :content="chipHint(field.name, rule)"
            placement="top"
            :show-after="200"
          >
            <span class="rule-chip" :class="chipClass(field.name, rule)" tabindex="0">
              <i v-if="chipIcon(field.name, rule)" :class="chipIcon(field.name, rule)"></i>
              <span class="rule-chip-text">{{ describeRule(rule) }}</span>
            </span>
          </el-tooltip>
          <SemanticRulesEditor
            v-if="editable"
            :column="field.name"
            :dtype="field.dtype"
            :rules="rulesOf(field.facts.checks?.value)"
            :columns="table.fields"
            @save="saveField(field.name, 'checks', $event)"
          />
          <span v-else-if="rulesOf(field.facts.checks?.value).length === 0" class="rules-none">
            None
          </span>
        </div>
        <SemanticStatusChip :fact="field.facts.checks" />
      </div>
    </div>
    <el-tooltip
      :visible="typeShown.text !== ''"
      virtual-triggering
      :virtual-ref="typeShown.el ?? undefined"
      placement="top-start"
      effect="light"
      popper-class="semantic-type-popover"
    >
      <template #content>
        <div class="type-pop-title">Type</div>
        <code class="type-pop-full">{{ typeShown.text }}</code>
      </template>
    </el-tooltip>
  </div>
</template>

<script setup lang="ts">
import type {
  DataRule,
  DataRuleResult,
  SemanticProposal,
  SemanticTable,
} from "../../../types/semantic.types";
import { shallowReactive } from "vue";
import SemanticChoice from "./SemanticChoice.vue";
import SemanticFactsBadge from "./SemanticFactsBadge.vue";
import SemanticInlineText from "./SemanticInlineText.vue";
import SemanticRulesEditor from "./SemanticRulesEditor.vue";
import SemanticStatusChip from "./SemanticStatusChip.vue";
import SemanticSynonyms from "./SemanticSynonyms.vue";
import { describeRule, outcomeOf, ranText, resultText, ruleKey, rulesOf } from "./dataRules";
import {
  CONFIDENTIALITY_HELP,
  CONFIDENTIALITY_OPTIONS,
  ROLE_HELP,
  ROLE_OPTIONS,
  factText,
  shortDtype,
  splitWords,
} from "./semanticFormat";

/** `ruleResults`: what the table's last run found, by `ruleKey`; without it the rules show unmarked. */
const props = withDefaults(
  defineProps<{
    table: SemanticTable;
    editable?: boolean;
    ruleResults?: Record<string, DataRuleResult>;
  }>(),
  { editable: true, ruleResults: undefined },
);
const emit = defineEmits<(e: "propose", proposal: SemanticProposal) => void>();

const RULES_HELP =
  "What every row of this column must hold. Rules are checked against the table when you run " +
  "them; a rule that waits for review does not run yet.";

const ICONS = {
  pass: "fa-solid fa-check",
  fail: "fa-solid fa-xmark",
  error: "fa-solid fa-triangle-exclamation",
};

const resultOf = (column: string, rule: DataRule) => props.ruleResults?.[ruleKey(column, rule)];

const chipClass = (column: string, rule: DataRule) => {
  const found = resultOf(column, rule);
  return found ? `is-${outcomeOf(found)}` : "";
};

const chipIcon = (column: string, rule: DataRule) => {
  const found = resultOf(column, rule);
  return found ? ICONS[outcomeOf(found)] : "";
};

const chipHint = (column: string, rule: DataRule) => {
  const found = resultOf(column, rule);
  if (!found) return `${describeRule(rule)} · not run yet`;
  return [describeRule(rule), resultText(found), ranText(found.ran_at)].filter(Boolean).join(" · ");
};

// One popover for every type cell, pointed at the cell under the pointer or focus.
const typeShown = shallowReactive<{ el: HTMLElement | null; text: string }>({ el: null, text: "" });
const showType = (event: Event, dtype: string) => {
  typeShown.el = event.currentTarget as HTMLElement;
  typeShown.text = dtype;
};
const hideType = () => {
  typeShown.text = "";
};

const wordsOf = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((w): w is string => typeof w === "string") : [];

const CHOICES = [
  { attribute: "role", title: "Used as", help: ROLE_HELP, options: ROLE_OPTIONS },
  {
    attribute: "confidentiality",
    title: "Confidentiality",
    help: CONFIDENTIALITY_HELP,
    options: CONFIDENTIALITY_OPTIONS,
  },
];

// A cleared value goes as null, which removes the fact; clearing nothing sends nothing.
const saveField = (column: string, attribute: string, value: unknown) => {
  const blank = !value || (value as string | string[]).length === 0;
  const held = props.table.fields.find((f) => f.name === column)?.facts[attribute];
  if (blank && !held) return;
  emit("propose", {
    kind: "field",
    table_id: props.table.table_id,
    column,
    attribute,
    value: blank ? null : value,
  });
};
</script>

<style scoped src="./semantic.css"></style>

<style scoped>
.grid {
  display: flex;
  flex-direction: column;
  overflow-x: auto;
}

.grid-row:hover :deep(.synonyms-badge.empty),
.grid-row:focus-within :deep(.synonyms-badge.empty) {
  opacity: 1;
  pointer-events: auto;
}

.grid-row {
  display: grid;
  grid-template-columns:
    minmax(120px, 1.1fr) minmax(80px, 0.7fr) minmax(200px, 3fr) minmax(150px, 1fr)
    minmax(150px, 1fr) minmax(170px, 1.4fr);
  align-items: center;
  gap: var(--spacing-3);
  padding: var(--spacing-1) 0;
  border-top: 1px solid var(--color-border-light);
  min-width: 940px;
}

.rule-chips {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
}

.rules-none {
  font-size: var(--font-size-sm);
  color: var(--color-text-muted);
}

.rule-chip {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 100%;
  padding: 0 var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: 999px;
  font-size: var(--font-size-xs);
  line-height: 18px;
  color: var(--color-text-secondary);
}

.rule-chip-text {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.rule-chip.is-pass {
  border-color: var(--color-success);
  color: var(--color-success);
}

.rule-chip.is-fail {
  border-color: var(--color-danger);
  color: var(--color-danger);
}

.rule-chip.is-error {
  border-color: var(--color-warning-dark);
  color: var(--color-warning-dark);
}

.grid-head {
  border-top: none;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.head-with-info {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
}

/* The tooltip's trigger class resets the font, so it sits on a wrapper, not on the icon. */
.head-info {
  display: inline-flex;
  color: var(--color-text-muted);
  cursor: help;
  font-size: var(--font-size-xs);
}

.col-name {
  font-family: var(--font-family-mono, monospace);
  font-size: var(--font-size-sm);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.col-type {
  min-width: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  overflow-wrap: anywhere;
}

.col-type.has-more {
  justify-self: start;
  text-decoration: underline dotted;
  text-underline-offset: 3px;
  cursor: help;
}

.description-cell {
  position: relative;
  flex-wrap: wrap;
}

.column-note,
.column-facts {
  flex-basis: 100%;
  padding-left: var(--spacing-2);
}

.column-facts {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.cell {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  min-width: 0;
}

.cell > :first-child {
  flex: 1;
  min-width: 0;
}
</style>

<!-- The tooltip is teleported to the body, so its width cannot be set from the scoped block. -->
<style>
.semantic-help-tooltip {
  max-width: 320px;
  line-height: 1.4;
}

.semantic-type-popover {
  max-width: 360px;
}

.semantic-type-popover .type-pop-title {
  margin-bottom: 4px;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.semantic-type-popover .type-pop-full {
  font-family: var(--font-family-mono, monospace);
  font-size: var(--font-size-xs);
  overflow-wrap: anywhere;
}
</style>
