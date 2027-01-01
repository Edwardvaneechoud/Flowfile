<script setup lang="ts">
// Inline-diff renderer.
//
// Pure presentation: takes a `GraphDiffPayload` and emits `accept` /
// `reject`. No store coupling — `AiDiffPanel.vue` wires these to
// the `useAiDiffStore` actions. Each operation is one row, in the
// `apply_diff` apply order so the visual order matches what
// happens when the user clicks Accept. A step's row folds and
// carries a badge for what it does to the columns.
//
// Destructive ops (deletions) carry a red badge; the drift error
// block at the top mirrors the "snapshot+warn-and-pause" shape —
// when the backend reports `error: "diff_drift"` the diff stays
// staged and the user sees which node ids vanished.

import { computed, nextTick, onMounted, ref } from "vue";

import { fetchNodeTemplates } from "../../composables/useNodes";
import { assistantHost } from "../assistant/host";
import type { NodeTemplate } from "../../types/flow.types";
import type {
  DiffStoreError,
  DiffWarning,
  GraphDiffPayload,
  ModificationItem,
  StagedAddition,
  StagedConnection,
  StagedSchemaColumn,
} from "./aiDiffTypes";
import { buildAdditionNodeTypes } from "./aiDiffTypes";
import { columnBadge, inputSchemaOf, summaryText, type StepBadge } from "./diffSteps";
import { besideTheSteps, stepText, wireRows, type StepName, type WireRow } from "./diffWords";
import { changeText, stepLabel, stepRules } from "./stepLabel";
import { renderSafeMarkdown } from "../../lib/markdown";
import AiDiffColumns from "./AiDiffColumns.vue";
import AiDiffStepIcon from "./AiDiffStepIcon.vue";
import StagedCodeBlock from "./StagedCodeBlock.vue";
import { codeChangeOf, codeOfNode } from "./stagedCode";

const context = assistantHost().context;

interface Props {
  diff: GraphDiffPayload;
  disabled?: boolean;
  error?: DiffStoreError | null;
  /** Whether the diff's target flow is currently on screen in the Designer. */
  onScreen?: boolean;
  /** Tab display name of the target flow, when known. */
  flowName?: string | null;
  /** Whether the target flow is currently open in core (`null` while unchecked). */
  flowOpen?: boolean | null;
}

const props = withDefaults(defineProps<Props>(), {
  disabled: false,
  error: null,
  onScreen: true,
  flowName: null,
  flowOpen: null,
});

const emit = defineEmits<{
  (e: "accept"): void;
  (e: "reject", note: string | null): void;
  (e: "open-flow", flowId: number): void;
}>();

const canReadCanvas = computed<boolean>(
  () => props.onScreen && (context.flowId === null || context.flowId === props.diff.flow_id),
);

// The canvas's nodes by id; none before the canvas mounts.
const canvasNodes = computed(() => new Map(context.nodes.map((node) => [node.id, node])));
const canvasNodeOf = (nodeId: number) =>
  canReadCanvas.value ? canvasNodes.value.get(nodeId) : undefined;

// `type` is the canonical snake_case node type that matches what `additions` carry on the wire.
const lookupExistingNodeType = (nodeId: number): string | undefined =>
  canvasNodeOf(nodeId)?.type ?? undefined;

// Inline reject-confirmation state. Lives here (not in AiDiffPanel) so the
// textarea + Cancel/Confirm reject swap into the sticky footer where the
// Reject button just was — keeping the affordance in the user's eyeline
// instead of pushing it down toward the composer where it visually
// collided with the composer's top border.
const rejectionMode = ref(false);
const rejectionNote = ref("");

const expandedSettings = ref<Set<number>>(new Set());

const toggleSettings = (index: number): void => {
  if (expandedSettings.value.has(index)) {
    expandedSettings.value.delete(index);
  } else {
    expandedSettings.value.add(index);
  }
  // Trigger reactivity — Set mutations don't notify by reference change.
  expandedSettings.value = new Set(expandedSettings.value);
};

// Modifications carry old + new settings; collapse them by default
// because settings dicts can be large. Track expansion separately
// from addition-settings so the two visual hierarchies don't share
// state.
const expandedModifications = ref<Set<number>>(new Set());

const toggleModification = (index: number): void => {
  if (expandedModifications.value.has(index)) {
    expandedModifications.value.delete(index);
  } else {
    expandedModifications.value.add(index);
  }
  expandedModifications.value = new Set(expandedModifications.value);
};

const summaryLine = computed(() => summaryText(props.diff));

const templates = ref<Map<string, NodeTemplate>>(new Map());

onMounted(async () => {
  try {
    const all = await fetchNodeTemplates();
    templates.value = new Map(all.map((template) => [template.item, template]));
  } catch {
    // the rows keep the raw type names
  }
});

/** A node type as the palette names it: "Read from catalog" for `catalog_reader`. */
const typeName = (nodeType: string): string => templates.value.get(nodeType)?.name ?? nodeType;

const nodeTypeById = computed<Map<number, string>>(() => {
  // Start with newly-staged nodes from the diff itself (their type + id are
  // already on the wire). Layer existing-node lookups from the live flow store
  // on top so connections that reference pre-existing nodes also get a type.
  const map = buildAdditionNodeTypes(props.diff);
  const seedExisting = (id: number | null | undefined): void => {
    if (typeof id !== "number" || map.has(id)) return;
    const t = lookupExistingNodeType(id);
    if (t) map.set(id, t);
  };
  for (const c of props.diff.connections_added) {
    seedExisting(c.connection.output_connection?.node_id);
    seedExisting(c.connection.input_connection?.node_id);
  }
  for (const c of props.diff.connections_removed) {
    seedExisting(c.connection.output_connection?.node_id);
    seedExisting(c.connection.input_connection?.node_id);
  }
  for (const d of props.diff.deletions) seedExisting(d.delete_node_id);
  for (const add of props.diff.additions) {
    for (const upId of add.insertion_context.upstream_node_ids) seedExisting(upId);
    seedExisting(add.insertion_context.right_input_node_id);
  }
  // Modifications carry their own node_type on the wire (since they
  // target an existing node whose type is preserved); seed the map
  // so the section header can render `<node_type> #<id>` even if the
  // live store hasn't loaded yet.
  for (const mod of props.diff.modifications) {
    if (!map.has(mod.node_id)) {
      map.set(mod.node_id, mod.node_type);
    }
  }
  return map;
});

const formatNodeRef = (nodeId: number): string => {
  const nodeType = nodeTypeById.value.get(nodeId);
  return nodeType ? `${typeName(nodeType)} #${nodeId}` : `#${nodeId}`;
};

// A step on the canvas, as the canvas shows it: its type's name and the description above it.
const canvasStep = (nodeId: number): StepName | null => {
  const node = canvasNodeOf(nodeId);
  return node?.typeName ? { type: node.typeName, name: node.description } : null;
};

const additionCodes = computed(() =>
  props.diff.additions.map((add) => codeOfNode(add.node_type, add.settings)),
);
const codeChanges = computed(() => props.diff.modifications.map(codeChangeOf));

const canvasImage = (nodeId: number): string | null => canvasNodeOf(nodeId)?.image ?? null;

// A step named in a sentence: a new step by its type, with its label only when the change adds two of
// it, and with its number when that does not tell them apart.
const stepRef = (nodeId: number): string => {
  const added = props.diff.additions.find((add) => add.settings?.node_id === nodeId);
  if (!added) return stepText(canvasStep(nodeId), formatNodeRef(nodeId));
  const twins = props.diff.additions.filter((add) => add.node_type === added.node_type);
  if (twins.length === 1) return typeName(added.node_type);
  const labels = twins.map((add) => stepLabel(add.node_type, add.settings, add.label));
  const label = stepLabel(added.node_type, added.settings, added.label);
  return label && labels.filter((other) => other === label).length === 1
    ? stepText({ type: typeName(added.node_type), name: label }, "")
    : formatNodeRef(nodeId);
};

// Whether an added step's own row already says it comes after the step this connection starts at.
const isSaidByStep = ({ connection }: StagedConnection): boolean => {
  const from = connection.output_connection?.node_id;
  const into = connection.input_connection?.node_id;
  const step = props.diff.additions.find((add) => add.settings?.node_id === into);
  if (!step || from === undefined) return false;
  const { upstream_node_ids, right_input_node_id } = step.insertion_context;
  return upstream_node_ids.includes(from) || right_input_node_id === from;
};

const wires = computed<WireRow[]>(() =>
  wireRows(
    props.diff.connections_added.filter((wire) => !isSaidByStep(wire)),
    props.diff.connections_removed,
    props.diff.deletions.map((deletion) => deletion.delete_node_id),
    stepRef,
  ),
);
const WIRE: Record<WireRow["change"], { badge: string; glyph: string }> = {
  rewired: { badge: "New input", glyph: "fa-shuffle" },
  connected: { badge: "Connected", glyph: "fa-link" },
  disconnected: { badge: "Disconnected", glyph: "fa-link-slash" },
};

const additionPlace = (add: StagedAddition): string => {
  const ids = add.insertion_context.upstream_node_ids;
  const right = add.insertion_context.right_input_node_id;
  if (ids.length === 0 && right === null) return "New source";
  const main = ids.map(stepRef).join(" and ");
  if (right === null) return `After ${main}`;
  return main ? `After ${main}, right input ${stepRef(right)}` : `After ${stepRef(right)}`;
};

interface StepRow {
  key: string;
  name: string;
  description: string | null;
  place: string;
  image: string | null;
  badge: StepBadge | null;
  before: StagedSchemaColumn[] | null;
  onCanvas: boolean;
}

const additionRules = computed(() =>
  props.diff.additions.map((add) => stepRules(add.node_type, add.settings, add.label)),
);
/** A changed step's rules before and after; null when they are not told in words or are the same. */
const ruleChanges = computed(() =>
  props.diff.modifications.map((mod) => {
    const before = stepRules(mod.node_type, mod.old_settings, mod.old_label);
    const after = stepRules(mod.node_type, mod.new_settings, mod.label);
    return after.length === 0 || before.join("\n") === after.join("\n") ? null : { before, after };
  }),
);

/** "Settings changed: by net_revenue", or only what changed when the step's label stays the same. */
const modificationPlace = (mod: ModificationItem, onCanvas: boolean): string => {
  const what = changeText(mod.old_settings, mod.new_settings);
  const label = stepLabel(mod.node_type, mod.new_settings, mod.label);
  const now =
    what !== "Moved on the canvas" &&
    label &&
    label !== stepLabel(mod.node_type, mod.old_settings, mod.old_label)
      ? `${what}: ${label}`
      : what;
  return onCanvas ? now : `Step #${mod.node_id}. ${now}`;
};

const additionRows = computed<StepRow[]>(() =>
  props.diff.additions.map((add, idx) => {
    const before = inputSchemaOf(props.diff, add);
    return {
      key: `add-${idx}`,
      name: typeName(add.node_type),
      description: stepLabel(add.node_type, add.settings, add.label),
      place: additionPlace(add),
      image: templates.value.get(add.node_type)?.image ?? null,
      badge: columnBadge(before, add.predicted_output_schema),
      before,
      onCanvas: false,
    };
  }),
);

const modificationRows = computed<StepRow[]>(() =>
  props.diff.modifications.map((mod, idx) => {
    const step = canvasStep(mod.node_id);
    return {
      key: `mod-${idx}`,
      name: step?.type ?? typeName(mod.node_type),
      description:
        step?.name ?? (step ? null : stepLabel(mod.node_type, mod.old_settings, mod.old_label)),
      place: modificationPlace(mod, step !== null),
      image: templates.value.get(mod.node_type)?.image ?? canvasImage(mod.node_id),
      badge: { text: "Changed", tone: "change" },
      before: null,
      onCanvas: step !== null,
    };
  }),
);

const deletionRows = computed<StepRow[]>(() =>
  props.diff.deletions.map((deletion, idx) => {
    const step = canvasStep(deletion.delete_node_id);
    return {
      key: `del-${idx}`,
      name: step?.type ?? formatNodeRef(deletion.delete_node_id),
      description: step?.name ?? null,
      place: "Leaves the flow",
      image: canvasImage(deletion.delete_node_id),
      badge: { text: "Removed", tone: "remove" },
      before: null,
      onCanvas: step !== null,
    };
  }),
);

const foldingKeys = computed<string[]>(() =>
  [...additionRows.value, ...modificationRows.value].map((row) => row.key),
);

// A change of one step opens unfolded; a longer one opens as a list of lines.
const openSteps = ref<Set<string>>(
  new Set(foldingKeys.value.length === 1 ? foldingKeys.value : []),
);

const allOpen = computed<boolean>(() => foldingKeys.value.every((key) => openSteps.value.has(key)));

const toggleStep = (key: string): void => {
  const next = new Set(openSteps.value);
  if (next.has(key)) next.delete(key);
  else next.add(key);
  openSteps.value = next;
};

const toggleAllSteps = (): void => {
  openSteps.value = new Set(allOpen.value ? [] : foldingKeys.value);
};

// The most serious first: a step that will fail, then a file that is not there.
const WARNING_RANK: Record<string, number> = { will_fail: 0, missing_file: 1, join_repeats: 2 };
const warnings = computed<DiffWarning[]>(() =>
  [...(props.diff.warnings ?? [])].sort(
    (a, b) => (WARNING_RANK[a.kind] ?? 3) - (WARNING_RANK[b.kind] ?? 3),
  ),
);
const isSerious = (warning: DiffWarning): boolean => (WARNING_RANK[warning.kind] ?? 3) < 2;

/** The row of a step in the list, by its id in this change. */
const rowKeyOf = (nodeId: number | null): string | null => {
  if (nodeId === null || nodeId === undefined) return null;
  const added = props.diff.additions.findIndex((add) => add.settings?.node_id === nodeId);
  if (added >= 0) return `add-${added}`;
  const changed = props.diff.modifications.findIndex((mod) => mod.node_id === nodeId);
  return changed >= 0 ? `mod-${changed}` : null;
};

const root = ref<HTMLElement | null>(null);
/** Opens the step a warning is about and brings it into view in the list. */
const showWarned = async (warning: DiffWarning): Promise<void> => {
  const key = rowKeyOf(warning.node_id);
  if (key === null) return;
  openSteps.value = new Set([...openSteps.value, key]);
  await nextTick();
  root.value?.querySelector(`[data-row="${key}"]`)?.scrollIntoView?.({ block: "nearest" });
};

const formatSettings = (settings: Record<string, unknown>): string => {
  try {
    return JSON.stringify(settings, null, 2);
  } catch {
    return String(settings);
  }
};

const rationale = computed(() => besideTheSteps(props.diff));
const renderedRationale = computed(() => renderSafeMarkdown(rationale.value));

const handleAccept = (): void => {
  if (props.disabled) return;
  emit("accept");
};

const handleReject = (): void => {
  if (props.disabled) return;
  rejectionMode.value = true;
};

const cancelReject = (): void => {
  rejectionMode.value = false;
  rejectionNote.value = "";
};

const confirmReject = (): void => {
  if (props.disabled) return;
  const note = rejectionNote.value.trim();
  rejectionMode.value = false;
  rejectionNote.value = "";
  emit("reject", note.length > 0 ? note : null);
};
</script>

<template>
  <div ref="root" class="ai-diff-preview">
    <div v-if="!onScreen" class="ai-diff-preview__target" data-testid="ai-diff-target-flow">
      <span class="ai-diff-preview__target-label">
        For flow: <strong>{{ flowName || `Flow ${diff.flow_id}` }}</strong>
      </span>
      <button
        v-if="flowOpen !== false"
        type="button"
        class="ai-diff-preview__target-link"
        data-testid="ai-diff-open-flow"
        @click="emit('open-flow', diff.flow_id)"
      >
        Open the flow
      </button>
      <span v-else class="ai-diff-preview__target-closed" data-testid="ai-diff-flow-closed">
        This flow is no longer open.
      </span>
    </div>
    <!-- Native <details> wrapper makes the diff body (rationale +
         change cards) collapsible. Default open so a freshly-staged
         diff renders fully expanded; user collapses manually. The
         error block and Accept/Reject footer live OUTSIDE <details>
         so they stay actionable even when the body is folded —
         critical for drift errors and fast Accept paths. -->
    <details class="ai-diff-preview__details" open>
      <summary class="ai-diff-preview__header">
        <i class="fa-solid fa-chevron-down" aria-hidden="true"></i>
        <span class="ai-diff-preview__title">Proposed changes</span>
        <span class="ai-diff-preview__summary" :title="summaryLine">{{ summaryLine }}</span>
        <button
          v-if="foldingKeys.length > 1"
          type="button"
          class="ai-diff-preview__fold-all"
          data-testid="ai-diff-expand-all"
          @click.stop.prevent="toggleAllSteps"
        >
          {{ allOpen ? "Collapse all" : "Expand all" }}
        </button>
      </summary>

      <ul v-if="warnings.length > 0" class="ai-diff-preview__warnings">
        <li
          v-for="(warning, idx) in warnings"
          :key="idx"
          class="ai-diff-preview__warning"
          :class="{ 'ai-diff-preview__warning--serious': isSerious(warning) }"
          :data-kind="warning.kind"
          data-testid="ai-diff-warning"
        >
          <i
            class="fa-solid"
            :class="isSerious(warning) ? 'fa-triangle-exclamation' : 'fa-circle-info'"
            aria-hidden="true"
          ></i>
          <button
            v-if="rowKeyOf(warning.node_id) !== null"
            type="button"
            class="ai-diff-preview__warning-link"
            title="Shows the step in the list"
            @click="showWarned(warning)"
          >
            {{ warning.message }}
          </button>
          <span v-else>{{ warning.message }}</span>
        </li>
      </ul>

      <!-- Sanitised by `renderSafeMarkdown`: marked plus an allow-list, see `markdown.ts`. -->
      <!-- eslint-disable vue/no-v-html -->
      <div
        v-if="rationale"
        class="ai-diff-preview__rationale"
        data-testid="ai-diff-summary"
        v-html="renderedRationale"
      ></div>
      <!-- eslint-enable vue/no-v-html -->

      <div
        v-if="error"
        class="ai-diff-preview__error"
        :class="`ai-diff-preview__error--${error.kind}`"
      >
        <p class="ai-diff-preview__error-line">{{ error.message }}</p>
        <p
          v-if="error.kind === 'drift' && error.missingNodeIds.length > 0"
          class="ai-diff-preview__error-hint"
        >
          Missing node ids:
          <code v-for="id in error.missingNodeIds" :key="id" class="ai-diff-preview__node-id">
            #{{ id }}
          </code>
        </p>
        <p
          v-else-if="error.kind === 'inconsistent' && error.missingEndpoints.length > 0"
          class="ai-diff-preview__error-hint"
        >
          Missing endpoint id(s):
          <code
            v-for="ep in error.missingEndpoints"
            :key="`${ep.nodeId}-${ep.role}`"
            class="ai-diff-preview__node-id"
          >
            #{{ ep.nodeId }} ({{ ep.role }})
          </code>
        </p>
      </div>

      <div v-if="summaryLine !== 'No operations'" class="ai-diff-preview__steps">
        <article
          v-for="(add, idx) in diff.additions"
          :key="additionRows[idx]!.key"
          class="ai-diff-preview__step"
          :class="{ 'is-open': openSteps.has(additionRows[idx]!.key) }"
          :data-row="additionRows[idx]!.key"
          data-testid="ai-diff-step"
        >
          <button
            type="button"
            class="ai-diff-preview__step-head"
            :aria-expanded="openSteps.has(additionRows[idx]!.key)"
            @click="toggleStep(additionRows[idx]!.key)"
          >
            <i class="fa-solid fa-chevron-right ai-diff-preview__chev" aria-hidden="true"></i>
            <AiDiffStepIcon :image="additionRows[idx]!.image" />
            <span class="ai-diff-preview__step-text">
              <span class="ai-diff-preview__step-name">
                {{ additionRows[idx]!.name }}
                <span v-if="additionRows[idx]!.description" class="ai-diff-preview__step-desc">
                  · {{ additionRows[idx]!.description }}
                </span>
              </span>
              <span class="ai-diff-preview__step-place">{{ additionRows[idx]!.place }}</span>
            </span>
            <span
              v-if="additionRows[idx]!.badge"
              class="ai-diff-preview__badge"
              :class="`ai-diff-preview__badge--${additionRows[idx]!.badge!.tone}`"
              data-testid="ai-diff-badge"
            >
              {{ additionRows[idx]!.badge!.text }}
            </span>
          </button>
          <div v-if="openSteps.has(additionRows[idx]!.key)" class="ai-diff-preview__step-body">
            <ul v-if="additionRules[idx]!.length > 0" class="ai-diff-preview__rules">
              <li v-for="(rule, at) in additionRules[idx]" :key="at">{{ rule }}</li>
            </ul>
            <AiDiffColumns
              :before="additionRows[idx]!.before"
              :after="add.predicted_output_schema"
            />
            <div v-if="additionCodes[idx]" class="ai-diff-preview__code">
              <span class="ai-diff-preview__mod-label">Code</span>
              <StagedCodeBlock :code="additionCodes[idx]!" />
            </div>
            <button
              type="button"
              class="ai-diff-preview__settings-toggle"
              @click="toggleSettings(idx)"
            >
              {{ expandedSettings.has(idx) ? "Hide all settings" : "Show all settings" }}
            </button>
            <pre v-if="expandedSettings.has(idx)" class="ai-diff-preview__settings">{{
              formatSettings(add.settings)
            }}</pre>
          </div>
        </article>

        <article
          v-for="(mod, idx) in diff.modifications"
          :key="modificationRows[idx]!.key"
          class="ai-diff-preview__step"
          :class="{ 'is-open': openSteps.has(modificationRows[idx]!.key) }"
          :data-row="modificationRows[idx]!.key"
          data-testid="ai-diff-step"
        >
          <button
            type="button"
            class="ai-diff-preview__step-head"
            :aria-expanded="openSteps.has(modificationRows[idx]!.key)"
            @click="toggleStep(modificationRows[idx]!.key)"
          >
            <i class="fa-solid fa-chevron-right ai-diff-preview__chev" aria-hidden="true"></i>
            <AiDiffStepIcon :image="modificationRows[idx]!.image" />
            <span class="ai-diff-preview__step-text">
              <span
                class="ai-diff-preview__step-name"
                :data-testid="modificationRows[idx]!.onCanvas ? 'ai-diff-changed-node' : undefined"
              >
                {{ modificationRows[idx]!.name }}
                <span v-if="modificationRows[idx]!.description" class="ai-diff-preview__step-desc">
                  · {{ modificationRows[idx]!.description }}
                </span>
              </span>
              <span class="ai-diff-preview__step-place">{{ modificationRows[idx]!.place }}</span>
            </span>
            <span
              class="ai-diff-preview__badge ai-diff-preview__badge--change"
              data-testid="ai-diff-badge"
            >
              Changed
            </span>
          </button>
          <div v-if="openSteps.has(modificationRows[idx]!.key)" class="ai-diff-preview__step-body">
            <template v-if="ruleChanges[idx]">
              <span class="ai-diff-preview__mod-label">Before</span>
              <ul class="ai-diff-preview__rules ai-diff-preview__rules--old">
                <li v-for="(rule, at) in ruleChanges[idx]!.before" :key="at">{{ rule }}</li>
              </ul>
              <span class="ai-diff-preview__mod-label">After</span>
              <ul class="ai-diff-preview__rules ai-diff-preview__rules--new">
                <li v-for="(rule, at) in ruleChanges[idx]!.after" :key="at">{{ rule }}</li>
              </ul>
            </template>
            <AiDiffColumns
              v-if="mod.predicted_output_schema && mod.predicted_output_schema.length > 0"
              :before="null"
              :after="mod.predicted_output_schema"
            />
            <div v-if="codeChanges[idx]" class="ai-diff-preview__code">
              <template v-if="codeChanges[idx]!.same">
                <span class="ai-diff-preview__mod-label">Code, unchanged</span>
                <StagedCodeBlock :code="codeChanges[idx]!.after" />
              </template>
              <template v-else>
                <span class="ai-diff-preview__mod-label">Code before</span>
                <StagedCodeBlock
                  :code="codeChanges[idx]!.before"
                  :marked="codeChanges[idx]!.removed"
                  tone="removed"
                />
                <span class="ai-diff-preview__mod-label">Code after</span>
                <StagedCodeBlock
                  :code="codeChanges[idx]!.after"
                  :marked="codeChanges[idx]!.added"
                  tone="added"
                />
              </template>
            </div>
            <button
              type="button"
              class="ai-diff-preview__settings-toggle"
              @click="toggleModification(idx)"
            >
              {{ expandedModifications.has(idx) ? "Hide all settings" : "Show all settings" }}
            </button>
            <div v-if="expandedModifications.has(idx)" class="ai-diff-preview__mod-diff">
              <div class="ai-diff-preview__mod-side">
                <span class="ai-diff-preview__mod-label">Before</span>
                <pre class="ai-diff-preview__settings ai-diff-preview__settings--old">{{
                  formatSettings(mod.old_settings)
                }}</pre>
              </div>
              <div class="ai-diff-preview__mod-side">
                <span class="ai-diff-preview__mod-label">After</span>
                <pre class="ai-diff-preview__settings ai-diff-preview__settings--new">{{
                  formatSettings(mod.new_settings)
                }}</pre>
              </div>
            </div>
          </div>
        </article>

        <article
          v-for="(wire, idx) in wires"
          :key="`wire-${idx}`"
          class="ai-diff-preview__step"
          data-testid="ai-diff-connection"
        >
          <div class="ai-diff-preview__step-head ai-diff-preview__step-head--plain">
            <AiDiffStepIcon :glyph="WIRE[wire.change].glyph" />
            <span class="ai-diff-preview__step-text">
              <span class="ai-diff-preview__connection-line">{{ wire.text }}</span>
            </span>
            <span
              class="ai-diff-preview__badge"
              :class="{ 'ai-diff-preview__badge--remove': wire.change === 'disconnected' }"
              >{{ WIRE[wire.change].badge }}</span
            >
          </div>
        </article>

        <article
          v-for="row in deletionRows"
          :key="row.key"
          class="ai-diff-preview__step"
          data-testid="ai-diff-step"
        >
          <div class="ai-diff-preview__step-head ai-diff-preview__step-head--plain">
            <AiDiffStepIcon :image="row.image" glyph="fa-trash" />
            <span class="ai-diff-preview__step-text">
              <span
                class="ai-diff-preview__step-name"
                :data-testid="row.onCanvas ? 'ai-diff-deleted-node' : undefined"
              >
                {{ row.name }}
                <span v-if="row.description" class="ai-diff-preview__step-desc">
                  · {{ row.description }}
                </span>
              </span>
              <span class="ai-diff-preview__step-place">{{ row.place }}</span>
            </span>
            <span
              class="ai-diff-preview__badge ai-diff-preview__badge--remove"
              data-testid="ai-diff-badge"
            >
              Removed
            </span>
          </div>
        </article>
      </div>
    </details>

    <footer class="ai-diff-preview__footer">
      <template v-if="!rejectionMode">
        <button
          type="button"
          class="ai-diff-preview__btn ai-diff-preview__btn--secondary"
          :disabled="disabled"
          @click="handleReject"
        >
          Reject
        </button>
        <button
          type="button"
          class="ai-diff-preview__btn ai-diff-preview__btn--primary"
          :disabled="disabled"
          @click="handleAccept"
        >
          Accept
        </button>
      </template>
      <div v-else class="ai-diff-preview__reject-confirm">
        <label class="ai-diff-preview__reject-label" for="ai-diff-preview-reject-note">
          Why reject it? With a reason the agent tries again; without one it stops.
        </label>
        <textarea
          id="ai-diff-preview-reject-note"
          v-model="rejectionNote"
          class="ai-diff-preview__reject-input"
          rows="2"
          placeholder="Optional"
        ></textarea>
        <div class="ai-diff-preview__reject-actions">
          <button
            type="button"
            class="ai-diff-preview__btn ai-diff-preview__btn--secondary"
            @click="cancelReject"
          >
            Cancel
          </button>
          <button
            type="button"
            class="ai-diff-preview__btn ai-diff-preview__btn--danger"
            :disabled="disabled"
            @click="confirmReject"
          >
            Confirm reject
          </button>
        </div>
      </div>
    </footer>
  </div>
</template>

<style scoped>
.ai-diff-preview {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 10px;
  border-radius: 8px;
  background-color: var(--color-background-secondary, #f6f8fa);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-size: 12px;
  /* Keep the actions outside the scrolling list of changes. */
  min-height: 0;
  overflow-y: auto;
}

.ai-diff-preview__target {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 4px 8px;
  border-radius: 6px;
  background-color: var(--color-background-primary, #ffffff);
  border: 1px solid var(--color-border-primary, #e1e4e8);
  font-size: 11px;
  color: var(--color-text-secondary, #4a5568);
}

.ai-diff-preview__target-label {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ai-diff-preview__target-link {
  flex-shrink: 0;
  padding: 0;
  border: none;
  background: none;
  color: var(--color-accent, #6f42c1);
  font-size: 11px;
  font-weight: 600;
  cursor: pointer;
}

.ai-diff-preview__target-link:hover {
  text-decoration: underline;
}

.ai-diff-preview__target-closed {
  flex-shrink: 0;
  color: var(--color-text-muted, #6a737d);
}

/* `<details>` wrapper for the diff body. Flex-column + gap keeps the
   rationale / cards / sections spaced consistently whether the body
   has 1 child or 8. */
.ai-diff-preview__details {
  overflow-y: auto;
  min-height: 0;
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.ai-diff-preview__header {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  cursor: pointer;
  list-style: none;
  padding: var(--spacing-1) 0;
  color: var(--color-text-secondary);
}

.ai-diff-preview__header::-webkit-details-marker {
  display: none;
}

.ai-diff-preview__header .fa-chevron-down {
  font-size: 10px;
  transform: rotate(-90deg);
}

.ai-diff-preview__details[open] .fa-chevron-down {
  transform: none;
}

.ai-diff-preview__title {
  flex-shrink: 0;
  font-weight: 600;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
}

.ai-diff-preview__header:hover .ai-diff-preview__title {
  color: var(--color-accent);
}

.ai-diff-preview__summary {
  min-width: 0;
  margin-left: auto;
  overflow: hidden;
  font-size: var(--font-size-xs);
  text-align: right;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ai-diff-preview__rationale {
  margin: var(--spacing-2) 0;
  color: var(--color-text-secondary, #4a5560);
  font-size: 12px;
  line-height: 1.45;
  overflow-wrap: anywhere;
}

.ai-diff-preview__rationale :deep(p) {
  margin: 0 0 6px 0;
}

.ai-diff-preview__rationale :deep(p:last-child) {
  margin-bottom: 0;
}

.ai-diff-preview__rationale :deep(strong) {
  font-weight: 600;
  color: var(--color-text-primary, #24292e);
}

.ai-diff-preview__rationale :deep(em) {
  font-style: italic;
}

.ai-diff-preview__rationale :deep(code) {
  font-family: var(--font-family-mono, monospace);
  font-size: 11px;
  background-color: var(--color-background-secondary, #f6f8fa);
  padding: 1px 5px;
  border-radius: 3px;
  color: var(--color-text-primary, #24292e);
}

.ai-diff-preview__rationale :deep(pre) {
  margin: 6px 0;
  padding: 8px 10px;
  background-color: var(--color-background-secondary, #f6f8fa);
  border-radius: 4px;
  font-family: var(--font-family-mono, monospace);
  font-size: 11px;
  color: var(--color-text-primary, #24292e);
  overflow-x: auto;
  white-space: pre;
}

.ai-diff-preview__rationale :deep(pre code) {
  background: transparent;
  padding: 0;
  border-radius: 0;
}

.ai-diff-preview__rationale :deep(ul),
.ai-diff-preview__rationale :deep(ol) {
  margin: 4px 0 6px 0;
  padding-left: 20px;
}

.ai-diff-preview__rationale :deep(li) {
  margin: 2px 0;
}

.ai-diff-preview__rationale :deep(a) {
  color: var(--color-info, #0366d6);
  text-decoration: underline;
}

.ai-diff-preview__rationale :deep(hr) {
  border: 0;
  border-top: 1px solid var(--color-border-primary, #e1e4e8);
  margin: 8px 0;
}

.ai-diff-preview__warnings {
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin: 0;
  padding: 0;
  list-style: none;
}

.ai-diff-preview__warning {
  display: flex;
  align-items: baseline;
  gap: 6px;
  padding: 4px 8px;
  border-radius: 6px;
  background-color: var(--color-warning-light, #fef3c7);
  color: var(--color-warning-dark, #92400e);
  font-size: 12px;
  line-height: 1.4;
}

.ai-diff-preview__warning--serious {
  border: 1px solid var(--color-warning, #b07b00);
  font-weight: 600;
}

.ai-diff-preview__warning-link {
  padding: 0;
  border: none;
  background: none;
  font: inherit;
  color: inherit;
  text-align: left;
  cursor: pointer;
}

.ai-diff-preview__warning-link:hover {
  text-decoration: underline;
}

.ai-diff-preview__rules {
  margin: 0;
  padding: 0;
  list-style: none;
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  overflow-wrap: anywhere;
}

.ai-diff-preview__rules--old,
.ai-diff-preview__rules--new {
  padding-left: 8px;
  border-left: 3px solid var(--color-success, #28a745);
}

.ai-diff-preview__rules--old {
  border-left-color: var(--color-danger, #c53030);
}

.ai-diff-preview__error {
  padding: 8px 10px;
  border-radius: 6px;
  font-size: 12px;
}

.ai-diff-preview__error--drift {
  background-color: var(--color-warning-light, #fff8e1);
  color: var(--color-warning, #b07b00);
  border: 1px solid var(--color-warning, #b07b00);
}

/* Inconsistency is the agent's own diff being broken (not a user
   canvas drift), so it gets the danger palette to mirror the
   severity distinction; the drift case stays amber/warning. */
.ai-diff-preview__error--inconsistent {
  background-color: var(--color-danger-light, #ffe5e5);
  color: var(--color-danger, #c53030);
  border: 1px solid var(--color-danger, #c53030);
}

.ai-diff-preview__error--http {
  background-color: var(--color-danger-light, #ffe5e5);
  color: var(--color-danger, #c53030);
  border: 1px solid var(--color-danger, #c53030);
}

.ai-diff-preview__error-line {
  margin: 0 0 4px 0;
  font-weight: 500;
}

.ai-diff-preview__error-hint {
  margin: 0;
  font-size: 11px;
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  align-items: center;
}

.ai-diff-preview__node-id {
  background-color: var(--color-background-primary, #ffffff);
  padding: 1px 5px;
  border-radius: 4px;
  font-family: var(--font-family-mono, monospace);
}

.ai-diff-preview__fold-all {
  flex-shrink: 0;
  padding: 0;
  border: none;
  background: none;
  font-size: 11px;
  color: var(--color-accent);
  cursor: pointer;
}

.ai-diff-preview__fold-all:hover {
  text-decoration: underline;
}

.ai-diff-preview__steps {
  display: flex;
  flex-direction: column;
  border-radius: 6px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
}

.ai-diff-preview__step + .ai-diff-preview__step {
  border-top: 1px solid var(--color-border-primary, #e1e4e8);
}

.ai-diff-preview__step-head {
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
  padding: 7px 8px;
  border: none;
  background: none;
  font: inherit;
  color: inherit;
  text-align: left;
  cursor: pointer;
}

button.ai-diff-preview__step-head:hover {
  background-color: var(--color-background-hover, #f0f2f4);
}

.ai-diff-preview__step-head--plain {
  padding-left: 26px;
  cursor: default;
}

.ai-diff-preview__chev {
  flex-shrink: 0;
  width: 10px;
  font-size: 9px;
  color: var(--color-text-muted, #6a737d);
  transition: transform 0.12s ease;
}

.ai-diff-preview__step.is-open .ai-diff-preview__chev {
  transform: rotate(90deg);
}

.ai-diff-preview__step-text {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
}

.ai-diff-preview__step-name,
.ai-diff-preview__step-place {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ai-diff-preview__step-name {
  font-size: 12px;
  font-weight: 600;
  color: var(--color-text-primary, #24292e);
}

.ai-diff-preview__step-desc {
  font-weight: 400;
  color: var(--color-text-secondary, #4a5560);
}

.ai-diff-preview__step-place {
  font-size: 11px;
  color: var(--color-text-muted, #6a737d);
}

.ai-diff-preview__badge {
  flex-shrink: 0;
  padding: 1px 8px;
  border-radius: 10px;
  background-color: var(--color-background-secondary, #f6f8fa);
  font-size: 11px;
  color: var(--color-text-secondary, #4a5560);
  white-space: nowrap;
}

.ai-diff-preview__badge--add {
  background-color: var(--color-success-light, #d1fae5);
  color: var(--color-success-dark, #047857);
}

.ai-diff-preview__badge--remove {
  background-color: var(--color-danger-light, #fee2e2);
  color: var(--color-danger-dark, #b91c1c);
}

.ai-diff-preview__badge--change {
  background-color: var(--color-warning-light, #fef3c7);
  color: var(--color-warning-dark, #92400e);
}

.ai-diff-preview__step-body {
  display: flex;
  flex-direction: column;
  gap: 6px;
  min-width: 0;
  padding: 2px 8px 10px 26px;
}

.ai-diff-preview__mod-diff {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 6px;
  margin-top: 4px;
}

.ai-diff-preview__mod-side {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}

.ai-diff-preview__mod-label {
  font-size: 10px;
  font-weight: 600;
  color: var(--color-text-muted, #6a737d);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.ai-diff-preview__settings--old {
  border-left: 3px solid var(--color-danger, #c53030);
}

.ai-diff-preview__settings--new {
  border-left: 3px solid var(--color-success, #28a745);
}

.ai-diff-preview__settings-toggle {
  align-self: flex-start;
  background: none;
  border: none;
  font-size: 11px;
  color: var(--color-accent);
  cursor: pointer;
  padding: var(--spacing-1) 0;
}

.ai-diff-preview__settings-toggle:hover {
  text-decoration: underline;
}

.ai-diff-preview__settings {
  margin: 0;
  padding: 6px 8px;
  background-color: var(--color-background-secondary, #f6f8fa);
  border-radius: 4px;
  font-family: var(--font-family-mono, monospace);
  font-size: 11px;
  color: var(--color-text-primary, #24292e);
  white-space: pre-wrap;
  word-break: break-word;
  max-height: 200px;
  overflow-y: auto;
}

.ai-diff-preview__code {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}

.ai-diff-preview__connection-line {
  font-size: 12px;
  color: var(--color-text-primary, #24292e);
  overflow-wrap: anywhere;
}

.ai-diff-preview__footer {
  display: flex;
  gap: 6px;
  justify-content: flex-end;
  padding-top: var(--spacing-2);
  border-top: 1px solid var(--color-border-primary, #e1e4e8);
  flex-shrink: 0;
}

.ai-diff-preview__btn {
  padding: 5px 12px;
  border-radius: 5px;
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  border: 1px solid transparent;
}

.ai-diff-preview__btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.ai-diff-preview__btn--primary {
  background: var(--color-accent-hover);
  color: #fff;
}

.ai-diff-preview__btn--primary:hover:enabled {
  filter: brightness(0.9);
}

.ai-diff-preview__btn--secondary {
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
  border: 1px solid var(--color-border-primary, #e1e4e8);
}

.ai-diff-preview__btn--secondary:hover:enabled {
  background-color: var(--color-background-hover, #ececec);
}

.ai-diff-preview__btn--danger {
  background-color: var(--color-danger, #d73a49);
  color: var(--color-text-inverse, #ffffff);
  border-color: var(--color-danger, #d73a49);
}

.ai-diff-preview__btn--danger:hover:enabled {
  background-color: var(--color-danger-hover, #b92534);
}

/* Inline reject-confirm slot — replaces the Reject/Accept row in the
   sticky footer. Stacks the label, textarea, and action buttons in a
   compact column so it fits the same footer footprint without forcing
   the panel to grow. */
.ai-diff-preview__reject-confirm {
  display: flex;
  flex-direction: column;
  gap: 6px;
  width: 100%;
}

.ai-diff-preview__reject-label {
  font-size: 11px;
  color: var(--color-text-secondary, #586069);
}

.ai-diff-preview__reject-input {
  width: 100%;
  resize: vertical;
  font-family: inherit;
  font-size: 12px;
  padding: 6px 8px;
  border-radius: 4px;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  background-color: var(--color-background-primary, #ffffff);
  color: var(--color-text-primary, #24292e);
}

.ai-diff-preview__reject-actions {
  display: flex;
  gap: 6px;
  justify-content: flex-end;
}
</style>
