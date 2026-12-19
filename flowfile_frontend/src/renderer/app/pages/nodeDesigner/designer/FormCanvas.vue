<template>
  <div class="form-canvas">
    <div class="form-canvas-inner">
      <div v-if="editing && !store.sections.length" class="empty-form">
        <p class="optional-note" data-testid="form-optional">{{ OPTIONAL_NOTE }}</p>
        <div class="section-footer">
          <AddControlMenu
            label="Add a control"
            @add="store.addComponent(store.ensureSection(), $event)"
          />
          <button class="btn btn-secondary" data-testid="add-group" @click="store.addSection()">
            Add group
          </button>
        </div>
      </div>

      <template v-else>
        <CustomNodeForm
          :schema="store.frontendSchema"
          :form-data="store.previewValues"
          :incoming-columns="incomingColumns"
          :column-types="columnTypes"
          :edit-mode="editing"
          :selected-section-key="selectedSectionName"
          @update:form-data="onPreviewUpdate"
          @select-component="select"
        >
          <template v-if="editing" #section-header="{ sectionKey, section }">
            <div
              class="section-header-edit"
              :class="{
                selected: editingSectionName === sectionKey,
                'drop-before': dropHint(sectionKey) === 'before',
                'drop-into': dropHint(sectionKey) === 'into',
              }"
              role="button"
              tabindex="0"
              title="Edit this group"
              draggable="true"
              :data-testid="`group-header-${sectionKey}`"
              @click="selectSectionByKey(sectionKey)"
              @keydown.enter="selectSectionByKey(sectionKey)"
              @dragstart="onSectionDragStart(sectionKey, $event)"
              @dragover.prevent="onHeaderDragOver(sectionKey, $event)"
              @dragleave="onHeaderDragLeave(sectionKey)"
              @drop.prevent="onHeaderDrop(sectionKey)"
              @dragend="endDrag"
            >
              <i class="fa-solid fa-grip-vertical section-grip"></i>
              <span class="section-header-title">
                {{ section.title || sectionKey.replace(/_/g, " ") }}
              </span>
              <span class="section-header-name">{{ sectionKey }}</span>
              <span class="section-header-actions">
                <button
                  class="chrome-btn"
                  type="button"
                  title="Move group up"
                  :data-testid="`group-up-${sectionKey}`"
                  @click.stop="moveGroup(sectionKey, -1)"
                >
                  <i class="fa-solid fa-chevron-up"></i>
                </button>
                <button
                  class="chrome-btn"
                  type="button"
                  title="Move group down"
                  :data-testid="`group-down-${sectionKey}`"
                  @click.stop="moveGroup(sectionKey, 1)"
                >
                  <i class="fa-solid fa-chevron-down"></i>
                </button>
              </span>
              <i class="fa-solid fa-sliders section-header-icon"></i>
            </div>
          </template>

          <template #component-chrome="{ sectionKey, componentKey }">
            <div
              class="control-chrome"
              :class="{
                selected: isSelected(sectionKey, componentKey),
                'ai-changed': aiChanged(sectionKey, componentKey),
              }"
            >
              <div class="control-chrome-actions">
                <span
                  class="chrome-btn chrome-grip"
                  title="Drag onto another group's header to move it there"
                  draggable="true"
                  @dragstart.stop="onControlDragStart(sectionKey, componentKey, $event)"
                  @dragend="endDrag"
                >
                  <i class="fa-solid fa-grip-vertical"></i>
                </span>
                <button
                  class="chrome-btn"
                  type="button"
                  title="Move up"
                  @click.stop="move(sectionKey, componentKey, -1)"
                >
                  <i class="fa-solid fa-chevron-up"></i>
                </button>
                <button
                  class="chrome-btn"
                  type="button"
                  title="Move down"
                  @click.stop="move(sectionKey, componentKey, 1)"
                >
                  <i class="fa-solid fa-chevron-down"></i>
                </button>
                <button
                  class="chrome-btn chrome-btn-danger"
                  type="button"
                  title="Remove control"
                  @click.stop="remove(sectionKey, componentKey)"
                >
                  <i class="fa-solid fa-xmark"></i>
                </button>
              </div>
            </div>
          </template>

          <template #section-footer="{ sectionKey }">
            <div class="section-footer">
              <AddControlMenu label="Add a control" @add="addControl(sectionKey, $event)" />
              <span v-if="firstControl" class="optional-note" data-testid="form-optional">
                {{ OPTIONAL_NOTE }}
              </span>
              <button
                v-if="store.sections.length > 1"
                class="remove-group-btn"
                type="button"
                title="Remove group"
                @click="removeGroup(sectionKey)"
              >
                <i class="fa-solid fa-trash"></i>
                Remove group
              </button>
            </div>
          </template>
        </CustomNodeForm>

        <div
          v-if="editing"
          class="add-group-row"
          :class="{ 'drop-before': endDropActive }"
          @dragover.prevent="onEndDragOver"
          @dragleave="onEndDragLeave"
          @drop.prevent="onEndDrop"
        >
          <button
            class="btn btn-secondary add-group-trailing"
            type="button"
            data-testid="add-group-trailing"
            @click="store.addSection()"
          >
            <i class="fa-solid fa-plus"></i>
            Add group
          </button>
        </div>
      </template>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from "vue";
import { useNodeDesignerStore } from "@/stores/node-designer-store";
import { useAiNodeDesignerStore } from "@/stores/ai-node-designer-store";
import type { ComponentType } from "../designerState";
import { useDryRunTest } from "../composables/useDryRunTest";
import CustomNodeForm from "../../../components/nodes/node-types/elements/customNode/CustomNodeForm.vue";
import AddControlMenu from "./AddControlMenu.vue";

const store = useNodeDesignerStore();

// A node runs fine with no form at all, so an empty one must not read as unfinished.
const OPTIONAL_NOTE =
  "Optional. Add controls only if people using this node should choose something.";
const editing = computed(() => store.formMode === "edit");
const firstControl = computed(
  () => store.sections.length === 1 && !store.sections[0].components.length,
);
const { paramColumns: incomingColumns, paramColumnTypes: columnTypes } = useDryRunTest();

// The section that contains the current selection (section or one of its
// controls) — frames the whole card so you can see which group you're in.
const selectedSectionName = computed<string | null>(() => {
  const idx = store.selectedSectionIndex;
  if (idx === null) return null;
  return store.sections[idx]?.name ?? null;
});

// The section that is itself the edit target (no control selected) — drives the
// header's strong "editing this group" fill, kept distinct from control editing.
const editingSectionName = computed<string | null>(() => {
  const idx = store.selectedSectionIndex;
  if (idx === null || store.selectedComponentIndex !== null) return null;
  return store.sections[idx]?.name ?? null;
});

function sectionIndex(sectionKey: string): number {
  return store.sections.findIndex((s) => s.name === sectionKey);
}

function selectSectionByKey(sectionKey: string) {
  const idx = sectionIndex(sectionKey);
  if (idx >= 0) store.selectSection(idx);
}

function componentIndex(sectionKey: string, componentKey: string): number {
  const sIdx = sectionIndex(sectionKey);
  if (sIdx < 0) return -1;
  return store.sections[sIdx].components.findIndex((c) => c.name === componentKey);
}

const nodeDesign = useAiNodeDesignerStore();

/** A control an applied AI change added or changed, marked for a moment. */
function aiChanged(sectionKey: string, componentKey: string): boolean {
  return Boolean(
    nodeDesign.highlight?.controls.some(
      (c) => c.section === sectionKey && c.control === componentKey,
    ),
  );
}

function isSelected(sectionKey: string, componentKey: string): boolean {
  return (
    store.selectedSectionIndex === sectionIndex(sectionKey) &&
    store.selectedComponentIndex === componentIndex(sectionKey, componentKey)
  );
}

function select(sectionKey: string, componentKey: string) {
  const sIdx = sectionIndex(sectionKey);
  const cIdx = componentIndex(sectionKey, componentKey);
  if (sIdx >= 0 && cIdx >= 0) store.selectComponent(sIdx, cIdx);
}

function move(sectionKey: string, componentKey: string, delta: number) {
  const sIdx = sectionIndex(sectionKey);
  const cIdx = componentIndex(sectionKey, componentKey);
  if (sIdx >= 0 && cIdx >= 0) {
    store.selectComponent(sIdx, cIdx);
    store.moveComponent(sIdx, cIdx, cIdx + delta);
  }
}

function remove(sectionKey: string, componentKey: string) {
  const sIdx = sectionIndex(sectionKey);
  const cIdx = componentIndex(sectionKey, componentKey);
  if (sIdx >= 0 && cIdx >= 0) store.removeComponent(sIdx, cIdx);
}

function addControl(sectionKey: string, type: ComponentType) {
  const sIdx = sectionIndex(sectionKey);
  if (sIdx >= 0) store.addComponent(sIdx, type);
}

function removeGroup(sectionKey: string) {
  const sIdx = sectionIndex(sectionKey);
  if (sIdx >= 0) store.removeSection(sIdx);
}

function moveGroup(sectionKey: string, delta: number) {
  const idx = sectionIndex(sectionKey);
  if (idx >= 0) store.moveSection(idx, idx + delta);
}

// --- drag reorder ---
// Dropping on a header always means "land at that group's position"; the row under
// the last group is the only way to land at the end. One indicator, no ambiguity.
// dataTransfer.getData() is unreadable during dragover, so the payload lives here.
type DragPayload =
  | { kind: "section"; index: number }
  | { kind: "control"; sectionIndex: number; componentIndex: number };

const dragging = ref<DragPayload | null>(null);
const hoveredSection = ref<string | null>(null);
const endDropActive = ref(false);

function dropHint(sectionKey: string): "before" | "into" | null {
  if (!dragging.value || hoveredSection.value !== sectionKey) return null;
  return dragging.value.kind === "control" ? "into" : "before";
}

function beginDrag(payload: DragPayload, label: string, event: DragEvent) {
  dragging.value = payload;
  // Firefox refuses to start a drag without data on the transfer.
  event.dataTransfer?.setData("text/plain", label);
  if (event.dataTransfer) event.dataTransfer.effectAllowed = "move";
}

function endDrag() {
  dragging.value = null;
  hoveredSection.value = null;
  endDropActive.value = false;
}

function onSectionDragStart(sectionKey: string, event: DragEvent) {
  const idx = sectionIndex(sectionKey);
  if (idx < 0) return;
  beginDrag({ kind: "section", index: idx }, sectionKey, event);
}

function onControlDragStart(sectionKey: string, componentKey: string, event: DragEvent) {
  const sIdx = sectionIndex(sectionKey);
  const cIdx = componentIndex(sectionKey, componentKey);
  if (sIdx < 0 || cIdx < 0) return;
  beginDrag({ kind: "control", sectionIndex: sIdx, componentIndex: cIdx }, componentKey, event);
}

function onHeaderDragOver(sectionKey: string, event: DragEvent) {
  if (!dragging.value) return;
  if (event.dataTransfer) event.dataTransfer.dropEffect = "move";
  hoveredSection.value = sectionKey;
  endDropActive.value = false;
}

function onHeaderDragLeave(sectionKey: string) {
  if (hoveredSection.value === sectionKey) hoveredSection.value = null;
}

function onHeaderDrop(sectionKey: string) {
  const drag = dragging.value;
  endDrag();
  const target = sectionIndex(sectionKey);
  if (!drag || target < 0) return;
  if (drag.kind === "control") {
    store.moveComponentToSection(
      drag.sectionIndex,
      drag.componentIndex,
      target,
      store.sections[target].components.length,
    );
    return;
  }
  store.moveSection(drag.index, target > drag.index ? target - 1 : target);
}

function onEndDragOver() {
  if (dragging.value?.kind !== "section") return;
  hoveredSection.value = null;
  endDropActive.value = true;
}

function onEndDragLeave() {
  endDropActive.value = false;
}

function onEndDrop() {
  const drag = dragging.value;
  endDrag();
  if (drag?.kind !== "section") return;
  store.moveSection(drag.index, store.sections.length - 1);
}

function onPreviewUpdate(value: Record<string, Record<string, unknown>>) {
  store.setPreviewValues(value);
}
</script>

<style scoped>
.form-canvas {
  flex: 1;
  overflow-y: auto;
  min-height: 0;
  height: 100%;
}

.form-canvas-inner {
  max-width: var(--nd-form-width, 880px);
  padding: 0 0 var(--spacing-6);
}

/* One flat surface per group; the selection is the only accent on the canvas. */
.form-canvas-inner :deep(.listbox-wrapper) {
  margin: 0 0 var(--nd-section-gap, var(--spacing-4));
  padding: var(--spacing-3);
  border: 1px solid var(--color-border-light, #e5e7eb);
  border-radius: var(--border-radius-lg, 8px);
  background: var(--color-background-primary, #fff);
  box-shadow: none;
  transition: border-color var(--transition-fast, 0.1s);
}

.form-canvas-inner :deep(.listbox-wrapper:has(.section-header-edit.selected)) {
  border-color: var(--color-accent, #0891b2);
}

/* Full-bleed title band: its content lines up with the controls below. */
.section-header-edit {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  min-height: 36px;
  margin: calc(-1 * var(--spacing-3)) calc(-1 * var(--spacing-3)) var(--spacing-3);
  padding: var(--spacing-1) var(--spacing-3);
  border-top-left-radius: var(--border-radius-lg, 8px);
  border-top-right-radius: var(--border-radius-lg, 8px);
  border-bottom: 1px solid var(--color-border-light, #e5e7eb);
  box-sizing: border-box;
  cursor: pointer;
  transition: background-color var(--transition-fast, 0.1s);
}

.section-header-edit:hover {
  background: var(--color-background-secondary, #f3f4f6);
}

.section-header-edit:focus-visible {
  outline: 2px solid var(--color-accent, #0891b2);
  outline-offset: -2px;
}

.section-header-edit.selected {
  background: var(--color-accent-subtle, #ecfeff);
}

.section-header-title {
  font-size: var(--font-size-md, 13px);
  font-weight: var(--font-weight-semibold, 600);
  color: var(--color-text-primary);
}

.section-header-name {
  font-size: 0.7rem;
  font-family: var(--font-family-mono, monospace);
  color: var(--color-text-secondary, #6b7280);
}

.section-header-edit.selected .section-header-title {
  color: var(--color-accent-dark, #0e7490);
}

.section-grip {
  font-size: 0.7rem;
  color: var(--color-text-tertiary, #9ca3af);
  cursor: grab;
}

.section-header-actions {
  display: flex;
  gap: 0.125rem;
  margin-left: auto;
  opacity: 0;
  transition: opacity 0.15s;
}

.section-header-edit:hover .section-header-actions,
.section-header-edit:focus-within .section-header-actions,
.section-header-edit.selected .section-header-actions {
  opacity: 1;
}

/* Insert-here line: dropping on a header lands the dragged group at its position. */
.section-header-edit.drop-before {
  box-shadow: inset 0 3px 0 0 var(--color-accent, #0891b2);
}

.section-header-edit.drop-into {
  background: var(--color-focus-ring-accent, rgba(8, 145, 178, 0.12));
  outline: 2px dashed var(--color-accent, #0891b2);
  outline-offset: -2px;
}

.section-header-icon {
  font-size: 0.75rem;
  color: var(--color-text-tertiary, #9ca3af);
  opacity: 0;
  transition: opacity 0.15s;
}

.section-header-edit:hover .section-header-icon {
  opacity: 1;
  color: var(--color-accent, #0891b2);
}

.section-header-edit.selected .section-header-icon {
  opacity: 1;
  color: var(--color-accent, #0891b2);
}

.control-chrome {
  position: absolute;
  inset: calc(-1 * var(--spacing-1-5));
  border: 1px solid transparent;
  border-radius: var(--border-radius-md, 6px);
  pointer-events: none;
  transition:
    border-color var(--transition-fast, 0.1s),
    background-color var(--transition-fast, 0.1s);
}

.control-chrome.ai-changed {
  border-color: var(--color-success, #16a34a);
  background: color-mix(in srgb, var(--color-success, #16a34a) 10%, transparent);
}

.control-chrome.selected {
  border-color: var(--color-accent, #0891b2);
  background: color-mix(in srgb, var(--color-accent, #0891b2) 6%, transparent);
}

.control-chrome-actions {
  position: absolute;
  top: calc(-1 * var(--spacing-2-5));
  right: var(--spacing-1);
  display: flex;
  gap: var(--spacing-0-5);
  padding: var(--spacing-0-5);
  border-radius: var(--border-radius-md, 6px);
  background: var(--color-background-primary, #fff);
  opacity: 0;
  pointer-events: auto;
  transition: opacity var(--transition-fast, 0.1s);
}

/* wrapper for a component in edit mode makes the whole item hoverable */
:deep(.component-item) {
  position: relative;
  cursor: pointer;
}

:deep(.component-item:hover) .control-chrome:not(.selected) {
  background: var(--color-background-secondary, #f3f4f6);
}

:deep(.component-item:hover) .control-chrome-actions,
:deep(.component-item:focus-within) .control-chrome-actions,
.control-chrome.selected .control-chrome-actions {
  opacity: 1;
}

@media (hover: none) {
  .control-chrome-actions,
  .section-header-actions {
    opacity: 1;
  }
}

@media (prefers-reduced-motion: reduce) {
  .control-chrome,
  .control-chrome-actions,
  .section-header-actions,
  .section-header-edit,
  .form-canvas-inner :deep(.listbox-wrapper) {
    transition: none;
  }
}

.chrome-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 24px;
  height: 24px;
  padding: 0;
  border: 1px solid var(--color-border-primary, #d1d5db);
  border-radius: var(--border-radius-sm, 4px);
  background: var(--color-background-primary, #fff);
  color: var(--color-text-secondary, #6b7280);
  font-size: 0.6875rem;
  cursor: pointer;
}

.chrome-btn:hover {
  border-color: var(--color-accent, #0891b2);
  color: var(--color-accent, #0891b2);
}

.chrome-btn:focus-visible {
  outline: 2px solid var(--color-accent, #0891b2);
  outline-offset: 1px;
}

.chrome-grip {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: grab;
}

.chrome-btn-danger:hover {
  border-color: var(--color-danger);
  color: var(--color-danger);
}

.section-footer {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-2);
  margin-top: var(--spacing-3);
}

.remove-group-btn {
  display: inline-flex;
  align-items: center;
  gap: 0.375rem;
  padding: 0.375rem 0.625rem;
  background: transparent;
  color: var(--color-text-secondary, #6b7280);
  border: none;
  border-radius: var(--border-radius-sm, 4px);
  font-size: 0.75rem;
  cursor: pointer;
}

.remove-group-btn:hover {
  color: var(--color-danger);
}

.add-group-row {
  border-top: 3px solid transparent;
}

.add-group-row.drop-before {
  border-top-color: var(--color-accent, #0891b2);
}

.add-group-trailing {
  margin-top: var(--spacing-1);
}
.empty-form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}
.empty-form .section-footer {
  margin-top: 0;
}
.optional-note {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
</style>
