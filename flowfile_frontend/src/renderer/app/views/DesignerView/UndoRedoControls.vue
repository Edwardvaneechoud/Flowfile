<template>
  <div class="undo-redo-controls">
    <el-popover
      placement="bottom"
      :width="240"
      trigger="hover"
      :show-after="200"
      popper-class="header-action-popover"
      :show-arrow="true"
    >
      <template #reference>
        <button
          type="button"
          class="control-btn header-btn header-btn--icon"
          aria-label="Undo"
          :disabled="!flowStore.canUndo"
          @click="handleUndo"
        >
          <span class="material-icons" aria-hidden="true">undo</span>
        </button>
      </template>
      <div class="header-action-popover-body">
        <div class="header-action-popover-title">
          <span class="material-icons header-action-popover-icon">undo</span>
          <span>Undo</span>
        </div>
        <p class="header-action-popover-desc">
          {{
            flowStore.canUndo && flowStore.undoDescription
              ? `Undo: ${flowStore.undoDescription}`
              : "Nothing to undo yet."
          }}
        </p>
        <p class="header-action-popover-shortcut-hint">
          <span class="header-action-popover-shortcut">
            <kbd>{{ MODIFIER_LABEL }}</kbd>
            <kbd>Z</kbd>
          </span>
          to undo.
        </p>
      </div>
    </el-popover>
    <el-popover
      placement="bottom"
      :width="240"
      trigger="hover"
      :show-after="200"
      popper-class="header-action-popover"
      :show-arrow="true"
    >
      <template #reference>
        <button
          type="button"
          class="control-btn header-btn header-btn--icon"
          aria-label="Redo"
          :disabled="!flowStore.canRedo"
          @click="handleRedo"
        >
          <span class="material-icons" aria-hidden="true">redo</span>
        </button>
      </template>
      <div class="header-action-popover-body">
        <div class="header-action-popover-title">
          <span class="material-icons header-action-popover-icon">redo</span>
          <span>Redo</span>
        </div>
        <p class="header-action-popover-desc">
          {{
            flowStore.canRedo && flowStore.redoDescription
              ? `Redo: ${flowStore.redoDescription}`
              : "Nothing to redo."
          }}
        </p>
        <p class="header-action-popover-shortcut-hint">
          <span class="header-action-popover-shortcut">
            <kbd>{{ MODIFIER_LABEL }}</kbd>
            <kbd>{{ SHIFT_LABEL }}</kbd>
            <kbd>Z</kbd>
          </span>
          to redo.
        </p>
      </div>
    </el-popover>
  </div>
</template>

<script setup lang="ts">
import { useFlowStore } from "../../stores/flow-store";
import { MODIFIER_LABEL, SHIFT_LABEL } from "../../utils/shortcuts";
import { pressHistory } from "./flowHistory";

const flowStore = useFlowStore();

const handleUndo = () => void pressHistory("undo");
const handleRedo = () => void pressHistory("redo");

defineExpose({ handleUndo, handleRedo });
</script>

<style scoped>
/* The buttons take the toolbar's shared .header-btn look. */
.undo-redo-controls {
  display: inline-flex;
  align-items: center;
  gap: 2px;
}
</style>
