<script setup lang="ts">
// "Ask AI" toolbar button: toggles the assistant dock (editorStore.isAiOpen).
// Its tooltip names Cmd+K, bound to the same toggle in AppLayout.

import { computed } from "vue";
import { useEditorStore } from "../../stores/editor-store";
import { assistantShortcutLabel } from "../search/globalSearchHotkey";
import { IS_MAC } from "../../utils/shortcuts";

const editorStore = useEditorStore();

const isOpen = computed(() => editorStore.isAiOpen);
const shortcutLabel = assistantShortcutLabel(IS_MAC);

const handleClick = (event: MouseEvent): void => {
  event.preventDefault();
  event.stopPropagation();
  editorStore.toggleAiDrawer();
};
</script>

<template>
  <button
    class="header-btn"
    :class="{ 'is-on': isOpen }"
    type="button"
    :title="`Ask AI (${shortcutLabel})`"
    aria-label="Toggle AI assistant"
    :aria-pressed="isOpen"
    @click="handleClick"
  >
    <span class="material-icons" aria-hidden="true">auto_awesome</span>
    <span class="header-btn__label">Ask AI</span>
  </button>
</template>
