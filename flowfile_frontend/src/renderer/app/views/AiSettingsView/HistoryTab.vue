<template>
  <div>
    <div class="mb-3">
      <h2 class="page-title">History</h2>
      <p class="page-description">
        The answers and flow changes the assistant made for you, newest first.
      </p>
    </div>
    <div class="card">
      <div class="card-content">
        <HistoryPanel @close="editorStore.isAiOpen = true" />
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
// History on the AI page; what leaves it for the chat (Continue in the chat, a new question) opens the assistant.
import HistoryPanel from "../../features/assistant/HistoryPanel.vue";
import { useEditorStore } from "../../stores/editor-store";

const editorStore = useEditorStore();
</script>

<style scoped src="./aiSettingsShared.css"></style>
