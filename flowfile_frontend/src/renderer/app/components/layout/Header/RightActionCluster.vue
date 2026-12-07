<script setup lang="ts">
// Keyboard shortcuts (Cmd+E, Cmd+,) reach this cluster via DesignerView's
// canvas event handlers binding `@run` / `@open-settings` to the
// rightCluster ref's exposed runFlow / openSettings methods.

import { computed, ref } from "vue";
import { useNodeStore } from "../../../stores/column-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useItemStore } from "../../common/DraggableItem/stateStore";
import { usePopout } from "../../../composables/usePopout";
import AiAssistantTrigger from "../../../features/ai/AiAssistantTrigger.vue";
import RunButton from "./run.vue";
import PopOver from "../../../features/designer/editor/PopOver.vue";
import ShareLinkDialog from "../../sharing/ShareLinkDialog.vue";

const nodeStore = useNodeStore();
const editorStore = useEditorStore();
const draggableItemStore = useItemStore();

const runButton = ref<InstanceType<typeof RunButton> | null>(null);
const showShareLink = ref(false);

const showFlowResult = computed(() => nodeStore.showFlowResult);

const emit = defineEmits(["open-settings"]);

const toggleCodeGenerator = (): void => {
  nodeStore.toggleCodeGenerator();
};

const openSettings = (): void => {
  emit("open-settings");
};

const runFlow = (): void => {
  runButton.value?.runFlow();
};

const toggleResults = (): void => {
  editorStore.showFlowResult = !editorStore.showFlowResult;
  editorStore.isShowingLogViewer = editorStore.showFlowResult;
  if (!editorStore.isShowingLogViewer) return;
  // The logs live in their own window: show that one; the dock stays closed for them.
  if (editorStore.isPoppedOut("logs", nodeStore.flow_id)) {
    void usePopout("logs").focus(nodeStore.flow_id);
  } else {
    draggableItemStore.bringToFront("bottomDock");
  }
  draggableItemStore.bringToFront("rightDrawer");
};

defineExpose({
  runFlow,
  openSettings,
});
</script>

<template>
  <div class="right-cluster">
    <ai-assistant-trigger />

    <pop-over content="Toggle Code Generator" placement="bottom">
      <button
        class="header-btn"
        data-tutorial="generate-code-btn"
        :class="{ 'is-on': nodeStore.showCodeGenerator }"
        :aria-label="nodeStore.showCodeGenerator ? 'Hide Code Generator' : 'Show Code Generator'"
        :aria-pressed="nodeStore.showCodeGenerator"
        type="button"
        @click="toggleCodeGenerator"
      >
        <span class="material-icons" aria-hidden="true">code</span>
        <span class="header-btn__label">Code</span>
      </button>
    </pop-over>

    <span class="header-sep" aria-hidden="true" />

    <pop-over content="Show or hide logs and status" placement="bottom">
      <button
        class="header-btn header-btn--icon"
        :class="{ 'is-on': showFlowResult }"
        type="button"
        :aria-label="showFlowResult ? 'Hide results panel' : 'Show results panel'"
        :aria-pressed="showFlowResult"
        @click="toggleResults"
      >
        <span class="material-icons" aria-hidden="true">terminal</span>
      </button>
    </pop-over>

    <pop-over content="Flow settings (⌘,)" placement="bottom">
      <button
        class="header-btn header-btn--icon"
        data-tutorial="settings-btn"
        type="button"
        aria-label="Flow settings"
        @click="openSettings"
      >
        <span class="material-icons" aria-hidden="true">tune</span>
      </button>
    </pop-over>

    <pop-over content="Share as a browser link" placement="bottom">
      <button
        class="header-btn header-btn--icon"
        type="button"
        aria-label="Share flow as a browser link"
        @click="showShareLink = true"
      >
        <span class="material-icons" aria-hidden="true">link</span>
      </button>
    </pop-over>

    <pop-over content="Run flow (⌘E)" placement="bottom">
      <run-button ref="runButton" :flow-id="nodeStore.flow_id" data-tutorial="run-btn" />
    </pop-over>

    <share-link-dialog v-if="showShareLink" v-model="showShareLink" />
  </div>
</template>

<style scoped>
.right-cluster {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  height: 100%;
  font-family: var(--font-family-base);
}
</style>
