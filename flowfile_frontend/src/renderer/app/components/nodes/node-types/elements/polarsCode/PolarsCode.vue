<template>
  <div v-if="dataLoaded && nodePolarsCode" class="listbox-wrapper">
    <generic-node-settings
      :model-value="nodePolarsCode"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <CodeHelpBar
        v-if="showEditor"
        :key="`${nodePolarsCode.flow_id}:${nodePolarsCode.node_id}`"
        class="code-help-bar"
        :context="codeHelpContext"
        :code="nodePolarsCode.polars_code_input.polars_code"
        :error="lastError"
        :untouched="nodePolarsCode.polars_code_input.polars_code === DEFAULT_POLARS_CODE"
        @use="useCode"
      />
      <pythonEditor
        v-if="showEditor && nodePolarsCode"
        ref="editorChild"
        :editor-string="nodePolarsCode.polars_code_input.polars_code"
        @update-editor-string="handleEditorUpdate"
      />
    </generic-node-settings>
  </div>

  <CodeLoader v-else />
</template>

<script lang="ts" setup>
import { ref } from "vue";
import { CodeLoader } from "vue-content-loader";
import { ElMessage } from "element-plus";
import { useNodeStore } from "../../../../../stores/node-store";
import { useNodeSettings } from "../../../../../composables/useNodeSettings";
import pythonEditor from "../../../../../features/designer/editor/pythonEditor.vue";
import CodeHelpBar from "../../../../../features/ai/code/CodeHelpBar.vue";
import { useStepCodeHelp } from "../../../../../composables/useStepCodeHelp";
import { NodeData } from "../../../baseNode/nodeInterfaces";
import { DEFAULT_POLARS_CODE, createPolarsCodeNode } from "./utils";

import { NodePolarsCode } from "../../../baseNode/nodeInput";
import GenericNodeSettings from "../../../baseNode/genericNodeSettings.vue";

const showEditor = ref<boolean>(false);
const nodeStore = useNodeStore();
const dataLoaded = ref(false);

interface EditorChildType {
  showHideOptions: () => void;
  showTools: boolean;
  setCode?: (text: string) => void;
}

const editorChild = ref<EditorChildType | null>(null);
const nodePolarsCode = ref<NodePolarsCode | null>(null);
const nodeData = ref<null | NodeData>(null);

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodePolarsCode,
  onBeforeSave: () => {
    if (!nodePolarsCode.value || !nodePolarsCode.value.polars_code_input.polars_code) {
      if (nodePolarsCode.value) ElMessage.warning("Enter some Polars code before saving.");
      return false;
    }
    return true;
  },
});

const handleEditorUpdate = (newCode: string) => {
  if (nodePolarsCode.value && nodePolarsCode.value.polars_code_input) {
    nodePolarsCode.value.polars_code_input.polars_code = newCode;
  }
};

const { context: codeHelpContext, lastError } = useStepCodeHelp(
  "polars_code",
  nodePolarsCode,
  () => nodePolarsCode.value?.polars_code_input.polars_code ?? "",
);

const useCode = (code: string) => {
  // setCode updates the CodeMirror view; its emit syncs back to the model.
  editorChild.value?.setCode?.(code);
  if (nodePolarsCode.value?.polars_code_input) {
    nodePolarsCode.value.polars_code_input.polars_code = code;
  }
};

const loadNodeData = async (nodeId: number) => {
  try {
    nodeData.value = await nodeStore.getNodeData(nodeId, false);
    if (nodeData.value) {
      const hasValidSetup = Boolean(
        nodeData.value?.setting_input?.is_setup && nodeData.value?.setting_input?.polars_code_input,
      );

      nodePolarsCode.value = hasValidSetup
        ? nodeData.value.setting_input
        : createPolarsCodeNode(nodeStore.flow_id, nodeStore.node_id);

      showEditor.value = true;
      dataLoaded.value = true;
    }
  } catch (error) {
    console.error("Failed to load node data:", error);
    showEditor.value = false;
    dataLoaded.value = false;
  }
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>

<style scoped>
.code-help-bar {
  margin-bottom: 10px;
}
</style>
