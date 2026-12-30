<template>
  <div v-if="dataLoaded && nodeSqlQuery" class="listbox-wrapper">
    <generic-node-settings
      :model-value="nodeSqlQuery"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="sql-editor-wrapper">
        <div class="sql-editor-header">
          <h4 class="section-subtitle">SQL Query</h4>
        </div>
        <p class="section-hint">
          Connected inputs are available as <code>input_1</code>, <code>input_2</code>, etc.
        </p>
        <CodeHelpBar
          :key="`${nodeSqlQuery.flow_id}:${nodeSqlQuery.node_id}`"
          class="code-help-bar"
          language="sql"
          :context="codeHelpContext"
          :code="sqlCode"
          :error="lastError"
          :untouched="sqlCode === DEFAULT_SQL_CODE"
          @use="useCode"
        />
        <div class="editor-container">
          <codemirror
            v-model="sqlCode"
            placeholder="SELECT * FROM input_1"
            :style="{ height: '200px' }"
            :autofocus="true"
            :indent-with-tab="false"
            :tab-size="2"
            :extensions="extensions"
          />
        </div>
      </div>
    </generic-node-settings>
  </div>

  <CodeLoader v-else />
</template>

<script lang="ts" setup>
import { ref, computed, watch } from "vue";
import { CodeLoader } from "vue-content-loader";
import { ElMessage } from "element-plus";
import { sql } from "@codemirror/lang-sql";
import { Codemirror } from "vue-codemirror";
import { flowfileEditorTheme } from "@/utils/codemirrorTheme";
import { useNodeStore } from "../../../../../stores/node-store";
import { useNodeSettings } from "../../../../../composables/useNodeSettings";
import type { NodeData } from "../../../baseNode/nodeInterfaces";
import { DEFAULT_SQL_CODE, createSqlQueryNode } from "./utils";

import type { NodeSqlQuery } from "../../../baseNode/nodeInput";
import GenericNodeSettings from "../../../baseNode/genericNodeSettings.vue";
import CodeHelpBar from "../../../../../features/ai/code/CodeHelpBar.vue";
import { useStepCodeHelp } from "../../../../../composables/useStepCodeHelp";

const nodeStore = useNodeStore();
const dataLoaded = ref(false);

const nodeSqlQuery = ref<NodeSqlQuery | null>(null);
const nodeData = ref<null | NodeData>(null);
const sqlCode = ref("");

const extensions = computed(() => [sql({ upperCaseKeywords: true }), flowfileEditorTheme()]);

watch(sqlCode, (newCode) => {
  if (nodeSqlQuery.value) {
    nodeSqlQuery.value.sql_query_input.sql_code = newCode;
  }
});

const { context: codeHelpContext, lastError } = useStepCodeHelp(
  "sql_query",
  nodeSqlQuery,
  () => sqlCode.value,
);

const useCode = (code: string) => {
  // sqlCode is the codemirror v-model; assigning it updates the editor and the
  // watcher above syncs it back to the node model.
  sqlCode.value = code;
};

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeSqlQuery,
  onBeforeSave: () => {
    if (!nodeSqlQuery.value || !nodeSqlQuery.value.sql_query_input.sql_code) {
      if (nodeSqlQuery.value) ElMessage.warning("Enter a SQL query before saving.");
      return false;
    }
    return true;
  },
});

const loadNodeData = async (nodeId: number) => {
  try {
    nodeData.value = await nodeStore.getNodeData(nodeId, false);
    if (nodeData.value) {
      const hasValidSetup = Boolean(
        nodeData.value?.setting_input?.is_setup && nodeData.value?.setting_input?.sql_query_input,
      );

      nodeSqlQuery.value = hasValidSetup
        ? nodeData.value.setting_input
        : createSqlQueryNode(nodeStore.flow_id, nodeStore.node_id);

      sqlCode.value = nodeSqlQuery.value?.sql_query_input?.sql_code ?? "";
      dataLoaded.value = true;
    }
  } catch (error) {
    console.error("Failed to load node data:", error);
    dataLoaded.value = false;
  }
};

defineExpose({ loadNodeData, pushNodeData, saveSettings });
</script>

<style scoped>
.sql-editor-wrapper {
  padding: 8px 0;
}

.sql-editor-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 4px;
}

.section-subtitle {
  margin: 0;
  font-size: 0.95rem;
  font-weight: 600;
  color: var(--color-text-secondary);
}

.section-hint {
  margin: 0 0 8px 0;
  font-size: 0.8rem;
  color: var(--color-text-muted);
}

.section-hint code {
  background: var(--color-background-secondary);
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 0.8rem;
}

.code-help-bar {
  margin-bottom: 10px;
}

.editor-container {
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  overflow: hidden;
}
</style>
