<template>
  <el-dialog
    :model-value="modelValue"
    width="520px"
    align-center
    :close-on-click-modal="false"
    :show-close="!saving"
    @update:model-value="onVisibility"
  >
    <template #header>
      <div class="settings-head">
        <i class="fa-solid fa-gear"></i>
        <span>Project settings</span>
      </div>
    </template>

    <div class="settings-body">
      <div class="setting-row">
        <div class="setting-text">
          <p class="setting-title">Track data artifacts</p>
          <p class="setting-desc">
            Version catalog tables, dashboards and ML models alongside your flows. When off, only
            flows, connections and schedules are saved, and existing data-artifact files are dropped
            from the project folder, except the files of tables your flows write into the catalog of
            a connected hub.
          </p>
        </div>
        <el-switch v-model="trackDataArtifacts" :disabled="saving" />
      </div>
      <div class="setting-row">
        <div class="setting-text">
          <p class="setting-title">Track flows in General</p>
          <p class="setting-desc">
            General holds the flows each person keeps for themselves. When off, they stay on this
            machine: they are left out of versions, pushes and merges, and their files are dropped
            from the project folder. Flows in your own schemas are always tracked.
          </p>
        </div>
        <el-switch v-model="trackGeneralFlows" :disabled="saving" />
      </div>
    </div>

    <template #footer>
      <el-button :disabled="saving" @click="close">Cancel</el-button>
      <el-button type="primary" :loading="saving" :disabled="!dirty" @click="save">Save</el-button>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from "vue";
import { ElMessage } from "element-plus";
import { useProjectStore } from "../../stores/project-store";

const props = defineProps<{ modelValue: boolean }>();
const emit = defineEmits<{ (e: "update:modelValue", value: boolean): void }>();

const store = useProjectStore();
const trackDataArtifacts = ref(true);
const trackGeneralFlows = ref(true);
const saving = ref(false);

const dirty = computed(
  () =>
    trackDataArtifacts.value !== (store.activeProject?.track_data_artifacts ?? true) ||
    trackGeneralFlows.value !== (store.activeProject?.track_general_flows ?? true),
);

watch(
  () => props.modelValue,
  (open) => {
    if (!open) return;
    trackDataArtifacts.value = store.activeProject?.track_data_artifacts ?? true;
    trackGeneralFlows.value = store.activeProject?.track_general_flows ?? true;
  },
);

const save = async () => {
  saving.value = true;
  try {
    await store.updateSettings({
      track_data_artifacts: trackDataArtifacts.value,
      track_general_flows: trackGeneralFlows.value,
    });
    ElMessage.success("Project settings updated");
    close();
  } catch (e: any) {
    ElMessage.error(e?.message || "Could not update project settings");
  } finally {
    saving.value = false;
  }
};

const onVisibility = (v: boolean) => {
  if (!saving.value) emit("update:modelValue", v);
};
const close = () => emit("update:modelValue", false);
</script>

<style scoped>
.settings-head {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 600;
}

.settings-head i {
  color: var(--color-accent, #2563eb);
}

.setting-row + .setting-row {
  margin-top: var(--spacing-4, 16px);
}

.setting-row {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--spacing-4, 16px);
}

.setting-text {
  flex: 1;
  min-width: 0;
}

.setting-title {
  margin: 0 0 4px;
  font-size: 14px;
  font-weight: var(--font-weight-medium, 500);
  color: var(--color-text-primary, #0f172a);
}

.setting-desc {
  margin: 0;
  font-size: 13px;
  line-height: 1.5;
  color: var(--color-text-secondary, #475569);
}
</style>
