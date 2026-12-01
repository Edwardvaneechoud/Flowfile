<template>
  <el-dialog
    :model-value="modelValue"
    :title="`Share ${table.name} outside Flowfile`"
    width="520px"
    append-to-body
    data-testid="delta-share-table-dialog"
    @update:model-value="emit('update:modelValue', $event)"
    @open="load"
  >
    <div v-loading="loading">
      <el-alert
        v-if="!ours"
        type="warning"
        :closable="false"
        show-icon
        title="Delta Sharing is turned off on this server."
      />
      <template v-else>
        <p class="hint">
          Other tools (pandas, Spark, Power BI, DuckDB) read the table over Delta Sharing, with a
          profile file you give to an API consumer.
        </p>

        <div v-if="sharedIn.length" class="shared-in" data-testid="delta-share-shared-in">
          <span class="label">Shared in</span>
          <span v-for="s in sharedIn" :key="s.share.id" class="chip">
            <code class="code-chip"
              >{{ s.share.name }}.{{ s.entry.schema_name }}.{{ s.entry.table_name }}</code
            >
            <span v-if="!s.entry.served" class="refusal" :title="s.entry.refusal ?? ''">
              not served
            </span>
          </span>
        </div>

        <el-form label-position="top" class="form">
          <el-form-item label="Add to share">
            <el-select
              v-model="target"
              filterable
              class="full"
              placeholder="Pick a share"
              data-testid="delta-share-target"
            >
              <el-option v-for="s in available" :key="s.id" :label="s.name" :value="s.id" />
              <el-option :value="NEW_SHARE" label="New share…" />
            </el-select>
          </el-form-item>
          <el-form-item v-if="target === NEW_SHARE" label="New share name" :error="newNameError">
            <el-input
              v-model="newName"
              placeholder="e.g. retail"
              data-testid="delta-share-new-name"
              @keyup.enter="add"
            />
          </el-form-item>
          <el-checkbox v-model="shareHistory">Let recipients read earlier versions</el-checkbox>
        </el-form>
      </template>
    </div>
    <template #footer>
      <el-button text @click="openPanel">Manage Delta Sharing</el-button>
      <el-button @click="emit('update:modelValue', false)">Close</el-button>
      <el-button
        type="primary"
        :loading="adding"
        :disabled="!canAdd"
        data-testid="delta-share-table-confirm"
        @click="add"
      >
        Add to share
      </el-button>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, ref } from "vue";
import { useRouter } from "vue-router";
import { ElMessage } from "element-plus";
import {
  DeltaSharingApi,
  type DeltaShare,
  type DeltaShareTable,
  type DeltaSharingStatus,
} from "../../api/deltaSharing.api";
import { useAuthStore } from "../../stores/auth-store";
import type { CatalogTable } from "../../types";
import { detailOf } from "../../utils/apiDetail";
import { defaultShareTarget, entryRefusal, keptIn, shareNameError } from "./deltaSharing";

const props = defineProps<{ modelValue: boolean; table: CatalogTable }>();
const emit = defineEmits<{ (e: "update:modelValue", value: boolean): void }>();

const NEW_SHARE = -1;
const router = useRouter();
const auth = useAuthStore();
const loading = ref(false);
const adding = ref(false);
const status = ref<DeltaSharingStatus | null>(null);
const shares = ref<DeltaShare[]>([]);
const target = ref<number | null>(null);
const newName = ref("");
const shareHistory = ref(true);

// A remote table goes into its own catalog's shares, which act whatever this install's sharing is.
const remote = computed(() => keptIn(props.table.id) === "hub");
const ours = computed(() => remote.value || !status.value || status.value.enabled);
const sharedIn = computed(() =>
  shares.value.flatMap((share) =>
    share.tables
      .filter((t) => t.table_id === props.table.id)
      .map((entry): { share: DeltaShare; entry: DeltaShareTable } => ({ share, entry })),
  ),
);
const available = computed(() =>
  shares.value.filter(
    (s) =>
      s.can_manage &&
      keptIn(s.id) === keptIn(props.table.id) &&
      !s.tables.some((t) => t.table_id === props.table.id),
  ),
);
const newNameError = computed(() =>
  target.value === NEW_SHARE && newName.value ? (shareNameError(newName.value) ?? "") : "",
);
const canAdd = computed(
  () =>
    !!status.value &&
    ours.value &&
    target.value !== null &&
    (target.value !== NEW_SHARE || shareNameError(newName.value) === null),
);

async function load() {
  loading.value = true;
  try {
    status.value = await DeltaSharingApi.status();
    shares.value = ours.value ? await DeltaSharingApi.listShares() : [];
    pickDefaultTarget();
    newName.value = "";
    shareHistory.value = true;
  } catch (e) {
    ElMessage.error(detailOf(e, "Could not load Delta shares"));
  } finally {
    loading.value = false;
  }
}

function keepShare(share: DeltaShare) {
  shares.value = [...shares.value.filter((s) => s.id !== share.id), share].sort((a, b) =>
    a.name.localeCompare(b.name),
  );
}

function pickDefaultTarget() {
  target.value = defaultShareTarget(available.value, auth.currentUser?.id) ?? NEW_SHARE;
}

async function add() {
  if (adding.value || !canAdd.value || target.value === null) return;
  adding.value = true;
  try {
    let shareId = target.value;
    if (shareId === NEW_SHARE) {
      const created = await DeltaSharingApi.createShare(
        newName.value.trim(),
        undefined,
        remote.value ? "hub" : undefined,
      );
      // Kept before the add, so a refused table leaves the new share picked instead of creating it again.
      keepShare(created);
      target.value = created.id;
      newName.value = "";
      shareId = created.id;
    }
    const share = await DeltaSharingApi.addTable(shareId, {
      table_id: props.table.id,
      share_history: shareHistory.value,
    });
    keepShare(share);
    pickDefaultTarget();
    const refusal = entryRefusal(share, props.table.id);
    if (refusal) {
      ElMessage.warning(`Added to ${share.name}, but it is not served: ${refusal}`);
    } else {
      ElMessage.success(
        `Added to ${share.name}. Grant it to a consumer under Manage Delta Sharing.`,
      );
    }
  } catch (e) {
    ElMessage.error(detailOf(e, "Could not add the table to the share"));
  } finally {
    adding.value = false;
  }
}

function openPanel() {
  emit("update:modelValue", false);
  router.push({ name: "catalog", query: { tab: "apis", apiView: "delta-sharing" } });
}
</script>

<style scoped>
.hint {
  margin: 0 0 12px;
  font-size: 13px;
  color: var(--color-text-secondary);
  line-height: 1.5;
}
.shared-in {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  margin-bottom: 12px;
}
.label {
  font-size: 12px;
  color: var(--color-text-secondary);
}
.refusal {
  margin-left: 4px;
  font-size: 11px;
  color: var(--color-danger, #c0392b);
}
.full {
  width: 100%;
}
.form {
  margin-top: 4px;
}
</style>
