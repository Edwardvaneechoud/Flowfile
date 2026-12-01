<template>
  <div class="delta-sharing-panel" data-testid="delta-sharing-panel">
    <div class="header">
      <div>
        <h2>Delta Sharing</h2>
        <p class="panel-hint">
          Let other tools (pandas, Spark, Power BI, DuckDB, Databricks) read catalog tables over the
          open Delta Sharing protocol. A share holds tables; a consumer granted the share reads them
          with a profile file.
        </p>
      </div>
      <el-button size="small" :loading="loading" @click="load">
        <i class="fa-solid fa-arrows-rotate" /> Refresh
      </el-button>
    </div>

    <el-alert
      v-if="status && !status.enabled"
      type="warning"
      :closable="false"
      show-icon
      title="Delta Sharing is turned off on this server (FLOWFILE_DELTA_SHARING)."
      class="block"
    />

    <el-card v-if="!status || status.enabled || places.remote" class="create-card" shadow="never">
      <template #header><span>New share</span></template>
      <div class="create-row">
        <el-select
          v-if="keptInOptions.length"
          v-model="newShare.source"
          class="kept-in"
          title="Kept in"
          data-testid="delta-share-kept-in"
        >
          <el-option v-for="c in keptInOptions" :key="c.value" :label="c.label" :value="c.value" />
        </el-select>
        <el-input
          v-model="newShare.name"
          placeholder="Name (e.g. retail)"
          class="grow"
          data-testid="delta-share-name"
          @keyup.enter="createShare"
        />
        <el-input
          v-model="newShare.description"
          placeholder="Description (optional)"
          class="grow"
        />
        <el-button
          type="primary"
          :loading="creating"
          :disabled="!!newShareError"
          data-testid="delta-share-create"
          @click="createShare"
        >
          <i class="fa-solid fa-plus btn-icon" /> Create
        </el-button>
      </div>
      <p v-if="newShare.name && newShareError" class="field-error">{{ newShareError }}</p>
    </el-card>

    <el-table v-loading="loading" :data="shares" class="shares-table" data-testid="delta-shares">
      <el-table-column label="Share" min-width="160">
        <template #default="{ row }">
          <strong>{{ row.name }}</strong>
          <span v-if="places.remote" class="place-tag" data-testid="delta-share-place">
            {{ placeOf(row.id) }}
          </span>
          <div v-if="row.description" class="muted">{{ row.description }}</div>
        </template>
      </el-table-column>
      <el-table-column label="Tables" width="90" align="center">
        <template #default="{ row }">{{ row.tables.length }}</template>
      </el-table-column>
      <el-table-column label="Recipients" width="110" align="center">
        <template #default="{ row }">{{ row.recipients.length }}</template>
      </el-table-column>
      <el-table-column label="Actions" width="180" align="right">
        <template #default="{ row }">
          <el-button size="small" @click="openManage(row)">Manage</el-button>
          <el-button size="small" type="danger" plain @click="deleteShare(row)">Delete</el-button>
        </template>
      </el-table-column>
      <template #empty>
        <span class="muted">No shares yet. Create one above, then add tables to it.</span>
      </template>
    </el-table>

    <el-drawer
      v-model="drawerOpen"
      :title="active ? `Share: ${active.name}` : 'Share'"
      size="600px"
      destroy-on-close
    >
      <div v-if="active" class="drawer-body" data-testid="delta-share-drawer">
        <section class="drawer-section">
          <h3>Tables</h3>
          <p class="muted">
            Recipients see each table as
            <code>{{ active.name }}.&lt;schema&gt;.&lt;table&gt;</code>. Only tables you manage can
            be added; a table stops being served if the share's owner loses that right.
          </p>
          <div class="row">
            <el-select
              v-model="tablesToAdd"
              multiple
              collapse-tags
              collapse-tags-tooltip
              filterable
              placeholder="Add catalog tables"
              class="grow"
              :loading="eligibleLoading"
              data-testid="delta-share-table-select"
              @visible-change="(open: boolean) => open && loadEligible()"
            >
              <el-option
                v-for="t in offeredTables"
                :key="t.table_id"
                :label="t.catalog_name"
                :value="t.table_id"
                :disabled="!!t.refusal"
              >
                <span :title="t.refusal ?? ''">{{ t.catalog_name }}</span>
                <span v-if="t.refusal" class="option-note">cannot be shared</span>
              </el-option>
            </el-select>
            <el-button
              type="primary"
              :disabled="tablesToAdd.length === 0"
              :loading="busy"
              data-testid="delta-share-table-add"
              @click="addTable"
            >
              Add
            </el-button>
          </div>
          <el-table :data="active.tables" size="small" class="section-table">
            <el-table-column label="Catalog table" min-width="150">
              <template #default="{ row }">
                <span>{{ row.catalog_name }}</span>
                <div v-if="!row.served" class="refusal">{{ row.refusal }}</div>
              </template>
            </el-table-column>
            <el-table-column label="Shared as" min-width="150">
              <template #default="{ row }">
                <code class="code-chip">{{ row.schema_name }}.{{ row.table_name }}</code>
              </template>
            </el-table-column>
            <el-table-column label="History" width="80" align="center">
              <template #default="{ row }">
                <el-switch
                  :model-value="row.share_history"
                  size="small"
                  title="Let recipients read earlier versions"
                  @change="(v: string | number | boolean) => setHistory(row, Boolean(v))"
                />
              </template>
            </el-table-column>
            <el-table-column width="60" align="right">
              <template #default="{ row }">
                <el-button size="small" text type="danger" title="Remove" @click="removeTable(row)">
                  <i class="fa-solid fa-xmark" />
                </el-button>
              </template>
            </el-table-column>
            <template #empty><span class="muted">No tables in this share yet.</span></template>
          </el-table>
        </section>

        <section class="drawer-section">
          <h3>Recipients</h3>
          <p class="muted">
            API consumers that may read this share. Manage consumers under APIs → Consumers.
          </p>
          <div class="row">
            <el-select
              v-model="consumerToGrant"
              filterable
              placeholder="Grant to a consumer"
              class="grow"
              data-testid="delta-share-consumer-select"
            >
              <el-option
                v-for="c in grantableConsumers"
                :key="c.id"
                :label="c.enabled ? c.name : `${c.name} (disabled)`"
                :value="c.id"
              />
            </el-select>
            <el-button
              :disabled="consumerToGrant === null"
              :loading="busy"
              data-testid="delta-share-grant"
              @click="grant"
            >
              Grant
            </el-button>
          </div>
          <el-table :data="active.recipients" size="small" class="section-table">
            <el-table-column label="Consumer" min-width="160">
              <template #default="{ row }">
                {{ row.name }}
                <span v-if="!row.enabled" class="muted">(disabled)</span>
              </template>
            </el-table-column>
            <el-table-column width="250" align="right">
              <template #default="{ row }">
                <el-button
                  size="small"
                  :data-testid="`delta-share-profile-${row.consumer_id}`"
                  @click="openProfile(row)"
                >
                  <i class="fa-solid fa-file-arrow-down btn-icon" /> Profile file
                </el-button>
                <el-button size="small" text type="danger" @click="revoke(row)">Revoke</el-button>
              </template>
            </el-table-column>
            <template #empty><span class="muted">Nobody can read this share yet.</span></template>
          </el-table>
        </section>
      </div>
    </el-drawer>

    <el-dialog
      v-model="profileOpen"
      :title="profileFor ? `Profile file for ${profileFor.name}` : 'Profile file'"
      width="620px"
      align-center
      @closed="profile = null"
    >
      <div v-if="!profile" class="profile-form">
        <p class="muted">
          A profile file holds a new API key for this consumer. Anyone with the file can read every
          share the consumer is granted, until the key is disabled or expires.
        </p>
        <el-form label-position="top">
          <el-form-item v-if="!activeIsRemote" label="Endpoint recipients reach this server at">
            <el-input
              v-model="profileEndpoint"
              :disabled="!!status?.endpoint"
              data-testid="delta-share-endpoint"
            >
              <template #append>/delta-sharing</template>
            </el-input>
            <p v-if="status?.endpoint" class="muted">Set by the server: {{ status.endpoint }}</p>
            <p v-else-if="endpointIsLoopback" class="field-warning">
              This address only works on this machine. Give the address other machines use (or set
              FLOWFILE_DELTA_SHARING_ENDPOINT on the server).
            </p>
          </el-form-item>
          <el-form-item label="Key expires after (days, empty = never)">
            <el-input-number v-model="profileDays" :min="1" :max="3650" controls-position="right" />
          </el-form-item>
        </el-form>
      </div>
      <div v-else class="profile-result" data-testid="delta-share-profile-result">
        <ol class="steps">
          <li>
            <strong>Save {{ profile.file_name }}</strong> somewhere fixed. The key in it (prefix
            <code>{{ profile.key_prefix }}</code
            >) is shown only once and reads every share this consumer is granted, so keep the file
            out of code and version control.
          </li>
          <li>Install the client: <code>pip install delta-sharing</code></li>
          <li>Point it at the file's full path and read a table:</li>
        </ol>
        <div class="row reader-head">
          <el-radio-group v-model="readerKind" size="small" data-testid="delta-share-reader-kind">
            <el-radio-button v-for="k in READER_KINDS" :key="k.key" :value="k.key">
              {{ k.label }}
            </el-radio-button>
          </el-radio-group>
          <el-select
            v-if="profile.table_urls.length > 1"
            v-model="readerTable"
            size="small"
            class="reader-table"
            data-testid="delta-share-reader-table"
          >
            <el-option v-for="t in profile.table_urls" :key="t" :label="t" :value="t" />
          </el-select>
        </div>
        <pre class="code-block" data-testid="delta-share-reader-code">{{ snippet }}</pre>
        <p v-if="readerKind === 'inline'" class="muted">
          Set <code>{{ TOKEN_ENV_VAR }}</code> to the key in the file before running this.
        </p>
        <p class="muted">
          {{ profile.table_urls.length }} table(s) readable now:
          <code v-for="t in profile.table_urls" :key="t" class="table-url">{{ t }}</code>
        </p>
        <details class="file-details">
          <summary>Show the profile file</summary>
          <pre class="code-block">{{ profileText }}</pre>
        </details>
      </div>
      <template #footer>
        <template v-if="!profile">
          <el-button @click="profileOpen = false">Cancel</el-button>
          <el-button
            type="primary"
            :loading="busy"
            data-testid="delta-share-profile-create"
            @click="createProfile"
          >
            Create profile
          </el-button>
        </template>
        <template v-else>
          <el-button @click="copy(snippet)">Copy code</el-button>
          <el-button @click="copy(profileText)">Copy file</el-button>
          <el-button type="primary" data-testid="delta-share-profile-save" @click="saveProfile">
            <i class="fa-solid fa-download btn-icon" /> Save {{ profile.file_name }}
          </el-button>
        </template>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from "vue";
import { ElMessage, ElMessageBox } from "element-plus";
import { flowfileCorebaseURL } from "../../../config/constants";
import { ApiConsumersApi, type ApiConsumer } from "../../api/apiConsumers.api";
import {
  DeltaSharingApi,
  type DeltaShare,
  type DeltaShareEligibleTable,
  type DeltaShareProfile,
  type DeltaShareRecipient,
  type DeltaShareTable,
  type DeltaSharingStatus,
} from "../../api/deltaSharing.api";
import { useCatalogStore } from "../../stores/catalog-store";
import { detailOf } from "../../utils/apiDetail";
import { copyTextEverywhere } from "../../utils/clipboardUtils";
import { saveFile } from "../../utils/tableExport";
import {
  addFailuresMessage,
  apiBase,
  isLoopbackEndpoint,
  keptIn,
  keptInChoices,
  type KeptIn,
  keptPick,
  placesOf,
  READER_KINDS,
  REMOTE_KEY_DAYS,
  readerSnippets,
  TOKEN_ENV_VAR,
  type ReaderKind,
  profileFileText,
  shareNameError,
  tablesToOffer,
} from "./deltaSharing";

const status = ref<DeltaSharingStatus | null>(null);
const shares = ref<DeltaShare[]>([]);
const consumers = ref<ApiConsumer[]>([]);
const loading = ref(false);
const creating = ref(false);
const busy = ref(false);
const newShare = reactive<{ name: string; description: string; source: KeptIn }>({
  name: "",
  description: "",
  source: "local",
});
const catalogStore = useCatalogStore();
const places = computed(() => placesOf(catalogStore.tree));
const keptInOptions = computed(() => keptInChoices(places.value, status.value?.enabled ?? true));
watch(
  keptInOptions,
  (options, before) => (newShare.source = keptPick(options, before, newShare.source)),
);
// Mounted before the catalog tree arrives: with this install's sharing off the remote's shares load once it does.
watch(
  () => places.value.remote,
  (remote, before) => {
    if (remote && !before && status.value && !status.value.enabled) load();
  },
);
const placeOf = (id: number) => (keptIn(id) === "hub" ? places.value.remote : places.value.local);
const newShareError = computed(() => shareNameError(newShare.name));

const drawerOpen = ref(false);
const active = ref<DeltaShare | null>(null);
const eligible = ref<DeltaShareEligibleTable[]>([]);
const eligibleLoading = ref(false);
const tablesToAdd = ref<number[]>([]);
const consumerToGrant = ref<number | null>(null);

const profileOpen = ref(false);
const profileFor = ref<DeltaShareRecipient | null>(null);
const profileEndpoint = ref(apiBase(flowfileCorebaseURL));
const profileDays = ref<number | undefined>(undefined);
const profile = ref<DeltaShareProfile | null>(null);

// A share holds only tables and consumers of the catalog that keeps it.
const activeIsRemote = computed(() => !!active.value && keptIn(active.value.id) === "hub");
const ofActive = (id: number) => keptIn(id) === (activeIsRemote.value ? "hub" : "local");
const offeredTables = computed(() =>
  tablesToOffer(
    eligible.value.filter((t) => ofActive(t.table_id)),
    active.value?.tables.map((t) => t.table_id) ?? [],
  ),
);
const grantableConsumers = computed(() => {
  const granted = new Set(active.value?.recipients.map((r) => r.consumer_id) ?? []);
  return consumers.value.filter((c) => !granted.has(c.id) && ofActive(c.id));
});
const endpointIsLoopback = computed(() => isLoopbackEndpoint(profileEndpoint.value));
const profileText = computed(() => (profile.value ? profileFileText(profile.value) : ""));
const readerKind = ref<ReaderKind>("pandas");
const readerTable = ref<string | null>(null);
const snippet = computed(() =>
  profile.value ? readerSnippets(profile.value, readerTable.value)[readerKind.value] : "",
);

async function load() {
  loading.value = true;
  try {
    status.value = await DeltaSharingApi.status();
    if (!status.value.enabled && !places.value.remote) {
      shares.value = [];
      return;
    }
    const [list, consumerList] = await Promise.all([
      DeltaSharingApi.listShares(),
      ApiConsumersApi.listConsumers(),
    ]);
    shares.value = list;
    consumers.value = consumerList;
    if (active.value) {
      active.value = list.find((s) => s.id === active.value?.id) ?? null;
    }
  } catch (e) {
    ElMessage.error(detailOf(e, "Failed to load shares"));
  } finally {
    loading.value = false;
  }
}

function replaceShare(updated: DeltaShare) {
  // An answer for a share the drawer no longer shows only updates the list.
  if (active.value?.id === updated.id) active.value = updated;
  shares.value = shares.value.map((s) => (s.id === updated.id ? updated : s));
}

async function createShare() {
  if (newShareError.value) return;
  creating.value = true;
  try {
    const share = await DeltaSharingApi.createShare(
      newShare.name.trim(),
      newShare.description.trim() || null,
      keptInOptions.value.length ? newShare.source : undefined,
    );
    shares.value = [...shares.value, share].sort((a, b) => a.name.localeCompare(b.name));
    newShare.name = "";
    newShare.description = "";
    openManage(share);
  } catch (e) {
    ElMessage.error(detailOf(e, "Failed to create the share"));
  } finally {
    creating.value = false;
  }
}

async function deleteShare(share: DeltaShare) {
  try {
    await ElMessageBox.confirm(
      `Delete share "${share.name}"? Its recipients lose access at once; the tables are not touched.`,
      "Delete share",
      { type: "warning", confirmButtonText: "Delete" },
    );
  } catch {
    return;
  }
  try {
    await DeltaSharingApi.deleteShare(share.id);
    shares.value = shares.value.filter((s) => s.id !== share.id);
    if (active.value?.id === share.id) drawerOpen.value = false;
  } catch (e) {
    ElMessage.error(detailOf(e, "Failed to delete the share"));
  }
}

// Bumped on every Manage, so a late answer never resets the picks of a drawer opened since.
let drawerOpening = 0;

function openManage(share: DeltaShare) {
  drawerOpening += 1;
  active.value = share;
  tablesToAdd.value = [];
  consumerToGrant.value = null;
  drawerOpen.value = true;
  loadEligible();
}

async function loadEligible() {
  eligibleLoading.value = true;
  try {
    eligible.value = await DeltaSharingApi.eligibleTables();
  } catch (e) {
    ElMessage.error(detailOf(e, "Failed to load catalog tables"));
  } finally {
    eligibleLoading.value = false;
  }
}

async function run(action: () => Promise<DeltaShare>, failure: string) {
  busy.value = true;
  try {
    replaceShare(await action());
    return true;
  } catch (e) {
    ElMessage.error(detailOf(e, failure));
    return false;
  } finally {
    busy.value = false;
  }
}

async function addTable() {
  const share = active.value;
  const ids = [...tablesToAdd.value];
  if (!share || ids.length === 0) return;
  const opening = drawerOpening;
  busy.value = true;
  try {
    const { share: updated, failures } = await DeltaSharingApi.addTables(share.id, ids);
    if (updated) replaceShare(updated);
    if (opening === drawerOpening) tablesToAdd.value = failures.map((f) => f.tableId);
    if (failures.length) {
      ElMessage({
        type: "error",
        duration: 8000,
        message: addFailuresMessage(failures, eligible.value),
        customClass: "message-lines",
      });
    }
  } finally {
    busy.value = false;
  }
}

async function removeTable(row: DeltaShareTable) {
  const share = active.value;
  if (!share) return;
  await run(() => DeltaSharingApi.removeTable(share.id, row.id), "Failed to remove the table");
}

async function setHistory(row: DeltaShareTable, value: boolean) {
  const share = active.value;
  if (!share) return;
  await run(
    () => DeltaSharingApi.updateTable(share.id, row.id, { share_history: value }),
    "Failed to update the table",
  );
}

async function grant() {
  const share = active.value;
  const consumerId = consumerToGrant.value;
  if (!share || consumerId === null) return;
  const opening = drawerOpening;
  const granted = await run(
    () => DeltaSharingApi.grant(share.id, consumerId),
    "Failed to grant the share",
  );
  if (granted && opening === drawerOpening) consumerToGrant.value = null;
}

async function revoke(row: DeltaShareRecipient) {
  const share = active.value;
  if (!share) return;
  await run(() => DeltaSharingApi.revoke(share.id, row.consumer_id), "Failed to revoke");
}

function openProfile(row: DeltaShareRecipient) {
  profileFor.value = row;
  profile.value = null;
  profileDays.value = activeIsRemote.value ? REMOTE_KEY_DAYS : undefined;
  profileOpen.value = true;
}

async function createProfile() {
  const share = active.value;
  const recipient = profileFor.value;
  if (!share || !recipient) return;
  busy.value = true;
  try {
    profile.value = await DeltaSharingApi.createProfile(share.id, {
      consumer_id: recipient.consumer_id,
      endpoint: status.value?.endpoint || activeIsRemote.value ? undefined : profileEndpoint.value,
      expires_in_days: profileDays.value ?? null,
    });
    readerKind.value = "pandas";
    readerTable.value = profile.value.table_urls[0] ?? null;
  } catch (e) {
    ElMessage.error(detailOf(e, "Failed to create the profile"));
  } finally {
    busy.value = false;
  }
}

async function saveProfile() {
  if (!profile.value) return;
  const blob = new Blob([profileText.value], { type: "application/json" });
  await saveFile(blob, profile.value.file_name, {
    name: "Delta Sharing profile",
    extensions: ["share"],
  });
}

async function copy(text: string) {
  if (await copyTextEverywhere(text)) ElMessage.success("Copied");
  else ElMessage.error("Copy failed");
}

onMounted(load);
</script>

<style scoped src="./apiSubPanel.css"></style>

<style scoped>
.delta-sharing-panel {
  padding: 0;
}
.block {
  margin-bottom: 16px;
}
.kept-in {
  width: 180px;
}
.place-tag {
  margin-left: 8px;
  font-size: 11px;
  color: var(--color-text-secondary);
}
.shares-table,
.section-table {
  width: 100%;
}
.section-table {
  margin-top: 8px;
}
.field-error,
.refusal {
  color: var(--color-danger, #c0392b);
  font-size: 12px;
  margin: 4px 0 0;
}
.field-warning {
  color: var(--color-warning, #b7791f);
  font-size: 12px;
  margin: 4px 0 0;
  line-height: 1.4;
}
.option-note {
  float: right;
  color: var(--color-text-secondary);
  font-size: 12px;
  margin-left: 12px;
}
.steps {
  margin: 0 0 8px;
  padding-left: 18px;
  font-size: 13px;
  line-height: 1.6;
}
.steps code,
.muted code {
  font-family: var(--font-mono, monospace);
  font-size: 12px;
}
.reader-head {
  justify-content: space-between;
  margin-top: 4px;
}
.reader-table {
  width: 240px;
}
.table-url {
  margin-left: 6px;
}
.file-details summary {
  cursor: pointer;
  font-size: 12px;
  color: var(--color-text-secondary);
}
.code-block {
  background-color: var(--color-background-secondary);
  border: 1px solid var(--color-border-primary);
  border-radius: 6px;
  padding: 10px 12px;
  font-family: var(--font-mono, monospace);
  font-size: 12px;
  white-space: pre-wrap;
  word-break: break-all;
  margin: 6px 0 12px;
}
</style>
