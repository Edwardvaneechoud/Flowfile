<template>
  <div class="server-panel">
    <div class="mb-3">
      <h2 class="page-title">Server</h2>
      <p v-if="setBy" class="page-description">
        A copy of the AI policy set by {{ setBy }}, and what AI read on this server.
      </p>
      <p v-else class="page-description">
        What AI may do on this server, for everyone on it, and what it read. A provider is offered
        to everyone on the
        <button type="button" class="inline-link" @click="emit('navigate', 'providers')">
          Providers tab</button
        >.
      </p>
    </div>

    <div class="card mb-3" data-testid="ai-server-policy">
      <div class="card-header">
        <h3 class="card-title">Policy</h3>
        <span v-if="locked" class="badge"><i class="fa-solid fa-lock"></i> Read-only</span>
      </div>
      <div v-if="loading" class="loading-state">
        <div class="loading-spinner"></div>
        <p>Loading the policy...</p>
      </div>
      <template v-else-if="rules">
        <div v-if="setBy" class="policy-notice">
          <AiPolicyNote :set-by="setBy" :note="note">
            <button type="button" class="btn btn-secondary" @click="emit('navigate', 'providers')">
              Open Providers
            </button>
          </AiPolicyNote>
        </div>

        <section class="setting">
          <div class="setting__head">
            <div class="setting__text">
              <span class="setting__name">Providers that may answer</span>
              <span class="setting__desc">
                {{
                  locked
                    ? shownNames.length
                      ? "These may answer."
                      : "None may answer yet."
                    : anyProvider
                      ? "No provider is ruled out."
                      : `${rules.providers?.length ?? 0} of ${providerNames.length} selected.`
                }}
              </span>
            </div>
            <el-segmented
              v-if="!locked"
              v-model="anyProvider"
              :options="PROVIDER_SCOPES"
              aria-label="Providers that may answer"
            />
          </div>
          <div v-if="locked ? shownNames.length : !anyProvider" class="chips">
            <label
              v-for="name in shownNames"
              :key="name"
              class="chip"
              :class="{ 'chip--disabled': locked }"
            >
              <input
                type="checkbox"
                :checked="locked || rules.providers?.includes(name)"
                :disabled="locked"
                :data-testid="`ai-policy-provider-${name}`"
                @change="toggleProvider(name, ($event.target as HTMLInputElement).checked)"
              />
              <i class="fa-solid fa-check chip__check"></i>
              <span>{{ labelOf(name) }}</span>
            </label>
          </div>
        </section>

        <section class="setting">
          <div class="setting__text">
            <span class="setting__name">Models that may answer</span>
            <span class="setting__desc">
              {{
                locked
                  ? "A provider with no list here may use any model."
                  : "Pick or type the models of a provider. Empty: any model of that provider."
              }}
            </span>
          </div>
          <div v-if="listedProviders.length" class="model-grid">
            <div v-for="name in listedProviders" :key="name" class="model-field">
              <label class="model-field__label" :for="`ai-policy-models-${name}`">{{
                labelOf(name)
              }}</label>
              <el-select
                :id="`ai-policy-models-${name}`"
                :model-value="rules.models[name] ?? []"
                multiple
                filterable
                allow-create
                default-first-option
                :reserve-keyword="false"
                :disabled="locked"
                placeholder="Any model"
                no-data-text="Type a model name and press Enter"
                popper-class="model-select-dropdown"
                :data-testid="`ai-policy-models-${name}`"
                @update:model-value="setModels(name, $event)"
              >
                <el-option v-for="model in knownModels(name)" :key="model" :value="model" />
              </el-select>
            </div>
          </div>
          <p v-else class="hint-text">No provider with a model list is selected.</p>
        </section>

        <section class="setting setting--row">
          <div class="setting__text">
            <span class="setting__name">Personal keys</span>
            <span class="setting__desc">
              People may use a provider key of their own.
              <template v-if="locked">Administrators always can.</template>
            </span>
          </div>
          <span v-if="locked" class="setting__state">{{ rules.personal_keys ? "On" : "Off" }}</span>
          <el-switch
            v-model="rules.personal_keys"
            :disabled="locked"
            aria-label="People may use a provider key of their own"
            data-testid="ai-policy-personal-keys"
          />
        </section>

        <section class="setting setting--row">
          <div class="setting__text">
            <span class="setting__name">Data values</span>
            <span class="setting__desc">
              {{
                locked
                  ? rules.send_values
                    ? "Data values may be sent to a model."
                    : "Models get names and types only."
                  : "Data values may be sent to a model. Off: names and types only."
              }}
            </span>
          </div>
          <span v-if="locked" class="setting__state">{{ rules.send_values ? "On" : "Off" }}</span>
          <el-switch
            v-model="rules.send_values"
            :disabled="locked"
            aria-label="Data values may be sent to a model"
            data-testid="ai-policy-send-values"
          />
        </section>

        <section class="setting">
          <div class="setting__head">
            <div class="setting__text">
              <span class="setting__name">Who may use AI</span>
              <span class="setting__desc">
                {{
                  everyone
                    ? "Everyone on this server."
                    : "The selected groups. Administrators can always use AI."
                }}
              </span>
            </div>
            <el-segmented
              v-model="everyone"
              :options="PEOPLE_SCOPES"
              :disabled="locked"
              aria-label="Who may use AI"
            />
          </div>
          <template v-if="!everyone">
            <div v-if="shownGroups.length" class="chips">
              <label
                v-for="group in shownGroups"
                :key="group.id"
                class="chip"
                :class="{ 'chip--disabled': locked }"
              >
                <input
                  type="checkbox"
                  :checked="rules.groups?.includes(group.id)"
                  :disabled="locked"
                  @change="toggleGroup(group.id, ($event.target as HTMLInputElement).checked)"
                />
                <i class="fa-solid fa-check chip__check"></i>
                <span>{{ group.name }}</span>
              </label>
            </div>
            <p v-else class="hint-text">
              {{ locked ? "No group is selected." : "No user groups yet." }}
            </p>
          </template>
        </section>

        <div v-if="!locked" class="card-footer save-bar">
          <span class="save-bar__status" :class="{ 'save-bar__status--dirty': dirty }">
            <template v-if="dirty"><i class="fa-solid fa-circle"></i> Unsaved changes</template>
          </span>
          <div class="save-bar__actions">
            <el-button v-if="dirty" :disabled="saving" @click="discard">Discard</el-button>
            <el-button
              type="primary"
              :loading="saving"
              :disabled="!dirty"
              data-testid="ai-policy-save"
              @click="save"
            >
              Save policy
            </el-button>
          </div>
        </div>
      </template>
      <div v-else class="card-content">
        <p class="hint-text">{{ loadError }}</p>
      </div>
    </div>

    <div class="card" data-testid="ai-server-activity">
      <div class="card-header">
        <h3 class="card-title">What AI read</h3>
        <button
          type="button"
          class="icon-btn"
          title="Refresh"
          aria-label="Refresh"
          :disabled="activityLoading"
          @click="firstPage()"
        >
          <i class="fa-solid fa-rotate" :class="{ 'fa-spin': activityLoading }"></i>
        </button>
      </div>
      <div
        v-if="activity.length"
        class="activity-scroll"
        :class="{ 'is-loading': activityLoading }"
      >
        <table class="styled-table activity-table">
          <colgroup>
            <col class="col-when" />
            <col class="col-who" />
            <col class="col-what" />
            <col class="col-model" />
            <col class="col-sent" />
            <col />
            <col class="col-tokens" />
          </colgroup>
          <thead>
            <tr>
              <th>When</th>
              <th>Who</th>
              <th>What</th>
              <th>Model</th>
              <th>Sent</th>
              <th>Data</th>
              <th class="num">Tokens</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="line in activity" :key="line.id" data-testid="ai-activity-row">
              <td class="muted">{{ when(line.at) }}</td>
              <td>{{ line.username ?? `user ${line.user_id}` }}</td>
              <td>
                {{ line.kind }}<span v-if="line.outcome" class="muted"> · {{ line.outcome }}</span>
              </td>
              <td :title="modelOf(line)">{{ modelOf(line) }}</td>
              <td :title="sentOf(line)">{{ sentOf(line) }}</td>
              <td>
                <el-tooltip
                  v-if="line.sources.length"
                  placement="top-start"
                  :show-after="200"
                  popper-class="activity-sources-tip"
                >
                  <template #content>
                    <div v-for="(source, i) in line.sources" :key="i">{{ sourceText(source) }}</div>
                  </template>
                  <span class="sources">
                    <span
                      v-for="(source, i) in line.sources.slice(0, SOURCES_SHOWN)"
                      :key="i"
                      class="source-chip"
                      >{{ shortName(source) }}</span
                    >
                    <span v-if="line.sources.length > SOURCES_SHOWN" class="source-more">
                      +{{ line.sources.length - SOURCES_SHOWN }} more
                    </span>
                  </span>
                </el-tooltip>
              </td>
              <td class="num">
                {{ line.total_tokens ? line.total_tokens.toLocaleString() : "" }}
              </td>
            </tr>
          </tbody>
        </table>
      </div>
      <div v-else-if="activityLoading" class="loading-state">
        <div class="loading-spinner"></div>
      </div>
      <div v-else-if="activityError" class="empty-state">
        <p>{{ activityError }}</p>
      </div>
      <div v-else class="empty-state">
        <i class="fa-regular fa-eye"></i>
        <p>No AI request yet.</p>
      </div>
      <div v-if="total > 0" class="card-footer pager" data-testid="ai-activity-pager">
        <span class="pager__range"
          >{{ pageStart }}–{{ pageEnd }} of {{ total.toLocaleString() }}</span
        >
        <div class="pager__controls">
          <el-select
            :model-value="pageSize"
            size="small"
            class="pager__size"
            aria-label="Rows per page"
            @update:model-value="setPageSize"
          >
            <el-option
              v-for="size in PAGE_SIZES"
              :key="size"
              :label="`${size} / page`"
              :value="size"
            />
          </el-select>
          <button
            type="button"
            class="icon-btn"
            aria-label="Previous page"
            :disabled="page === 0 || activityLoading"
            @click="loadPage(page - 1)"
          >
            <i class="fa-solid fa-chevron-left"></i>
          </button>
          <span class="pager__page"
            >Page {{ page + 1 }} of {{ Math.max(1, Math.ceil(total / pageSize)) }}</span
          >
          <button
            type="button"
            class="icon-btn"
            aria-label="Next page"
            data-testid="ai-activity-next"
            :disabled="!more || activityLoading"
            @click="loadPage(page + 1)"
          >
            <i class="fa-solid fa-chevron-right"></i>
          </button>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
// The Server tab of Settings, AI: an administrator of a server with several users sets its AI policy and reads
// what AI read. Shown read-only when the server's extension sets the policy.
import { computed, onMounted, ref, watch } from "vue";
import {
  ElButton,
  ElMessage,
  ElOption,
  ElSegmented,
  ElSelect,
  ElSwitch,
  ElTooltip,
} from "element-plus";
import { UserGroupsApi } from "../../api/userGroups.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import type { UserGroup } from "../../types/sharing.types";
import { fetchAiActivity, fetchServerAiPolicy, saveServerAiPolicy } from "./api";
import AiPolicyNote from "./AiPolicyNote.vue";
import { answering, shownProvider } from "./aiProviderTypes";
import type {
  AiActivityLine,
  AiPolicyNote as PolicyNote,
  AiPolicyRules,
  ServerAiPolicy,
} from "./aiProviderTypes";
import { LOCAL_PROVIDER_ID, LOCAL_PROVIDER_LABEL } from "./localModelApi";

const emit = defineEmits<{
  (e: "navigate", tab: string): void;
}>();

const aiSettings = useAiSettingsStore();

const PROVIDER_SCOPES = [
  { label: "Any provider", value: true },
  { label: "Only selected", value: false },
];
const PEOPLE_SCOPES = [
  { label: "Everyone", value: true },
  { label: "Selected groups", value: false },
];
const PAGE_SIZES = [25, 50, 100];
const SOURCES_SHOWN = 2;

const rules = ref<AiPolicyRules | null>(null);
const savedRules = ref<string>("");
const setBy = ref<string | null>(null);
const note = ref<PolicyNote | null>(null);
const loading = ref(true);
const loadError = ref("The policy could not be read.");
const saving = ref(false);
const groups = ref<UserGroup[]>([]);

const activity = ref<AiActivityLine[]>([]);
const activityLoading = ref(false);
const activityError = ref<string | null>(null);
const pageSize = ref(25);
const total = ref(0);
const more = ref(false);
// cursors[i] is the `before` that loads page i; page 0 needs none.
const cursors = ref<(string | undefined)[]>([undefined]);
const page = ref(0);

const locked = computed(() => setBy.value !== null);
const providerNames = computed(() => {
  const names = aiSettings.providers.map((p) => p.provider);
  return names.includes(LOCAL_PROVIDER_ID) ? names : [LOCAL_PROVIDER_ID, ...names];
});
// A policy that is only read shows what it picks, not what it could.
const shownNames = computed(() => (locked.value && rules.value?.providers) || providerNames.value);
const shownGroups = computed(() =>
  locked.value ? groups.value.filter((g) => rules.value?.groups?.includes(g.id)) : groups.value,
);
const listedProviders = computed(() =>
  providerNames.value.filter(
    (name) =>
      name !== LOCAL_PROVIDER_ID && (rules.value?.providers ?? providerNames.value).includes(name),
  ),
);
const dirty = computed(
  () => rules.value !== null && JSON.stringify(rules.value) !== savedRules.value,
);

const anyProvider = computed({
  get: () => rules.value?.providers === null,
  set: (any: boolean) => {
    if (rules.value) rules.value.providers = any ? null : [...providerNames.value];
  },
});
const everyone = computed({
  get: () => rules.value?.groups === null,
  set: (all: boolean) => {
    if (rules.value) rules.value.groups = all ? null : [];
  },
});

const labelOf = (name: string): string =>
  name === LOCAL_PROVIDER_ID ? LOCAL_PROVIDER_LABEL : shownProvider(name, aiSettings.policy);

// The models a provider is known to offer here, plus any the policy already names.
const knownModels = (name: string): string[] => {
  const meta = aiSettings.providers.find((p) => p.provider === name);
  const offered = meta ? answering(meta) : { defaultModel: null, models: [] };
  const list = [...offered.models, ...(offered.defaultModel ? [offered.defaultModel] : [])];
  return [...new Set([...list, ...(rules.value?.models[name] ?? [])])];
};

const toggled = <T,>(list: T[] | null, item: T, on: boolean): T[] =>
  on ? [...new Set([...(list ?? []), item])] : (list ?? []).filter((kept) => kept !== item);

const toggleProvider = (name: string, on: boolean): void => {
  if (rules.value) rules.value.providers = toggled(rules.value.providers, name, on);
};
const toggleGroup = (id: number, on: boolean): void => {
  if (rules.value) rules.value.groups = toggled(rules.value.groups, id, on);
};
const setModels = (name: string, picked: string[]): void => {
  if (!rules.value) return;
  const listed = [...new Set(picked.map((model) => model.trim()).filter(Boolean))];
  const models = { ...rules.value.models };
  if (listed.length) models[name] = listed;
  else delete models[name];
  rules.value.models = models;
};

const keep = (policy: AiPolicyRules): void => {
  rules.value = policy;
  savedRules.value = JSON.stringify(policy);
};
const discard = (): void => {
  if (savedRules.value) rules.value = JSON.parse(savedRules.value);
};

const save = async (): Promise<void> => {
  if (!rules.value) return;
  saving.value = true;
  try {
    const saved = await saveServerAiPolicy(rules.value);
    keep(saved.policy);
    ElMessage.success("Policy saved");
    // every picker and the data switch read what the policy now allows
    await aiSettings.loadProviders();
  } catch (error) {
    ElMessage.error((error as Error).message);
  } finally {
    saving.value = false;
  }
};

const when = (at: string | null): string =>
  at ? new Date(at.endsWith("Z") || at.includes("+") ? at : `${at}Z`).toLocaleString() : "";
// A stored model carries the prefix its provider's library call takes; the table shows the model's own name.
const modelOf = (line: AiActivityLine): string => {
  const model = (line.model ?? "").replace(/^[a-z_]+\//, (prefix) =>
    prefix === `${line.provider}/` || line.provider === LOCAL_PROVIDER_ID ? "" : prefix,
  );
  const provider =
    line.provider === LOCAL_PROVIDER_ID ? "on-device" : line.provider && labelOf(line.provider);
  return [provider, model].filter(Boolean).join(" · ");
};
const LEVELS: Record<string, string> = {
  nothing: "Only their words",
  structure: "Names and types",
  values: "Names, types and values",
};
const sentOf = (line: AiActivityLine): string =>
  line.level ? (LEVELS[line.level] ?? line.level) : "";
const sourceText = (source: AiActivityLine["sources"][number]): string => {
  const columns = source.columns ? ` (${source.columns} columns)` : "";
  return `${source.name ?? source.kind ?? "?"}${columns}`;
};
const shortName = (source: AiActivityLine["sources"][number]): string => {
  const name = source.name ?? source.kind ?? "?";
  return name.split(".").pop() || name;
};

const pageStart = computed(() => (activity.value.length ? page.value * pageSize.value + 1 : 0));
const pageEnd = computed(() => page.value * pageSize.value + activity.value.length);

const loadPage = async (index: number): Promise<void> => {
  activityLoading.value = true;
  activityError.value = null;
  try {
    const answered = await fetchAiActivity(pageSize.value, cursors.value[index]);
    activity.value = answered.requests;
    more.value = answered.more;
    total.value = answered.total;
    page.value = index;
    const last = answered.requests[answered.requests.length - 1];
    if (answered.more && last) cursors.value[index + 1] = last.id;
  } catch {
    activityError.value = "What AI read could not be loaded.";
  } finally {
    activityLoading.value = false;
  }
};
const firstPage = (): Promise<void> => {
  cursors.value = [undefined];
  return loadPage(0);
};
const setPageSize = (size: number): void => {
  pageSize.value = size;
  void firstPage();
};

const show = (held: ServerAiPolicy): void => {
  keep(held.policy);
  setBy.value = held.setBy;
  note.value = held.note;
};
// The page reads the policy again while it is open; one set elsewhere is then read again here too.
watch(
  () => aiSettings.policy,
  async () => {
    if (!locked.value) return;
    const held = await fetchServerAiPolicy().catch(() => null);
    if (held) show(held);
  },
);

onMounted(async () => {
  void firstPage();
  try {
    const [held, listed] = await Promise.all([
      fetchServerAiPolicy(),
      UserGroupsApi.list(true).catch(() => [] as UserGroup[]),
    ]);
    show(held);
    groups.value = listed;
  } catch (error) {
    const detail = (error as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
    if (detail) loadError.value = detail;
  } finally {
    loading.value = false;
  }
});
</script>

<style scoped src="./aiSettingsShared.css"></style>
<style scoped>
.policy-notice {
  padding: var(--spacing-4) var(--spacing-5) 0;
}

.setting {
  padding: var(--spacing-4) var(--spacing-5);
}

.setting + .setting {
  border-top: 1px solid var(--color-border-light);
}

.setting__head,
.setting--row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-4);
}

.setting__head {
  flex-wrap: wrap;
}

.setting__text {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}

.setting__name {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.setting__desc {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.setting :deep(.el-segmented) {
  --el-segmented-bg-color: var(--color-background-secondary);
  --el-segmented-item-selected-bg-color: var(--color-accent);
  --el-segmented-item-selected-color: #fff;
  --el-segmented-color: var(--color-text-secondary);
  --el-segmented-item-hover-bg-color: var(--color-background-muted);
  --el-segmented-item-hover-color: var(--color-text-primary);
  --el-border-radius-base: var(--border-radius-md);
  padding: 3px;
  box-shadow: inset 0 0 0 1px var(--color-border-light);
  font-size: var(--font-size-xs);
}

.setting__state {
  margin-left: auto;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.setting :deep(.el-switch) {
  --el-switch-on-color: var(--color-accent);
  flex-shrink: 0;
}

.chips {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-2);
  margin-top: var(--spacing-3);
}

.chip {
  position: relative;
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-full);
  background-color: var(--color-background-primary);
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
  cursor: pointer;
  user-select: none;
  transition:
    border-color var(--transition-fast),
    background-color var(--transition-fast);
}

.chip:hover {
  border-color: var(--color-border-secondary);
}

.chip input {
  position: absolute;
  width: 1px;
  height: 1px;
  opacity: 0;
  pointer-events: none;
}

.chip__check {
  display: none;
  font-size: 10px;
  color: var(--color-accent);
}

.chip:has(input:checked) {
  border-color: var(--color-accent);
  background-color: var(--color-accent-subtle);
  color: var(--color-text-primary);
}

.chip:has(input:checked) .chip__check {
  display: inline;
}

.chip:has(input:focus-visible) {
  box-shadow: 0 0 0 3px var(--color-focus-ring);
}

.chip--disabled,
.chip--disabled:hover {
  opacity: 0.6;
  cursor: not-allowed;
}

.model-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
  gap: var(--spacing-3) var(--spacing-4);
  margin-top: var(--spacing-3);
}

.model-field {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  min-width: 0;
}

.model-field__label {
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-secondary);
}

.model-field :deep(.el-select__wrapper) {
  min-height: 34px;
  background-color: var(--color-background-secondary);
  border-radius: var(--border-radius-md);
  box-shadow: inset 0 0 0 1px var(--color-border-primary);
  transition:
    box-shadow 0.15s ease,
    background-color 0.15s ease;
}

.model-field :deep(.el-select__wrapper:hover) {
  box-shadow: inset 0 0 0 1px var(--color-border-secondary);
}

.model-field :deep(.el-select__wrapper.is-focused) {
  background-color: var(--color-background-primary);
  box-shadow:
    inset 0 0 0 1px var(--color-accent),
    0 0 0 3px var(--color-accent-subtle);
}

.save-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-3);
}

.save-bar__status {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.save-bar__status--dirty i {
  margin-right: var(--spacing-1);
  font-size: 7px;
  vertical-align: middle;
  color: var(--color-warning);
}

.save-bar__actions {
  display: flex;
  gap: var(--spacing-2);
}

.icon-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
}

.icon-btn:hover:not(:disabled) {
  background-color: var(--color-background-secondary);
  color: var(--color-text-primary);
}

.icon-btn:disabled {
  cursor: default;
}

.activity-scroll {
  overflow-x: auto;
  transition: opacity var(--transition-fast);
}

.activity-scroll.is-loading {
  opacity: 0.55;
}

.activity-table {
  min-width: 900px;
}

.activity-table th,
.activity-table td {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  border-right: none !important;
}

.activity-table thead th {
  position: static;
  box-shadow: none;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-tertiary);
  text-transform: uppercase;
  letter-spacing: 0.04em;
}

.activity-table .col-when {
  width: 168px;
}

.activity-table .col-who {
  width: 110px;
}

.activity-table .col-what {
  width: 150px;
}

.activity-table .col-model {
  width: 180px;
}

.activity-table .col-sent {
  width: 170px;
}

.activity-table .col-tokens {
  width: 90px;
}

.activity-table .num {
  text-align: right;
  font-variant-numeric: tabular-nums;
}

.sources {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 100%;
  overflow: hidden;
  vertical-align: middle;
  cursor: default;
}

.source-chip {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  padding: 1px var(--spacing-2);
  border-radius: var(--border-radius-full);
  background-color: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.source-more {
  flex-shrink: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.pager {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-3);
  flex-wrap: wrap;
}

.pager__range,
.pager__page {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}

.pager__controls {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.pager__size {
  width: 110px;
}
</style>
<style>
.activity-sources-tip {
  max-width: 420px;
  line-height: 1.6;
}
</style>
