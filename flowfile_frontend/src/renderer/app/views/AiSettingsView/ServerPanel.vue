<template>
  <div>
    <div class="mb-3">
      <h2 class="page-title">Server</h2>
      <p class="page-description">
        What AI may do on this server, for everyone on it, and what it read. A provider is offered
        to everyone on the Providers tab.
      </p>
    </div>

    <div class="card mb-3" data-testid="ai-server-policy">
      <div class="card-header">
        <h3 class="card-title">Policy</h3>
      </div>
      <div class="card-content">
        <div v-if="loading" class="loading-state">
          <div class="loading-spinner"></div>
          <p>Loading the policy...</p>
        </div>
        <template v-else-if="rules">
          <div v-if="setBy" class="info-box" data-testid="ai-policy-set-elsewhere">
            <i class="fa-solid fa-circle-info"></i>
            <div class="info-body">
              <p>
                <strong>Set by {{ setBy }}.</strong> This server's AI policy cannot be changed here.
              </p>
            </div>
          </div>

          <div class="form-field">
            <label class="form-label">Providers that may answer</label>
            <label class="checkbox-label">
              <input v-model="anyProvider" type="checkbox" :disabled="locked" />
              <span>Any provider</span>
            </label>
            <div v-if="!anyProvider" class="option-grid">
              <label v-for="name in providerNames" :key="name" class="checkbox-label">
                <input
                  type="checkbox"
                  :checked="rules.providers?.includes(name)"
                  :disabled="locked"
                  :data-testid="`ai-policy-provider-${name}`"
                  @change="toggleProvider(name, ($event.target as HTMLInputElement).checked)"
                />
                <span>{{ name === "local" ? "On-device model" : name }}</span>
              </label>
            </div>
          </div>

          <div class="form-field">
            <label class="form-label">Models that may answer</label>
            <p class="hint-text">
              Per provider, separated by commas. Empty: any model of that provider.
            </p>
            <div v-for="name in listedProviders" :key="name" class="model-row">
              <span class="model-row__name">{{ name }}</span>
              <input
                class="form-input"
                type="text"
                :value="(rules.models[name] ?? []).join(', ')"
                :disabled="locked"
                :data-testid="`ai-policy-models-${name}`"
                placeholder="any model"
                @change="setModels(name, ($event.target as HTMLInputElement).value)"
              />
            </div>
          </div>

          <div class="form-field">
            <label class="checkbox-label">
              <input
                v-model="rules.personal_keys"
                type="checkbox"
                :disabled="locked"
                data-testid="ai-policy-personal-keys"
              />
              <span>People may use a provider key of their own</span>
            </label>
            <label class="checkbox-label">
              <input
                v-model="rules.send_values"
                type="checkbox"
                :disabled="locked"
                data-testid="ai-policy-send-values"
              />
              <span>Data values may be sent to a model (off: names and types only)</span>
            </label>
          </div>

          <div class="form-field">
            <label class="form-label">Who may use AI</label>
            <label class="checkbox-label">
              <input v-model="everyone" type="checkbox" :disabled="locked" />
              <span>Everyone on this server</span>
            </label>
            <div v-if="!everyone" class="option-grid">
              <label v-for="group in groups" :key="group.id" class="checkbox-label">
                <input
                  type="checkbox"
                  :checked="rules.groups?.includes(group.id)"
                  :disabled="locked"
                  @change="toggleGroup(group.id, ($event.target as HTMLInputElement).checked)"
                />
                <span>{{ group.name }}</span>
              </label>
              <p v-if="groups.length === 0" class="hint-text">
                No user groups yet. Administrators can always use AI.
              </p>
            </div>
          </div>

          <div v-if="!locked" class="form-actions">
            <el-button type="primary" :loading="saving" data-testid="ai-policy-save" @click="save">
              Save policy
            </el-button>
          </div>
        </template>
        <p v-else class="hint-text">{{ loadError }}</p>
      </div>
    </div>

    <div class="card" data-testid="ai-server-activity">
      <div class="card-header">
        <h3 class="card-title">What AI read</h3>
      </div>
      <div class="card-content">
        <p class="hint-text">
          Every AI request on this server: who asked, through which model, and which data went with
          it. Never a person's words, an answer or a row.
        </p>
        <table v-if="activity.length" class="styled-table activity-table">
          <thead>
            <tr>
              <th>When</th>
              <th>Who</th>
              <th>What</th>
              <th>Model</th>
              <th>Sent</th>
              <th>Data</th>
              <th>Tokens</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="line in activity" :key="line.id" data-testid="ai-activity-row">
              <td>{{ when(line.at) }}</td>
              <td>{{ line.username ?? `user ${line.user_id}` }}</td>
              <td>{{ line.kind }}{{ line.outcome ? ` · ${line.outcome}` : "" }}</td>
              <td>{{ modelOf(line) }}</td>
              <td>{{ sentOf(line) }}</td>
              <td>{{ dataOf(line) }}</td>
              <td>{{ line.total_tokens || "" }}</td>
            </tr>
          </tbody>
        </table>
        <p v-else-if="!activityLoading" class="hint-text">No AI request yet.</p>
        <div v-if="more" class="form-actions">
          <el-button :loading="activityLoading" @click="loadActivity(true)">Show more</el-button>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
// The Server tab of Settings, AI: an administrator of a server with several users sets its AI policy and reads
// what AI read. Shown read-only when the server's extension sets the policy.
import { computed, onMounted, ref } from "vue";
import { ElButton, ElMessage } from "element-plus";
import { UserGroupsApi } from "../../api/userGroups.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import type { UserGroup } from "../../types/sharing.types";
import { fetchAiActivity, fetchServerAiPolicy, saveServerAiPolicy } from "./api";
import type { AiActivityLine, AiPolicyRules } from "./aiProviderTypes";
import { LOCAL_PROVIDER_ID } from "./localModelApi";

const aiSettings = useAiSettingsStore();

const rules = ref<AiPolicyRules | null>(null);
const setBy = ref<string | null>(null);
const loading = ref(true);
const loadError = ref("The policy could not be read.");
const saving = ref(false);
const groups = ref<UserGroup[]>([]);
const activity = ref<AiActivityLine[]>([]);
const more = ref(false);
const activityLoading = ref(false);

const locked = computed(() => setBy.value !== null);
const providerNames = computed(() => {
  const names = aiSettings.providers.map((p) => p.provider);
  return names.includes(LOCAL_PROVIDER_ID) ? names : [LOCAL_PROVIDER_ID, ...names];
});
const listedProviders = computed(() =>
  providerNames.value.filter(
    (name) =>
      name !== LOCAL_PROVIDER_ID && (rules.value?.providers ?? providerNames.value).includes(name),
  ),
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

const toggled = <T,>(list: T[] | null, item: T, on: boolean): T[] =>
  on ? [...new Set([...(list ?? []), item])] : (list ?? []).filter((kept) => kept !== item);

const toggleProvider = (name: string, on: boolean): void => {
  if (rules.value) rules.value.providers = toggled(rules.value.providers, name, on);
};
const toggleGroup = (id: number, on: boolean): void => {
  if (rules.value) rules.value.groups = toggled(rules.value.groups, id, on);
};
const setModels = (name: string, text: string): void => {
  if (!rules.value) return;
  const listed = text
    .split(",")
    .map((model) => model.trim())
    .filter(Boolean);
  const models = { ...rules.value.models };
  if (listed.length) models[name] = listed;
  else delete models[name];
  rules.value.models = models;
};

const save = async (): Promise<void> => {
  if (!rules.value) return;
  saving.value = true;
  try {
    const saved = await saveServerAiPolicy(rules.value);
    rules.value = saved.policy;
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
  const provider = line.provider === LOCAL_PROVIDER_ID ? "on-device" : line.provider;
  return [provider, model].filter(Boolean).join(" · ");
};
const LEVELS: Record<string, string> = {
  nothing: "Only their words",
  structure: "Names and types",
  values: "Names, types and values",
};
const sentOf = (line: AiActivityLine): string =>
  line.level ? (LEVELS[line.level] ?? line.level) : "";
const dataOf = (line: AiActivityLine): string =>
  line.sources
    .map((source) => {
      const columns = source.columns ? ` (${source.columns} columns)` : "";
      return `${source.name ?? source.kind ?? "?"}${columns}`;
    })
    .join(", ");

const loadActivity = async (older = false): Promise<void> => {
  activityLoading.value = true;
  try {
    const before = older ? activity.value[activity.value.length - 1]?.id : undefined;
    const answered = await fetchAiActivity(before);
    activity.value = older ? [...activity.value, ...answered.requests] : answered.requests;
    more.value = answered.more;
  } catch {
    more.value = false;
  } finally {
    activityLoading.value = false;
  }
};

onMounted(async () => {
  try {
    const [held, listed] = await Promise.all([
      fetchServerAiPolicy(),
      UserGroupsApi.list(true).catch(() => [] as UserGroup[]),
    ]);
    rules.value = held.policy;
    setBy.value = held.setBy;
    groups.value = listed;
  } catch (error) {
    const detail = (error as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
    if (detail) loadError.value = detail;
  } finally {
    loading.value = false;
  }
  void loadActivity();
});
</script>

<style scoped src="./aiSettingsShared.css"></style>
<style scoped>
.option-grid {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-2) var(--spacing-4);
  margin-top: var(--spacing-2);
}
.model-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  margin-top: var(--spacing-2);
}
.model-row__name {
  width: 110px;
  flex: none;
}
.form-actions {
  margin-top: var(--spacing-3);
}
.activity-table {
  width: 100%;
  margin-top: var(--spacing-3);
}
</style>
