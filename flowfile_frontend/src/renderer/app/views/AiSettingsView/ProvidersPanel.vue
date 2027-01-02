<template>
  <div>
    <div class="mb-3">
      <h2 class="page-title">Providers</h2>
      <p class="page-description">
        {{
          setBy
            ? "The providers that may answer on this server."
            : "Your keys for the model providers, stored encrypted. Ollama needs no key."
        }}
      </p>
      <p v-if="onServer && !ownKeys && !setBy" class="hint-text" data-testid="ai-personal-keys-off">
        This server uses the providers its administrator set up; a key of your own is not used here.
      </p>
    </div>

    <div v-if="setBy" class="card mb-3">
      <div class="card-content">
        <AiPolicyNote :set-by="setBy" :note="note" />
      </div>
    </div>

    <div class="card mb-3">
      <div class="card-header">
        <h3 class="card-title">Providers ({{ providers.length + (showsLocal ? 1 : 0) }})</h3>
      </div>
      <div class="card-content">
        <div v-if="isLoading" class="loading-state">
          <div class="loading-spinner"></div>
          <p>Loading providers...</p>
        </div>

        <div
          v-else-if="setBy && known.length > 0 && !providers.length && !showsLocal"
          class="empty-state"
        >
          <i class="fa-solid fa-wand-magic-sparkles"></i>
          <p>A provider that may answer shows here.</p>
        </div>

        <div v-else-if="known.length === 0" class="empty-state">
          <i class="fa-solid fa-wand-magic-sparkles"></i>
          <p>No providers available</p>
          <p class="hint-text">
            Check that <code>flowfile_core</code> is reachable and that the AI subsystem is mounted.
          </p>
        </div>

        <div v-else class="connections-list">
          <!-- The on-device model is a provider too — the same "On-device AI"
               the model pickers offer — so it sits in this list, first, as the
               no-key way in. -->
          <OnDeviceProviderRow v-if="showsLocal" />
          <div v-for="provider in providers" :key="provider.provider" class="connection-item">
            <div class="connection-info">
              <div class="connection-name">
                <i class="fa-solid fa-wand-magic-sparkles"></i>
                <span>{{ nameOf(provider) }}</span>
                <span
                  class="badge"
                  :class="`badge--${provider.status === 'server' ? 'configured' : provider.status}`"
                  :data-testid="`ai-provider-status-${provider.provider}`"
                >
                  {{ statusLabel(provider) }}
                </span>
                <span v-if="provider.credential?.forEveryone && !setBy" class="badge badge--test">
                  for everyone
                </span>
                <span v-if="provider.allowed === false" class="badge badge--unconfigured">
                  not allowed on this server
                </span>
                <span
                  v-if="provider.credential?.lastTestStatus"
                  class="badge badge--test"
                  :class="`badge--${provider.credential.lastTestStatus}`"
                >
                  test: {{ provider.credential.lastTestStatus }}
                </span>
              </div>
              <div class="connection-details">
                <span
                  >Default: {{ answering(provider).defaultModel || provider.defaultModel }}</span
                >
                <span v-if="provider.credential?.apiBase" class="separator">•</span>
                <span v-if="provider.credential?.apiBase">{{ provider.credential.apiBase }}</span>
                <span v-if="provider.supportsTools" class="separator">•</span>
                <span v-if="provider.supportsTools" class="muted">tools</span>
                <span v-if="provider.supportsStreaming" class="separator">•</span>
                <span v-if="provider.supportsStreaming" class="muted">streaming</span>
              </div>
            </div>
            <div class="connection-actions">
              <button
                v-if="!setBy || canConfigure(provider)"
                type="button"
                class="btn"
                :class="isNextStep(provider) ? 'btn-primary' : 'btn-secondary'"
                :disabled="busyProvider === provider.provider || !ownKeys"
                :title="ownKeys ? undefined : 'This server uses its administrator\'s providers'"
                @click="showEditModal(provider)"
              >
                <i class="fa-solid fa-edit"></i>
                <span>{{ provider.credential ? "Modify" : "Configure" }}</span>
              </button>
              <button
                v-if="!setBy || canConfigure(provider) || (provider.allowed && canTest(provider))"
                type="button"
                class="btn btn-secondary"
                :disabled="!canTest(provider) || busyProvider === provider.provider"
                @click="handleTest(provider)"
              >
                <i class="fa-solid fa-bolt"></i>
                <span>Test</span>
              </button>
              <button
                v-if="provider.credential"
                type="button"
                class="btn btn-danger"
                :disabled="busyProvider === provider.provider"
                @click="showDeleteModal(provider)"
              >
                <i class="fa-solid fa-trash-alt"></i>
                <span>Delete</span>
              </button>
            </div>
          </div>
        </div>
      </div>
    </div>

    <el-dialog
      v-model="dialogVisible"
      :title="`Configure ${editingProvider ? nameOf(editingProvider) : ''}`"
      width="min(500px, 92vw)"
      :before-close="handleCloseDialog"
    >
      <div v-if="editingProvider" class="form">
        <div class="form-field">
          <label class="form-label" for="api-key">API key</label>
          <div class="password-field">
            <input
              id="api-key"
              v-model="formApiKey"
              :type="showApiKey ? 'text' : 'password'"
              class="form-input"
              :placeholder="
                editingProvider.credential?.hasKey ? 'Leave blank to keep existing key' : 'sk-...'
              "
              :disabled="formClearApiKey"
              autocomplete="off"
              @keyup.enter="handleSubmit"
            />
            <button
              type="button"
              class="toggle-visibility"
              aria-label="Toggle API key visibility"
              @click="showApiKey = !showApiKey"
            >
              <i :class="showApiKey ? 'fa-solid fa-eye-slash' : 'fa-solid fa-eye'"></i>
            </button>
          </div>
          <p class="hint-text">
            {{
              editingProvider.provider === "ollama"
                ? "Ollama needs no key."
                : "Stored encrypted, like your other secrets."
            }}
          </p>
        </div>

        <div v-if="editingProvider.credential?.hasKey" class="form-field">
          <label class="checkbox-label">
            <input v-model="formClearApiKey" type="checkbox" />
            <span>Remove the stored key (fall back to env var if set)</span>
          </label>
        </div>

        <div class="form-field">
          <label class="form-label" for="default-model">Default model (optional)</label>
          <input
            id="default-model"
            v-model="formDefaultModel"
            type="text"
            class="form-input"
            :placeholder="editingProvider.defaultModel"
          />
          <p class="hint-text">Replaces the provider's default when a task names no model.</p>
        </div>

        <div class="form-field">
          <label class="form-label">Available models (optional)</label>
          <div class="chip-input">
            <el-tag
              v-for="(model, index) in formModels"
              :key="`${model}-${index}`"
              closable
              :disable-transitions="false"
              class="chip-input__tag"
              @close="handleRemoveModel(index)"
            >
              {{ model }}
            </el-tag>
            <input
              v-model="formNewModel"
              type="text"
              class="chip-input__input"
              :placeholder="formModels.length === 0 ? 'Model name, Enter to add' : 'Add another…'"
              @keydown.enter.prevent="handleAddModel"
              @keydown.delete="handleBackspaceTrim"
            />
          </div>
          <p class="hint-text">Offered in the model pickers. Empty: only the default model.</p>
        </div>

        <div class="form-field">
          <label class="form-label" for="api-base">API base URL (optional)</label>
          <input
            id="api-base"
            v-model="formApiBase"
            type="text"
            class="form-input"
            placeholder="https://..."
          />
          <p class="hint-text">For self-hosted gateways or proxies.</p>
        </div>

        <div v-if="onServer && isAdmin" class="form-field">
          <label class="checkbox-label">
            <input
              v-model="formForEveryone"
              type="checkbox"
              data-testid="ai-provider-for-everyone"
            />
            <span>Use for everyone on this server</span>
          </label>
          <p class="hint-text" data-testid="ai-provider-for-everyone-hint">
            {{ forEveryoneHint }}
          </p>
        </div>
      </div>

      <template #footer>
        <div class="dialog-footer">
          <el-button :disabled="isSubmitting" @click="dialogVisible = false">Cancel</el-button>
          <el-button type="primary" :loading="isSubmitting" @click="handleSubmit"> Save </el-button>
        </div>
      </template>
    </el-dialog>

    <el-dialog
      v-model="deleteDialogVisible"
      title="Delete provider credential"
      width="min(400px, 92vw)"
      :before-close="handleCloseDeleteDialog"
    >
      <p>
        Remove the credential for
        <strong>{{ providerToDelete ? nameOf(providerToDelete) : "" }}</strong
        >?
      </p>
      <p class="warning-text">
        The stored key, if any, is deleted. Running flows carry on; new AI requests use the env var
        or fail.
      </p>
      <template #footer>
        <div class="dialog-footer">
          <el-button @click="deleteDialogVisible = false">Cancel</el-button>
          <el-button type="danger" :loading="isDeleting" @click="handleDelete">Delete</el-button>
        </div>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from "vue";
import { ElButton, ElDialog, ElMessage, ElTag } from "element-plus";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAuthStore } from "../../stores/auth-store";
import AiPolicyNote from "./AiPolicyNote.vue";
import OnDeviceProviderRow from "./OnDeviceProviderRow.vue";
import { AiDisabledError, deleteAiProvider, testAiProvider, upsertAiProvider } from "./api";
import { answering, answersEveryone, shownProvider } from "./aiProviderTypes";
import type { AiProvider, AiProviderCredentialInput } from "./aiProviderTypes";
import { LOCAL_PROVIDER_ID } from "./localModelApi";

// The store's provider list is the single fetch for every AI tab; this
// panel only hides the synthetic on-device entry (it has no credential).
const aiSettings = useAiSettingsStore();
const known = computed(() => aiSettings.providers.filter((p) => p.provider !== LOCAL_PROVIDER_ID));
const setBy = computed(() => aiSettings.policy?.setBy ?? null);
const note = computed(() => aiSettings.policy?.note ?? null);
/** Where the server's extension set the policy: what answers the person or they can set up, and what they stored. */
const providers = computed(() =>
  known.value.filter(
    (p) =>
      !setBy.value ||
      p.credential !== null ||
      (p.allowed && p.status !== "unconfigured") ||
      canConfigure(p),
  ),
);
const showsLocal = computed(() => !setBy.value || aiSettings.localAllowed);
const nameOf = (provider: AiProvider): string =>
  shownProvider(provider.provider, aiSettings.policy);
const isLoading = computed(() => aiSettings.providersLoading);
const busyProvider = ref<string | null>(null);

// A server with several users: an administrator may offer a provider to everyone, and its policy says whether a
// person's own key is used.
const isAdmin = computed(() => useAuthStore().isAdmin);
const onServer = computed(() => aiSettings.policy?.applies === true);
const ownKeys = computed(() => aiSettings.policy?.personalKeys !== false);
const formForEveryone = ref(false);
const forEveryoneHint = computed(() => {
  if (!setBy.value) {
    return "People without a key of their own are answered through this one. They never see the key.";
  }
  return formForEveryone.value
    ? "This key answers everyone on this server. They never see it."
    : "This key answers only you.";
});

/** Where the extension set the policy: a key of the person's own would answer, and the extension provides none. */
const canConfigure = (provider: AiProvider): boolean =>
  ownKeys.value && provider.allowed === true && !provider.fromExtension;
const keyless = computed(() =>
  providers.value.filter((p) => p.status === "unconfigured" && canConfigure(p)),
);
/** The note asks for a key and this row alone is where it is saved; with several rows the person chooses. */
const isNextStep = (provider: AiProvider): boolean =>
  note.value?.tone === "warning" && keyless.value.length === 1 && keyless.value[0] === provider;

// Edit dialog
const dialogVisible = ref(false);
const editingProvider = ref<AiProvider | null>(null);
const formApiKey = ref("");
const formClearApiKey = ref(false);
const formDefaultModel = ref("");
const formApiBase = ref("");
// Curated models list, mirrors AiProviderCredential.models. The
// editor always works with an array; submit collapses [] to
// clearModels=true so the backend round-trips to NULL and reads stay
// null-vs-non-null (no [] in the wild).
const formModels = ref<string[]>([]);
const formNewModel = ref("");
const showApiKey = ref(false);
const isSubmitting = ref(false);

// Delete dialog
const deleteDialogVisible = ref(false);
const providerToDelete = ref<AiProvider | null>(null);
const isDeleting = ref(false);

// Every change reloads the store, so every picker sees it and a 503 shows the disabled card.
const reload = () => aiSettings.loadProviders();

const statusLabel = (provider: AiProvider): string => {
  switch (provider.status) {
    case "configured":
      return answersEveryone(provider, aiSettings.policy)
        ? "provided by this server"
        : "configured";
    case "server":
      return provider.fromExtension && setBy.value
        ? `${setBy.value}'s key`
        : "provided by this server";
    case "env_fallback":
      return "key from the environment";
    case "unconfigured":
      return "unconfigured";
  }
};

const canTest = (provider: AiProvider): boolean => {
  // Ollama needs no key; the rest need either a stored key or an env var fallback.
  return (provider.provider === "ollama" && !setBy.value) || provider.status !== "unconfigured";
};

const showEditModal = (provider: AiProvider) => {
  editingProvider.value = provider;
  formApiKey.value = "";
  formClearApiKey.value = false;
  formDefaultModel.value = provider.credential?.defaultModel ?? "";
  formApiBase.value = provider.credential?.apiBase ?? "";
  formModels.value = provider.credential?.models ? [...provider.credential.models] : [];
  // A new key on a server whose policy an extension set is the server's, unless the administrator unticks it.
  formForEveryone.value =
    provider.credential?.forEveryone ?? (setBy.value !== null && isAdmin.value);
  formNewModel.value = "";
  showApiKey.value = false;
  dialogVisible.value = true;
};

const handleAddModel = () => {
  const candidate = formNewModel.value.trim();
  if (!candidate) return;
  if (formModels.value.includes(candidate)) {
    formNewModel.value = "";
    return;
  }
  formModels.value = [...formModels.value, candidate];
  formNewModel.value = "";
};

const handleRemoveModel = (index: number) => {
  formModels.value = formModels.value.filter((_, i) => i !== index);
};

const handleBackspaceTrim = (event: KeyboardEvent) => {
  // Backspace on an empty input pops the last chip — common chip-input UX.
  if (event.key !== "Backspace") return;
  if (formNewModel.value.length > 0) return;
  if (formModels.value.length === 0) return;
  event.preventDefault();
  formModels.value = formModels.value.slice(0, -1);
};

const showDeleteModal = (provider: AiProvider) => {
  providerToDelete.value = provider;
  deleteDialogVisible.value = true;
};

const handleSubmit = async () => {
  if (!editingProvider.value) return;
  if (formApiKey.value && formClearApiKey.value) {
    ElMessage.error("Choose either a new key or clear — not both.");
    return;
  }
  // Auto-commit a pending typed-but-unconfirmed model so we don't silently
  // drop the user's last entry on Save.
  if (formNewModel.value.trim()) {
    handleAddModel();
  }

  const existingModels = editingProvider.value.credential?.models ?? null;
  const hadModels = existingModels !== null && existingModels.length > 0;
  // null = "leave the curated list alone" (matches apiKey=null semantics).
  // [] would be the same thing on the wire (collapses to NULL backend-side),
  // but we send clearModels=true explicitly when the user emptied a list they
  // previously had, so it reads naturally in the audit / network log.
  let modelsField: string[] | null = null;
  let clearModels = false;
  if (formModels.value.length > 0) {
    modelsField = [...formModels.value];
  } else if (hadModels) {
    clearModels = true;
  }

  const payload: AiProviderCredentialInput = {
    apiKey: formApiKey.value ? formApiKey.value : null,
    clearApiKey: formClearApiKey.value,
    apiBase: formApiBase.value ? formApiBase.value : null,
    defaultModel: formDefaultModel.value ? formDefaultModel.value : null,
    models: modelsField,
    clearModels,
    ...(onServer.value && isAdmin.value ? { forEveryone: formForEveryone.value } : {}),
  };

  isSubmitting.value = true;
  busyProvider.value = editingProvider.value.provider;
  try {
    await upsertAiProvider(editingProvider.value.provider, payload);
    await reload();
    dialogVisible.value = false;
    ElMessage.success(`Saved ${nameOf(editingProvider.value)}`);
  } catch (error) {
    if (error instanceof AiDisabledError) {
      dialogVisible.value = false;
      await reload();
    } else {
      ElMessage.error((error as Error).message || "Failed to save provider");
    }
  } finally {
    isSubmitting.value = false;
    busyProvider.value = null;
  }
};

const handleDelete = async () => {
  if (!providerToDelete.value) return;
  isDeleting.value = true;
  busyProvider.value = providerToDelete.value.provider;
  try {
    await deleteAiProvider(providerToDelete.value.provider);
    await reload();
    deleteDialogVisible.value = false;
    ElMessage.success(`Removed ${nameOf(providerToDelete.value)}`);
  } catch (error) {
    if (error instanceof AiDisabledError) {
      deleteDialogVisible.value = false;
      await reload();
    } else {
      ElMessage.error("Failed to delete provider");
    }
  } finally {
    isDeleting.value = false;
    busyProvider.value = null;
    providerToDelete.value = null;
  }
};

const handleTest = async (provider: AiProvider) => {
  busyProvider.value = provider.provider;
  try {
    const result = await testAiProvider(provider.provider);
    if (result.ok) {
      ElMessage.success(`${nameOf(provider)}: connection ok`);
    } else {
      ElMessage.error(`${nameOf(provider)}: ${result.error ?? "test failed"}`);
    }
    await reload();
  } catch (error) {
    if (error instanceof AiDisabledError) {
      await reload();
    } else {
      ElMessage.error(`Failed to test ${nameOf(provider)}`);
    }
  } finally {
    busyProvider.value = null;
  }
};

const handleCloseDialog = (done: () => void) => {
  if (isSubmitting.value) return;
  done();
};

const handleCloseDeleteDialog = (done: () => void) => {
  if (isDeleting.value) return;
  done();
};
</script>

<style scoped>
/* Breaks between the details, and inside a word only where one is longer than the row. */
.connection-details {
  display: flex;
  flex-wrap: wrap;
}

.warning-text {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  margin-top: var(--spacing-2);
}

.password-field {
  display: flex;
  align-items: center;
  position: relative;
}

.password-field .form-input {
  flex: 1;
  padding-right: 2.5rem;
}

.toggle-visibility {
  position: absolute;
  right: var(--spacing-2);
  background: transparent;
  border: none;
  cursor: pointer;
  color: var(--color-text-tertiary);
}

.checkbox-label {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}

.chip-input {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-2);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background-color: var(--color-background-primary);
  min-height: 38px;
  align-items: center;
}

.chip-input__tag {
  margin: 0;
}

.chip-input__input {
  flex: 1;
  min-width: 200px;
  border: none;
  outline: none;
  background: transparent;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  padding: 4px 6px;
}

.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: var(--spacing-2);
}

/* The dialog teleports out of .ai-settings-view, so its hints are styled here. */
.hint-text {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  margin-top: var(--spacing-1);
}
</style>
