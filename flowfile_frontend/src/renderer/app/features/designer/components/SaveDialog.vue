<template>
  <!-- TODO(ux): move the file-browser Save trigger into the dialog footer
       too, so both tabs share a single primary-action location. Requires
       changing the file-browser to a pure-selection mode. -->
  <el-dialog
    v-model="isVisible"
    title="Save Flow"
    width="70%"
    :close-on-click-modal="false"
    custom-class="high-z-index-dialog"
    @closed="handleDialogClosed"
  >
    <div class="save-dialog-body">
      <aside class="save-dialog-sidebar">
        <button
          class="sidebar-btn"
          :class="{ active: shownMode === 'file' }"
          @click="saveMode = 'file'"
        >
          <i class="fa-solid fa-folder"></i>
          <span>{{ fileTabLabel(isMultiUser) }}</span>
        </button>
        <button
          v-if="ownCatalogOffered"
          class="sidebar-btn"
          :class="{ active: shownMode === 'catalog' }"
          @click="saveMode = 'catalog'"
        >
          <i class="fa-solid fa-book"></i>
          <span>Catalog</span>
        </button>
        <button
          v-else
          class="sidebar-btn"
          data-testid="save-dialog-publish"
          @click="publishInstead"
        >
          <i class="fa-solid fa-cloud-arrow-up"></i>
          <span>Publish to hub…</span>
        </button>
      </aside>

      <section class="save-dialog-main">
        <!-- File System tab -->
        <div v-show="shownMode === 'file'" class="save-panel">
          <file-browser
            ref="fileBrowserRef"
            :allowed-file-types="ALLOWED_SAVE_EXTENSIONS"
            mode="create"
            context="flows"
            :initial-file-path="initialPath"
            :is-visible="isVisible && shownMode === 'file'"
            :default-new-file-name="defaultSaveFileName"
            dense
            @create-file="handleSaveFlow"
            @overwrite-file="handleSaveFlow"
          />
          <catalog-register-row
            v-if="registersFromFileTab"
            v-model="registerInCatalog"
            v-model:namespace-id="selectedNamespaceId"
            @picked="chipTouched = true"
          />
          <span v-else-if="!ownCatalogOffered" class="form-hint" data-testid="own-catalog-note">
            {{ OWN_CATALOG_NOT_OFFERED }}
          </span>
          <span v-else class="form-hint" data-testid="workspace-file-note">
            {{ projectName ? projectFileNote(projectName) : WORKSPACE_FILE_NOTE }}
          </span>
        </div>

        <!-- Catalog tab -->
        <div v-show="shownMode === 'catalog'" class="save-panel">
          <div class="catalog-save-form">
            <div class="form-group">
              <label>Browse the catalog</label>
              <catalog-flow-picker
                ref="catalogPickerRef"
                v-model="selectedRegistrationId"
                :hide-system-namespaces="true"
                :save-places="true"
                @select-flow="handleOverwriteTargetSelected"
                @select-namespace="handleNamespaceSelected"
                @flows-loaded="handleFlowsLoaded"
                @places-loaded="places = $event"
              />
              <span
                v-if="selectedRefusal"
                class="form-hint place-refusal"
                data-testid="save-dialog-place-refusal"
              >
                {{ selectedRefusal }}
              </span>
              <span
                v-else-if="selectedPlace?.note"
                class="form-hint"
                data-testid="save-dialog-place-note"
              >
                {{ selectedPlace.note }}
              </span>
              <span v-if="overwriteTargetHint" class="form-hint overwrite-hint">
                Will overwrite <code>{{ overwriteTargetHint }}</code>
                <el-button text type="primary" size="small" @click="clearOverwriteSelection">
                  Clear
                </el-button>
              </span>
              <span v-else class="form-hint">
                Pick an existing flow to overwrite, or save as new below.
              </span>
            </div>
            <div v-if="!selectedRegistrationId" class="catalog-new-section">
              <div class="section-divider">
                <span class="divider-label">{{
                  movesFlow ? "Or move it here" : "Or save as new"
                }}</span>
              </div>
              <div class="form-group">
                <label>Flow name</label>
                <el-input
                  v-model="catalogFlowName"
                  placeholder="my_flow"
                  @input="clearOverwriteSelection"
                />
                <span
                  v-if="movesFlow"
                  class="form-hint move-hint"
                  data-testid="save-dialog-move-hint"
                >
                  Moves this flow to <strong>{{ selectedNamespaceLabel }}</strong
                  >. It stays the same flow, with its runs, schedules and file. Save a copy makes a
                  new flow there instead.
                </span>
                <span
                  v-else-if="renamesInMove"
                  class="form-hint"
                  data-testid="save-dialog-rename-hint"
                >
                  Saving under another name makes a new flow. To move this flow, keep its name
                  <code>{{ ownRegistrationName }}</code
                  >.
                </span>
                <span v-else-if="nameCollisionFlow" class="form-hint collision-hint">
                  A flow named <code>{{ nameCollisionFlow.name }}</code> already exists here.
                  <el-button text type="primary" size="small" @click="selectCollisionForOverwrite">
                    Overwrite it instead
                  </el-button>
                </span>
                <span v-else class="form-hint"
                  >File will be saved as <code>{{ catalogFilePath }}</code> in
                  <strong>{{ selectedNamespaceLabel }}</strong></span
                >
              </div>
            </div>
          </div>
        </div>
      </section>
    </div>
    <template #footer>
      <div class="dialog-footer">
        <span
          v-if="shownMode === 'catalog' && waitingForPlaces"
          class="form-hint footer-status"
          data-testid="save-dialog-waiting"
        >
          Reading where this flow can be saved.
        </span>
        <el-button @click="isVisible = false">Cancel</el-button>
        <el-button
          v-if="shownMode === 'catalog' && movesFlow"
          data-testid="save-dialog-copy"
          :disabled="placeRefused || waitingForPlaces"
          @click="handleCatalogCopy"
        >
          Save a copy
        </el-button>
        <el-button
          v-if="shownMode === 'catalog'"
          type="primary"
          data-testid="save-dialog-catalog-save"
          :disabled="!canSaveToCatalog"
          @click="handleCatalogSave"
        >
          {{ catalogPrimaryLabel }}
        </el-button>
      </div>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { ref, watch, computed } from "vue";
import { ElMessage } from "element-plus";
import FileBrowser from "../../../components/common/FileBrowser/fileBrowser.vue";
import { FileInfo } from "../../../components/common/FileBrowser/types";
import {
  saveFlow,
  saveFlowSilent,
  saveFlowToCatalog,
  overwriteFlowInCatalog,
  isInternalFlowfilePath,
} from "../../../components/layout/Header/utils";
import { getCatalogFlowsDirectory } from "../../../api/file.api";
import { CatalogApi } from "../../../api/catalog.api";
import { getFlowSettings } from "../../../components/nodes/nodeLogic";
import { ALLOWED_SAVE_EXTENSIONS } from "../../../components/common/FileBrowser/constants";
import CatalogRegisterRow from "./CatalogRegisterRow.vue";
import CatalogFlowPicker from "./CatalogFlowPicker.vue";
import { useTutorialStore } from "../../../stores/tutorial-store";
import type { FlowRegistration, FlowRegistrationUpdate } from "../../../types";
import { catalogSaveErrorMessage } from "../../../composables/saveError";
import { useOwnCatalog } from "../../../composables/useOwnCatalog";
import { OWN_CATALOG_NOT_OFFERED } from "../../../views/CatalogView/hubRows";
import {
  fileTabLabel,
  fileTabRegisters,
  projectFileNote,
  WORKSPACE_FILE_NOTE,
} from "../../../components/common/FileBrowser/workspaceRoots";
import { useMultiUser } from "../../../composables/useMultiUser";
import { useResourceSharing } from "../../../composables/useResourceSharing";
import { writableBy } from "../../../composables/useWritableNamespaces";
import { useProjectStore } from "../../../stores/project-store";
import { refusalOf, rememberSchema, type PlaceMap } from "../savePlaces";
import type { NamespaceTree } from "../../../types";

const { isMultiUser } = useMultiUser();
const { canManage } = useResourceSharing();
const isWritable = (node: NamespaceTree) => writableBy(node, canManage);
const projectStore = useProjectStore();

const props = defineProps({
  visible: {
    type: Boolean,
    default: false,
  },
  flowId: {
    type: Number,
    required: true,
  },
});

const emit = defineEmits(["save-complete", "save-cancelled", "update:visible", "publish"]);

const isVisible = ref(props.visible);
const initialPath = ref("");

const tutorialStore = useTutorialStore();
watch(isVisible, (open, was) => {
  if (open === was) return;
  tutorialStore.notify({ type: open ? "save-dialog-opened" : "save-dialog-closed" });
});

// Persist the last-used source (file vs catalog) so the dialog reopens on
// whichever source was used last. Intentionally shares the Open dialog's key
// so the file/catalog preference is consistent across open and save.
const DIALOG_MODE_STORAGE_KEY = "openDialog_mode";

function loadSaveMode(): "file" | "catalog" {
  return localStorage.getItem(DIALOG_MODE_STORAGE_KEY) === "catalog" ? "catalog" : "file";
}

const saveMode = ref<"file" | "catalog">(loadSaveMode());

watch(saveMode, (m) => localStorage.setItem(DIALOG_MODE_STORAGE_KEY, m));

// Where this Flowfile's own catalog takes no flows the dialog saves a file only, and the catalog is the hub's.
const { ownCatalogOffered, refreshOwnCatalog } = useOwnCatalog();
const shownMode = computed(() => (ownCatalogOffered.value ? saveMode.value : "file"));
const registersFromFileTab = computed(() =>
  fileTabRegisters(isMultiUser.value, ownCatalogOffered.value),
);
// With a project open, a flow the file tab saves is in none of its versions, so the dialog opens on the Catalog tab.
const projectName = computed(() =>
  ownCatalogOffered.value && !registersFromFileTab.value
    ? (projectStore.activeProject?.name ?? null)
    : null,
);

const publishInstead = () => {
  isVisible.value = false;
  emit("publish");
};

// Catalog options
const registerInCatalog = ref(true);
const selectedNamespaceId = ref<number | null>(null);
const selectedNamespaceName = ref<string | null>(null);
const selectedNamespacePath = ref<string | null>(null);
const catalogFlowName = ref("");

// Prefill for the file browser's "Create New File" input. Machine-generated
// draft stems ("Unnamed_flow_2026...") are noise, not a name — skip those.
const defaultSaveFileName = computed(() => {
  const raw = catalogFlowName.value.trim();
  if (!raw || /^Unnamed_flow_\d/.test(raw)) return "";
  return raw.replace(/[^a-zA-Z0-9-_. ]+/g, "_");
});
// Picker-driven catalog state: if ``selectedRegistrationId`` is set, saving
// overwrites that existing flow; otherwise we create a new registration in
// ``selectedNamespaceId`` using ``catalogFlowName``.
const selectedRegistrationId = ref<number | null>(null);
const overwriteTargetHint = ref<string>("");
// The flow's own registration — excluded from the name-collision check so a
// re-save under its existing name isn't reported as colliding with itself.
const ownRegistrationId = ref<number | null>(null);
// The schema and name of that registration, when it is filed in a schema the picker offers.
const ownNamespaceId = ref<number | null>(null);
const ownRegistrationName = ref<string | null>(null);
// Flows in the currently-selected namespace — used to detect name collisions
// before the user hits save so we can offer the overwrite shortcut.
const namespaceFlows = ref<FlowRegistration[]>([]);
// Always points at the backend-managed flows dir (``~/.flowfile/flows`` on
// local, ``/data/user/flows`` in Docker).  Used as the target for Catalog-tab
// saves so they land in the managed location regardless of where the file
// browser was last navigated.
const catalogFlowsDir = ref("");

const fileBrowserRef = ref<{
  refresh: () => Promise<void>;
  handleInitialFileSelection: (filePath?: string) => Promise<void>;
  loadCurrentDirectory: () => Promise<void>;
  navigateUpDirectory: () => Promise<void>;
  selectedFile: FileInfo | null;
} | null>(null);

interface FlowPickerHandle {
  refresh: () => Promise<void>;
  selectNamespace: (namespaceId: number) => boolean;
  treeReady: () => Promise<void>;
  ready: () => Promise<void>;
  holds: (namespaceId: number) => boolean;
  startAt: (own: number | null, usable?: (node: NamespaceTree) => boolean) => number | null;
}
const catalogPickerRef = ref<FlowPickerHandle | null>(null);

// What each schema means for a saved flow, as the picker last read it.
const places = ref<PlaceMap>(new Map());
const selectedPlace = computed(() =>
  selectedNamespaceId.value === null ? null : (places.value.get(selectedNamespaceId.value) ?? null),
);
// The `can_write` the picker sent with its last pick, kept with that pick's schema: the File tab's chip moves the
// schema without it, and offers only schemas the person may write.
const pickedWrite = ref<{ id: number | null; canWrite?: boolean }>({ id: null });
// Why a new flow cannot be saved in the picked schema: its place's refusal, else that the person may not write it.
const selectedRefusal = computed(() => {
  const id = selectedNamespaceId.value;
  if (id === null) return null;
  const canWrite = pickedWrite.value.id === id ? pickedWrite.value.canWrite : undefined;
  return refusalOf({ can_write: canWrite }, selectedPlace.value);
});
// Counts the opens, so a start decided for an earlier open is dropped.
let openCount = 0;
// This open has not yet decided the flow's own schema, so a save could not tell a move from a copy.
const starting = ref(false);
// This open's places have not arrived, so a schema's refusal is not known yet.
const placesPending = ref(false);
// The person changed the File tab's catalog chip during this open, so the Catalog tab's start leaves it.
const chipTouched = ref(false);

watch(
  () => props.visible,
  (newValue) => {
    isVisible.value = newValue;
  },
);

watch(isVisible, async (newValue) => {
  if (newValue !== props.visible) {
    emit("update:visible", newValue);
  }

  if (newValue && props.flowId) {
    await updateInitialPath();
  }
});

watch(isVisible, (newValue) => {
  if (!newValue) {
    emit("save-cancelled", props.flowId);
  }
});

const handleDialogClosed = () => {
  // No extra cleanup needed
};

/**
 * The picker once it is mounted: the dialog draws its content only when first shown, so on the first open the picker
 * comes after this runs. Null while the dialog is hidden, or when it closes first.
 */
const mountedPicker = (): Promise<FlowPickerHandle | null> => {
  if (catalogPickerRef.value || !isVisible.value) return Promise.resolve(catalogPickerRef.value);
  return new Promise((resolve) => {
    const stop = watch([catalogPickerRef, isVisible], ([picker, visible]) => {
      if (picker || !visible) {
        stop();
        resolve(picker);
      }
    });
  });
};

const updateInitialPath = async () => {
  const thisOpen = ++openCount;
  starting.value = true;
  placesPending.value = true;
  chipTouched.value = false;
  // A picker mounted by this open has started its loads already; one kept from an earlier open reads them again.
  const wasMounted = catalogPickerRef.value !== null;
  // Reset picker state each open so nothing leaks between sessions.
  selectedRegistrationId.value = null;
  overwriteTargetHint.value = "";
  ownRegistrationId.value = null;
  ownNamespaceId.value = null;
  ownRegistrationName.value = null;
  await refreshOwnCatalog();
  if (projectName.value) saveMode.value = "catalog";

  // Re-fetch the catalog listing every open — the dialog content persists
  // across open/close, so without this the picker shows the flow list as it
  // was on first mount (stale after saves/renames).
  const picker = await mountedPicker();
  if (picker === null && thisOpen === openCount) {
    starting.value = false;
    placesPending.value = false;
  }
  if (picker && wasMounted) await picker.refresh();

  // Always refresh the managed catalog flows directory — this is the target
  // for the Catalog tab and must never be influenced by the user's last
  // browsed directory.
  try {
    catalogFlowsDir.value = await getCatalogFlowsDirectory();
  } catch (error) {
    console.error("Error fetching catalog flows directory:", error);
  }

  try {
    const settings = await getFlowSettings(props.flowId);
    ownRegistrationId.value = settings?.source_registration_id ?? null;
    if (picker) void startOnSchema(picker, thisOpen);
    if (settings?.path) {
      const fileName = settings.path.split(/[/\\]/).pop() ?? "";
      let stem = fileName.replace(/\.(yaml|yml|json)$/i, "");
      // Managed catalog flows are stored as ``{flow_id}_{name}.yaml`` — the id
      // prefix is a filename collision-avoidance trick that must never surface
      // to users. Strip it only for internal/managed paths so a user's own
      // ``2024_report.yaml`` is left intact.
      if (isInternalFlowfilePath(settings.path)) {
        stem = stem.replace(/^\d+_/, "");
      }
      // display_name is the catalog registration's name; an unregistered flow
      // that was renamed only carries the rename in the session name, so fall
      // back to it before the (possibly machine-generated) file stem.
      catalogFlowName.value = settings.display_name?.trim() || settings.name?.trim() || stem;

      // Only seed the file-browser initial path from the current flow path
      // when that path lives in a real user directory.  Quick-created flows
      // live under ``~/.flowfile/flows/unnamed_flows`` and we don't want the
      // Save dialog to open inside Flowfile's internal storage.
      if (!isInternalFlowfilePath(settings.path)) {
        initialPath.value = settings.path;
        if (fileBrowserRef.value) {
          await fileBrowserRef.value.handleInitialFileSelection(settings.path);
        }
      } else {
        initialPath.value = "";
      }
    }
  } catch (error) {
    console.error("Error getting flow settings:", error);
    if (picker) void startOnSchema(picker, thisOpen);
  }
};

/** The flow's own registration when the person may manage it, so picking another schema can move it. */
const manageableRegistration = async (): Promise<FlowRegistration | null> => {
  const id = ownRegistrationId.value;
  if (id === null) return null;
  try {
    const registration = await CatalogApi.getFlow(id);
    return canManage(registration) ? registration : null;
  } catch (error) {
    console.error("Error reading the flow's catalog registration:", error);
    return null;
  }
};

/**
 * Decide where the Catalog tab starts, on every open, in two steps. First the flow's own schema, as soon as its
 * registration and the tree are in: until then Save is off, so a slow call never makes a filed flow save as a copy.
 * Then, once the places are in, the start (`startSchema`): the own schema (so picking another one is a move), else the
 * last schema used, else the preferred one, else General's default when not refused, else the first schema, refused
 * or not, so its refusal shows. Until the places are in only a save in place is let through, since a schema's refusal
 * is not known yet. A schema the person picked first stays, and so does a pick on the File tab's catalog chip.
 * Someone who may not manage the flow saves a new flow, as before, so it has no own schema.
 */
const startOnSchema = async (picker: FlowPickerHandle, thisOpen: number) => {
  const [registration] = await Promise.all([manageableRegistration(), picker.treeReady()]);
  if (thisOpen !== openCount) return;
  const own = registration?.namespace_id ?? null;
  if (registration && own !== null && picker.holds(own)) {
    ownNamespaceId.value = own;
    ownRegistrationName.value = registration.name;
  }
  starting.value = false;
  await picker.ready();
  if (thisOpen !== openCount) return;
  placesPending.value = false;
  if (chipTouched.value) {
    if (selectedNamespaceId.value !== null) picker.selectNamespace(selectedNamespaceId.value);
    return;
  }
  picker.startAt(ownNamespaceId.value, isWritable);
};

const isValidSaveExtension = (filePath: string): boolean => {
  const name = filePath.toLowerCase();
  return ALLOWED_SAVE_EXTENSIONS.some((ext) => name.endsWith(`.${ext}`));
};

const handleSaveFlow = async (flowPath: string) => {
  if (flowPath.toLowerCase().endsWith(".flowfile")) {
    ElMessage.error({
      message: "The .flowfile format is deprecated. Please use .yaml or .yml instead.",
      duration: 5000,
    });
    return;
  }
  if (!isValidSaveExtension(flowPath)) {
    ElMessage.error({
      message: "Invalid file extension. Please use .yaml or .yml",
      duration: 5000,
    });
    return;
  }

  try {
    // Unchecking must actually opt out: an undefined namespace_id alone still
    // routes into auto-registration on the backend.
    const registers = registerInCatalog.value && registersFromFileTab.value;
    const namespaceId = registers ? selectedNamespaceId.value : undefined;
    const newFlowId = await saveFlow(props.flowId, flowPath, namespaceId ?? undefined, registers);
    if (registers && namespaceId != null) rememberSchema(namespaceId);
    ElMessage.success(
      ownCatalogOffered.value ? "Flow saved" : "Flow saved as a file on this server",
    );
    isVisible.value = false;
    emit("save-complete", newFlowId || props.flowId);
  } catch (error: any) {
    console.error("Error saving flow:", error);
    ElMessage.error({
      message: catalogSaveErrorMessage(error, "Failed to save flow"),
      duration: 5000,
    });
  }
};

const catalogFilePath = computed(() => {
  // Display-only preview of the final catalog path. Must mirror the backend
  // convention in /save_flow_to_catalog (``{flow_id}_{slug}.yaml`` under the
  // managed flows dir) so the user sees what will actually be written. The flow
  // name is a free-form label, but the filename is a filesystem-safe slug of it.
  const dir = catalogFlowsDir.value || "~/.flowfile/flows";
  const raw = catalogFlowName.value.trim().replace(/\.(yaml|yml|json)$/i, "");
  // Mirror the backend slug (_MANAGED_FLOW_STEM_DISALLOWED_RE): collapse runs of
  // characters outside [A-Za-z0-9_-] into a single underscore and trim separators.
  const slug = raw.replace(/[^A-Za-z0-9_-]+/g, "_").replace(/^[_-]+|[_-]+$/g, "") || "flow";
  const sep = dir.includes("\\") ? "\\" : "/";
  return `${dir}${sep}${props.flowId}_${slug}.yaml`;
});

const normalizedCatalogName = computed(() =>
  catalogFlowName.value.trim().replace(/\.(yaml|yml|json)$/i, ""),
);

const nameCollisionFlow = computed<FlowRegistration | null>(() => {
  if (selectedRegistrationId.value !== null) return null;
  const candidate = normalizedCatalogName.value;
  if (!candidate) return null;
  const match = namespaceFlows.value.find((f) => f.name === candidate) ?? null;
  return match && match.id === ownRegistrationId.value ? null : match;
});

// The open flow saved in place in its own schema: under its own name, or over its own registration.
const savesInPlace = computed(
  () =>
    ownNamespaceId.value !== null &&
    selectedNamespaceId.value === ownNamespaceId.value &&
    (selectedRegistrationId.value === null
      ? normalizedCatalogName.value === ownRegistrationName.value
      : selectedRegistrationId.value === ownRegistrationId.value),
);

// A refused schema keeps no new flow; only the open flow saved in place there is let through.
const placeRefused = computed(() => selectedRefusal.value !== null);

// Save waits for the flow's own schema; a new or moved save also waits for the places, which say what is refused.
const waitingForPlaces = computed(
  () => starting.value || (placesPending.value && !savesInPlace.value),
);

const canSaveToCatalog = computed(() => {
  if (waitingForPlaces.value) return false;
  if (placeRefused.value && !savesInPlace.value) return false;
  if (selectedRegistrationId.value !== null) {
    return true;
  }
  if (nameCollisionFlow.value) return false;
  return catalogFlowName.value.trim().length > 0 && selectedNamespaceId.value !== null;
});

const selectedNamespaceLabel = computed(
  () => selectedNamespacePath.value || selectedNamespaceName.value || "the selected schema",
);

// A flow filed in one schema, saved into another that does not hold its name, under the same name.
const intoOtherSchema = computed(
  () =>
    ownRegistrationId.value !== null &&
    ownNamespaceId.value !== null &&
    selectedRegistrationId.value === null &&
    selectedNamespaceId.value !== null &&
    selectedNamespaceId.value !== ownNamespaceId.value &&
    nameCollisionFlow.value === null &&
    normalizedCatalogName.value.length > 0,
);

// A move changes only the schema: the PUT carries no name and the file keeps its stem, so another name saves a new flow.
const movesFlow = computed(
  () => intoOtherSchema.value && normalizedCatalogName.value === ownRegistrationName.value,
);

// Another schema under another name saves a new flow, so the dialog says how to move this one instead.
const renamesInMove = computed(() => intoOtherSchema.value && !movesFlow.value);

const catalogPrimaryLabel = computed(() => {
  if (movesFlow.value) {
    return `Move to ${selectedNamespaceLabel.value}`;
  }
  if (selectedRegistrationId.value !== null && overwriteTargetHint.value) {
    return `Overwrite "${overwriteTargetHint.value}"`;
  }
  if (selectedRegistrationId.value !== null) {
    return "Overwrite flow";
  }
  return "Save to Catalog";
});

const handleOverwriteTargetSelected = (payload: {
  flow: FlowRegistration;
  namespaceName: string | null;
}) => {
  const prefix = payload.namespaceName ? `${payload.namespaceName}/` : "";
  overwriteTargetHint.value = `${prefix}${payload.flow.name}`;
};

const handleNamespaceSelected = (payload: {
  namespaceId: number | null;
  namespaceName: string | null;
  namespacePath?: string | null;
  canWrite?: boolean;
}) => {
  selectedNamespaceId.value = payload.namespaceId;
  pickedWrite.value = { id: payload.namespaceId, canWrite: payload.canWrite };
  selectedNamespaceName.value = payload.namespaceName;
  selectedNamespacePath.value = payload.namespacePath ?? null;
};

const clearOverwriteSelection = () => {
  if (selectedRegistrationId.value !== null) {
    selectedRegistrationId.value = null;
    overwriteTargetHint.value = "";
  }
};

const handleFlowsLoaded = (flows: FlowRegistration[]) => {
  namespaceFlows.value = flows;
};

const selectCollisionForOverwrite = () => {
  const target = nameCollisionFlow.value;
  if (!target) return;
  selectedRegistrationId.value = target.id;
  const prefix = selectedNamespaceName.value ? `${selectedNamespaceName.value}/` : "";
  overwriteTargetHint.value = `${prefix}${target.name}`;
};

const failSave = (error: any, fallback: string) => {
  console.error("Error saving flow to catalog:", error);
  ElMessage.error({ message: catalogSaveErrorMessage(error, fallback), duration: 5000 });
};

const handleMove = async () => {
  const registrationId = ownRegistrationId.value as number;
  const target = selectedNamespaceLabel.value;
  const body: FlowRegistrationUpdate = { namespace_id: selectedNamespaceId.value };
  try {
    await CatalogApi.updateFlow(registrationId, body);
  } catch (error: any) {
    failSave(error, "Failed to move flow");
    return;
  }
  ownNamespaceId.value = selectedNamespaceId.value;
  rememberSchema(selectedNamespaceId.value);
  try {
    const savedFlowId = await saveFlowSilent(props.flowId);
    ElMessage.success(`Flow moved to ${target}`);
    isVisible.value = false;
    emit("save-complete", savedFlowId || props.flowId);
  } catch (error: any) {
    console.error("Error saving moved flow:", error);
    ElMessage.error({
      message: `Flow moved to ${target}, but it was not saved. ${catalogSaveErrorMessage(error, "No reason was given.")}`,
      duration: 5000,
    });
  }
};

const handleCatalogCopy = async () => {
  if (placeRefused.value || waitingForPlaces.value) return;
  try {
    const newFlowId = await saveFlowToCatalog(
      props.flowId,
      catalogFlowName.value.trim(),
      selectedNamespaceId.value as number,
    );
    rememberSchema(selectedNamespaceId.value);
    ElMessage.success("Copy saved and registered in catalog");
    isVisible.value = false;
    emit("save-complete", newFlowId || props.flowId);
  } catch (error: any) {
    failSave(error, "Failed to save flow");
  }
};

const handleCatalogSave = async () => {
  if (starting.value || !canSaveToCatalog.value) return;
  if (movesFlow.value) {
    await handleMove();
    return;
  }
  try {
    let newFlowId: number;
    if (selectedRegistrationId.value !== null) {
      newFlowId = await overwriteFlowInCatalog(props.flowId, selectedRegistrationId.value);
      ElMessage.success("Existing catalog flow overwritten");
    } else {
      newFlowId = await saveFlowToCatalog(
        props.flowId,
        catalogFlowName.value.trim(),
        selectedNamespaceId.value as number,
      );
      ElMessage.success("Flow saved and registered in catalog");
    }
    rememberSchema(selectedNamespaceId.value);
    isVisible.value = false;
    emit("save-complete", newFlowId || props.flowId);
  } catch (error: any) {
    console.error("Error saving flow to catalog:", error);
    ElMessage.error({
      message: catalogSaveErrorMessage(error, "Failed to save flow"),
      duration: 5000,
    });
  }
};

// Showing the dialog runs this open's work once, through the `isVisible` watcher, as the `visible` prop does.
const open = async () => {
  isVisible.value = true;
};

defineExpose({
  open,
  close: () => {
    isVisible.value = false;
  },
});
</script>

<style scoped>
.save-dialog-body {
  display: flex;
  min-height: 420px;
  gap: var(--spacing-4);
}

.save-dialog-sidebar {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  width: 160px;
  padding-right: var(--spacing-3);
  border-right: 1px solid var(--color-border-light);
  flex-shrink: 0;
}

.sidebar-btn {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  background: transparent;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  text-align: left;
  cursor: pointer;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  transition: all var(--transition-fast);
}

.sidebar-btn:hover {
  background-color: var(--color-background-tertiary);
}

.sidebar-btn.active {
  background-color: var(--color-accent-subtle, #e8f0fe);
  border-color: var(--color-accent, #1976d2);
  color: var(--color-accent, #1976d2);
  font-weight: var(--font-weight-medium);
}

.sidebar-btn i {
  width: 16px;
  text-align: center;
}

.save-dialog-main {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.save-panel {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
}

/* Cap the browser (default 70vh) so the one-line register row below it stays
   visible without scrolling the dialog. */
.save-panel :deep(.file-browser) {
  height: 52vh;
}

.catalog-save-form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  padding: var(--spacing-2);
}

.overwrite-hint {
  color: var(--color-accent, #1976d2);
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.move-hint {
  color: var(--color-accent, #1976d2);
}

.footer-status {
  margin-right: auto;
  align-self: center;
}

.place-refusal {
  color: var(--color-warning, #c77700);
}

.collision-hint {
  color: var(--color-warning, #c77700);
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.catalog-new-section {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
}

.section-divider {
  position: relative;
  text-align: center;
  margin: var(--spacing-2) 0;
}

.section-divider::before {
  content: "";
  position: absolute;
  top: 50%;
  left: 0;
  right: 0;
  height: 1px;
  background-color: var(--color-border-light);
}

.divider-label {
  position: relative;
  display: inline-block;
  padding: 0 var(--spacing-3);
  background-color: var(--color-background-primary);
  font-size: var(--font-size-xs, 11px);
  color: var(--color-text-muted);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: var(--spacing-2);
}

.form-group {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.form-group label {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.form-hint {
  font-size: var(--font-size-xs, 11px);
  color: var(--color-text-muted, #999);
}

.form-hint code {
  background-color: var(--color-background-tertiary);
  padding: 1px var(--spacing-1);
  border-radius: var(--border-radius-sm);
  font-family: var(--font-family-mono);
}
</style>
