<template>
  <div class="app-layout">
    <TopBar v-if="!presentation.presenting" />
    <div class="app-layout__content">
      <div v-if="!presentation.presenting" class="app-layout__sidebar-wrapper">
        <Sidebar />
      </div>
      <div
        v-if="railPhone && railDrawerOpen"
        class="app-layout__scrim"
        aria-hidden="true"
        @click="railDrawerOpen = false"
      ></div>
      <div ref="pageEl" class="app-layout__page">
        <router-view />
      </div>
      <AssistantDock v-if="!presentation.presenting" :page="pageEl" />
    </div>

    <!-- Force password change modal -->
    <ChangePasswordModal
      :show="showPasswordModal"
      :is-forced="true"
      @close="showPasswordModal = false"
      @success="handlePasswordChanged"
    />

    <!-- Interactive Tutorial Overlay -->
    <TutorialOverlay />

    <!-- Floating Tutorial Start Button -->
    <TutorialStartButton v-if="!presentation.presenting" />

    <!-- One-time anonymous telemetry opt-in (shows itself only when undecided) -->
    <TelemetryConsentModal />

    <!-- Desktop-only new-release prompt (shows itself only when the feed offers one) -->
    <UpdateAvailableModal />

    <!-- Global search (Shift+Cmd/Ctrl+F or the top bar's search button) -->
    <GlobalSearchPalette />
  </div>
</template>

<script setup lang="ts">
import { ref, computed, watch, onMounted, onUnmounted } from "vue";
import Sidebar from "../components/layout/Sidebar/Sidebar.vue";
import TopBar from "../components/layout/TopBar/TopBar.vue";
import { railDrawerOpen, railPhone } from "../components/layout/Sidebar/rail";
import ChangePasswordModal from "../components/common/ChangePasswordModal/ChangePasswordModal.vue";
import TutorialOverlay from "../components/tutorial/TutorialOverlay.vue";
import TutorialStartButton from "../components/tutorial/TutorialStartButton.vue";
import TelemetryConsentModal from "../components/settings/TelemetryConsentModal.vue";
import UpdateAvailableModal from "../components/settings/UpdateAvailableModal.vue";
import GlobalSearchPalette from "../features/search/GlobalSearchPalette.vue";
import AssistantDock from "../features/assistant/AssistantDock.vue";
import {
  anotherDialogIsOpen,
  isAssistantShortcut,
  isGlobalSearchShortcut,
} from "../features/search/globalSearchHotkey";
import { installPopoutListeners } from "../composables/usePopout";
import { installAssistantBridge } from "../features/assistant/host/mainBridge";
import { useEditorStore } from "../stores/editor-store";
import { useAuthStore } from "../stores/auth-store";
import { useFlowSyncStore } from "../stores/flow-sync-store";
import { useProjectStore } from "../stores/project-store";
import { useTelemetryStore } from "../stores/telemetry-store";
import { useUpdateStore } from "../stores/update-store";
import { useGlobalSearchStore } from "../stores/global-search-store";
import { usePresentationStore } from "../stores/presentation-store";
import { IS_MAC } from "../utils/shortcuts";
import authService from "../services/auth.service";

const authStore = useAuthStore();
const projectStore = useProjectStore();
const telemetryStore = useTelemetryStore();
const updateStore = useUpdateStore();
const globalSearch = useGlobalSearchStore();
const presentation = usePresentationStore();
const editorStore = useEditorStore();

const onGlobalSearchKey = (event: KeyboardEvent) => {
  if (!isGlobalSearchShortcut(event, IS_MAC)) return;
  const palette = document.querySelector('[data-testid="global-search"]');
  if (!globalSearch.isOpen && anotherDialogIsOpen(document, palette)) return;
  event.preventDefault();
  globalSearch.toggle();
};

const onAssistantKey = (event: KeyboardEvent) => {
  if (!isAssistantShortcut(event)) return;
  event.preventDefault();
  editorStore.toggleAiDrawer();
};

onUnmounted(() => {
  window.removeEventListener("keydown", onGlobalSearchKey);
  window.removeEventListener("keydown", onAssistantKey);
});

onMounted(() => {
  window.addEventListener("keydown", onGlobalSearchKey);
  window.addEventListener("keydown", onAssistantKey);
  // Follows the active flow's change feed for the whole session (its own flowId watcher).
  useFlowSyncStore();
  // Follow pop-out windows closing or returning, and adopt the ones already open (desktop).
  installPopoutListeners();
  // Tell the AI window what the app shows, and carry out what it asks.
  installAssistantBridge();
  // Pick up the active project (if any) so the header sync pill is correct on boot.
  projectStore.refreshActive();
  // The consent modal only appears once this resolves.
  void telemetryStore.loadStatus();
  // Desktop-only, once per launch: the update modal shows itself if a release is offered.
  void updateStore.checkOnStartup();
});

const showPasswordModal = ref(false);
const pageEl = ref<HTMLElement | null>(null);

const mustShowPasswordModal = computed(() => {
  return authStore.mustChangePassword && !authService.isInDesktopMode();
});

watch(
  mustShowPasswordModal,
  (newVal) => {
    if (newVal) {
      showPasswordModal.value = true;
    }
  },
  { immediate: true },
);

const handlePasswordChanged = () => {
  authStore.clearMustChangePassword();
  showPasswordModal.value = false;
};
</script>

<style lang="scss">
.app-layout {
  height: 100vh;
  display: flex;
  flex-direction: column;

  &__content {
    position: relative;
    display: flex;
    flex-grow: 1;
    min-height: 0;
    overflow: hidden;
  }

  &__sidebar-wrapper {
    flex-shrink: 0;
  }

  &__scrim {
    position: fixed;
    inset: var(--topbar-height) 0 0;
    z-index: 899;
    background: rgba(0, 0, 0, 0.35);
  }

  &__page {
    order: 1;
    flex-grow: 1;
    overflow-y: auto;
  }
}
</style>
