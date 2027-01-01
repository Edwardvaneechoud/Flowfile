<template>
  <header class="app-topbar">
    <div class="app-topbar__left">
      <button
        v-if="railPhone || !railNarrow"
        type="button"
        class="app-topbar__button"
        :aria-label="foldLabel"
        :aria-expanded="railPhone ? railDrawerOpen : !folded"
        data-testid="topbar-menu-toggle"
        @click="toggleMenu"
      >
        <i class="fa-solid fa-bars" aria-hidden="true"></i>
      </button>
      <router-link
        :to="{ name: 'home' }"
        class="app-topbar__brand"
        title="Home"
        aria-label="Home"
        data-testid="topbar-logo"
      >
        <Logo class="app-topbar__logo" width="24px" alt-text="Flowfile" />
        <span class="app-topbar__brand-name" aria-hidden="true">Flowfile</span>
      </router-link>
    </div>
    <div class="app-topbar__center">
      <button
        type="button"
        class="app-topbar__search"
        aria-label="Search"
        data-testid="topbar-search"
        @click="globalSearch.open()"
      >
        <i class="fa-solid fa-magnifying-glass" aria-hidden="true"></i>
        <span class="app-topbar__search-label">Search</span>
        <kbd class="app-topbar__search-keys">{{ searchShortcut }}</kbd>
      </button>
      <el-tooltip :content="assistantEntry.tooltip.value" placement="bottom">
        <button
          type="button"
          class="app-topbar__button app-topbar__assistant"
          :class="{ 'is-on': assistantEntry.isOn.value }"
          :aria-label="assistantLabel"
          :aria-pressed="assistantEntry.isOn.value"
          data-testid="topbar-assistant"
          @click="assistantEntry.activate()"
        >
          <span class="material-icons app-topbar__assistant-icon" aria-hidden="true"
            >auto_awesome</span
          >
          <span
            v-if="assistantEntry.poppedOut.value"
            class="app-topbar__assistant-dot"
            data-testid="topbar-assistant-out"
            aria-hidden="true"
          ></span>
          <span
            v-else-if="assistantEntry.waiting.value"
            class="app-topbar__assistant-dot app-topbar__assistant-dot--waiting"
            data-testid="topbar-assistant-waiting"
            aria-hidden="true"
          ></span>
        </button>
      </el-tooltip>
    </div>
    <div class="app-topbar__right">
      <el-tooltip v-if="currentPageHelp" content="Page info" placement="bottom">
        <button
          type="button"
          class="app-topbar__button"
          aria-label="Page info"
          data-testid="topbar-page-info"
          @click="showHelp = true"
        >
          <i class="fa-solid fa-circle-info" aria-hidden="true"></i>
        </button>
      </el-tooltip>
      <el-tooltip content="Feedback &amp; community" placement="bottom" :disabled="feedbackOpen">
        <span class="app-topbar__button-wrap">
          <el-popover
            ref="feedbackPopover"
            placement="bottom-end"
            :width="240"
            trigger="click"
            popper-class="topbar-menu-popover"
            :show-arrow="true"
            @show="feedbackOpen = true"
            @hide="feedbackOpen = false"
          >
            <template #reference>
              <button
                type="button"
                class="app-topbar__button"
                aria-label="Feedback and community"
                data-testid="topbar-feedback"
              >
                <i class="fa-solid fa-comment-dots" aria-hidden="true"></i>
              </button>
            </template>
            <div class="topbar-menu">
              <p class="topbar-menu-heading">Feedback &amp; community</p>
              <button
                class="topbar-menu-item"
                data-testid="topbar-report-issue"
                @click="handleReportIssue"
              >
                <i class="fa-solid fa-bug"></i>
                <span>Report an issue</span>
              </button>
              <button class="topbar-menu-item" @click="handleRequestNode">
                <i class="fa-solid fa-lightbulb"></i>
                <span>Request a node</span>
              </button>
              <button class="topbar-menu-item" @click="openLink(DISCUSSIONS_URL)">
                <i class="fa-solid fa-comments"></i>
                <span>Ask a question</span>
              </button>
              <button class="topbar-menu-item" @click="openLink(ISSUES_URL)">
                <i class="fa-solid fa-list-check"></i>
                <span>Browse open issues</span>
              </button>
              <div class="topbar-menu-divider" aria-hidden="true"></div>
              <button class="topbar-menu-item" @click="openLink(REPO_URL)">
                <i class="fa-brands fa-github"></i>
                <span>Flowfile on GitHub</span>
              </button>
              <p class="topbar-menu-status">Opens GitHub in your browser.</p>
            </div>
          </el-popover>
        </span>
      </el-tooltip>
      <el-tooltip content="Help &amp; more" placement="bottom" :disabled="moreOpen">
        <span class="app-topbar__button-wrap">
          <el-popover
            ref="morePopover"
            placement="bottom-end"
            :width="220"
            trigger="click"
            popper-class="topbar-menu-popover"
            :show-arrow="true"
            @show="moreOpen = true"
            @hide="moreOpen = false"
          >
            <template #reference>
              <button
                type="button"
                class="app-topbar__button"
                aria-label="Help and more"
                data-testid="topbar-help"
              >
                <i class="fa-solid fa-circle-question" aria-hidden="true"></i>
              </button>
            </template>
            <div class="topbar-menu">
              <button class="topbar-menu-item" @click="handleStartTutorial">
                <span class="material-icons">school</span>
                <span>Interactive tutorial</span>
              </button>
              <button class="topbar-menu-item" @click="handleOpenTemplates">
                <i class="fa-solid fa-layer-group"></i>
                <span>Templates</span>
              </button>
              <button class="topbar-menu-item" @click="handleOpenDocumentation">
                <i class="fa-solid fa-book"></i>
                <span>Documentation</span>
              </button>
              <button class="topbar-menu-item" @click="handleOpenPrivacy">
                <i class="fa-solid fa-shield-halved"></i>
                <span>Privacy &amp; data collection</span>
              </button>
              <div class="topbar-menu-divider" aria-hidden="true"></div>
              <button class="topbar-menu-item" @click="openReleaseNotes">
                <i class="fa-solid fa-arrow-up-right-from-square"></i>
                <span>Release notes</span>
              </button>
              <button class="topbar-menu-item" :disabled="checking" @click="handleCheckForUpdates">
                <i class="fa-solid fa-rotate"></i>
                <span>Check for updates</span>
              </button>
              <p v-if="updateStatus" class="topbar-menu-status">{{ updateStatus }}</p>
              <div class="topbar-menu-divider" aria-hidden="true"></div>
              <button class="topbar-menu-item" @click="toggleTheme">
                <i :class="isDark ? 'fa-solid fa-sun' : 'fa-solid fa-moon'"></i>
                <span>{{ isDark ? "Light mode" : "Dark mode" }}</span>
              </button>
              <button v-if="showLogout" class="topbar-menu-item is-danger" @click="handleLogout">
                <i class="fa-solid fa-right-from-bracket"></i>
                <span>Sign out</span>
              </button>
              <p v-if="version" class="topbar-menu-version">Flowfile v{{ version }}</p>
            </div>
          </el-popover>
        </span>
      </el-tooltip>
      <HubIdentity />
    </div>
    <PageHelpModal
      v-if="currentPageHelp"
      :show="showHelp"
      v-bind="currentPageHelp"
      @close="showHelp = false"
    />
    <NodeRequestDialog v-model:visible="showNodeRequest" />
  </header>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRouter, useRoute } from "vue-router";
import Logo from "../Logo/Logo.vue";
import HubIdentity from "../Header/HubIdentity.vue";
import {
  railDrawerOpen,
  railFolded as folded,
  railNarrow,
  railPhone,
  toggleRail,
} from "../Sidebar/rail";
import { NodeRequestDialog, PageHelpModal } from "../../common";
import type { PageHelpContent } from "../../common/PageHelpModal/types";
import authService from "../../../services/auth.service";
import { desktop } from "../../../../lib/desktop";
import { DISCUSSIONS_URL, DOCS_BASE_URL, ISSUES_URL, REPO_URL } from "../../../lib/docsLinks";
import { openBugReport } from "../../../composables/useBugReport";
import { useAuthStore } from "../../../stores/auth-store";
import { useAssistantEntry } from "../../../composables/useAssistantEntry";
import { useTheme } from "../../../composables/useTheme";
import { useAppUpdate } from "../../../composables/useAppUpdate";
import { useTutorialStore } from "../../../stores/tutorial-store";
import { useGlobalSearchStore } from "../../../stores/global-search-store";
import { globalSearchShortcutLabel } from "../../../features/search/globalSearchHotkey";
import { IS_MAC } from "../../../utils/shortcuts";
import { gettingStartedTutorial } from "../../tutorial/tutorials";
import { designerHelp } from "../../../views/DesignerView/designerHelp";
import { catalogHelp } from "../../../views/CatalogView/catalogHelp";
import { connectionsHelp } from "../../../views/ConnectionsView/connectionsHelp";
import { aiSettingsHelp } from "../../../views/AiSettingsView/aiSettingsHelp";
import { templatesHelp } from "../../../views/TemplatesView/templatesHelp";
import { computeHelp } from "../../../views/ComputeView/computeHelp";
import { dashboardHelp } from "../../../views/DashboardsView/dashboardHelp";
import { projectHelp } from "../../../views/ProjectView/projectHelp";

const router = useRouter();
const route = useRoute();
const authStore = useAuthStore();
const tutorialStore = useTutorialStore();
const globalSearch = useGlobalSearchStore();
const searchShortcut = globalSearchShortcutLabel(IS_MAC);
const assistantEntry = useAssistantEntry("Assistant");
const assistantLabel = computed(() => {
  if (assistantEntry.poppedOut.value) return "Focus AI Assistant";
  return assistantEntry.waiting.value ? "Assistant, a change waits for your review" : "Assistant";
});
const { isDark, toggleTheme } = useTheme();

const foldLabel = computed(() => {
  if (railPhone.value) return "Menu";
  return folded.value ? "Expand the menu" : "Collapse the menu";
});

// On a phone the button opens the menu over the page; elsewhere it folds the menu to icons.
const toggleMenu = () => {
  if (railPhone.value) railDrawerOpen.value = !railDrawerOpen.value;
  else toggleRail();
};

// Page help
const showHelp = ref(false);

const helpByRoute: Record<string, PageHelpContent> = {
  designer: designerHelp,
  catalog: catalogHelp,
  connections: connectionsHelp,
  ai: aiSettingsHelp,
  project: projectHelp,
  templates: templatesHelp,
  compute: computeHelp,
  "dashboard-new": dashboardHelp,
  "dashboard-edit": dashboardHelp,
  "dashboard-view": dashboardHelp,
};

const currentPageHelp = computed(() => {
  const name = route.name as string;
  if (name === "catalog" && route.query.tab === "dashboards") return dashboardHelp;
  return helpByRoute[name] ?? null;
});

watch(
  () => route.name,
  () => {
    showHelp.value = false;
  },
);

const feedbackOpen = ref(false);
const moreOpen = ref(false);

const showLogout = computed(() => !authService.isInDesktopMode());

const handleStartTutorial = async () => {
  if (router.currentRoute.value.name !== "designer") {
    await router.push({ name: "designer" });
  }
  tutorialStore.startTutorial(gettingStartedTutorial);
};

const handleOpenTemplates = () => {
  router.push({ name: "templates" });
};

const handleOpenPrivacy = () => {
  router.push({ name: "compute", query: { tab: "privacy" } });
};

const handleOpenDocumentation = () => {
  void desktop.openExternal(DOCS_BASE_URL);
};

const morePopover = ref<{ hide: () => void } | null>(null);

const {
  version,
  checking,
  statusText: updateStatus,
  checkForUpdates,
  openReleaseNotes,
} = useAppUpdate();

async function handleCheckForUpdates() {
  // An offered release opens the prompt modal in AppLayout; get out of its way.
  if (await checkForUpdates()) morePopover.value?.hide();
}

const feedbackPopover = ref<{ hide: () => void } | null>(null);

const openLink = (url: string) => {
  feedbackPopover.value?.hide();
  void desktop.openExternal(url);
};

const handleReportIssue = () => {
  feedbackPopover.value?.hide();
  openBugReport(version.value);
};

const showNodeRequest = ref(false);
const handleRequestNode = () => {
  feedbackPopover.value?.hide();
  showNodeRequest.value = true;
};

// The native Help menu forwards its "Request a Node" item here (see menu.rs).
let stopHelpRequestNode: (() => void) | null = null;
onMounted(async () => {
  stopHelpRequestNode = await desktop.onHelpRequestNode(handleRequestNode);
});
onBeforeUnmount(() => stopHelpRequestNode?.());

const handleLogout = async () => {
  // Store logout, not authService: per-user store state must be torn down too.
  await authStore.logout();
  router.push({ name: "login" });
};
</script>

<style scoped>
.app-topbar {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 480px) minmax(0, 1fr);
  align-items: center;
  flex-shrink: 0;
  gap: var(--spacing-3);
  height: var(--topbar-height);
  padding: 0 var(--spacing-2) 0 9px;
  background: var(--color-background-primary);
  border-bottom: 1px solid var(--color-border-light);
}

.app-topbar__left,
.app-topbar__right {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  min-width: 0;
}

.app-topbar__right {
  justify-content: flex-end;
}

.app-topbar__brand {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  min-width: 0;
  margin-left: var(--spacing-1);
  color: var(--color-text-primary);
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
  text-decoration: none;
}

.app-topbar__logo {
  flex-shrink: 0;
}

.app-topbar__brand-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.app-topbar__center {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  min-width: 0;
}

.app-topbar__search {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  height: 30px;
  padding: 0 var(--spacing-2-5);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-tertiary);
  font-family: inherit;
  font-size: var(--font-size-md);
  cursor: pointer;
  transition:
    border-color var(--transition-base) var(--transition-timing),
    color var(--transition-base);
}

.app-topbar__search i {
  flex-shrink: 0;
  font-size: 13px;
}

.app-topbar__search:hover,
.app-topbar__search:focus-visible {
  border-color: var(--color-accent);
  color: var(--color-text-primary);
  outline: none;
}

.app-topbar__search-label {
  flex: 1;
  text-align: left;
}

.app-topbar__search-keys {
  font-family: inherit;
  font-size: var(--font-size-xs);
  white-space: nowrap;
}

.app-topbar__button-wrap {
  display: inline-flex;
}

.app-topbar__button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 28px;
  height: 28px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  font-size: 13px;
  cursor: pointer;
  transition:
    background-color var(--transition-base) var(--transition-timing),
    color var(--transition-base);
}

.app-topbar__button:hover {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
}

.app-topbar__button:focus-visible {
  border-color: var(--color-accent);
  color: var(--color-text-primary);
  outline: none;
}

.app-topbar__button.is-on,
.app-topbar__button.is-on:hover {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
}

.app-topbar__assistant-icon {
  font-size: 16px;
  color: var(--color-ai-text);
}

.app-topbar__assistant {
  position: relative;
}

.app-topbar__assistant.is-on,
.app-topbar__assistant.is-on:hover {
  background: var(--color-ai-subtle-hover);
  color: var(--color-ai-text);
}

/* The assistant has its own window: the button focuses it. */
.app-topbar__assistant-dot {
  position: absolute;
  top: 3px;
  right: 3px;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--color-accent);
}

/* A proposal waits in the open flow. */
.app-topbar__assistant-dot--waiting {
  background: var(--color-warning);
}

@media (max-width: 640px) {
  .app-topbar {
    grid-template-columns: auto minmax(0, 1fr) auto;
  }

  .app-topbar__brand-name,
  .app-topbar__search-label,
  .app-topbar__search-keys {
    display: none;
  }

  .app-topbar__search {
    justify-content: center;
  }
}
</style>

<!-- Global: the buttons' menus are teleported to <body>, out of reach of scoped styles. -->
<style>
.topbar-menu {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.topbar-menu-item {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  padding: var(--spacing-2) var(--spacing-3);
  border: none;
  border-radius: var(--border-radius-md);
  background-color: transparent;
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
  text-align: left;
  cursor: pointer;
  transition: all var(--transition-base) var(--transition-timing);
}

.topbar-menu-item:hover {
  background-color: var(--color-accent-light, rgba(59, 130, 246, 0.1));
  color: var(--color-accent);
}

.topbar-menu-item i,
.topbar-menu-item .material-icons {
  width: 18px;
  font-size: var(--font-size-base);
  color: var(--color-text-secondary);
}

.topbar-menu-item:hover i,
.topbar-menu-item:hover .material-icons {
  color: var(--color-accent);
}

.topbar-menu-item.is-danger:hover {
  background-color: var(--color-danger-light);
  color: var(--color-danger);
}

.topbar-menu-item.is-danger:hover i {
  color: var(--color-danger);
}

.topbar-menu-item:disabled {
  cursor: default;
  opacity: 0.6;
}

.topbar-menu-item:disabled:hover {
  background-color: transparent;
  color: var(--color-text-primary);
}

.topbar-menu-divider {
  height: 1px;
  margin: var(--spacing-1) var(--spacing-2);
  background-color: var(--color-border-primary);
}

.topbar-menu-heading {
  margin: 0;
  padding: var(--spacing-1) var(--spacing-3);
  font-size: var(--font-size-xs);
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--color-text-muted);
}

.topbar-menu-status {
  margin: 0;
  padding: 0 var(--spacing-3) var(--spacing-1);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.topbar-menu-version {
  margin: var(--spacing-1) 0 0;
  padding: var(--spacing-1) var(--spacing-3) 0;
  border-top: 1px solid var(--color-border-primary);
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
}
</style>
