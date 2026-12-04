<template>
  <aside
    ref="rail"
    class="sidebar app-rail"
    :class="{
      'is-collapsed': folded && !railPhone,
      'is-resizing': isResizing,
      'is-drawer': railPhone,
      'is-open': railDrawerOpen,
    }"
    :style="folded ? undefined : { width: `${railWidth}px` }"
    aria-label="Pages"
  >
    <sidebar-nav :sections="sections" :active-key="activeRow" :folded="folded && !railPhone" />
    <div
      v-if="!railNarrow"
      class="app-rail__resizer"
      role="separator"
      aria-orientation="vertical"
      aria-label="Menu width"
      :aria-valuenow="folded ? undefined : railWidth"
      :aria-valuemin="RAIL_MIN_WIDTH"
      :aria-valuemax="RAIL_MAX_WIDTH"
      tabindex="0"
      data-testid="rail-resizer"
      @pointerdown="startResize"
      @dblclick="resetWidth"
      @keydown.left.prevent="stepWidth(-1)"
      @keydown.right.prevent="stepWidth(1)"
    ></div>
  </aside>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRoute } from "vue-router";
import { navSections } from "./NavigationRoutes";
import SidebarNav, { type RailSection } from "./menu/SidebarNav.vue";
import { activeKey, destination, visibleSections } from "./sidebarNav";
import {
  railCollapsed,
  railDrawerOpen,
  railFolded as folded,
  railNarrow,
  railPhone,
  railPreferredWidth,
  railWidth,
  saveRail,
} from "./rail";
import {
  RAIL_DEFAULT_WIDTH,
  RAIL_MAX_WIDTH,
  RAIL_MIN_WIDTH,
  railDrag,
  railKeyStep,
} from "./railResize";
import authService from "../../../services/auth.service";
import { useAuthStore } from "../../../stores/auth-store";
import { useHubConnectionStore } from "../../../stores/hub-connection-store";
import { useMultiUser } from "../../../composables/useMultiUser";
import { showsProjectTab, useProjectStore } from "../../../stores/project-store";
import { lastCatalogQueryByTab } from "../../../views/CatalogView/catalogLastLocation";

const route = useRoute();
const authStore = useAuthStore();
const hub = useHubConnectionStore();
const projectStore = useProjectStore();
const { isMultiUser } = useMultiUser();

// A page nested under the catalog (dashboards) counts as the catalog route on the tab its meta pins.
const nestedCatalogTab = computed(() => route.meta.catalogTab as string | undefined);
const currentName = computed(() => (nestedCatalogTab.value ? "catalog" : (route.name as string)));
const currentTab = computed(
  () => nestedCatalogTab.value ?? (route.query.tab as string | undefined),
);

const shownSections = computed(() =>
  visibleSections(navSections, {
    isAdmin: authStore.isAdmin,
    isDesktopShell: authService.isInDesktopMode(),
    isMultiUser: isMultiUser.value,
    hubJoined: hub.joined,
    showsProject: showsProjectTab(
      isMultiUser.value,
      authStore.isAdmin,
      projectStore.featureAvailable,
    ),
  }),
);

const sections = computed<RailSection[]>(() => {
  const catalogTab = currentName.value === "catalog" ? currentTab.value : undefined;
  const projectDot = projectStore.isActive ? projectStore.status : undefined;
  return shownSections.value.map((section) => ({
    ...section,
    items: section.items.map((item) => ({
      ...item,
      to: destination(item, catalogTab, lastCatalogQueryByTab.value),
      statusDot: item.key === "project" ? projectDot : undefined,
    })),
  }));
});

const activeRow = computed(() =>
  activeKey(shownSections.value, currentName.value, currentTab.value),
);

// A phone's drawer closes once it has taken the person somewhere.
watch(
  () => route.fullPath,
  () => {
    railDrawerOpen.value = false;
  },
);

onMounted(() => {
  // An admin sees every entry; anyone else gets the Hub entry only where the server belongs to a hub.
  if (!authStore.isAdmin) void hub.load();
});

const rail = ref<HTMLElement | null>(null);
const isResizing = ref(false);

let stopResize: (() => void) | null = null;
/** Drag the menu's right edge: it follows the pointer and folds when dragged far left; a release keeps it. */
const startResize = (down: PointerEvent) => {
  if (stopResize || !rail.value) return;
  // Cancelling pointerdown keeps text selection and focus changes out of the drag.
  down.preventDefault();
  const target = down.target as HTMLElement;
  const left = rail.value.getBoundingClientRect().left;
  const start = { collapsed: railCollapsed.value, width: railPreferredWidth.value };
  target.setPointerCapture(down.pointerId);
  isResizing.value = true;
  document.body.style.cursor = "col-resize";
  document.body.style.userSelect = "none";
  const move = (e: PointerEvent) => {
    const next = railDrag(e.clientX - left, window.innerWidth);
    railCollapsed.value = next.collapsed;
    if (!next.collapsed) railPreferredWidth.value = next.width;
  };
  // Also runs on lostpointercapture and unmount: any end but a release puts the menu back.
  const end = (e?: PointerEvent) => {
    if (!stopResize) return;
    stopResize = null;
    target.removeEventListener("pointermove", move);
    target.removeEventListener("pointerup", end);
    target.removeEventListener("pointercancel", end);
    target.removeEventListener("lostpointercapture", end);
    document.body.style.cursor = "";
    document.body.style.userSelect = "";
    isResizing.value = false;
    if (e?.type === "pointerup") {
      saveRail();
      return;
    }
    railCollapsed.value = start.collapsed;
    railPreferredWidth.value = start.width;
  };
  stopResize = end;
  target.addEventListener("pointermove", move);
  target.addEventListener("pointerup", end);
  target.addEventListener("pointercancel", end);
  target.addEventListener("lostpointercapture", end);
};
onBeforeUnmount(() => stopResize?.());

const resetWidth = () => {
  railCollapsed.value = false;
  railPreferredWidth.value = RAIL_DEFAULT_WIDTH;
  saveRail();
};

const stepWidth = (direction: -1 | 1) => {
  if (folded.value) return;
  railPreferredWidth.value = railKeyStep(railWidth.value, direction, window.innerWidth);
  saveRail();
};
</script>

<style scoped>
.app-rail {
  position: relative;
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  height: 100%;
  background: var(--color-background-primary);
  border-right: 1px solid var(--color-border-light);
  transition: width var(--transition-base) var(--transition-timing);
}

.app-rail.is-collapsed {
  width: 3.25rem;
}

.app-rail.is-resizing {
  transition: none;
}

.app-rail.is-drawer {
  position: fixed;
  top: var(--topbar-height);
  bottom: 0;
  left: 0;
  z-index: 900;
  width: 14rem;
  height: auto;
  transform: translateX(-100%);
  transition: transform var(--transition-base) var(--transition-timing);
}

.app-rail.is-drawer.is-open {
  transform: none;
  box-shadow: var(--shadow-lg);
}

.app-rail__resizer {
  position: absolute;
  top: 0;
  right: -3px;
  bottom: 0;
  z-index: 2;
  width: 6px;
  cursor: col-resize;
  touch-action: none;
}

.app-rail__resizer:hover,
.app-rail__resizer:focus-visible,
.app-rail.is-resizing .app-rail__resizer {
  background: var(--color-primary);
  opacity: 0.4;
  outline: none;
}
</style>
