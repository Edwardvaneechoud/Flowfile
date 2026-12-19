import { ElMessage } from "element-plus";
import {
  createRouter,
  createWebHashHistory,
  RouteLocationNormalized,
  RouteRecordRaw,
} from "vue-router";
import AppLayout from "../layouts/AppLayout.vue";
import authService from "../services/auth.service";
import setupService from "../services/setup.service";
import { useAuthStore } from "../stores/auth-store";
import { rememberCatalogLocation } from "../views/CatalogView/catalogLastLocation";
import { CHUNK_RELOAD_KEY, decideChunkRecovery } from "./chunkReload";

const routes: Array<RouteRecordRaw> = [
  {
    path: "/",
    redirect: "/main",
  },
  {
    path: "/setup",
    name: "setup",
    component: () => import("../views/SetupView/SetupView.vue"),
    meta: { requiresAuth: false, isSetupPage: true },
  },
  {
    path: "/login",
    name: "login",
    component: () => import("../views/LoginView/LoginView.vue"),
    meta: { requiresAuth: false },
  },
  {
    // One flow's canvas notebook in its own window (the code dock's pop-out): outside AppLayout, so
    // no sidebar, no app-wide modals, no update check.
    path: "/notebook",
    name: "notebookWindow",
    component: () => import("../views/PopoutWindow/NotebookWindowView.vue"),
    meta: { requiresAuth: true },
  },
  {
    // The bottom dock's pop-outs: one flow's data preview or run logs, outside AppLayout like the notebook.
    path: "/popout/table",
    name: "tableWindow",
    component: () => import("../views/PopoutWindow/TableWindowView.vue"),
    meta: { requiresAuth: true },
  },
  {
    path: "/popout/logs",
    name: "logsWindow",
    component: () => import("../views/PopoutWindow/LogsWindowView.vue"),
    meta: { requiresAuth: true },
  },
  {
    // The app's one AI assistant window, outside AppLayout: it follows the main window over the bridge.
    path: "/popout/ai",
    name: "aiWindow",
    component: () => import("../views/PopoutWindow/AiWindowView.vue"),
    meta: { requiresAuth: true },
  },
  {
    path: "/main",
    component: AppLayout,
    meta: { requiresAuth: true },
    children: [
      {
        // App entry always lands in the designer; with no session active it
        // shows an in-canvas empty state (Home stays on the sidebar).
        path: "",
        redirect: { name: "designer" },
      },
      {
        path: "home",
        name: "home",
        component: () => import("../views/HomeView/HomeView.vue"),
      },
      {
        path: "designer",
        name: "designer",
        component: () => import("../views/DesignerView/DesignerView.vue"),
      },
      {
        name: "nodeData",
        path: "nodeData",
        component: () => import("../features/designer/editor/fullEditor.vue"),
      },
      {
        name: "connections",
        path: "connections",
        component: () => import("../views/ConnectionsView/ConnectionsView.vue"),
        // AI providers used to be a Connections tab; old bookmarks and docs
        // links land on the AI settings page instead.
        beforeEnter: (to) =>
          to.query.tab === "ai" ? { name: "ai", query: { tab: "providers" } } : true,
      },
      {
        name: "project",
        path: "project",
        component: () => import("../views/ProjectView/ProjectView.vue"),
      },
      {
        path: "databaseManager",
        redirect: { name: "connections", query: { tab: "database" } },
      },
      {
        path: "cloudConnectionManager",
        redirect: { name: "connections", query: { tab: "cloud" } },
      },
      {
        path: "kafkaConnectionManager",
        redirect: { name: "connections", query: { tab: "kafka" } },
      },
      {
        path: "secretManager",
        redirect: { name: "connections", query: { tab: "secrets" } },
      },
      {
        name: "ai",
        path: "ai",
        component: () => import("../views/AiSettingsView/AiSettingsView.vue"),
      },
      {
        // Legacy alias: AI providers used to be a Connections tab.
        name: "aiProviders",
        path: "aiProviders",
        redirect: { name: "ai", query: { tab: "providers" } },
      },
      {
        name: "compute",
        path: "compute",
        component: () => import("../views/ComputeView/ComputeView.vue"),
      },
      {
        // Legacy alias: old #/main/kernelManager bookmarks and any missed
        // { name: "kernelManager" } caller land on the kernels tab.
        name: "kernelManager",
        path: "kernelManager",
        redirect: { name: "compute", query: { tab: "kernels" } },
      },
      {
        name: "templates",
        path: "templates",
        component: () => import("../views/TemplatesView/TemplatesView.vue"),
      },
      {
        name: "catalog",
        path: "catalog",
        component: () => import("../views/CatalogView/CatalogView.vue"),
      },
      {
        name: "search",
        path: "search",
        component: () => import("../views/SearchView/SearchView.vue"),
      },
      {
        // Dashboards are catalog pages: CatalogView keeps its tab bar (pinned to
        // meta.catalogTab) and mounts the viewer/editor in its nested <router-view>.
        path: "dashboards",
        component: () => import("../views/CatalogView/CatalogView.vue"),
        meta: { catalogTab: "visuals" },
        children: [
          {
            name: "dashboard-new",
            path: "new",
            component: () => import("../views/DashboardsView/DashboardEditorView.vue"),
          },
          {
            name: "dashboard-edit",
            path: ":id/edit",
            component: () => import("../views/DashboardsView/DashboardEditorView.vue"),
            props: true,
          },
          {
            name: "dashboard-view",
            path: ":id",
            component: () => import("../views/DashboardsView/DashboardViewerView.vue"),
            props: true,
          },
        ],
      },
      {
        name: "nodeDesigner",
        path: "nodeDesigner",
        component: () => import("../pages/NodeDesigner.vue"),
      },
      {
        name: "workspace",
        path: "workspace",
        component: () => import("../views/WorkspaceView/WorkspaceView.vue"),
        meta: { dockerOnly: true },
      },
      {
        // Legacy alias: the File Manager page became the Workspace page.
        name: "fileManager",
        path: "fileManager",
        redirect: { name: "workspace" },
      },
      {
        name: "admin",
        path: "admin",
        component: () => import("../views/AdminView/AdminView.vue"),
        meta: { requiresAdmin: true, hideInElectron: true },
      },
      {
        name: "groups",
        path: "groups",
        component: () => import("../views/GroupsView/GroupsView.vue"),
        meta: { dockerOnly: true },
      },
    ],
  },
  {
    path: "/:pathMatch(.*)*",
    redirect: { name: "designer" },
  },
];

const router = createRouter({
  history: createWebHashHistory(import.meta.env.BASE_URL as string),
  routes,
});

router.onError((error, to) => {
  const decision = decideChunkRecovery(
    error,
    to.fullPath,
    sessionStorage.getItem(CHUNK_RELOAD_KEY),
  );

  if (decision === "not-a-chunk-error") {
    console.error("[router] navigation failed", error);
    return;
  }

  if (decision === "give-up") {
    sessionStorage.removeItem(CHUNK_RELOAD_KEY);
    console.error("[router] chunk still unavailable after reload", error);
    ElMessage.error(
      import.meta.env.DEV
        ? "Could not load this page's code. Restart the dev server (npm run dev:web) and try again."
        : "Could not load this page. Please reload the app.",
    );
    return;
  }

  sessionStorage.setItem(CHUNK_RELOAD_KEY, to.fullPath);
  window.location.hash = to.fullPath;
  window.location.reload();
});

let setupChecked = false;
let setupRequired = false;

/** What brings a sign-in back to `to`; nothing for the app's plain entry, so a plain visit signs in as before. */
const returnQuery = (to: RouteLocationNormalized) =>
  to.name === "designer" && Object.keys(to.query).length === 0 ? {} : { redirect: to.fullPath };

router.beforeEach(async (to, _from, next) => {
  const authStore = useAuthStore();
  const requiresAuth = to.matched.some((record) => record.meta.requiresAuth !== false);
  const hideInElectron = to.matched.some((record) => record.meta.hideInElectron);
  const isSetupPage = to.matched.some((record) => record.meta.isSetupPage);

  // First, check if we need to get mode from backend (for "flowfile run ui" case)
  if (!setupChecked || isSetupPage) {
    try {
      const status = await setupService.getSetupStatus(isSetupPage);
      // Update auth service with backend mode - this handles "flowfile run ui"
      // where the desktop runtime isn't present but the backend is in desktop mode
      authService.setModeFromBackend(status.mode);
      setupRequired = status.setup_required;
      setupChecked = status.mode !== "unknown";
    } catch {
      setupRequired = true;
      setupChecked = false;
    }
  }

  if (!authService.isInDesktopMode()) {
    if (setupRequired && !isSetupPage) {
      next({ name: "setup" });
      return;
    }

    if (!setupRequired && isSetupPage) {
      next({ name: "login" });
      return;
    }
  } else {
    if (isSetupPage) {
      next({ name: "home" });
      return;
    }
  }

  if (authService.isAuthenticated() && !authStore.user) {
    await authStore.initialize();
  }

  if (hideInElectron && authService.isInDesktopMode()) {
    next({ name: "home" });
    return;
  }

  const dockerOnly = to.matched.some((record) => record.meta.dockerOnly);
  if (dockerOnly && authService.isInDesktopMode()) {
    next({ name: "home" });
    return;
  }

  if (requiresAuth) {
    if (authService.isInDesktopMode()) {
      next();
      return;
    }
    if (authService.isAuthenticated()) {
      next();
    } else {
      next({ name: "login", query: returnQuery(to) });
    }
  } else {
    // a signed-in tab still starts a sign-in through the hub, which may sign in someone else
    const hubSignIn = to.query.hub_signin === "1";
    if (
      to.name === "login" &&
      (authService.isInDesktopMode() || (authService.isAuthenticated() && !hubSignIn))
    ) {
      next({ name: "home" });
    } else {
      next();
    }
  }
});

router.afterEach(() => {
  sessionStorage.removeItem(CHUNK_RELOAD_KEY);
});

// Recorded here rather than in CatalogView so a navigation away mid-mount (its onMounted
// awaits catalogStore.initialize()) can't record the destination's query instead.
router.afterEach((to) => {
  if (to.name === "catalog") rememberCatalogLocation(to.query);
});

/**
 * Send a tab nobody signed into to the sign-in page once the first navigation settles. A tab
 * already there keeps its address, so `#/login?hub_signin=1` still starts the sign-in through the hub.
 */
export async function redirectToLogin(): Promise<void> {
  await router.isReady().catch(() => undefined);
  if (router.currentRoute.value.name !== "login") await router.push({ name: "login" });
}

export default router;
