import { createApp } from "vue";
import stores from "./app/stores";
import router, { redirectToLogin } from "./app/router";
import App from "./app/App.vue";
import ClickOutsideDirective from "./app/directives/ClickOutsideDirective";
import ElementPlus, { ElMessage, messageConfig } from "element-plus";
import "element-plus/dist/index.css";
import i18n from "./app/i18n";
import "@fortawesome/fontawesome-free/css/all.css";
// Bundle Material Icons locally instead of pulling them from fonts.googleapis.com.
// The CDN fetch was being blocked by Tauri's CSP and would never have worked
// offline either. The npm package ships the same .woff2 + CSS, Vite hashes
// them into the bundle next to the rest of the assets.
import "material-icons/iconfont/material-icons.css";
import "./styles/main.css";

import authService from "./app/services/auth.service";
import setupService from "./app/services/setup.service";
import "./app/services/axios.config";
import { useThemeStore } from "./app/stores/theme-store";
import { useAuthStore } from "./app/stores/auth-store";
import { shouldBlockStrayDrop } from "./app/utils/fileDropStrategy";
import { setAssistantRouter } from "./app/features/assistant/host";

const app = createApp(App);

const installRouter = (): void => {
  app.use(router);
  setAssistantRouter(router);
};

app.directive("click-outside", ClickOutsideDirective);
app.use(stores);
app.use(i18n);
app.use(ElementPlus, {
  size: "small",
  zIndex: 2000,
});

// app.use options never reach messageConfig — only <el-config-provider> writes it.
Object.assign(messageConfig, { placement: "bottom-right", showClose: true, grouping: true });

const themeStore = useThemeStore();
themeStore.initialize();

// A stray OS-file drop otherwise navigates the webview and destroys canvas state.
const blockStrayFileDrop = (event: DragEvent) => {
  if (shouldBlockStrayDrop(Array.from(event.dataTransfer?.types ?? []))) {
    event.preventDefault();
  }
};
window.addEventListener("dragover", blockStrayFileDrop);
window.addEventListener("drop", blockStrayFileDrop);

authService.followSession();

setupService
  .getSetupStatus()
  .then((status) => {
    authService.setModeFromBackend(status.mode);
    // Load the user's role before the first route renders its admin-only navigation.
    return useAuthStore(stores).initialize();
  })
  .then((authenticated) => {
    console.log("Auth initialized:", authenticated ? "Authenticated" : "Not authenticated");
    console.log("Desktop mode:", authService.isInDesktopMode());

    installRouter();
    app.mount("#app");

    if (!authenticated && !authService.isInDesktopMode()) {
      console.log("Redirecting to login page");
      redirectToLogin();
    } else {
      // a hub sign-in this server refused left the session this tab had; the sign-in page shows it otherwise
      const refusal = authService.takeHubSignInError();
      if (refusal) ElMessage.error(refusal);
    }
  })
  .catch((error) => {
    console.error("Auth initialization failed:", error);
    installRouter();
    app.mount("#app");

    if (!authService.isInDesktopMode()) {
      redirectToLogin();
    }
  });
