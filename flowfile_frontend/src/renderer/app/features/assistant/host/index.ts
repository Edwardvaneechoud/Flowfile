// The one way assistant code reads the window it serves and acts on it: `assistantHost()`.
import { getActivePinia, type Pinia } from "pinia";
import { shallowRef } from "vue";
import type { Router } from "vue-router";
import { createLocalAssistantHost } from "./localHost";
import type { AssistantHost } from "./types";

export { parseAssistantCommand } from "./commands";
export type * from "./types";

let installed: AssistantHost | null = null;
const locals = new WeakMap<Pinia, AssistantHost>();
const router = shallowRef<Router | null>(null);

/** The host installed by `setAssistantHost`, else the local host of the active Pinia's window. */
export const assistantHost = (): AssistantHost => {
  if (installed) return installed;
  const pinia = getActivePinia();
  if (!pinia) throw new Error("The assistant host needs an active Pinia.");
  let host = locals.get(pinia);
  if (!host) {
    host = createLocalAssistantHost(pinia, () => router.value);
    locals.set(pinia, host);
  }
  return host;
};

/** Installs the host every later `assistantHost()` returns (a window without the app's stores
 * installs its own before any assistant store is made); null goes back to the local host. */
export const setAssistantHost = (host: AssistantHost | null): void => {
  installed = host;
};

/** The router the local host reads the page from and navigates with: the app entry's, once it is
 * installed; null (unit tests, or before) shows no routed page and navigates nowhere. */
export const setAssistantRouter = (next: Router | null): void => {
  router.value = next;
};
