import authService from "../services/auth.service";
import type { StorageOwner } from "./ai-store-persistence";

/** Whose AI conversation this window keeps: the device's on the single-user desktop, else the
 * signed-in user's, else no one's (nothing is kept). Read again when the session ends. */
export const aiStorageOwner = (): StorageOwner =>
  authService.isInDesktopMode() ? undefined : authService.signedInUsername();
