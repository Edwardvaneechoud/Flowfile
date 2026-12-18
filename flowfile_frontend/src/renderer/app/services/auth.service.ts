// src/app/services/auth.service.ts
import axios from "axios";
import { ref, watch } from "vue";
import { scopedKey } from "../../config/basePath";
import { isDesktop } from "../../lib/desktop";
import { leaveForSignIn, takeSessionEnded } from "./sessionEnded";

interface AuthResponse {
  access_token: string;
  refresh_token?: string;
  token_type: string;
  expires_at?: number;
  user?: {
    id: string;
    username: string;
    email?: string;
  };
}

interface UserInfo {
  username: string;
  email?: string;
  full_name?: string;
  is_admin?: boolean;
  id?: number;
}

/** How people sign in on this server: with a password, or through the hub it joined. */
export type SignInMethod = { method: "password" } | { method: "hub"; url: string; hub_url: string };

const HUB_SIGN_IN_FAILED =
  "Signing in through the hub did not work. Open this server from the hub again.";

// This tab's one-time state for the sign-in through the hub it started.
const HUB_SIGN_IN_STATE = scopedKey("hub_signin_state");

// The page in this app that sign-in returns to, kept beside its state.
const HUB_SIGN_IN_RETURN = scopedKey("hub_signin_return");

// Set on a session that came through the hub, the only kind whose sign-out the server is told of.
const HUB_SESSION = scopedKey("auth_hub_session");

const TOKEN = scopedKey("auth_token");
const TOKEN_EXPIRATION = scopedKey("auth_token_expiration");
const REFRESH_TOKEN = scopedKey("auth_refresh_token");
const USERNAME = scopedKey("auth_username");

// Every localStorage key a session is kept under.
const SESSION_KEYS = [TOKEN, TOKEN_EXPIRATION, REFRESH_TOKEN, USERNAME, HUB_SESSION];

/** 32 random bytes as base64url; `getRandomValues` works on a plain-http server too. */
function newSignInState(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(32));
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}

/** The server's own sentence for a refused request, or `fallback` when it sent none. */
function refusalSentence(error: unknown, fallback: string): string {
  const detail = axios.isAxiosError(error) ? error.response?.data?.detail : undefined;
  return typeof detail === "string" && detail ? detail : fallback;
}

class AuthService {
  private token = ref<string | null>(null);
  private tokenExpiration = ref<number | null>(null);
  private isDesktopMode = ref(false);
  private modeInitialized = false;
  private refreshPromise: Promise<string | null> | null = null;
  private currentUsername = ref<string | null>(null);
  // Held in memory only, from the fragment until `initialize` posts it.
  private hubSignInToken: string | null = null;
  private hubSignInError: string | null = null;
  private sessionEnded = false;

  constructor() {
    // Initial detection based on the Tauri runtime presence.
    this.isDesktopMode.value = this.detectDesktopMode();
    this.clearStoredTokens();
    this.loadStoredToken();
    this.takeTokenFromFragment();
  }

  /**
   * Update desktop mode based on backend status.
   * Backend reports `mode` from FLOWFILE_MODE env. We treat both legacy
   * "electron" and current "tauri"/"desktop" as desktop mode, so
   * `flowfile run ui` (web shell, backend reports "electron") still
   * skips the setup wizard and auto-authenticates.
   */
  setModeFromBackend(mode: string): void {
    if (!this.modeInitialized) {
      if (!this.detectDesktopMode()) {
        this.isDesktopMode.value = mode === "electron" || mode === "tauri" || mode === "desktop";
      }
      this.modeInitialized = true;
    }
  }

  private loadStoredToken(): void {
    const savedToken = localStorage.getItem(TOKEN);
    const savedExpiration = localStorage.getItem(TOKEN_EXPIRATION);
    const savedUsername = localStorage.getItem(USERNAME);

    if (savedToken && savedExpiration) {
      const expirationTime = parseInt(savedExpiration, 10);
      if (expirationTime > Date.now()) {
        this.token.value = savedToken;
        this.tokenExpiration.value = expirationTime;
        this.currentUsername.value = savedUsername;
      } else {
        this.clearStoredTokens();
      }
    }
  }

  private detectDesktopMode(): boolean {
    // True iff running inside the Tauri shell (or any future desktop shell
    // that exposes the same `__TAURI_INTERNALS__` contract via `isDesktop`).
    return isDesktop;
  }

  isInDesktopMode(): boolean {
    return this.isDesktopMode.value;
  }

  /** The signed-in user's name where this server signs people in; null on the desktop, before the
   * server said which it is, and while no one is signed in. */
  signedInUsername(): string | null {
    if (this.isDesktopMode.value || !this.modeInitialized) return null;
    return this.currentUsername.value;
  }

  private clearStoredTokens(): void {
    const savedExpiration = localStorage.getItem(TOKEN_EXPIRATION);
    if (!savedExpiration || parseInt(savedExpiration, 10) <= Date.now()) {
      localStorage.removeItem(TOKEN);
      localStorage.removeItem(TOKEN_EXPIRATION);
      localStorage.removeItem(USERNAME);
    }
  }

  async initialize(): Promise<boolean> {
    this.clearStoredTokens();

    const signInToken = this.hubSignInToken;
    this.hubSignInToken = null;
    if (signInToken !== null && !this.isDesktopMode.value) {
      return await this.signInThroughHub(signInToken);
    }

    if (this.hasValidToken()) {
      return true;
    }

    // In desktop mode, auto-authenticate without credentials.
    if (this.isDesktopMode.value) {
      return await this.getDesktopToken();
    }

    // In Docker/web mode, require manual login.
    return false;
  }

  /**
   * Take a hub's one-time sign-in token, `#signin=<token>&state=<state>`, out of the URL and keep it in memory only
   * when its state is the one this tab made (`hubSignInUrl`); any other is dropped, so a link carrying someone's
   * token signs nobody in; one it keeps leaves the tab at the route the sign-in started from. Runs at construction,
   * before the router's hash history could keep the fragment.
   */
  private takeTokenFromFragment(): void {
    const fragment = new URLSearchParams(window.location.hash.slice(1));
    const signInToken = fragment.get("signin");
    if (signInToken === null) return;

    const expected = sessionStorage.getItem(HUB_SIGN_IN_STATE);
    const returnTo = sessionStorage.getItem(HUB_SIGN_IN_RETURN);
    sessionStorage.removeItem(HUB_SIGN_IN_STATE);
    sessionStorage.removeItem(HUB_SIGN_IN_RETURN);
    const ours = !!signInToken && !!expected && fragment.get("state") === expected;
    const { pathname, search } = window.location;
    const route = ours && returnTo ? `#${returnTo}` : "";
    window.history.replaceState(window.history.state, "", pathname + search + route);
    if (ours) this.hubSignInToken = signInToken;
  }

  /**
   * The hub's Open page for this server, `openUrl`, with a new one-time `state` that
   * this tab keeps in sessionStorage; the hub carries it back beside the sign-in token.
   * `returnTo`, a route in this app, is where the tab opens once that token is back.
   */
  hubSignInUrl(openUrl: string, returnTo?: string): string {
    const state = newSignInState();
    sessionStorage.setItem(HUB_SIGN_IN_STATE, state);
    if (returnTo) sessionStorage.setItem(HUB_SIGN_IN_RETURN, returnTo);
    else sessionStorage.removeItem(HUB_SIGN_IN_RETURN);
    const url = new URL(openUrl, window.location.href);
    url.searchParams.set("state", state);
    return url.toString();
  }

  /** Start a sign-in through the hub: send this tab to the hub's Open page, replacing the entry so Back skips it. */
  startHubSignIn(openUrl: string, returnTo?: string): void {
    window.location.replace(this.hubSignInUrl(openUrl, returnTo));
  }

  /**
   * Trade the hub's sign-in token for this server's session, marked as the hub's. Posted once on a client without
   * the retrying interceptors, since the hub takes it only once. A refusal keeps the server's sentence and the
   * session this tab already had, so a link that starts a sign-in the server refuses signs nobody out.
   */
  private async signInThroughHub(signInToken: string): Promise<boolean> {
    try {
      const response = await axios
        .create()
        .post<AuthResponse>("/auth/hub/signin", { token: signInToken });
      const accessToken = response.data?.access_token;
      const expiresAt = response.data?.expires_at;
      if (!accessToken || !expiresAt) throw new Error("The server answered no session.");
      this.logout();
      this.setToken(accessToken, expiresAt);
      if (response.data.refresh_token) {
        localStorage.setItem(REFRESH_TOKEN, response.data.refresh_token);
      }
      localStorage.setItem(HUB_SESSION, "1");
      this.hubSignInError = null;
      return true;
    } catch (error) {
      this.hubSignInError = refusalSentence(error, HUB_SIGN_IN_FAILED);
      return this.hasValidToken();
    }
  }

  /** The server's sentence for a hub sign-in it refused at this load, given once. */
  takeHubSignInError(): string | null {
    const sentence = this.hubSignInError;
    this.hubSignInError = null;
    return sentence;
  }

  /** How this server signs people in; a password form when it cannot be asked. */
  async getSignInMethod(): Promise<SignInMethod> {
    try {
      const response = await axios.get<SignInMethod>("/auth/sign_in_method", {
        headers: { "X-Skip-Auth-Header": "true" },
      });
      const answer = response.data;
      if (answer?.method === "hub" && typeof answer.url === "string" && answer.url) return answer;
    } catch (error) {
      console.error("Could not read how this server signs people in:", error);
    }
    return { method: "password" };
  }

  async login(username: string, password: string): Promise<boolean> {
    try {
      const formData = new FormData();
      formData.append("username", username);
      formData.append("password", password);

      const response = await axios.post<AuthResponse>("/auth/token", formData, {
        headers: {
          "X-Skip-Auth-Header": "true",
          "Content-Type": "multipart/form-data",
        },
      });

      if (response.data?.access_token) {
        const expirationTime = response.data.expires_at || this.calculateExpiration();
        this.setToken(response.data.access_token, expirationTime, username);
        if (response.data.refresh_token) {
          localStorage.setItem(REFRESH_TOKEN, response.data.refresh_token);
        }
        return true;
      }
      return false;
    } catch (error) {
      console.error("Login failed:", error);
      return false;
    }
  }

  async getCurrentUser(): Promise<UserInfo | null> {
    if (!this.hasValidToken()) {
      return null;
    }

    try {
      const response = await axios.get<UserInfo>("/auth/users/me");
      if (response.data) {
        this.currentUsername.value = response.data.username;
        localStorage.setItem(USERNAME, response.data.username);
        return response.data;
      }
      return null;
    } catch (error) {
      console.error("Failed to get current user:", error);
      return this.currentUsername.value ? { username: this.currentUsername.value } : null;
    }
  }

  requiresLogin(): boolean {
    return !this.isDesktopMode.value && !this.hasValidToken();
  }

  private async getDesktopToken(): Promise<boolean> {
    try {
      const response = await axios.post<AuthResponse>(
        "/auth/token",
        {},
        {
          headers: { "X-Skip-Auth-Header": "true" },
        },
      );

      if (response.data?.access_token) {
        const expirationTime = response.data.expires_at || this.calculateExpiration();
        this.setToken(response.data.access_token, expirationTime);
        return true;
      }
      return false;
    } catch (error) {
      console.error("Failed to get desktop token:", error);
      return false;
    }
  }

  async getToken(): Promise<string | null> {
    if (this.refreshPromise) {
      const renewed = await this.refreshPromise;
      return renewed ?? (this.hasValidToken() ? this.token.value : null);
    }

    if (this.hasValidToken()) {
      // Proactively refresh if token expires within 5 minutes (Docker mode only).
      if (!this.isDesktopMode.value && this.isTokenExpiringSoon()) {
        void this.refreshAccessToken();
      }
      return this.token.value;
    }

    // In Docker mode, try refresh token before requiring manual login.
    if (!this.isDesktopMode.value) {
      return this.refreshAccessToken();
    }

    // In desktop mode, refresh the token automatically.
    this.refreshPromise = this.refreshToken();
    const newToken = await this.refreshPromise;
    this.refreshPromise = null;
    return newToken;
  }

  private isTokenExpiringSoon(): boolean {
    if (!this.tokenExpiration.value) return false;
    const FIVE_MINUTES = 5 * 60 * 1000;
    return this.tokenExpiration.value - Date.now() < FIVE_MINUTES;
  }

  /**
   * Renew the session, joining a renewal already under way, so two never run at once. The new token, or null:
   * the server refused the session with 401 or 403 (then it has ended, see `endSession`), or it did not answer,
   * which keeps the session for the next request to ask again.
   */
  refreshAccessToken(): Promise<string | null> {
    if (!this.refreshPromise) {
      const renewal = this.renew();
      this.refreshPromise = renewal;
      void renewal.finally(() => {
        if (this.refreshPromise === renewal) this.refreshPromise = null;
      });
    }
    return this.refreshPromise;
  }

  /** Posted on a client without the interceptors, so the renewal never waits on itself and is never retried. */
  private async renew(): Promise<string | null> {
    const refreshToken = localStorage.getItem(REFRESH_TOKEN);
    if (!refreshToken) {
      // Another tab signed out: the session this tab holds in memory is gone from the browser.
      if (this.hasSession() && localStorage.getItem(TOKEN) === null) this.endSession();
      return null;
    }

    try {
      const formData = new FormData();
      formData.append("refresh_token", refreshToken);

      const response = await axios.create().post<AuthResponse>("/auth/refresh", formData, {
        headers: { "Content-Type": "multipart/form-data" },
      });

      if (response.data?.access_token) {
        const expirationTime = response.data.expires_at || this.calculateExpiration();
        this.setToken(response.data.access_token, expirationTime);
        if (response.data.refresh_token) {
          localStorage.setItem(REFRESH_TOKEN, response.data.refresh_token);
        }
        return response.data.access_token;
      }
      return null;
    } catch (error) {
      const status = axios.isAxiosError(error) ? error.response?.status : undefined;
      if (status === 401 || status === 403) this.endSession();
      else console.error("The session could not be renewed:", error);
      return null;
    }
  }

  /** Whether this tab holds a session, valid by the clock or not. */
  hasSession(): boolean {
    return this.token.value !== null;
  }

  /**
   * The one way out of a session the server refused: forget the tokens, here and, unless another tab already
   * removed them, in localStorage, which tells the other tabs; then go to the sign-in page. Runs once per page.
   */
  endSession(tellOthers = true): void {
    if (this.sessionEnded || this.isDesktopMode.value) return;
    this.sessionEnded = true;
    if (tellOthers) this.logout();
    else this.forget();
    leaveForSignIn();
  }

  /**
   * Follow the session from outside this tab; started once at startup, and answers what stops it. Another tab's
   * sign-out reaches this one as a `storage` event; it is judged by what localStorage holds when the event
   * arrives, since a new sign-in there clears the session before it sets the new one.
   */
  followSession(): () => void {
    const onStorage = (event: StorageEvent) => {
      if (event.key !== null && !SESSION_KEYS.includes(event.key)) return;
      if (this.isDesktopMode.value || !this.hasSession()) return;
      const stored = localStorage.getItem(TOKEN) ?? localStorage.getItem(REFRESH_TOKEN);
      if (stored === null) this.endSession(false);
    };
    window.addEventListener("storage", onStorage);
    return () => window.removeEventListener("storage", onStorage);
  }

  /**
   * Calls back, before the page leaves for the sign-in page, when this window's session is gone: signed
   * out here or in another tab, or refused by the server. Never on the desktop. Answers what stops it.
   */
  onSignedOut(handler: () => void): () => void {
    return watch(
      this.token,
      (token, previous) => {
        if (token === null && previous !== null && !this.isDesktopMode.value) handler();
      },
      { flush: "sync" },
    );
  }

  /** Whether this tab was sent to the sign-in page because its session ended; answered once. */
  takeSessionEnded(): boolean {
    return takeSessionEnded();
  }

  private async refreshToken(): Promise<string | null> {
    if (!this.isDesktopMode.value) {
      return null;
    }

    const success = await this.getDesktopToken();
    if (!success) {
      this.logout();
    }
    return success ? this.token.value : null;
  }

  private setToken(token: string, expiration: number, username?: string): void {
    this.token.value = token;
    this.tokenExpiration.value = expiration;
    localStorage.setItem(TOKEN, token);
    localStorage.setItem(TOKEN_EXPIRATION, expiration.toString());

    if (username) {
      this.currentUsername.value = username;
      localStorage.setItem(USERNAME, username);
    }
  }

  private calculateExpiration(hoursTilExpire = 1): number {
    return Date.now() + hoursTilExpire * 60 * 60 * 1000;
  }

  hasValidToken(): boolean {
    return !!(
      this.token.value &&
      this.tokenExpiration.value &&
      this.tokenExpiration.value > Date.now()
    );
  }

  isAuthenticated(): boolean {
    return this.hasValidToken();
  }

  /**
   * Sign out: a session that came through the hub tells the server first, so it ends at the hub too; any other
   * is cleared here only. Sent on a client without the interceptors, which would renew the session.
   */
  async signOut(): Promise<void> {
    if (localStorage.getItem(HUB_SESSION) === null) {
      this.logout();
      return;
    }
    const client = axios.create();
    try {
      let token = this.hasValidToken() ? this.token.value : null;
      const refreshToken = localStorage.getItem(REFRESH_TOKEN);
      if (!token && refreshToken && !this.isDesktopMode.value) {
        const formData = new FormData();
        formData.append("refresh_token", refreshToken);
        const response = await client.post<AuthResponse>("/auth/refresh", formData);
        token = response.data?.access_token ?? null;
      }
      if (token) {
        await client.post("/auth/logout", null, { headers: { Authorization: `Bearer ${token}` } });
      }
    } catch (error) {
      console.error("The server was not told of the sign-out:", error);
    } finally {
      this.logout();
    }
  }

  private forget(): void {
    this.token.value = null;
    this.tokenExpiration.value = null;
    this.currentUsername.value = null;
  }

  logout(): void {
    this.forget();
    localStorage.removeItem(TOKEN);
    localStorage.removeItem(TOKEN_EXPIRATION);
    localStorage.removeItem(REFRESH_TOKEN);
    localStorage.removeItem(USERNAME);
    localStorage.removeItem(HUB_SESSION);
  }
}

// Create the singleton instance.
export const authService = new AuthService();

// The one place that decides what a 401 means: renew once and send the request again, or end the session.
axios.interceptors.response.use(
  (response) => response,
  async (error) => {
    const originalRequest = error.config;
    const requestUrl = originalRequest?.url || "";
    const isAuthRequest =
      requestUrl.includes("/auth/token") || requestUrl.includes("/auth/refresh");

    if (error.response?.status === 401 && !originalRequest._retry && !isAuthRequest) {
      originalRequest._retry = true;

      if (authService.isInDesktopMode()) {
        // In desktop mode (or "flowfile run ui" mode), auto-refresh the token.
        localStorage.removeItem(TOKEN);
        localStorage.removeItem(TOKEN_EXPIRATION);

        await authService.initialize();
        const newToken = await authService.getToken();

        if (newToken) {
          originalRequest.headers["Authorization"] = `Bearer ${newToken}`;
          return axios(originalRequest);
        }
      } else {
        // A refused renewal has ended the session; one not answered keeps it and this request fails.
        const newToken = await authService.refreshAccessToken();
        if (newToken) {
          originalRequest.headers["Authorization"] = `Bearer ${newToken}`;
          return axios(originalRequest);
        }
        // Nothing to renew with: the refused session cannot come back, so it ends here.
        if (authService.hasSession() && localStorage.getItem(REFRESH_TOKEN) === null) {
          authService.endSession();
        }
      }
    }

    return Promise.reject(error);
  },
);

export default authService;
