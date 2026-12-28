import axios from "../services/axios.config";
import type {
  ActiveProjectResult,
  ImportResult,
  OpenProjectResult,
  PlaceholderSecretInput,
  ProjectBranchState,
  ProjectGithubSignIn,
  ProjectGithubSignInPoll,
  ProjectInfo,
  ProjectMergeState,
  ProjectNote,
  ProjectPullResult,
  ProjectPushResult,
  ProjectSettings,
  ProjectVersion,
  ProjectVersionChange,
  SaveVersionResult,
  UncommittedChanges,
} from "../types";
import { folderEditedFrom, gitRefusalFrom, unsavedChangesFrom } from "./project.errors";

/** Raised when a Phase-2 route isn't deployed yet, so the store can hide its UI. */
export class ProjectFeatureUnavailable extends Error {}

const detail = (error: any, fallback: string): string =>
  error?.response?.data?.detail || error?.message || fallback;

/** A GitHub sign-in failure in words; core answers `{error_code, message}`, never a 401. */
const githubSignInError = (error: any, fallback: string): Error => {
  const body = error?.response?.data?.detail;
  if (body?.error_code === "GITHUB_NOT_CONFIGURED") {
    return new Error(
      "GitHub sign-in isn't available in this build. Paste a personal access token instead.",
    );
  }
  if (typeof body === "string") return new Error(body);
  return new Error(body?.message || fallback);
};

const NOTE_TIMEOUT_MS = 8000;

export class ProjectApi {
  /** Create a new git-backed project in a folder and activate it. */
  static async init(folderPath: string, name?: string): Promise<ProjectInfo> {
    try {
      const res = await axios.post<{ project: ProjectInfo }>("/project/init", {
        folder_path: folderPath,
        ...(name ? { name } : {}),
      });
      return res.data.project;
    } catch (error) {
      throw new Error(detail(error, "Failed to create project"));
    }
  }

  /** Open an existing project folder (synchronous — rebuilds the environment from files). */
  static async open(folderPath: string): Promise<OpenProjectResult> {
    try {
      const res = await axios.post<OpenProjectResult>("/project/open", {
        folder_path: folderPath,
      });
      return res.data;
    } catch (error: any) {
      if (error?.response?.status === 404) {
        throw new Error("No Flowfile project was found in that folder.");
      }
      throw new Error(detail(error, "Failed to open project"));
    }
  }

  /** Current active project + sync status. Throws ProjectFeatureUnavailable when gated off (404). */
  static async getActive(): Promise<ActiveProjectResult> {
    try {
      const res = await axios.get<ActiveProjectResult>("/project/active");
      return res.data;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load project status"));
    }
  }

  /** Absolute base dir the folder picker should be rooted at (per-owner area in confined modes). */
  static async getRoot(): Promise<string> {
    const res = await axios.get<{ root: string }>("/project/root");
    return res.data.root;
  }

  /** Update project settings; a setting left out keeps its value. Returns both persisted values. */
  static async updateSettings(settings: Partial<ProjectSettings>): Promise<ProjectSettings> {
    try {
      const res = await axios.put<ProjectSettings>("/project/settings", settings);
      return res.data;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to update project settings"));
    }
  }

  /** Save a version (commit). sha is null when nothing changed. `overwrite` saves over folder edits. */
  static async saveVersion(message: string, overwrite = false): Promise<SaveVersionResult> {
    try {
      const res = await axios.post<SaveVersionResult>("/project/versions", { message, overwrite });
      return res.data;
    } catch (error: any) {
      throw folderEditedFrom(error) ?? new Error(detail(error, "Failed to save version"));
    }
  }

  /** Version history (newest first). Throws ProjectFeatureUnavailable when the route is absent. */
  static async getVersions(limit = 50): Promise<ProjectVersion[]> {
    try {
      const res = await axios.get<{ versions: ProjectVersion[] }>("/project/versions", {
        params: { limit },
      });
      return res.data.versions ?? [];
    } catch (error: any) {
      if (error?.response?.status === 404 || error?.response?.status === 405) {
        throw new ProjectFeatureUnavailable();
      }
      throw new Error(detail(error, "Failed to load version history"));
    }
  }

  /** Restore the project files to a version and rebuild the environment. `force` keeps a
   * recovery point of unsaved changes first; without it they raise ProjectUnsavedChanges. */
  static async restore(sha: string, label?: string, force = false): Promise<ImportResult> {
    try {
      const res = await axios.post<ImportResult>("/project/restore", { sha, label, force });
      return res.data;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw unsavedChangesFrom(error) ?? new Error(detail(error, "Failed to restore version"));
    }
  }

  /** What a restore of `sha`, or a reload of the folder without one, would create, change and remove. */
  static async plan(sha?: string): Promise<ProjectVersionChange[]> {
    try {
      const res = await axios.post<{ changes: ProjectVersionChange[] }>(
        "/project/plan",
        sha ? { sha } : {},
      );
      return res.data.changes ?? [];
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load the plan"));
    }
  }

  /** Friendly changelog of what a specific version changed (vs the version before it). */
  static async getVersionDiff(sha: string): Promise<ProjectVersionChange[]> {
    try {
      const res = await axios.get<{ changes: ProjectVersionChange[] }>(
        `/project/versions/${sha}/diff`,
      );
      return res.data.changes ?? [];
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load version changes"));
    }
  }

  /** Friendly summary of the current unsaved working-tree changes, and the flows in General left out. */
  static async getUncommittedChanges(): Promise<UncommittedChanges> {
    try {
      const res = await axios.get<UncommittedChanges>("/project/uncommitted");
      return {
        changes: res.data.changes ?? [],
        untracked_general_flows: res.data.untracked_general_flows ?? [],
      };
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load unsaved changes"));
    }
  }

  /** Accept external (on-disk) changes by rebuilding from files. `force` keeps a recovery point of
   * unsaved database changes first; without it they raise ProjectUnsavedChanges. */
  static async reload(force = false): Promise<ImportResult> {
    try {
      const res = await axios.post<ImportResult>("/project/reload", { force });
      return res.data;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw unsavedChangesFrom(error) ?? new Error(detail(error, "Failed to reload project"));
    }
  }

  /** Stop tracking the active project (files stay on disk). */
  static async close(): Promise<void> {
    try {
      await axios.post("/project/close", {});
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to close project"));
    }
  }

  /** Set/overwrite standalone placeholder-secret values. */
  static async setSecrets(secrets: PlaceholderSecretInput[]): Promise<void> {
    try {
      await axios.post("/project/secrets", { secrets });
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to set secret values"));
    }
  }

  /** The project's branches, the one checked out and its remote. */
  static async getBranches(): Promise<ProjectBranchState> {
    try {
      return (await axios.get<ProjectBranchState>("/project/branches")).data;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load branches"));
    }
  }

  /** What the server's extension says about the project; null when it says nothing, fails or takes too long. */
  static async getNote(): Promise<ProjectNote | null> {
    try {
      const res = await axios.get<ProjectNote>("/project/note", { timeout: NOTE_TIMEOUT_MS });
      return res.data.note ? res.data : null;
    } catch {
      return null;
    }
  }

  /** A new branch at the current version, checked out unless `switchTo` is false. */
  static async createBranch(name: string, switchTo = true): Promise<void> {
    try {
      await axios.post("/project/branches", { name, switch: switchTo });
    } catch (error: any) {
      throw gitRefusalFrom(error) ?? new Error(detail(error, "Failed to create the branch"));
    }
  }

  /** Check out a branch and rebuild the database from it; unsaved changes raise ProjectUnsavedChanges. */
  static async switchBranch(name: string, force = false): Promise<ImportResult> {
    try {
      return (await axios.post<ImportResult>("/project/branches/switch", { name, force })).data;
    } catch (error: any) {
      throw (
        unsavedChangesFrom(error) ??
        gitRefusalFrom(error) ??
        new Error(detail(error, "Failed to switch branch"))
      );
    }
  }

  /** Set the remote. `token` undefined keeps the one kept, "" forgets it; it is never sent back. */
  static async setRemote(
    url: string,
    token?: string,
    username?: string,
  ): Promise<ProjectBranchState> {
    try {
      const body: Record<string, string> = { url };
      if (token !== undefined) body.token = token;
      if (username !== undefined) body.username = username;
      return (await axios.put<ProjectBranchState>("/project/remote", body)).data;
    } catch (error: any) {
      throw gitRefusalFrom(error) ?? new Error(detail(error, "Failed to set the remote"));
    }
  }

  /** Begin a GitHub sign-in whose token becomes this person's remote token. */
  static async startGithubSignIn(): Promise<ProjectGithubSignIn> {
    try {
      return (await axios.post<ProjectGithubSignIn>("/project/remote/github/device/start")).data;
    } catch (error: any) {
      throw githubSignInError(error, "Could not start the GitHub sign-in");
    }
  }

  /** Poll the sign-in once; the token itself is never sent back. */
  static async pollGithubSignIn(deviceCode: string): Promise<ProjectGithubSignInPoll> {
    try {
      return (
        await axios.post<ProjectGithubSignInPoll>("/project/remote/github/device/poll", {
          device_code: deviceCode,
        })
      ).data;
    } catch (error: any) {
      throw githubSignInError(error, "The GitHub sign-in failed");
    }
  }

  static async push(): Promise<ProjectPushResult> {
    try {
      return (await axios.post<ProjectPushResult>("/project/push", {})).data;
    } catch (error: any) {
      throw gitRefusalFrom(error) ?? new Error(detail(error, "Failed to push"));
    }
  }

  static async pull(force = false): Promise<ProjectPullResult> {
    try {
      return (await axios.post<ProjectPullResult>("/project/pull", { force })).data;
    } catch (error: any) {
      throw (
        unsavedChangesFrom(error) ??
        gitRefusalFrom(error) ??
        new Error(detail(error, "Failed to pull"))
      );
    }
  }

  /** The pull waiting for its conflicts to be settled, or null. */
  static async getMerge(): Promise<ProjectMergeState | null> {
    try {
      return (await axios.get<{ merge: ProjectMergeState | null }>("/project/merge")).data.merge;
    } catch (error: any) {
      if (error?.response?.status === 404) throw new ProjectFeatureUnavailable();
      throw new Error(detail(error, "Failed to load the merge"));
    }
  }

  /** Settle one item; the last one concludes the merge and answers the pull it finishes. */
  static async settleMerge(
    path: string,
    key: string | null,
    take: "ours" | "theirs",
    force = false,
  ): Promise<{ merge: ProjectMergeState | null; pull: ProjectPullResult | null }> {
    try {
      const res = await axios.post("/project/merge/settle", { path, key, take, force });
      return { merge: res.data.merge ?? null, pull: res.data.pull ?? null };
    } catch (error: any) {
      throw (
        unsavedChangesFrom(error) ??
        gitRefusalFrom(error) ??
        new Error(detail(error, "Failed to settle the conflict"))
      );
    }
  }

  static async concludeMerge(force = false): Promise<ProjectPullResult> {
    try {
      return (await axios.post<ProjectPullResult>("/project/merge/conclude", { force })).data;
    } catch (error: any) {
      throw (
        unsavedChangesFrom(error) ??
        gitRefusalFrom(error) ??
        new Error(detail(error, "Failed to finish the merge"))
      );
    }
  }

  static async abortMerge(): Promise<void> {
    try {
      await axios.post("/project/merge/abort", {});
    } catch (error: any) {
      throw new Error(detail(error, "Failed to abort the merge"));
    }
  }

  /** Open a conflicted flow of the waiting merge in the editor; answers its flow id. */
  static async openMergeFlow(path: string): Promise<number> {
    try {
      return (await axios.post<{ flow_id: number }>("/project/merge/open", { path })).data.flow_id;
    } catch (error: any) {
      throw new Error(detail(error, "Failed to open the flow"));
    }
  }
}
