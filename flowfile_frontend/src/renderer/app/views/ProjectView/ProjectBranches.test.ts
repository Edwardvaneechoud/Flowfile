// @vitest-environment happy-dom
// The project's branch card: where the branch stands against the remote, and a pull's merge settled item by item.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ElMessage } from "element-plus";
import { createPinia, setActivePinia } from "pinia";
import { useFlowStore } from "../../stores/flow-store";
import { useProjectStore } from "../../stores/project-store";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";
import type { FunctionalComponent } from "vue";
import { h } from "vue";
import type { ProjectMergeState } from "../../types";

vi.hoisted(() => {
  const store = () => {
    const map = new Map<string, string>();
    return {
      getItem: (k: string) => map.get(k) ?? null,
      setItem: (k: string, v: string) => void map.set(k, v),
      removeItem: (k: string) => void map.delete(k),
      clear: () => map.clear(),
    };
  };
  Object.defineProperty(globalThis, "localStorage", { value: store(), configurable: true });
  Object.defineProperty(globalThis, "sessionStorage", { value: store(), configurable: true });
});

const api = vi.hoisted(() => ({
  getBranches: vi.fn(),
  getNote: vi.fn(),
  getMerge: vi.fn(),
  settleMerge: vi.fn(),
  concludeMerge: vi.fn(),
  openMergeFlow: vi.fn(),
  pull: vi.fn(),
  push: vi.fn(),
  reload: vi.fn(),
  restore: vi.fn(),
  saveVersion: vi.fn(),
  setRemote: vi.fn(),
  switchBranch: vi.fn(),
  startGithubSignIn: vi.fn(),
  pollGithubSignIn: vi.fn(),
  getActive: vi.fn(),
  getVersions: vi.fn(),
  getUncommittedChanges: vi.fn(),
}));

vi.mock("../../api/project.api", () => ({
  ProjectApi: api,
  ProjectFeatureUnavailable: class extends Error {},
}));
vi.mock("../../composables/useMultiUser", () => ({
  useMultiUser: () => ({ gitAvailable: true }),
}));
vi.mock("vue-router", () => ({ useRouter: () => ({ push: vi.fn() }) }));
vi.mock("element-plus", () => ({
  ElMessage: { success: vi.fn(), warning: vi.fn(), error: vi.fn() },
  ElMessageBox: { confirm: vi.fn(), prompt: vi.fn(), alert: vi.fn() },
}));

import ProjectBranches from "./ProjectBranches.vue";

const branches = {
  current: "feature",
  branches: [
    { name: "feature", sha: "a".repeat(40), current: true, ahead: 2, behind: 1 },
    { name: "main", sha: "b".repeat(40), current: false, ahead: 0, behind: 0 },
  ],
  remote: "https://git.example.invalid/team/project.git",
  has_token: true,
};

const merge: ProjectMergeState = {
  branch: "feature",
  ours: "a".repeat(40),
  theirs: "c".repeat(40),
  sides: { base: "base", ours: "feature (this copy)", theirs: "origin/feature" },
  conflicts: [
    {
      path: "flows/nightly_revenue.flow.yaml",
      key: "step:6",
      kind: "both_changed",
      label: "step 6 join",
      message: "Both sides changed the step.",
      step_id: 6,
      ours_label: "feature (this copy)",
      theirs_label: "origin/feature",
      ours: ["settings.how: 'left' → 'inner'"],
      theirs: ["settings.how: 'left' → 'outer'"],
    },
  ],
  flows: ["flows/nightly_revenue.flow.yaml"],
  warnings: [],
};

const stubs = {
  "el-button": element("button"),
  "el-select": element("div"),
  "el-option": element("div"),
  "el-dialog": element("div"),
  "el-input": element("input"),
};

beforeEach(() => {
  vi.clearAllMocks();
  api.getBranches.mockResolvedValue(branches);
  api.getActive.mockResolvedValue({ project: null });
  api.getVersions.mockResolvedValue([]);
  api.getUncommittedChanges.mockResolvedValue({ changes: [], untracked_general_flows: [] });
});

const mountCard = async () => {
  const pinia = createPinia();
  setActivePinia(pinia);
  return mountIn(ProjectBranches, { pinia, stubs });
};

describe("ProjectBranches", () => {
  it("says how the branch stands against the remote", async () => {
    api.getMerge.mockResolvedValue(null);
    const host = await mountCard();
    expect(text(host.querySelector('[data-testid="project-branch-sync"]'))).toBe(
      "2 versions to push · 1 version to pull",
    );
    expect(host.querySelector('[data-testid="project-merge"]')).toBeNull();
  });

  it("lists a waiting merge's conflict with both sides and settles it on the side picked", async () => {
    api.getMerge.mockResolvedValue(merge);
    api.settleMerge.mockResolvedValue({ merge: { ...merge, conflicts: [] }, pull: null });
    const host = await mountCard();
    const panel = host.querySelector('[data-testid="project-merge"]');
    expect(text(panel)).toContain("nightly_revenue · step 6 join");
    expect(text(panel)).toContain("settings.how: 'left' → 'inner'");
    expect(text(panel)).toContain("settings.how: 'left' → 'outer'");

    const take = Array.from(panel!.querySelectorAll("button")).find(
      (b) => text(b) === "Take origin/feature",
    );
    take!.click();
    await settle();
    expect(api.settleMerge).toHaveBeenCalledWith(
      "flows/nightly_revenue.flow.yaml",
      "step:6",
      "theirs",
      false,
    );
    expect(text(host.querySelector('[data-testid="project-merge"]'))).toContain("0 to settle");
  });

  const scheduleItem = {
    path: "schedules/nightly.yaml",
    key: "schedule:3",
    kind: "both_changed",
    label: "schedule nightly",
    message: "Both sides changed the schedule.",
    step_id: null,
    ours_label: "feature (this copy)",
    theirs_label: "origin/feature",
    ours: ["cron: '0 6 * * *' → '0 5 * * *'"],
    theirs: ["cron: '0 6 * * *' → '0 7 * * *'"],
  };

  it("offers the editor only for a flow's step, and shows a schedule's two sides", async () => {
    api.getMerge.mockResolvedValue({
      ...merge,
      conflicts: [...merge.conflicts, scheduleItem],
      flows: [...merge.flows, scheduleItem.path],
    });
    const host = await mountCard();
    const items = host.querySelectorAll(".merge-item");
    expect(items).toHaveLength(2);
    expect(items[0].querySelector('[data-testid="project-merge-open"]')).not.toBeNull();
    expect(items[1].querySelector('[data-testid="project-merge-open"]')).toBeNull();
    expect(text(items[1])).toContain("cron: '0 6 * * *' → '0 5 * * *'");
    expect(text(items[1])).toContain("cron: '0 6 * * *' → '0 7 * * *'");
  });

  it("re-reads the merge after a settle fails, so the panel shows what core holds", async () => {
    api.getMerge.mockResolvedValueOnce(merge).mockResolvedValueOnce({ ...merge, conflicts: [] });
    api.settleMerge.mockRejectedValue(new Error("Nothing to settle at flows/nightly_revenue"));
    const host = await mountCard();
    const take = Array.from(host.querySelectorAll("button")).find(
      (b) => text(b) === "Keep feature (this copy)",
    );
    take!.click();
    await settle();
    expect(api.getMerge).toHaveBeenCalledTimes(2);
    const panel = host.querySelector('[data-testid="project-merge"]');
    expect(text(panel)).toContain("0 to settle");
    expect(text(panel)).toContain("Finish the merge");
  });

  it("a pull that applied an import leaves the designer on no flow and keeps the secrets to fill", async () => {
    api.getActive.mockResolvedValue({ project: { id: 1, name: "Demo" }, dirty: false });
    api.getMerge.mockResolvedValue(null);
    api.pull.mockResolvedValue({
      state: "fast_forward",
      sha: "c".repeat(40),
      result: { imported: { flows: 1 }, placeholder_secrets: ["warehouse_pw"] },
      conflicts: [],
      warnings: [],
    });
    const host = await mountCard();
    useFlowStore().setFlowId(5);
    Array.from(host.querySelectorAll("button"))
      .find((b) => text(b) === "Pull")!
      .click();
    await settle();
    expect(api.pull).toHaveBeenCalledWith(false);
    expect(useFlowStore().flowId).toBe(-1);
    expect(useProjectStore().placeholderSecrets).toEqual(["warehouse_pw"]);
  });

  it("a pull stopped on conflicts keeps the designer's flow", async () => {
    api.getMerge.mockResolvedValueOnce(null).mockResolvedValue(merge);
    api.pull.mockResolvedValue({
      state: "conflicted",
      sha: "a".repeat(40),
      result: null,
      conflicts: merge.conflicts,
      warnings: [],
    });
    const host = await mountCard();
    useFlowStore().setFlowId(5);
    Array.from(host.querySelectorAll("button"))
      .find((b) => text(b) === "Pull")!
      .click();
    await settle();
    expect(useFlowStore().flowId).toBe(5);
    expect(host.querySelector('[data-testid="project-merge"]')).not.toBeNull();
  });

  describe("signing in to a GitHub remote", () => {
    const github = { ...branches, remote: "https://github.com/acme/project.git", has_token: false };
    const button = (host: HTMLElement, label: string) =>
      Array.from(host.querySelectorAll("button")).find((b) => text(b) === label)!;

    beforeEach(() => {
      vi.useFakeTimers();
      api.getMerge.mockResolvedValue(null);
    });
    afterEach(() => vi.useRealTimers());

    it("shows the code, waits for GitHub, then keeps the address with the token core stored", async () => {
      api.getBranches.mockResolvedValue(github);
      api.startGithubSignIn.mockResolvedValue({
        device_code: "dev-1",
        user_code: "ABCD-1234",
        verification_uri: "https://github.com/login/device",
        interval: 5,
        expires_in: 900,
      });
      api.pollGithubSignIn
        .mockResolvedValueOnce({ status: "pending", interval: 5 })
        .mockResolvedValueOnce({ status: "connected", login: "ben" });
      api.setRemote.mockResolvedValue({ ...github, has_token: true });
      const host = await mountCard();
      expect(host.querySelector(".no-token")).not.toBeNull();
      button(host, "Change").click();
      await settle();
      (host.querySelector('[data-testid="remote-github-start"]') as HTMLElement).click();
      await settle();
      expect(text(host.querySelector('[data-testid="remote-github-code"]'))).toBe("ABCD-1234");

      await vi.advanceTimersByTimeAsync(5000);
      await settle();
      expect(api.pollGithubSignIn).toHaveBeenCalledTimes(1);
      expect(api.setRemote).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(5000);
      await settle();
      expect(api.pollGithubSignIn).toHaveBeenLastCalledWith("dev-1");
      expect(api.setRemote).toHaveBeenCalledWith(
        "https://github.com/acme/project.git",
        undefined,
        undefined,
      );
      expect(host.querySelector(".no-token")).toBeNull();
    });

    it("says why a sign-in failed and offers it again", async () => {
      api.getBranches.mockResolvedValue(github);
      api.startGithubSignIn.mockResolvedValue({
        device_code: "dev-2",
        user_code: "WXYZ-0000",
        verification_uri: "https://github.com/login/device",
        interval: 5,
        expires_in: 900,
      });
      api.pollGithubSignIn.mockRejectedValue(new Error("The sign-in code expired. Start again."));
      const host = await mountCard();
      button(host, "Change").click();
      await settle();
      (host.querySelector('[data-testid="remote-github-start"]') as HTMLElement).click();
      await settle();
      await vi.advanceTimersByTimeAsync(5000);
      await settle();
      expect(text(host.querySelector('[data-testid="remote-github-error"]'))).toBe(
        "The sign-in code expired. Start again.",
      );
      expect(host.querySelector('[data-testid="remote-github-start"]')).not.toBeNull();
      expect(api.setRemote).not.toHaveBeenCalled();
    });

    it("offers no GitHub sign-in for another host", async () => {
      const host = await mountCard();
      button(host, "Change").click();
      await settle();
      expect(host.querySelector('[data-testid="remote-github-signin"]')).toBeNull();
    });
  });

  describe("what the server's extension says about the project", () => {
    const said = (note: string, label = "Open a review") => ({
      note,
      link: { label, url: "https://git.example.invalid/compare" },
    });
    const region = (host: HTMLElement) => host.querySelector('[data-testid="project-note"]')!;
    const press = async (host: HTMLElement, label: string) => {
      Array.from(host.querySelectorAll("button"))
        .find((b) => text(b) === label)!
        .click();
      await settle();
    };
    /** Answers the asks by hand, in any order. */
    const byHand = () => {
      const answers: ((value: unknown) => void)[] = [];
      api.getNote.mockImplementation(() => new Promise((resolve) => answers.push(resolve)));
      return answers;
    };

    beforeEach(() => {
      api.getMerge.mockResolvedValue(null);
      api.getBranches.mockResolvedValue({ ...branches, has_notes: true });
    });

    it("shows its line as text, and its link in a new tab", async () => {
      api.getNote.mockResolvedValue(said("<b>No review</b> is open."));
      const host = await mountCard();

      expect(text(region(host))).toBe("<b>No review</b> is open. Open a review");
      expect(region(host).querySelector("b")).toBeNull();
      const link = region(host).querySelector("a")!;
      expect(link.getAttribute("href")).toBe("https://git.example.invalid/compare");
      expect([link.target, link.rel]).toEqual(["_blank", "noopener"]);
      expect(link.getAttribute("aria-label")).toBe("Open a review (opens in a new tab)");
    });

    it("shows a line without a link, and nothing when nothing is said", async () => {
      api.getNote.mockResolvedValue({ note: "A review is open.", link: null });
      const host = await mountCard();
      expect(text(region(host))).toBe("A review is open.");
      expect(region(host).querySelector("a")).toBeNull();

      api.getNote.mockResolvedValue(null);
      api.push.mockResolvedValue({ branch: "feature", sha: null, unsaved: false });
      await press(host, "Push");
      expect(region(host).childElementCount).toBe(0);
    });

    it("is never asked for on a server that has nothing to say", async () => {
      api.getBranches.mockResolvedValue(branches);
      api.push.mockResolvedValue({ branch: "feature", sha: null, unsaved: false });
      const host = await mountCard();
      await press(host, "Push");
      expect(api.getNote).not.toHaveBeenCalled();
      expect(region(host)).toBeNull();
    });

    it("is asked again after Push, Pull and Save version, and announced where it stood", async () => {
      api.getNote.mockResolvedValueOnce(said("No review is open."));
      const host = await mountCard();
      const live = region(host);
      expect(live.getAttribute("role")).toBe("status");

      api.getNote.mockResolvedValueOnce(said("Pushed, no review yet."));
      api.push.mockResolvedValue({ branch: "feature", sha: null, unsaved: false });
      await press(host, "Push");
      expect(region(host)).toBe(live);
      expect(text(live)).toContain("Pushed, no review yet.");

      api.getNote.mockResolvedValueOnce(said("Pulled."));
      api.pull.mockResolvedValue({ state: "ahead", sha: null, conflicts: [], warnings: [] });
      await press(host, "Pull");
      expect(text(live)).toContain("Pulled.");

      api.getNote.mockResolvedValueOnce(said("Saved, not pushed."));
      api.saveVersion.mockResolvedValue({ sha: "d".repeat(40) });
      await useProjectStore().saveVersion("A version");
      await settle();
      expect(text(live)).toContain("Saved, not pushed.");
      expect(api.getNote).toHaveBeenCalledTimes(4);
    });

    it("is asked again once a version is restored or the project is reloaded from disk", async () => {
      api.getNote.mockResolvedValueOnce(said("Everything is reviewed."));
      const host = await mountCard();
      const store = useProjectStore();
      const applied = { placeholder_secrets: [] };

      api.getNote.mockResolvedValueOnce(said("Restored, no review yet."));
      api.restore.mockResolvedValue(applied);
      await store.restoreVersion("d".repeat(40));
      await settle();
      expect(text(region(host))).toContain("Restored, no review yet.");

      api.getNote.mockResolvedValueOnce(said("Reloaded."));
      api.reload.mockResolvedValue(applied);
      await store.reloadFromDisk();
      await settle();
      expect(text(region(host))).toContain("Reloaded.");
    });

    it("is asked again for another remote", async () => {
      const pinia = createPinia();
      setActivePinia(pinia);
      const dialog: FunctionalComponent = (_, { slots }) => h("div", slots.footer?.());
      api.getNote.mockResolvedValueOnce(said("No review is open."));
      const host = await mountIn(ProjectBranches, {
        pinia,
        stubs: { ...stubs, "el-dialog": dialog },
      });
      expect(text(region(host))).toContain("No review is open.");
      const answers = byHand();
      const elsewhere = "https://git.example.invalid/team/other.git";
      api.setRemote.mockResolvedValue({ ...branches, has_notes: true, remote: elsewhere });
      await press(host, "Change");
      await press(host, "Save");
      expect(region(host).childElementCount).toBe(0);
      answers[0](said("Another place."));
      await settle();
      expect(text(region(host))).toContain("Another place.");
    });

    it("holds nothing up, and an answer that comes after a later one is left out", async () => {
      const answers = byHand();
      api.push.mockResolvedValue({ branch: "feature", sha: null, unsaved: false });
      const host = await mountCard();
      expect(host.querySelector('[data-testid="project-branch-sync"]')).not.toBeNull();
      expect(region(host).childElementCount).toBe(0);

      await press(host, "Push");
      expect(answers).toHaveLength(2);
      answers[1](said("After the push."));
      await settle();
      answers[0](said("Before the push."));
      await settle();
      expect(text(region(host))).toContain("After the push.");
    });

    it("is gone once the branch moved on, and the card is done before the next answer", async () => {
      api.getNote.mockResolvedValueOnce(said("No review is open."));
      const host = await mountCard();
      const answers = byHand();
      const [feature, main] = branches.branches;
      const pushed = { ...branches, has_notes: true, branches: [{ ...feature, ahead: 0 }, main] };
      api.getBranches.mockResolvedValue(pushed);
      api.push.mockResolvedValue({ branch: "feature", sha: null, unsaved: false });
      await press(host, "Push");
      expect(answers).toHaveLength(1);
      expect(region(host).childElementCount).toBe(0);
      expect(ElMessage.success).toHaveBeenCalled();
      answers[0](said("A review is open."));
      await settle();
      expect(text(region(host))).toContain("A review is open.");

      const onMain = [
        { ...feature, current: false },
        { ...main, current: true },
      ];
      api.getBranches.mockResolvedValue({ ...pushed, current: "main", branches: onMain });
      api.pull.mockResolvedValue({ state: "up_to_date", sha: null, conflicts: [], warnings: [] });
      await press(host, "Pull");
      expect(region(host).childElementCount).toBe(0);
    });

    it("leaves out an answer about a project that is no longer the open one", async () => {
      const answers = byHand();
      api.getActive.mockResolvedValue({ project: null });
      const pinia = createPinia();
      setActivePinia(pinia);
      const store = useProjectStore();
      const project = { name: "One", folder_path: "/one", track_data_artifacts: true };
      store.activeProject = { ...project, id: 1 } as typeof store.activeProject;
      const { default: ProjectManage } = await import("./ProjectManage.vue");
      const host = await mountIn(ProjectManage, { pinia, stubs });
      expect(answers).toHaveLength(1);

      store.activeProject = { ...project, id: 2, name: "Two" } as typeof store.activeProject;
      await settle();
      expect(answers).toHaveLength(2);
      answers[0](said("About the first project."));
      await settle();
      expect(region(host).childElementCount).toBe(0);
      answers[1](said("About the second project."));
      await settle();
      expect(text(region(host))).toContain("About the second project.");
    });
  });

  it("shows the switch under way until core has rebuilt the catalog", async () => {
    api.getMerge.mockResolvedValue(null);
    let finish: (value: unknown) => void = () => undefined;
    api.switchBranch.mockReturnValue(new Promise((resolve) => (finish = resolve)));
    const pickMain: FunctionalComponent = (_, { attrs }) =>
      h("button", {
        "data-testid": "pick-main",
        onClick: () => (attrs.onChange as (name: string) => void)("main"),
      });
    const pinia = createPinia();
    setActivePinia(pinia);
    const host = await mountIn(ProjectBranches, {
      pinia,
      stubs: { ...stubs, "el-select": pickMain },
    });
    expect(host.querySelector('[data-testid="project-branch-switching"]')).toBeNull();

    (host.querySelector('[data-testid="pick-main"]') as HTMLElement).click();
    await settle();
    expect(api.switchBranch).toHaveBeenCalledWith("main", false);
    expect(text(host.querySelector('[data-testid="project-branch-switching"]'))).toBe(
      "Switching to main and updating the catalog…",
    );
    expect(host.querySelector('[data-testid="project-branch-sync"]')).toBeNull();

    finish({
      imported: { flows: 1, connections: 0, schedules: 0, by_kind: {} },
      placeholder_secrets: [],
      unknown_kinds: [],
      not_applied: [],
      incomplete: [],
      recovery_sha: null,
    });
    await settle();
    expect(host.querySelector('[data-testid="project-branch-switching"]')).toBeNull();
    expect(host.querySelector('[data-testid="project-branch-sync"]')).not.toBeNull();
  });
});
