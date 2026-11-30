// @vitest-environment happy-dom
// Restoring a snapshot from the Backups card: stage it in core, then relaunch the desktop app.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";
import type { DbBackupsStatus } from "../../api/system.api";

const mocks = vi.hoisted(() => ({
  isDesktop: true,
  calls: [] as string[],
  listDbBackups: vi.fn(),
  createDbBackup: vi.fn(),
  stageDbRestore: vi.fn(),
  cancelDbRestore: vi.fn(),
  relaunchApp: vi.fn(),
  confirm: vi.fn(),
  info: vi.fn(),
  error: vi.fn(),
  success: vi.fn(),
  message: vi.fn(),
}));

vi.mock("../../api/system.api", () => ({
  listDbBackups: mocks.listDbBackups,
  createDbBackup: mocks.createDbBackup,
  stageDbRestore: mocks.stageDbRestore,
  cancelDbRestore: mocks.cancelDbRestore,
}));
vi.mock("../../../lib/desktop", () => ({
  get isDesktop() {
    return mocks.isDesktop;
  },
  desktop: {
    relaunchApp: mocks.relaunchApp,
    revealInFolder: vi.fn(),
    openExternal: vi.fn(),
  },
}));
vi.mock("element-plus", () => ({
  ElMessage: Object.assign(mocks.message, {
    info: mocks.info,
    error: mocks.error,
    success: mocks.success,
  }),
  ElMessageBox: { confirm: mocks.confirm },
}));

import DbBackupsCard from "./DbBackupsCard.vue";

const SNAPSHOT = "flowfile_catalog.manual.20260901T101500Z.db";

const status = (overrides: Partial<DbBackupsStatus> = {}): DbBackupsStatus => ({
  directory: "/home/me/.flowfile/database/db_backups",
  keep: 10,
  enabled: true,
  backups: [
    {
      fileName: SNAPSHOT,
      path: `/home/me/.flowfile/database/db_backups/${SNAPSHOT}`,
      sizeBytes: 2048,
      createdAt: "2026-09-01T10:15:00+00:00",
      kind: "manual",
      fromRevision: null,
      toRevision: null,
      appVersion: "0.16.0",
    },
  ],
  restoreAvailable: true,
  pendingRestore: null,
  lastRestore: null,
  ...overrides,
});

const mount = () => mountIn(DbBackupsCard, { stubs: { "el-button": element("button") } });
const restoreButton = (host: HTMLElement) =>
  host.querySelector<HTMLButtonElement>(`[data-testid="db-restore-${SNAPSHOT}"]`);

beforeEach(() => {
  mocks.isDesktop = true;
  mocks.calls = [];
  mocks.listDbBackups.mockReset().mockResolvedValue(status());
  mocks.stageDbRestore.mockReset().mockImplementation(async (fileName: string) => {
    mocks.calls.push(`stage:${fileName}`);
    return { fileName, stagedAt: "2026-09-02T00:00:00+00:00", preRestore: "x.db" };
  });
  mocks.cancelDbRestore.mockReset().mockResolvedValue(true);
  mocks.relaunchApp.mockReset().mockImplementation(async () => void mocks.calls.push("relaunch"));
  mocks.confirm.mockReset().mockResolvedValue("confirm");
  mocks.info.mockReset();
  mocks.error.mockReset();
  mocks.success.mockReset();
  mocks.message.mockReset();
});

afterEach(() => {
  vi.clearAllMocks();
});

describe("DbBackupsCard restore", () => {
  it("stages the snapshot, then relaunches the desktop app", async () => {
    const host = await mount();

    restoreButton(host)!.click();
    await settle();

    expect(mocks.confirm).toHaveBeenCalledTimes(1);
    expect(mocks.calls).toEqual([`stage:${SNAPSHOT}`, "relaunch"]);
  });

  it("does nothing when the confirmation is dismissed", async () => {
    mocks.confirm.mockRejectedValue("cancel");
    const host = await mount();

    restoreButton(host)!.click();
    await settle();

    expect(mocks.stageDbRestore).not.toHaveBeenCalled();
    expect(mocks.relaunchApp).not.toHaveBeenCalled();
  });

  it("shows core's refusal and does not relaunch", async () => {
    mocks.stageDbRestore.mockRejectedValue({
      response: {
        data: { detail: { error_code: "NEWER_SNAPSHOT", message: "Made by a newer Flowfile." } },
      },
    });
    const host = await mount();

    restoreButton(host)!.click();
    await settle();

    expect(mocks.error).toHaveBeenCalledWith("Made by a newer Flowfile.");
    expect(mocks.relaunchApp).not.toHaveBeenCalled();
  });

  it("offers no Restore where core does not allow one and keeps the manual steps", async () => {
    mocks.listDbBackups.mockResolvedValue(status({ restoreAvailable: false }));
    const host = await mount();

    expect(restoreButton(host)).toBeNull();
    expect(text(host.querySelector(".backup-footer"))).toContain(
      "quit Flowfile and copy the snapshot",
    );
  });

  it("off the desktop shows a staged restore as waiting and cancels it", async () => {
    mocks.isDesktop = false;
    mocks.listDbBackups.mockResolvedValue(
      status({ pendingRestore: { fileName: SNAPSHOT, stagedAt: null, preRestore: null } }),
    );
    const host = await mount();

    const banner = host.querySelector('[data-testid="db-restore-pending"]');
    expect(text(banner)).toContain("Restart Flowfile to finish the restore.");
    expect(text(banner)).toContain("Please make sure you restart the Flowfile service");
    const cancel = Array.from(banner!.querySelectorAll("button")).find(
      (b) => text(b) === "Cancel restore",
    );
    mocks.listDbBackups.mockResolvedValue(status());
    cancel!.click();
    await settle();

    expect(mocks.cancelDbRestore).toHaveBeenCalledTimes(1);
    expect(host.querySelector('[data-testid="db-restore-pending"]')).toBeNull();
  });

  it("off the desktop asks the person to restart the service after staging", async () => {
    mocks.isDesktop = false;
    const host = await mount();
    mocks.listDbBackups.mockResolvedValue(
      status({ pendingRestore: { fileName: SNAPSHOT, stagedAt: null, preRestore: null } }),
    );

    restoreButton(host)!.click();
    await settle();

    expect(mocks.stageDbRestore).toHaveBeenCalledWith(SNAPSHOT);
    expect(mocks.relaunchApp).not.toHaveBeenCalled();
    expect(mocks.message).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "warning",
        message: expect.stringContaining("Please make sure you restart the Flowfile service"),
      }),
    );
    expect(host.querySelector('[data-testid="db-restore-pending"]')).not.toBeNull();
  });

  it("asks for a manual restart when the desktop relaunch fails", async () => {
    mocks.relaunchApp.mockRejectedValue(new Error("no"));
    const host = await mount();

    restoreButton(host)!.click();
    await settle();

    expect(mocks.error).toHaveBeenCalledWith(
      expect.stringContaining("Please make sure you quit Flowfile"),
    );
  });

  it("says when the last restore could not be applied", async () => {
    mocks.listDbBackups.mockResolvedValue(
      status({
        lastRestore: { fileName: SNAPSHOT, appliedAt: null, ok: false, error: "disk full" },
      }),
    );
    const host = await mount();

    expect(text(host.querySelector('[data-testid="db-restore-failed"]'))).toContain("disk full");
  });
});
