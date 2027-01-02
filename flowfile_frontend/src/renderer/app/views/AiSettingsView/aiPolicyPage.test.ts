// @vitest-environment happy-dom
// The AI settings page with a policy the server's extension set, and without one, where it reads as it always has.
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AiProvider, MyAiPolicy } from "./aiProviderTypes";

const core = vi.hoisted(() => ({
  policy: {} as unknown,
  providers: [] as unknown[],
  saved: [] as unknown[],
  reads: 0,
  tab: "providers",
  admin: false,
  localModel: null as unknown,
}));

vi.mock("../../services/axios.config", () => ({ default: {} }));
vi.mock("../../services/auth.service", () => ({ default: {} }));
vi.mock("./api", async (original) => ({
  ...(await original<typeof import("./api")>()),
  fetchMyAiPolicy: vi.fn(async () => core.policy),
  fetchAiDataPolicy: vi.fn(async () => (core.policy as MyAiPolicy).sendValues),
  fetchServerAiPolicy: vi.fn(async () => {
    const { setBy, note, providers, sendValues } = core.policy as MyAiPolicy;
    const rules = { models: {}, personal_keys: false, send_values: sendValues, groups: null };
    return { policy: { ...rules, providers }, setBy, note: note ?? null };
  }),
  fetchAiActivity: vi.fn(async () => ({ requests: [], more: false, total: 0 })),
  upsertAiProvider: vi.fn(async (name: string, body: object) => core.saved.push({ name, ...body })),
}));
vi.mock("../../api/ai.api", () => ({
  AiDisabledError: class extends Error {},
  fetchAiProviders: vi.fn(async () => {
    core.reads += 1;
    return core.providers;
  }),
}));
vi.mock("../../api/userGroups.api", () => ({ UserGroupsApi: { list: vi.fn(async () => []) } }));
vi.mock("./localModelApi", async (original) => ({
  ...(await original<typeof import("./localModelApi")>()),
  fetchLocalModelStatus: vi.fn(async () => core.localModel),
}));
vi.mock("../../stores/auth-store", () => ({ useAuthStore: () => ({ isAdmin: core.admin }) }));
vi.mock("../../stores/editor-store", () => ({ useEditorStore: () => ({}) }));
vi.mock("../../features/assistant/HistoryPanel.vue", () => ({
  default: { render: () => "the history" },
}));
vi.mock("./OnDeviceProviderRow.vue", () => ({ default: { render: () => "On-device AI" } }));
vi.mock("vue-router", () => ({
  useRoute: () => ({ query: { tab: core.tab } }),
  useRouter: () => ({ replace: vi.fn() }),
}));

import { fakeStorage, mount, mountIn, settle, text } from "../../__fixtures__/mount";
import { createPinia } from "pinia";
import AiSettingsView from "./AiSettingsView.vue";

const NOTE = {
  title: "OpenAI answers on this server",
  note: "AI on this server is set by the controller.",
  tone: "info" as const,
  link: { label: "The AI page", url: "https://controller.invalid/ai" },
};

const provider = (name: string, more: Partial<AiProvider> = {}): AiProvider => ({
  provider: name,
  supportsTools: true,
  supportsStreaming: true,
  defaultModel: `${name}-model`,
  surfaces: {},
  status: "unconfigured",
  credential: null,
  allowed: true,
  allowedModels: [],
  servedModels: [],
  fromExtension: false,
  ...more,
});
const credential = (name: string) => ({
  ...{ provider: name, hasKey: true, apiBase: null, defaultModel: null, models: null },
  ...{ lastTestedAt: null, lastTestStatus: null, lastTestError: null },
  ...{ createdAt: null, updatedAt: null },
});
const policy = (more: Partial<MyAiPolicy> = {}): MyAiPolicy => ({
  ...{ applies: true, mayUse: true, personalKeys: false, sendValues: true },
  ...{ providers: ["openai"], models: {}, setBy: "the controller", note: NOTE },
  ...more,
});
const AS_A_SERVER = { personalKeys: true, providers: null, setBy: null, note: null };
const AS_A_DESKTOP = {
  applies: false,
  personalKeys: true,
  providers: null,
  setBy: null,
  note: null,
};

const open = async (tab: string, held: MyAiPolicy, providers: AiProvider[], admin = false) => {
  Object.assign(core, { tab, policy: held, providers, admin });
  const page = await mountIn(AiSettingsView, { pinia: createPinia() });
  await settle();
  return page;
};
const WARNING = { ...NOTE, tone: "warning" as const, link: null };
const said = (page: HTMLElement) => page.querySelector('[data-testid="ai-policy-note"]');
const rows = (page: HTMLElement) => Array.from(page.querySelectorAll(".connection-item"));
const buttons = (row: Element) => Array.from(row.querySelectorAll("button")).map((b) => text(b));
const tabs = (page: HTMLElement) =>
  Array.from(page.querySelectorAll(".settings-tab")).map((tab) => text(tab));

beforeEach(() => {
  vi.stubGlobal("localStorage", fakeStorage());
  Object.assign(core, { saved: [], reads: 0, localModel: null });
});

describe("Providers", () => {
  it("lists only what may answer, with the note and no set-up, for an administrator too", async () => {
    const served = provider("openai", { status: "server", fromExtension: true });
    const others = [provider("anthropic", { allowed: false }), served];
    const page = await open("providers", policy({ personalKeys: true }), others, true);

    expect(text(said(page))).toContain(`${NOTE.title}${NOTE.note}`);
    const link = said(page)?.querySelector("a");
    expect([link?.getAttribute("href"), link?.target]).toEqual([NOTE.link.url, "_blank"]);
    expect(rows(page).map((row) => text(row.querySelector(".connection-name")))).toEqual([
      "OpenAIthe controller's key",
    ]);
    expect(buttons(rows(page)[0])).toEqual(["Test"]);
    expect(text(page)).not.toContain("On-device AI");
  });

  it("keeps a row that is not allowed while the person's key is stored, with Delete alone", async () => {
    const stored = provider("groq", { allowed: false, credential: credential("groq") });
    const page = await open("providers", policy(), [stored]);
    expect(rows(page).map(buttons)).toEqual([["Delete"]]);
  });

  it("leaves out a row the person can neither be answered by nor set up", async () => {
    const list = [
      provider("anthropic"),
      provider("groq", { credential: credential("groq") }),
      provider("openai", { status: "server", fromExtension: true }),
      provider("google", { status: "env_fallback" }),
    ];
    const member = await open("providers", policy({ providers: null }), list);
    const seen = (page: HTMLElement) =>
      rows(page).map((row) => [text(row.querySelector(".connection-name span")), ...buttons(row)]);
    expect(seen(member)).toEqual([
      ["Groq", "Delete"],
      ["OpenAI", "Test"],
      ["Google", "Test"],
    ]);

    const held = policy({ providers: null, personalKeys: true });
    const administrator = await open("providers", held, list, true);
    expect(seen(administrator)[0]).toEqual(["Anthropic", "Configure", "Test"]);
    expect(rows(administrator)).toHaveLength(4);
  });

  it("makes no Configure the main button where several rows need a key", async () => {
    const held = policy({ providers: null, personalKeys: true, note: WARNING });
    const page = await open("providers", held, [provider("openai"), provider("groq")], true);
    expect(rows(page).map((row) => row.querySelector("button")?.className)).toEqual([
      "btn btn-secondary",
      "btn btn-secondary",
    ]);
  });

  it("names a key saved for everyone the same to who saved it as to a member", async () => {
    const shared = { ...credential("openai"), forEveryone: true };
    const own = provider("openai", { status: "configured", credential: shared });
    const held = policy({ personalKeys: true });
    const saver = await open("providers", held, [own], true);
    const member = await open("providers", policy(), [provider("openai", { status: "server" })]);
    const names = [saver, member].map((page) =>
      text(rows(page)[0].querySelector(".connection-name")),
    );
    expect(names).toEqual(Array(2).fill("OpenAIprovided by this server"));

    // where the extension gives the provider, the saved key answers its owner alone
    const beside = await open("providers", held, [{ ...own, fromExtension: true }], true);
    expect(text(rows(beside)[0].querySelector(".connection-name"))).toBe("OpenAIconfigured");

    const plain = await open("providers", policy(AS_A_SERVER), [own], true);
    expect(text(rows(plain)[0].querySelector(".connection-name"))).toBe(
      "openaiconfigured for everyone",
    );
  });

  it("shows the note as the text it is", async () => {
    const html = '<img src="x" onerror="alert(1)">';
    const note = { ...NOTE, title: html, note: html, link: { ...NOTE.link, label: html } };
    const page = await open("providers", policy({ note }), []);
    expect(said(page)?.querySelector("img")).toBeNull();
    expect(text(said(page))).toBe(html.repeat(3));
  });

  it("says that nothing answers where nothing is allowed", async () => {
    const page = await open("providers", policy({ providers: [] }), [
      provider("openai", { allowed: false }),
    ]);
    expect(text(page)).toContain("A provider that may answer shows here.");
    expect(text(page)).toContain("Providers (0)");
  });

  it("makes Configure the next step where the note warns, and a new key the server's", async () => {
    const held = policy({ personalKeys: true, note: WARNING });
    const page = await open("providers", held, [provider("openai")], true);

    const configure = rows(page)[0].querySelector("button");
    expect([text(configure), configure?.className]).toEqual(["Configure", "btn btn-primary"]);
    configure?.click();
    await settle();
    const tick = document.querySelector<HTMLInputElement>(
      '[data-testid="ai-provider-for-everyone"]',
    );
    expect(tick?.checked).toBe(true);
    expect(text(document.querySelector('[data-testid="ai-provider-for-everyone-hint"]'))).toBe(
      "This key answers everyone on this server. They never see it.",
    );
  });

  it("reads as before without an extension", async () => {
    const held = policy(AS_A_DESKTOP);
    const page = await open("providers", held, [provider("openai"), provider("groq")]);
    expect(said(page)).toBeNull();
    expect(text(page)).toContain("Your keys for the model providers, stored encrypted.");
    expect(text(page)).toContain("Providers (3)");
    expect(text(page)).toContain("On-device AI");
    expect(rows(page).map((row) => text(row.querySelector(".connection-name")))).toEqual([
      "openaiunconfigured",
      "groqunconfigured",
    ]);
    expect(rows(page).map(buttons)).toEqual([
      ["Configure", "Test"],
      ["Configure", "Test"],
    ]);
  });
});

describe("Providers of a server without an extension", () => {
  it("shows Configure disabled, not hidden, where personal keys are off", async () => {
    const held = policy({ ...AS_A_SERVER, personalKeys: false });
    const page = await open("providers", held, [provider("openai")]);
    const configure = rows(page)[0].querySelector("button");
    expect([text(configure), configure?.disabled]).toEqual(["Configure", true]);
    expect(configure?.title).toBe("This server uses its administrator's providers");
  });

  it("offers an administrator's new key to everyone only when they tick it", async () => {
    const page = await open("providers", policy(AS_A_SERVER), [provider("openai")], true);
    rows(page)[0].querySelector("button")?.click();
    await settle();
    const tick = document.querySelector<HTMLInputElement>(
      '[data-testid="ai-provider-for-everyone"]',
    );
    expect(tick?.checked).toBe(false);
  });
});

describe("Assistant", () => {
  it("says the note in place of the app's own advice while nothing answers", async () => {
    const page = await open("assistant", policy({ sendValues: false }), []);
    expect(text(said(page))).toContain(NOTE.title);
    expect(text(page)).not.toContain("Add a key under");
    expect(text(page)).not.toContain("The on-device model gets values");
    expect(text(page)).toContain("Off on this server for every model. Set by the controller.");
  });

  it("leads to Providers where the note warns", async () => {
    const held = policy({ personalKeys: true, note: WARNING });
    const page = await open("assistant", held, [provider("openai")]);
    said(page)?.querySelector("button")?.click();
    await settle();
    expect(rows(page)).toHaveLength(1);
  });

  it("gives its own advice without an extension", async () => {
    const page = await open("assistant", policy({ ...AS_A_DESKTOP, sendValues: false }), []);
    expect(said(page)).toBeNull();
    expect(text(page)).toContain("No provider configured yet Add a key under Providers");
    expect(text(page)).toContain("The on-device model gets values either way.");
    expect(text(page)).toContain("its administrator switched it off.");
  });
});

describe("Server", () => {
  it("is a copy that says whose, with its switches in words", async () => {
    const page = await open("server", policy({ sendValues: false }), [provider("openai")], true);
    expect(text(page)).toContain(
      "A copy of the AI policy set by the controller, and what AI read on this server.",
    );
    expect(text(said(page))).toContain(NOTE.title);
    expect(Array.from(page.querySelectorAll(".setting__state")).map((el) => text(el))).toEqual([
      "Off",
      "Off",
    ]);
    expect(Array.from(page.querySelectorAll(".chip")).map((chip) => text(chip))).toEqual([
      "OpenAI",
    ]);
  });

  it("says which providers may answer, never as a choice between any and selected", async () => {
    const setting = async (providers: string[] | null) => {
      const list = [provider("openai"), provider("groq")];
      const page = await open("server", policy({ providers }), list, true);
      const first = page.querySelector(".setting");
      const ticked = Array.from(page.querySelectorAll<HTMLInputElement>(".setting .chip input"));
      expect(ticked.every((input) => input.checked)).toBe(true);
      return text(first);
    };
    const asked = "Providers that may answer";
    expect(await setting(["openai"])).toBe(`${asked}These may answer.OpenAI`);
    expect(await setting(null)).toBe(`${asked}These may answer.On-device AIOpenAIGroq`);
    expect(await setting([])).toBe(`${asked}None may answer yet.`);
  });

  it("stays the administrator's form without an extension", async () => {
    const held = policy({ setBy: null, note: null });
    const page = await open("server", held, [provider("openai"), provider("groq")], true);
    expect(text(page)).toContain("What AI may do on this server, for everyone on it");
    expect(text(page.querySelector(".setting"))).toContain("Any providerOnly selected");
    expect(said(page)).toBeNull();
    expect(page.querySelector(".setting__state")).toBeNull();
    expect(Array.from(page.querySelectorAll(".chip")).map((chip) => text(chip))).toEqual([
      "On-device AI",
      "openai",
      "groq",
    ]);
    expect(page.querySelector('[data-testid="ai-policy-save"]')).not.toBeNull();
  });
});

describe("a person the policy leaves out", () => {
  it("sees the note and one tab, History", async () => {
    const page = await open("providers", policy({ mayUse: false }), []);
    expect(tabs(page)).toEqual(["History"]);
    expect(text(said(page))).toContain(NOTE.title);
    expect(text(page)).toContain("the history");
  });

  it("reads core's sentence without an extension", async () => {
    const held = policy({ mayUse: false, setBy: null, note: null });
    const page = await open("providers", held, []);
    expect(tabs(page)).toEqual(["Providers", "Assistant", "History"]);
    expect(text(page)).toContain("AI is not open to you on this server");
  });
});

describe("reading again", () => {
  it("does on focus, and every ten seconds while nothing answers", async () => {
    vi.useFakeTimers();
    try {
      const page = await open("providers", policy({ providers: [] }), []);
      expect(core.reads).toBe(1);
      core.policy = policy();
      core.providers = [provider("openai", { status: "server", fromExtension: true })];
      await vi.advanceTimersByTimeAsync(10_000);
      await settle();
      expect(core.reads).toBe(2);
      expect(text(page)).toContain("OpenAIthe controller's key");

      await vi.advanceTimersByTimeAsync(60_000);
      expect(core.reads).toBe(2);
      window.dispatchEvent(new Event("focus"));
      await settle();
      expect(core.reads).toBe(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops when the page is left", async () => {
    vi.useFakeTimers();
    try {
      Object.assign(core, { tab: "providers", policy: policy({ providers: [] }), providers: [] });
      const page = mount(AiSettingsView);
      await settle();
      expect(core.reads).toBe(1);
      page.unmount();
      await vi.advanceTimersByTimeAsync(60_000);
      window.dispatchEvent(new Event("focus"));
      await settle();
      expect(core.reads).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not without an extension", async () => {
    vi.useFakeTimers();
    try {
      await open("providers", policy(AS_A_DESKTOP), []);
      window.dispatchEvent(new Event("focus"));
      await vi.advanceTimersByTimeAsync(60_000);
      expect(core.reads).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });
});
