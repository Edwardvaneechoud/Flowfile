# All desktop-native calls MUST go through `lib/desktop

From `flowfile_frontend/CLAUDE.md`.

All desktop-native calls MUST go through `lib/desktop.ts`, which no-ops / falls back in web mode (`isDesktop` guard).
Don't import `@tauri-apps/*` directly in view code.
New Tauri commands must be registered in `src-tauri/src/lib.rs` `generate_handler!` (the authoritative command list) and wrapped in `desktop.ts`.
`desktop.ts` also calls plugin commands directly (`plugin:opener|open_url`, clipboard-manager) — no Rust command needed for those.
Its `listen` registers through `getCurrentWebviewWindow()` when the global API has it, so a window receives the shell's global emits plus the `emit_to` aimed at it only (the View menu routes zoom/refresh/fullscreen to the focused window).
**Commands are not gated by the capability files** (`build.rs` has no `AppManifest`): one that ends or reshapes the app (`quit_app`, `prepare_for_update`, the pop-out window commands) takes `window: tauri::Window` and refuses any label but `main` (`require_main`), and a pop-out's own commands (`return_popout_window()`, `rekey_popout_window(to)`) take no kind or flow from the caller: the registry entry of the calling window's label says what it hosts, and a window without one is refused; `capabilities/*.json` gate plugin permissions per label glob (`main`, `loading`, `popout-*`).
**A command that builds a webview must be `async`** (`open_popout_window` is): a sync command runs inside the WebView2 IPC callback on Windows, where `WebviewWindowBuilder::build` deadlocks (wry#583) — the new window appears but stays blank forever and never loads its page; macOS does not show this.
A command that closes a window (`close_popout_window`, `return_popout_window`) is async for the same reason, as tauri's own window `close` is; the commands that only post messages (focus/list/rekey/ready/post) may stay sync.
