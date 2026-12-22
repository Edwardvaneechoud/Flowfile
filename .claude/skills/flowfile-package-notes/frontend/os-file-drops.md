# lib.rs

From `flowfile_frontend/CLAUDE.md`.

`lib.rs` builds the main window with `.disable_drag_drop_handler()`, so there is no `tauri://drag-drop` event: OS file drops land in the renderer as ordinary HTML5 `drop` events alongside the internal palette/grid drags.
**`text/uri-list` is empty for OS file drops in WKWebView too** — WebKit blanks `file://` URLs out of `DataTransfer` (only http/https/data/blob survive), so no webview hands the renderer a real path.
Each desktop platform recovers them differently: **macOS** reads the drag pasteboard (`read_drag_paths` command, `src-tauri/src/drag_paths.rs` → `desktop.readDragPaths()`, prefetched at drag-enter while the drag session is live); **Windows** hands the dropped `File` objects back to the shell via WebView2's `postMessageWithAdditionalObjects` and reads `ICoreWebView2File::Path` off each (`src-tauri/src/webview2_drop.rs` → `desktop.requestDroppedFilePaths()`, answered on the `file-drop-paths` event); **WebKitGTK** has no source at all and falls back to copying the `File` up to core.
`desktop.canLinkDroppedFiles` is the renderer-side "can this platform link" flag (dropEffect, overlay hint).
Every branch still decides via the single pure resolver `app/utils/fileDropStrategy.ts::resolveDropStrategy` (uri-list first, then native paths, paired by basename) — put new drop rules there, not in the drop handler.
Windows note: wry's IPC handler sees our correlation message too and forwards it to tauri, which fails to parse it as JSON and evals one `console.error` in the devtools console per drop — harmless, and deliberately chosen over shapes that reach tauri's invoke-key check (that one `eprintln!`s to the log).
