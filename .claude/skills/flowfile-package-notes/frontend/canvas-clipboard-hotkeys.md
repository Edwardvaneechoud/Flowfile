# Canvas clipboard & hotkeys are centralized

From `flowfile_frontend/CLAUDE.md`.

**Canvas clipboard & hotkeys are centralized.** All canvas copy/paste flows through `app/composables/useFlowClipboard.ts` (sole owner of the node-copy buffer in localStorage, the `Flowfile nodes · N · <uuid>` clipboard sentinel, and the `isCanvasClipboardTarget` panel denylist) and all canvas shortcuts through `app/composables/useFlowHotkeys.ts` — never add another `document`/`window` clipboard or canvas-keydown listener.
Cmd+C/V must stay **ClipboardEvent-based, not keydown**: the Tauri Edit-menu accelerators (`src-tauri/src/menu.rs`) consume the keystroke on macOS but still emit DOM ClipboardEvents.
A node paste happens ONLY when the pasted text matches the buffer's sentinel uuid (generic paste) or via the context menu's explicit "Paste Node" action, which deliberately does **no clipboard read** (web Firefox/insecure contexts can't read outside a paste event).
Clipboard events targeting `<body>` are classified by the last pointerdown target — non-focusable panel chrome (labels, resizers, WebKit buttons) never takes focus, so the event target alone can't distinguish panel from canvas.
An active text selection defers **copy** (only) to the native text copy — the canvas renders selectable text (node-description `<pre>`s) outside any editable element, so `hasTextSelection` is a separate copy-path guard, deliberately not folded into the target predicate (a stray selection must never suppress paste).
Every floating panel roots at `DraggableItem`, whose root carries `data-canvas-overlay` — the attribute the denylist keys on; a new overlay component not built on DraggableItem must add it itself.
