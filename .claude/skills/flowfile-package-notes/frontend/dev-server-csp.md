# The dev and preview servers send the desktop CSP

From `flowfile_frontend/CLAUDE.md`.

**The dev and preview servers send the desktop CSP.** Tauri enforces `app.security.csp` only on pages it serves itself (the packaged asset protocol), never on `devUrl`, so `tauri dev` and `npm run dev:web` used to run with no policy at all and CSP breakage surfaced only in release builds (the graphic-walker map, the `srcdoc` artifact iframe before it).
`vite.config.mjs` now reads the policy from `src-tauri/tauri.conf.json` and sets it as `server.headers` (which `vite preview` inherits), adding only Vite's HMR websocket (`ws://localhost:*`).
`tests/csp.spec.ts` guards it: the header must equal the config verbatim minus that one addition, the designer/catalog must load clean, and opening a chart must mount graphic-walker with no `securitypolicyviolation` — that last test needs `flowfile_worker` (it skips, not passes, without one), which is why `make test_e2e*` and `e2e-tests.yml` start the worker.
Remaining dev/prod gaps the header can't close: `'self'` is `http://localhost:8080` in dev vs `tauri://localhost` packaged (Docker's `nginx.conf` and `flowfile run ui` send the desktop policy too, held equal to `tauri.conf.json` by `flowfile/tests/test_run_ui.py`) — for anything beyond CSP, `npm run tauri:build:debug` is the real packaged check.
