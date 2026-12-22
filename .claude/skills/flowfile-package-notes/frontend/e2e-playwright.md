# E2E (Playwright)

From `flowfile_frontend/CLAUDE.md`.

**E2E (Playwright):** `tests/*.spec.ts` (`web-flow.spec.ts`, `canvas-overlays.spec.ts`).
`npm run test:web` runs the web-flow spec; `npm run test:all` runs the dir.
Needs core (`:63578`) + the web server running first.
`playwright.config.ts`: single worker, 120s timeout.
`make test_e2e` from repo root orchestrates it.
`npm run test:cloud` runs `tests/cloud-storage-flow.spec.ts` (the cloud-writer bug report rebuilt through the UI against MinIO): it needs a seeded MinIO (`poetry run seed_cloud_e2e`) and an explicit `API_URL` (it skips rather than write into the live dev core), writes under `s3://flowfile-test/cloud-e2e-<E2E_RUN_ID>/` and deletes that prefix in `afterAll` (`python -m test_utils.s3.cloud_e2e_seed --delete <prefix>`), and runs its "No connection" test only with `E2E_AWS_PROFILE_CONFIGURED=1`.
Its servers reach MinIO ambiently, so saved-connection endpoint handling is covered by `tests/cloud_e2e`; `make test_e2e_cloud` orchestrates both against an isolated stack.
Shared helpers live in `tests/helpers/api.ts` (auth, flow create/close, `readNodeSettings`, `waitForRun` keyed on the run's `start_time`) and `tests/helpers/canvas.ts` (`dragPaletteNode`, `connectNodes`, `openNodeSettings`, which waits for the drawer's `df_<id>` placeholder, `clickRun`, `nodeStatus`).
