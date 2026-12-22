# CI/CD workflows: full table

`.github/workflows/` holds the CI pipelines (mix of `.yml` and `.yaml`; `ls .github/workflows` for the current set). All path-filtered workflows also support `workflow_dispatch` (manual run). CodeQL security scanning runs via GitHub Advanced Security **default setup** (configured in repo Settings → Code security), covering python/js-ts/actions/rust on a weekly schedule. A legacy `codeql.yaml` advanced workflow **still exists** (weekly cron, python/js-ts) but references a missing `.github/codeql/codeql-config.yml`, so default setup is the effective scanner.

| Workflow | Trigger | Description |
|----------|---------|-------------|
| `test.yaml` | Push/PR to `main` (no path filter) | **Primary CI**: backend tests (Linux+macOS matrix; the Linux jobs also run `tests/cloud_e2e` against MinIO), Windows job, kernel tests, `check-stubs`, web tests, docs build, Codecov upload |
| `e2e-tests.yml` | Push/PR to `main` (`flowfile_frontend/**`, `flowfile_core/**`, `flowfile_worker/**`, `shared/**`, `test_utils/s3/**`) | Build frontend, start and seed MinIO, start core + worker from empty working dirs with a MinIO-only AWS profile (`AWS_ENDPOINT_URL` exported, so nothing reaches AWS), run Playwright web E2E incl. `cloud-storage-flow.spec.ts` and the three compute specs (`compute-banner`, `placement-picker`, `drawer-general-settings`), core started with `FLOWFILE_EXCHANGE_URI` and no connection so each node is placed by its own setting, and `placement-picker.spec.ts`'s flow, posted onto `local`, is saved as `auto` by the serving core and runs with its picked node on the worker, so nothing crosses; fails if a server wrote into its working dir |
| `test-docker-auth.yml` | Push/PR to `main` (auth code + core Dockerfile) | Docker-based auth E2E tests |
| `test-docker-kernel-e2e.yml` | Push/PR to `main` (kernel_runtime, kernel code, Dockerfiles, compose) | Docker kernel E2E tests |
| `test-remote-worker.yml` | Push/PR to `main` (no path filter) | Runs core and a worker on storage dirs of their own (`tests/remote_worker -m "not docker_integration"`), then builds core and worker and runs a flow on a worker that shares no volume with core (`docker-compose.remote-worker.yml`), the elaborate integration flow whole on the worker, a scheduled run that computes in core's container while the worker serves nothing, and that core, which serves, runs a flow whose nodes alternate between the worker and `local` whole on the worker, each `local` node falling back to it, and saves a flow with one node on the worker posted onto `local` as `auto`, so it runs on the worker (with the protocol flag off it stays on `local` and runs in core) |
| `test-kernel-integration.yml` | Push/PR to `main` (kernel_runtime, kernel/artifacts code + tests) | Kernel integration tests |
| `test-notebook-kernel.yml` | Push/PR to `main` (`flowfile_frame/**`, notebook + kernel code and tests, `kernel_runtime/**`, `shared/**`, the lock) | Builds `flowfile-kernel-lite:local` + `flowfile-kernel-notebook:local` from the checkout's wheel and runs `tests/notebook/test_kernel_notebook_docker.py` (`FLOWFILE_REQUIRE_NOTEBOOK_KERNEL` makes a skip a failure) |
| `test-kafka-integration.yml` | Push/PR to `main` (kafka code + tests) | Kafka integration tests |
| `flowfile-wasm-build.yml` | Push/PR to `main` (`flowfile_wasm/**`) | Build WASM version and run its test suite |
| `docker-publish.yml` | Git tags `v*` (app images + the app-version-tagged `flowfile-kernel-notebook`, version-gated) + push to `main` touching kernel paths (base/ml/lite kernel images, only unpublished versions) + dispatch (`publish_app`/`force_kernel`) | Multi-arch Docker builds (amd64/arm64) → Docker Hub |
| `documentation.yml` | Push/PR to `main` (`docs/**`, `mkdocs.yml`, `flowfile_frame/**/*.py`) | Build and deploy MkDocs site |
| `pypi-release.yml` | Git tags `v*` | Build frontend into static, Poetry build, publish to PyPI |
| `release.yaml` | Git tags `v*` | Build & sign Tauri desktop installers (macOS arm64, Windows, Linux), publish GitHub release |
| `npm-publish-wasm.yml` | Git tags `wasm-v*` | Publish `flowfile-editor` WASM package to npm |
| `claude.yml` | `@claude` mention in issues / PR comments / reviews | Claude Code agent responds on GitHub |
| `claude-pr-review.yml` | PR opened/synchronize/ready/reopened (skips drafts) | Automated Claude PR review |
| `test-catalog-databases.yml` | Push to `main` / all PRs | Catalog DB portability against a `postgres:16` service, and the project suite on Postgres |
| `mirror-test-images.yml` | Manual dispatch | Mirror a digest-pinned test-fixture image (MinIO) into GHCR |
| `codeql.yaml` | Weekly cron + manual | Legacy advanced CodeQL scan (broken config reference — see note above) |

> Release tags: pushing a `v*` tag fires `pypi-release.yml` (PyPI), `release.yaml` (desktop installers), **and** `docker-publish.yml` (app Docker images and the notebook kernel image); a `wasm-v*` tag fires the npm WASM publish.
