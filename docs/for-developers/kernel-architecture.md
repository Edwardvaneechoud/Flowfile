# Kernel Architecture

The kernel system provides isolated Python code execution inside Docker containers. This page explains the internal architecture, component interactions, and key design decisions.

!!! info "Looking for the user guide?"
    See [Kernel Execution](../users/visual-editor/kernels.md) for the user-facing documentation on how to write code and use the `flowfile_ctx` API inside kernels.

Kernels are one half of a pair: the catalog is where their inputs and outputs live — Delta write-back, global artifacts, and the notebooks whose Python cells execute here. [Catalog Architecture](catalog-architecture.md) (especially its [Notebooks](catalog-architecture.md#notebooks) section) covers that side of the contract.

---

## Overview

The kernel system consists of two main components:

1. **Kernel Manager** (`flowfile_core/flowfile_core/kernel/`) — Orchestrates Docker container lifecycle and proxies execution requests from the Core API
2. **Kernel Runtime** (`kernel_runtime/`) — A FastAPI application that runs inside each Docker container, executes user code, and manages artifacts

![Kernel architecture: the Frontend authenticates to the Core API (:63578) with JWT; Core drives Docker kernel containers two ways — the Kernel Manager runs the container lifecycle (docker run / stop / rm) while Core sends HTTP ExecuteRequests directly to each container, which stream log callbacks back — and Core, the kernels, and a shared volume exchange parquet I/O and artifacts.](../assets/images/architecture/kernel-flow.svg)

---

## Kernel Manager

**Location:** `flowfile_core/flowfile_core/kernel/manager.py`

The `KernelManager` is a singleton that runs inside the Core service. It manages all kernel containers for all users.

### Container Lifecycle

| Operation | What Happens |
|-----------|-------------|
| **Create** | Allocates a `KernelInfo` record, pulls the flavour or custom image when it is missing (`_ensure_image`), bakes extra `packages` into a derived image, persists config to the database |
| **Start** | Pulls the pinned kernel image (`flowfile-kernel-{base,ml,lite,notebook}:<tag>`) when it is missing, bakes the derived image when there is none for the kernel's packages and base, runs `docker.containers.run()`, polls `/health` until ready (120s timeout) |
| **Execute** | Serializes inputs to parquet, sends `ExecuteRequest` via HTTP, tracks kernel state |
| **Stop** | Stops and removes the Docker container |
| **Delete** | Stops if running, removes from in-memory registry and database |
| **Shutdown** | Called on Core shutdown — stops all running kernel containers |

### Port Allocation

- **Local mode:** Allocates ports from the range 19000–19999. Each kernel gets a unique host port mapped to container port 9999, published on `127.0.0.1` only, which is where core reaches it.
- **Docker-in-Docker mode:** Skips port allocation entirely. Containers communicate via container names on the shared Docker network (`flowfile-network`).

### Docker-in-Docker Support

When the Core service itself runs inside Docker (e.g., via `docker compose`), the manager auto-detects:

- The Docker network to attach kernel containers to
- The named volume covering the shared storage path
- Whether to use container names or `localhost:port` for communication

This is configured automatically — no manual setup required beyond mounting the Docker socket.

### Mounts

| Core runs | A kernel mounts |
|-----------|-----------------|
| On the host, off a server (desktop, Python package) | Its own folder at `/shared`, its owner's files at `/shared/user_files` and the catalog tables folder at `/catalog_tables`, read-write |
| On the host, as a server (`FLOWFILE_MODE=server`) | Its own folder at `/shared`, its owner's files at `/shared/user_files` and, read-only at `/catalog_tables`, its own folder of tables (see [Catalog tables on a multi-user server](#catalog-tables-on-a-multi-user-server)) |
| In a container (`FLOWFILE_MODE=docker`) | Its own folder with its owner's files in it and, of the user data folder, `uploads`, `outputs` and the owner's workspace, each at the path Core has it; read-only at the path Core has the catalog tables folder, its own folder of tables |

The shared folder is `<internal storage>/temp/kernel_shared`, and a kernel mounts two folders of it. Its own folder, `kernels/<kernel id>`, holds its node inputs and outputs, notebook session results, persisted artifacts, artifact staging, the global artifacts it downloads and the view snapshots it reads; every path Core hands the kernel lies in it. Its owner's folder, `owners/<user id>`, mounted at `user_files` in it, holds the files of `flowfile_ctx.get_shared_location()`: all of one person's kernels share them, and no one else's kernel sees them.

In a container, Core finds the mount that holds the shared folder (`_discover_volume_for_path`) and gives the kernel those two folders and nothing else of the mount (`_folder_mount`): subpaths of a named volume or the matching subfolders of a bind. The path is the same in Core, the worker and the kernel, so no path is translated. Of the user data mount the kernel gets `uploads`, `outputs`, its owner's workspace and, off a server, the catalog tables folder the same way (`_user_data_mounts`).

A Polars Code kernel (`polars-code-<user id>`, the kernel Core creates per person on a multi-user server) mounts its own folder and nothing else, in every row of the table: no owner's files, no user data folder and no tables (`is_managed_kernel` in `_kernel_binds`, `_user_data_mounts` and `_build_run_kwargs`). Core picks that kernel for whoever runs a flow, so the code in it may be another person's: a virtual table's producer, a subflow or a shared flow.

A subpath needs Docker Engine 26.0 (API 1.45). On an older Docker a kernel whose folders are inside a named volume does not start (`KernelMountRefused`); Core never mounts the whole volume instead.

Core makes the folders before a start (`_prepare_kernel_folder`) and takes in what an earlier release kept: `artifacts/<kernel id>`, and on a desktop `user_files`. A kernel's container carries a digest of its mounts as the label `flowfile_mounts`, in every mode. Core removes a container of its own install whose label differs when it starts or when it adopts the container, so a kernel that an earlier release left running starts again with today's mounts.

### Catalog tables on a multi-user server

On a multi-user server (`FLOWFILE_MODE` `docker` or `server`, `shared.storage_config.is_server_mode()`) a kernel does not mount the catalog tables folder. Core keeps a folder of tables per kernel, `storage.kernel_tables_folder(<kernel id>)` in `storage.kernel_tables_directory`: `kernel_tables` beside the tables folder, or `kernel_tables` in the kernels' shared folder when the tables folder is a mount of its own (`is_mount_point`). The kernel mounts its folder read-only where the tables folder would be (`_kernel_tables_mount` in a container, a read-only bind at `/catalog_tables` on the host), and its container gets `FLOWFILE_KERNEL_TABLES_VIA_CORE=1`. The folder is one of the app's own folders (`workspace._app_folders`), so no one reaches it through the Shared folder of the file browser or a Read node.

**Reading.** When a kernel asks the catalog for a table (`GET /catalog/tables/resolve`, `GET /catalog/tables/{id}`) and its owner may use it, Core puts the table's files into the kernel's folder (`catalog/services/kernel_tables.py::show`, through `shared.path_utils.mirror_folder`): hard links, or copies where the filesystem refuses a link, at the table's place relative to the tables folder, so the path the catalog answers is the path the kernel reads. A Delta table's data files and the folders of its log go in before the log files that name them, and `_last_checkpoint` is left out. `read_catalog_table` scans the folder lazily and `delta_version` reads an earlier commit, as on a desktop. A table outside the tables folder (on object storage) is read as on any core. A catalog page's SQL cell asks `GET /catalog/tables/{id}` for each table its query names (`catalog_lookup.catalog_sql_tables`).

**What leaves the folder.** Core empties it when the kernel's container starts anew (`_empty_kernel_tables`) and removes it with the kernel (`_remove_kernel_folder`). A table leaves every kernel's folder when its storage or its record is deleted (`kernel_tables.forget`). `kernel_tables.recheck` takes out each table the owner may not read now: at once when a share, a group membership, a group or an account is removed or disabled or a table moves to another schema, and after a show at most once per 30 seconds for a kernel (`RECHECK_EVERY_SECONDS`); the kernel of an owner who is gone or disabled keeps nothing.

**Writing.** `flowfile_ctx.write_catalog_table` writes the frame as Parquet into `catalog_writes` in the kernel's own folder (a LazyFrame is streamed to the file with `sink_parquet`) and calls `POST /catalog/tables/write` with the table name, namespace id, write mode, merge keys, description and the file's name (`CatalogTableKernelWrite`). Only a kernel calls the route (403 for anyone else). Core checks access first (`CatalogService.table_write_target`: manage on an existing table, a writable schema for a new one), takes the file out of the kernel's folder to `node_outputs/<kernel id>/catalog_writes` in the shared folder (`shared.path_utils.take_from_folder`, no link followed) and has the compute backend write the Delta table with the operations the Write to Catalog node uses (`delta_write`, `delta_merge`; `flow_graph/catalog_write.py::write_staged_table`), then registers or updates the table's record. The backend must read this server's files, since the plan scans the staged file. A refusal reaches the cell as `PermissionError` (403), `FileNotFoundError` (404), `FileExistsError` (409) or `ValueError` (422). `POST /catalog/tables/from-data` answers a kernel that names a folder under the tables folder with 403, and `/refresh` answers every kernel with 403.

**Links.** On a server Core refuses a table whose folder is a symbolic link, or lies below one, wherever it uses the table's path (`catalog/services/tables.py::plain_table_folder`): the Catalog Reader, the Write to Catalog node's destination, a stored table's scan (`virtual_tables.stored_table_scan`) and the kernel's folder of tables.

A kernel image older than 0.7.2 on such a server reads a table it names and cannot write one: its write stops on the read-only folder.

### Environment Variables Passed to Kernels

```
KERNEL_PACKAGES="{space-separated packages}"
FLOWFILE_CORE_URL="{core service URL}"
FLOWFILE_KERNEL_TOKEN="{this kernel's own token}"
FLOWFILE_KERNEL_ID="{kernel_id}"
FLOWFILE_HOST_SHARED_DIR="{the kernel's own folder}"   # local mode only
FLOWFILE_KERNEL_SHARED_DIR="{that folder as the kernel sees it}"
FLOWFILE_KERNEL_TABLES_VIA_CORE="1"   # multi-user server only
PERSISTENCE_ENABLED="true|false"
PERSISTENCE_PATH="{that folder's artifacts}"
RECOVERY_MODE="lazy|eager|clear"
```

---

## Versioning & compatibility

Flowfile does **not** define compatibility *ranges* between app and kernel versions, and performs **no runtime version handshake**. The contract is simply: each Flowfile release pins one exact kernel image tag.

### Three independent version numbers

| Version | Where | Role |
|---------|-------|------|
| App / root | root `pyproject.toml` `version` | The Flowfile release |
| Kernel **image** tag | `flowfile_core/flowfile_core/kernel/images.py` (`_KERNEL_IMAGE_{BASE,ML,LITE}_DEFAULT` — read the current value there) | The image the app pulls / runs |
| **Notebook** image tag | `images.py` (`_KERNEL_IMAGE_NOTEBOOK_REPO` + the app version from `shared/_version.py`) | The notebook flavour's image: the lite image of the pinned kernel release with this app's `flowfile` installed |
| Kernel **runtime API** | `kernel_runtime/__init__.py` (`__version__`) | The kernel's HTTP API version, reported by `/health` |

Read each value from its source rather than assuming a number — the three are decoupled. They evolve **independently**: bumping the app does not require bumping the kernel image, and vice versa. The notebook image is the exception by design: it bakes `flowfile`, whose version must be the app's (core checks it when a session opens), so its tag *is* the app version and it publishes with every app release.

### How the pin works

- Each Flowfile version hardcodes **one exact kernel tag per flavour** (e.g. `edwardvaneechoud/flowfile-kernel-ml:<version>`) in `images.py`. That single tag — not a `>=x,<y` range — is the version the app is built and tested against.
- Core reads the running kernel's runtime version from `/health` into `KernelInfo.kernel_version` **for display only** (the "Kernel runtime" line in the Kernel Manager). There is no min/max gate and nothing that rejects or warns about an "out-of-range" kernel.
- The only **hard** coupling is **polars**: `kernel_runtime` pins a polars (and the `polars-ds` plugin) compatible with the app's `polars >=1.39.0,<1.44`. These must be bumped together, but that compatibility is guaranteed at *image-build time* via the pinned tag — not by a runtime check.

So the practical contract is "use the pinned tag." An older kernel image is **not blocked** — it simply may lack fixes or features the app expects. That gap is surfaced as a non-blocking **"Update available"** hint in the Kernel Manager (per flavour) and the kernel details modal (per kernel), rather than a hard version gate.

### Shipping a kernel change

Because the app only re-pulls a kernel tag it doesn't already have locally (`images.get(tag)` pulls only on a miss), a fix to `kernel_runtime/` reaches users only when the image **tag changes**. **Any change to an image input needs a kernel version bump**: `kernel_runtime/pyproject.toml`, `poetry.lock`, `Dockerfile`, `entrypoint.sh` or the runtime code under `kernel_runtime/kernel_runtime/`. Published tags are immutable and the publish workflow skips a tag that already exists, so a change merged under an already-published version never ships: the fastapi 0.142.2 lock bump never reached the published 0.6.1 images, whose constraints then made `pip install flowfile` fail on a fastapi conflict until 0.6.2.

CI enforces this: the **Kernel release guard** step of `test.yaml`'s `check-kernel-data` job runs `tools/check_kernel_release_needed.py` against the PR base (or the push's previous commit). It fails only when an image input changed, the kernel version did not, and that version is already on Docker Hub; a Docker Hub it cannot reach fails the step too, asking for a re-run.

To ship a change:

1. Bump `version` in `kernel_runtime/pyproject.toml` (CI tags the published images from it).
2. Bump the three `_KERNEL_IMAGE_{BASE,ML,LITE}_DEFAULT` tags in `images.py` to match. CI enforces this pairing: `tools/check_kernel_version_sync.py` hard-fails the publish run when the pins and the kernel version drift.
3. Regenerate the image dependency manifest with `make kernel_manifest` (`make bump-version-kernel` does this for you) and commit it. `make check_kernel_manifest` fails CI otherwise, and a stale manifest makes core report the wrong packages as present.
4. Merge — CI (`docker-publish.yml`) checks Docker Hub and builds/pushes `flowfile-kernel-{base,ml,lite}:<new>` only if that tag is absent, so published version tags stay immutable and a missed publish self-heals on the next kernel-path push. (A `workflow_dispatch` with `force_kernel` republishes an existing tag, but a machine that already pulled that tag keeps its stale copy, so bump instead.) The app then asks for the new tag: creating **and starting** a kernel pull it when missing (a start after an update therefore pulls the new release, and a derived image whose `flowfile_kernel_recipe` label is not that of the new base is rebuilt), and the Kernel Manager offers it as **Update available**.

For local development, build the image yourself (`docker build -t flowfile-kernel-base:local kernel_runtime/`); the `:local` tag is preferred by the resolver when the pinned registry tag isn't present, and is excluded from the version comparison (so it shows as a **local** build, not "up to date" or "update available").

### The notebook image

`flowfile-kernel-notebook:<app version>` is the fourth published flavour (`ImageFlavour.NOTEBOOK`) and the only one the canvas notebook runs on: `kernel_runtime/Dockerfile.notebook` installs a `flowfile` wheel on `flowfile-kernel-lite:<kernel version>` and then rewrites `/opt/constraints.txt` from `pip freeze`, so a kernel's extra packages cannot move flowfile's dependency tree. Nothing is built on the user's machine: the notebook toolbar's **Create notebook kernel** is a pull plus a start, and an app update is a restart (the start resolves the new tag and pulls it).

- **Publishing:** `docker-publish.yml` builds it on every `v*` tag in its own `build-notebook`/`merge-notebook` jobs after the kernel images (its `FROM` may be a lite image the same run publishes), from a wheel `poetry build` makes in the run — never from PyPI. `tools/docker_publish_matrix.py` emits the `notebook_*` matrices; `base_image` carries no org, like every image name in the outputs.
- **Contents:** `kernel/flavours.py` derives them at load time — the lite manifest entry plus `flowfile` at `get_version()` — so the manifest and its drift gate never see the app version. A `FLOWFILE_KERNEL_IMAGE_NOTEBOOK` override on another release makes the flavour `unknown`, as for the others.
- **Locally:** `make notebook_kernel_dev` builds `flowfile-kernel-notebook:local` from the checkout on the published lite image of the pinned kernel release (pulled by `docker build`); the resolver prefers it while the app-version tag is absent, so the one-click setup works on an unreleased branch. With an unpublished kernel change, build lite first (`make rebuild_kernel KERNEL_FLAVOUR=lite`) and pass `NOTEBOOK_BASE_IMAGE=flowfile-kernel-lite:local`, as `test-notebook-kernel.yml` does before running `flowfile_core/tests/notebook/test_kernel_notebook_docker.py`.

---

## Kernel Runtime

**Location:** `kernel_runtime/kernel_runtime/main.py`

The runtime is a FastAPI application (port 9999) that runs inside each Docker container. It executes user code and manages artifacts.

### Execution Flow

When the Core sends an `ExecuteRequest`:

1. **Namespace creation** — Creates or reuses a persistent Python namespace for the flow (Jupyter-style cell execution)
2. **Artifact cleanup** — Clears artifacts from previous executions of the same node
3. **Context setup** — Sets up the `flowfile` API context (paths, artifact store, auth token)
4. **Code execution** — Runs user code in a worker thread via `asyncio.to_thread()`
5. **Output capture** — Collects stdout, stderr, display outputs, and artifact metadata
6. **Response** — Returns `ExecuteResult` with all outputs back to Core

<details markdown="1">
<summary>View execution sequence diagram</summary>

```mermaid
sequenceDiagram
    participant Core as Core API
    participant Manager as Kernel Manager
    participant Runtime as Kernel Runtime
    participant Code as User Code

    Core->>Manager: execute(kernel_id, code, inputs)
    Manager->>Manager: Write inputs to parquet
    Manager->>Runtime: POST /execute (ExecuteRequest)
    Runtime->>Runtime: Get/create namespace for flow
    Runtime->>Runtime: Clear previous node artifacts
    Runtime->>Code: exec(code, namespace)
    Code->>Runtime: flowfile_ctx.read_input()
    Runtime-->>Code: pl.LazyFrame
    Code->>Code: Transform data
    Code->>Runtime: flowfile_ctx.publish_output(df)
    Code->>Runtime: flowfile_ctx.display(fig)
    Code->>Core: flowfile_ctx.log("message") [HTTP callback]
    Runtime-->>Manager: ExecuteResult
    Manager-->>Core: ExecuteResult
```

</details>

### Thread-based Execution

User code runs in a dedicated thread so the FastAPI event loop stays responsive. The thread ID is tracked to enable cancellation:

- **HTTP interrupt:** `POST /interrupt` injects `KeyboardInterrupt` via `PyThreadState_SetAsyncExc()`
- **Signal fallback:** Docker `kill -SIGUSR1` for blocking C extensions

Cancellation is scoped to one execution, not to the kernel. Every `ExecuteRequest` carries an `exec_token`, and `POST /interrupt` takes an optional `{"exec_token": ...}` naming the cell to stop. Kernels are shared across flows, so this matters: without it, cancelling one flow would cancel whatever cell happened to be running. A token whose cell has already finished interrupts nothing — it never falls back to the newest cell. Core enforces the same rule on its side, refusing to send an interrupt unless that execution is the one currently holding the kernel's exec lock.

### Persistent Namespaces

Each flow gets its own Python namespace dictionary (like a Jupyter kernel). Variables defined in one execution are available in subsequent executions of the same flow. Namespaces are stored in an LRU cache (default: 20 flows) to bound memory.

---

## Artifact System

### In-Memory Store

**Location:** `kernel_runtime/kernel_runtime/artifact_store.py`

The `ArtifactStore` is a thread-safe, flow-scoped, in-memory store with optional disk persistence:

- **Flow isolation** — Artifacts are keyed by `(flow_id, name)`, preventing cross-flow conflicts
- **Lazy loading** — Disk-persisted artifacts can be loaded into memory on first access
- **LRU eviction** — Prevents unbounded memory growth for lazy-indexed artifacts
- **Per-key locks** — Lazy loading uses per-key locks to avoid blocking the global lock during I/O

### Disk Persistence

**Location:** `kernel_runtime/kernel_runtime/artifact_persistence.py`

When persistence is enabled, artifacts are written to disk using cloudpickle:

```
{persistence_path}/{flow_id}/{artifact_name}/
  ├── data.artifact     # cloudpickle-serialized object
  └── meta.json         # JSON metadata + SHA-256 checksum
```

SHA-256 checksums validate data integrity on load. Path components are sanitized to prevent directory traversal.

### Serialization

**Location:** `kernel_runtime/kernel_runtime/serialization.py`

Format is auto-detected based on object type:

| Object Type | Format | Rationale |
|-------------|--------|-----------|
| Polars / Pandas DataFrame | Parquet | Efficient columnar storage |
| scikit-learn, NumPy, SciPy, XGBoost, LightGBM, CatBoost | Joblib | Optimized for ML objects |
| Everything else | Cloudpickle | Handles closures and dynamic classes |

A pre-serialization check (`check_pickleable`) validates that objects can be serialized before committing to API calls, providing clear error messages for common issues (lambdas, local classes, open file handles).

---

## Flowfile Client API

**Location:** `kernel_runtime/kernel_runtime/flowfile_client.py`

This module provides the `flowfile` namespace available to user code. It uses `contextvars` for thread-safe execution context management.

### Path Translation

In local Docker mode, the Core API returns paths using the host filesystem, all of them in the kernel's own folder, which `FLOWFILE_HOST_SHARED_DIR` names. The client translates these to the container's `/shared` mount:

```
Host:      /Users/you/.flowfile/temp/kernel_shared/kernels/my-kernel/12/3/inputs/main_0.parquet
Container: /shared/12/3/inputs/main_0.parquet
```

In Docker-in-Docker mode, paths are identical: the kernel mounts its folders at the paths Core has them (see [Mounts](#mounts)).

### Global Artifact Flow

Publishing to the global catalog follows a three-step protocol:

1. **Prepare** — Kernel calls `POST /artifacts/prepare-upload` to get a staging path in its own folder (shared filesystem) or presigned URL (S3); a download on the shared filesystem is a copy Core places in the kernel's folder
2. **Serialize** — Object is written directly to the staging location
3. **Finalize** — Kernel calls `POST /artifacts/finalize` with checksum and size; Core moves the file to permanent storage

---

## Core-side Components

### API Routes

**Location:** `flowfile_core/flowfile_core/kernel/routes.py`

All endpoints require JWT authentication and enforce user ownership:

| Endpoint | Description |
|----------|-------------|
| `GET /kernels/` | List user's kernels |
| `POST /kernels/` | Create a kernel |
| `POST /kernels/{id}/start` | Start kernel container |
| `POST /kernels/{id}/stop` | Stop kernel container |
| `DELETE /kernels/{id}` | Delete kernel |
| `POST /kernels/{id}/execute` | Execute code |
| `POST /kernels/{id}/execute_cell` | Execute in interactive mode |
| `GET /kernels/{id}/artifacts` | List artifacts |
| `POST /kernels/{id}/clear` | Clear all artifacts |
| `GET /kernels/{id}/display_outputs` | Get display outputs |
| `GET /kernels/{id}/memory` | Get memory usage |
| `GET /kernels/docker-status` | Check Docker availability |

There is no core-side interrupt route. Cancellation is a kernel-runtime concern: the runtime container exposes `POST /interrupt` on its own port (see [Thread-based Execution](#thread-based-execution)), which Core reaches directly, not through a `/kernels/{id}/interrupt` proxy. It is always addressed to one execution's `exec_token`, so cancelling a flow never touches another flow's cell on the same kernel.

### Database Persistence

**Location:** `flowfile_core/flowfile_core/kernel/persistence.py`

Kernel configurations (id, name, packages, CPU, memory, GPU) are persisted to the SQLAlchemy database. Runtime state (container ID, port, process state) is ephemeral and reconstructed at startup by reclaiming running containers.

A kernel's container is named `flowfile-kernel-<kernel id>` and its derived image `flowfile-kernel-derived-<kernel id>:latest` (`kernel/names.py`). A kernel's id is unique within one install only, so core takes a container it finds under a kernel's name as that kernel's only when the container's `flowfile_core_instance` label is this install's; another install's container is left as it is, and a start that finds one under the name fails with a sentence that names the setting below. Two installs on one Docker daemon that hold kernels of the same id (two cores opened on one project, whose `kernels.yaml` names the ids) each set `FLOWFILE_KERNEL_NAME_PART` to a short name of their own: the container is then `flowfile-kernel-<part>-<kernel id>` and the image `flowfile-kernel-derived-<kernel id>:<part>`.

### Data Models

**Location:** `flowfile_core/flowfile_core/kernel/models.py`

Key models:

- `KernelConfig` — Input for creating a kernel
- `KernelInfo` — Full kernel state including runtime info
- `KernelState` — Enum: `STOPPED`, `STARTING`, `IDLE`, `EXECUTING`, `ERROR`
- `ExecuteRequest` / `ExecuteResult` — Code execution request and response
- `DisplayOutput` — Rendered visualization (mime_type + data)

---

## Security Model

### Authentication

| Boundary | Mechanism |
|----------|-----------|
| Frontend → Core | JWT tokens (user login) |
| Core → Kernel | The token the kernel was started with (`Authorization: Bearer`); the kernel takes no other call |
| Kernel → Core (callbacks) | The kernel's token for its current run (`X-Internal-Token`) |

**A token per kernel.** Core mints a token when it starts a kernel (`auth/jwt.py::create_kernel_token`): the kernel's owner, its id and the id of this run, with scope `kernel`, signed with core's JWT key. The kernel gets it in its environment (`FLOWFILE_KERNEL_TOKEN`) and on every `ExecuteRequest`, and signs its calls to core with it. Core checks it in one function, `auth/jwt.py::kernel_caller`, and answers the call as the kernel's owner, without the admin flag. The token is refused when the owner is disabled or gone. It is no sign-in: routes that take only a person's JWT refuse it. A kernel acts for its owner only: a log line it posts (`POST /raw_logs`) to a flow another user has open is answered 404. When core cannot mint a token for a kernel, the kernel does not start.

**When a token begins and ends.** The token belongs to a run, and a run begins with a container: core mints the token, starts the container with it, and records the run (`kernels.token_id`) once the container exists. A start that creates a container, or starts a stopped one again, begins a run, which ends the token of the run before it. A start that finds the container already running keeps the run the kernel is in. That is what a second core process does with a kernel another one started (a scheduled run beside the designer), and a cell of the other process may be running in it. Core puts the token on a request once the cell holds the kernel, so a cell that waited behind another carries the token of the run it executes in.

The token ends when the kernel is stopped, when core shuts down a kernel it started, when a start fails and removes its container, when a cell finds the container dead (out of memory, stopped or removed), and when core starts and the kernel has no running container. The last two end only the run they saw, never one another core process began since.

**Calls to a kernel.** A kernel started with a token takes a call only when it carries that token (`kernel_runtime/main.py::_only_core`, 401 otherwise); `/health` stays open for the container's own health check. Core signs every call it makes (`KernelManager._call_headers`) with the token the container was started with, read from the container once, so a container another core process started is called the same way. A kernel started without a token, by a core from before a token per kernel, takes every call as before; so does a kernel image before 0.7.1, which checks nothing.

The internal token (`FLOWFILE_INTERNAL_TOKEN`) stays between core and the worker; a kernel is not given it.

**Polars Code kernels.** `kernel_caller` refuses the token of a Polars Code kernel on every route (403), `/raw_logs` included, because the code in it may be another person's than the kernel's owner (see [Mounts](#mounts)). Such a kernel needs nothing from core: a step's inputs and outputs are files in its own folder, and what the code prints reaches the flow log when the step ends.

The kernel sends its token in `X-Internal-Token`, the header a kernel has always signed with, so a server that replaces core's auth dependencies and passes `X-Internal-Token` callers on to core (`auth/jwt.py::internal_token_valid` answers true for the internal token and for a kernel's token; `shared_token_valid` only for the internal token) needs no change.

**Older kernel images.** A kernel image before 0.7.1 reads its token from `ExecuteRequest.internal_token` and sends it the same way; core fills that field with the kernel's token, so such an image keeps working. A call signed with the internal token itself is taken on a desktop (`FLOWFILE_MODE` `electron` or `package`) and refused on a multi-user server (`docker`, `server`): `auth/jwt.py::legacy_kernel_auth_allowed`.

### Sandboxing

- **Process isolation** — Each kernel runs in its own Docker container
- **Resource limits** — Memory (`mem_limit`) and CPU (`nano_cpus`) are enforced by Docker
- **Filesystem isolation** — A kernel mounts its own folder of the shared folder, its owner's files and the catalog tables folder, or on a multi-user server, read-only in its place, a folder holding only the tables Core showed it (with Core in a container, also `uploads`, `outputs` and its owner's workspace), and no other host folder, see [Mounts](#mounts) and [Catalog tables on a multi-user server](#catalog-tables-on-a-multi-user-server); a notebook kernel reads files, catalog tables, flow files and custom node sources through core
- **User ownership** — Each kernel is owned by the user who created it; other users cannot access it. On a multi-user server a flow step runs only on a kernel of the person the run acts as (`kernel/execution.py::require_own_kernel`, called first by `_execute_on_kernel`): a step that names another person's kernel is refused before anything is written, since core answers a kernel's token as its owner, and a kernel this Core process does not know is not found

### Trust Boundaries

Artifact serialization uses pickle/cloudpickle. This is acceptable because:

- Artifacts are only written by user code running inside the kernel
- Users already have arbitrary code execution privileges
- No untrusted external data flows into the artifact store

---

## Docker Setup

### Building the Kernel Image

The resolver looks for `flowfile-kernel-{base,ml,lite,notebook}:local` when the pinned registry tag isn't present locally, so tag your local build to match the flavour you want to run (`make notebook_kernel_dev` does so for the notebook image):

```bash
# Via docker compose (builds the base flavour as flowfile-kernel-base:local)
docker compose --profile kernel build flowfile-kernel

# Or directly — tag the flavour explicitly
docker build -t flowfile-kernel-base:local -f kernel_runtime/Dockerfile kernel_runtime/
```

A bare `docker build -t flowfile-kernel …` produces a tag the app will not pick up.

The image is based on `python:3.12-slim` and includes:

- **Data stack:** Polars, PyArrow, NumPy
- **ML stack:** scikit-learn, Joblib
- **Serialization:** cloudpickle
- **Server:** FastAPI + Uvicorn

### Docker Compose Integration

The `docker-compose.yml` includes a build-only service per kernel flavour (`flowfile-kernel`, `flowfile-kernel-ml`, `flowfile-kernel-lite`). The base flavour:

```yaml
flowfile-kernel:
  build:
    context: kernel_runtime
    dockerfile: Dockerfile
  image: flowfile-kernel-base:local
  entrypoint: ["true"]
  restart: "no"
  profiles:
    - kernel
```

These services are not started by `docker compose up` — the `kernel` profile only builds the images (the `entrypoint: ["true"]` exits immediately). The Core service creates kernel containers dynamically via the Docker API, using the `flowfile-kernel-{base,ml,lite}:local` tags.

!!! warning "Docker Socket"
    The Core service requires access to the Docker socket (`/var/run/docker.sock`) to manage kernel containers. In production, consider using a Docker socket proxy (e.g., `tecnativa/docker-socket-proxy`) to restrict API access.

### Network Configuration

The Docker network uses a fixed name (`flowfile-network`) so that dynamically created kernel containers can join it:

```yaml
networks:
  flowfile-network:
    driver: bridge
    name: flowfile-network
```

---

## Testing

### Unit Tests

```bash
# Kernel runtime unit tests
pip install -e "kernel_runtime/[test]"
python -m pytest kernel_runtime/tests -v
```

### Integration Tests (Docker Required)

```bash
# Build the base kernel image first (tag must match the resolver's flavour tag)
docker build -t flowfile-kernel-base:local -f kernel_runtime/Dockerfile kernel_runtime/

# Run kernel integration tests
poetry run pytest flowfile_core/tests -m kernel -v
```

The `kernel` pytest marker identifies tests that require Docker. These tests are skipped in environments without Docker and run in a separate CI job.

---

## Related Documentation

- [Kernel Execution](../users/visual-editor/kernels.md) — User guide for writing kernel code
- [Architecture](architecture.md) — Overall Flowfile architecture
- [Docker Deployment](../users/deployment/docker.md) — Docker compose reference
