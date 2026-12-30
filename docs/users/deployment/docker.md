# Docker Reference

Run Flowfile as a multi-user stack with Docker. This is the deployment for teams and servers: authentication, encrypted secrets, a shared catalog, and (optionally) Docker-spawned kernels for Python-script nodes. This page covers quick start, configuration, security, kernels, and operations.

Two Docker paths exist, for different jobs:

- **Evaluating or developing** — this repo's bundled `docker-compose.yml`, which **builds the images from source** on first `up`. That's what the quick start below uses.
- **Deploying on a real server** — the [**flowfile-hosting kit**](https://github.com/Edwardvaneechoud/flowfile-hosting), a separate repository that runs the **published Docker Hub images** pinned to a version (`image: edwardvaneechoud/flowfile-core:${FLOWFILE_VERSION}`) and handles what this repo's compose does not: HTTPS ingress (Caddy with Let's Encrypt, a Cloudflare Tunnel for no-open-ports setups, or plain LAN), a guided installer (`./install.sh`, or `make init`) that generates secrets and verifies DNS, and day-two targets for `update`, `backup`, `restore`, and `health`. If the instance will have users other than you, start there.

## Quick Start

```bash
git clone https://github.com/edwardvaneechoud/Flowfile.git
cd Flowfile
docker compose up -d
```

Access at `http://localhost:8080`. On first run the setup wizard guides you through master-key configuration.

![Setup Wizard](../../assets/images/guides/docker-deployment/setup_wizard.png)

### First-run master key

The bundled compose leaves `FLOWFILE_MASTER_KEY` empty, so the setup screen prompts you to configure it:

1. Open `http://localhost:8080`.
2. Click **Generate Master Key** and copy the key.
3. Add it to your `.env`: `FLOWFILE_MASTER_KEY=<your-key>`.
4. Restart: `docker compose restart`.
5. Log in with the admin credentials (default `admin` / `changeme`; `FLOWFILE_ADMIN_USER` and `FLOWFILE_ADMIN_PASSWORD` set them).

For an automated deployment, generate the key ahead of time and set it before the first boot:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

!!! warning "Losing the master key loses your secrets"
    The master key encrypts every stored secret. If you change or lose it, existing encrypted secrets become unreadable. Back up `.env` securely and never commit it to version control.

## Docker Images

| Image | Description |
|-------|-------------|
| `edwardvaneechoud/flowfile-frontend` | Web UI |
| `edwardvaneechoud/flowfile-core` | API server |
| `edwardvaneechoud/flowfile-worker` | Compute worker (heavy work runs in spawned subprocesses) |
| `edwardvaneechoud/flowfile-kernel-base` | Python-script kernel (base) |
| `edwardvaneechoud/flowfile-kernel-ml` | Python-script kernel with sklearn / xgboost / lightgbm / statsmodels |
| `edwardvaneechoud/flowfile-kernel-lite` | Slimmed Python-script kernel for constrained hosts |
| `edwardvaneechoud/flowfile-kernel-notebook` | The lite kernel with that release's `flowfile` installed; runs the canvas notebook |

The application images (`flowfile-frontend`, `flowfile-core`, `flowfile-worker`) and the notebook kernel image share the project version and are published once per release: each `v*` tag pushes `:<version>`, and stable releases also move `:latest` (prerelease tags with a `-` suffix, e.g. `-rc.1`, don't). The other kernel images carry their own version so the kernel runtime can evolve independently of the rest of the application; they are published only when that version is new, and the tag core pulls by default is set in `flowfile_core/flowfile_core/kernel/images.py` (`_KERNEL_IMAGE_*_DEFAULT`).

## docker-compose.yml

The compose file bundled at the repo root is the source of truth. A trimmed version showing the load-bearing settings:

```yaml
services:
  flowfile-frontend:
    image: edwardvaneechoud/flowfile-frontend:latest
    ports:
      - "8080:8080"
    networks:
      - flowfile-network
    depends_on:
      - flowfile-core
      - flowfile-worker

  flowfile-core:
    image: edwardvaneechoud/flowfile-core:latest
    ports:
      - "63578:63578"
    shm_size: '2gb'
    environment:
      - FLOWFILE_MODE=docker
      - FLOWFILE_ADMIN_USER=${FLOWFILE_ADMIN_USER:-admin}
      - FLOWFILE_ADMIN_PASSWORD=${FLOWFILE_ADMIN_PASSWORD:-changeme}
      - JWT_SECRET_KEY=${JWT_SECRET_KEY:-flowfile-dev-secret-change-in-production}
      # Shared secret between core, the worker and the kernels (must match all of them)
      - FLOWFILE_INTERNAL_TOKEN=${FLOWFILE_INTERNAL_TOKEN:-flowfile-dev-internal-token-change-in-production}
      - FLOWFILE_MASTER_KEY=${FLOWFILE_MASTER_KEY:-}
      - FLOWFILE_SCHEDULER_ENABLED=true
      - FLOWFILE_ENABLE_PROJECTS=${FLOWFILE_ENABLE_PROJECTS:-true}
      # Core reaches the worker over its versioned /v1 routes (on by default)
      - FLOWFILE_COMPUTE_PROTOCOL=${FLOWFILE_COMPUTE_PROTOCOL:-1}
      # The backend flows run on when they name none; empty means the worker below, except for scheduled runs (see below)
      - FLOWFILE_COMPUTE_BACKEND=${FLOWFILE_COMPUTE_BACKEND:-}
      - WORKER_HOST=flowfile-worker
      - FLOWFILE_STORAGE_DIR=/app/internal_storage
      - FLOWFILE_USER_DATA_DIR=/app/user_data
    volumes:
      # Docker socket lets core create kernel containers on the host.
      - /var/run/docker.sock:/var/run/docker.sock
      - ./flowfile_data:/app/user_data
      - flowfile-internal-storage:/app/internal_storage
      - ./saved_flows:/app/flowfile_core/saved_flows
    networks:
      - flowfile-network

  flowfile-worker:
    image: edwardvaneechoud/flowfile-worker:latest
    ports:
      - "63579:63579"
    shm_size: '2gb'
    environment:
      - FLOWFILE_MODE=docker
      - CORE_HOST=flowfile-core
      # Must match flowfile-core: the worker refuses a request without it
      - FLOWFILE_INTERNAL_TOKEN=${FLOWFILE_INTERNAL_TOKEN:-flowfile-dev-internal-token-change-in-production}
      - FLOWFILE_MASTER_KEY=${FLOWFILE_MASTER_KEY:-}
      - FLOWFILE_STORAGE_DIR=/app/internal_storage
      - FLOWFILE_USER_DATA_DIR=/app/user_data
      # Shares core's data volumes, so it declares local files among the schemes it reads and writes
      - FLOWFILE_WORKER_LOCAL_FILES=1
    volumes:
      - ./flowfile_data:/app/user_data
      - flowfile-internal-storage:/app/internal_storage
    networks:
      - flowfile-network

networks:
  flowfile-network:
    driver: bridge
    name: flowfile-network

volumes:
  flowfile-internal-storage:
    driver: local
```

The worker can also run on a host of its own; [Remote workers](remote-worker.md) covers what it and core then need.

A flow you run in the designer computes on the worker container. A scheduled run, and a run started from the catalog, do not by default: core starts each as a process of its own (`flowfile run flow`), which computes on a worker embedded in it, inside the core container and with that container's memory and CPU, while the worker container serves nothing for it, except a **Google Analytics** read, which always runs on the worker. So the core container needs the memory the largest scheduled flow uses. To run them on the worker container instead, set `FLOWFILE_COMPUTE_BACKEND=worker` in core's environment (the bundled compose passes it through; a `worker:<name>` id added on the Backends page works too): every scheduled run then computes there, in a child process with the worker's task time limit and **Cancel**. A flow whose **Execution location** names a configured worker runs on that worker whatever the variable says.

## Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `FLOWFILE_MODE` | Set to `docker` for multi-user auth | `docker` |
| `FLOWFILE_ADMIN_USER` | Admin username | `admin` |
| `FLOWFILE_ADMIN_PASSWORD` | Admin password | `changeme` |
| `JWT_SECRET_KEY` | Token signing secret. Required in Docker mode. | Insecure dev fallback in compose |
| `FLOWFILE_INTERNAL_TOKEN` | Shared secret that core and the worker sign their calls to each other with; set the same value on core and the worker. Required in Docker mode. A kernel signs with a token of its own, which core mints when it starts the kernel. | Insecure dev fallback in compose |
| `FLOWFILE_MASTER_KEY` | Encryption key for secrets | Empty (setup wizard prompts) |
| `FLOWFILE_SCHEDULER_ENABLED` | Auto-start the flow scheduler | `true` in the bundled compose (the code default when the var is entirely unset is off) |
| `FLOWFILE_ENABLE_PROJECTS` | Enable git project tracking (admin-only in Docker; the `/project` router 404s when off). Accepts `true`/`1`/`yes`/`on`. | `true` in the bundled compose |
| `FLOWFILE_STORAGE_DIR` | Internal storage path | `/app/internal_storage` |
| `FLOWFILE_USER_DATA_DIR` | User data path | `/app/user_data` |
| `WORKER_HOST` | Worker hostname | `flowfile-worker` |
| `CORE_HOST` | Core hostname | `flowfile-core` |
| `FLOWFILE_KERNEL_IMAGE` | Override the base kernel image for Python-script nodes | Registry default (unset ⇒ the tag in `kernel/images.py`) |
| `FLOWFILE_POLARS_CODE_KERNEL_CPU` | CPU cores of the kernel Flowfile creates for each person's Polars code ([where it runs](where-flows-run.md)). Read when the kernel is created; a kernel that already exists keeps its size. | `2` |
| `FLOWFILE_POLARS_CODE_KERNEL_MEMORY_GB` | Memory in GB of that kernel, read at the same moment. | `4` |
| `FLOWFILE_TELEMETRY` | Disables usage telemetry for the whole deployment when set to `0`/`false`/`no`/`off`. Other values have no effect; users still have to opt in. | `0` in the bundled compose |
| `FLOWFILE_TELEMETRY_ENDPOINT` | Send telemetry to a different collector URL. Unset or empty means the default `https://events.flowfile.app/events`. Blanking it does not disable telemetry. | Empty in the bundled compose ⇒ the built-in collector |
| `FEATURE_FLAG_AI` | Master switch for every AI feature. Anything but `true`/`1`/`yes`/`on` turns it off, and every `/ai` route answers 503. An administrator can also flip it while core runs (`POST /system/feature_flags/ai`). | On. The bundled compose does not pass it; add it to core's `environment` to change it |
| `FLOWFILE_AI_SEND_DATA` | `0`/`false`/`no`/`off` stops every AI feature sending data values (sample rows, statistics, values typed into node settings, a run's error text) to any model, the on-device one included, for every user. With it on, a person's own **Send data values** switch decides for every model but the on-device one, which always gets values. Names and types still go, and so do the facts people approved in a semantic model. | `true` in the bundled compose |

### Git project tracking

When `FLOWFILE_ENABLE_PROJECTS` is on, Flowfile can mirror your flows, connections and schedules into a versioned, secret-free git folder. In Docker it is **administrator-only**, and each user's projects are confined to their own `/app/user_data/projects/<owner_id>` area, so tenants stay isolated. Turn it off with `FLOWFILE_ENABLE_PROJECTS=false`.

### Anonymous usage telemetry

Flowfile's opt-in usage telemetry is hard-off in the bundled compose: it ships `FLOWFILE_TELEMETRY=0`, which disables everything before any consent prompt, file read, or send. To allow it, set `FLOWFILE_TELEMETRY=1` in your `.env` and have an administrator turn it on in the UI — no endpoint configuration is needed, because events go to the Flowfile project's collector at `events.flowfile.app` by default. To keep them in-house instead, set `FLOWFILE_TELEMETRY_ENDPOINT` to your own collector URL; note that the bundled compose passes that variable through as an empty value, which falls back to the built-in default, so leaving it blank is not a way to switch telemetry off. Consent here is not a per-user choice: it is one deployment-wide setting an administrator grants on behalf of every user of that server, so other users never see the consent dialog and view the state read-only under **Settings → Preferences → Privacy**. [Privacy & Telemetry](../telemetry.md) documents every event and field that can be sent.

### AI on a server

In Docker the AI features run as on the desktop, with the providers each user sets up. The differences: the assistant answers a question about data as chat, not from the data; What's in this table?, Paste SQL or Python, Explain and fix and History are not available; no record of AI requests is written, so results carry no Right / Not right; and only an administrator sets a provider's address or installs, starts and stops the on-device model. [What is sent, and what is kept](../../ai/index.md#on-a-server-with-several-users) has the details.

## .env Example

```bash
FLOWFILE_ADMIN_USER=admin
FLOWFILE_ADMIN_PASSWORD=YourSecurePassword123!
JWT_SECRET_KEY=generate-with-openssl-rand-hex-32
FLOWFILE_INTERNAL_TOKEN=generate-with-openssl-rand-hex-32
FLOWFILE_MASTER_KEY=generated-from-setup-wizard
```

## Volumes

| Path | Purpose |
|------|---------|
| `./flowfile_data` | User data (uploads, files) |
| `./saved_flows` | Flow definitions |
| `flowfile-internal-storage` | Internal application data (catalog DB, logs) |

## Commands

```bash
docker compose up -d      # Start
docker compose down       # Stop
git pull && docker compose up -d --build  # Update
docker compose logs -f    # View logs
docker compose restart    # Restart after an .env change
```

## Health Checks

Core exposes a setup/health probe; the worker and frontend have no `/health` route — check them via their port or logs.

| Service | Endpoint |
|---------|----------|
| Core | `http://localhost:63578/health/status` |
| Frontend | `http://localhost:8080` |

## Security Architecture

The master key, JWT secret, and internal token are set via the env vars above. Two more components live in the database rather than the environment:

| Component | Purpose | Configuration |
|-----------|---------|---------------|
| **User Secrets** | API keys, passwords, tokens | Encrypted in the database |
| **User Password** | Authenticates users | Hashed in the database |

How they work together:

1. A user logs in with username/password.
2. The server issues a JWT (signed with `JWT_SECRET_KEY`).
3. The user creates a secret (e.g. `my_api_key = sk-xxx`).
4. The value is encrypted with a per-user key derived from the master key before storage.
5. At runtime, secrets are decrypted for use inside flow execution — never returned to the API.

### Cloud storage access { #cloud-storage-access }

Cloud Storage Reader and Writer nodes cannot fall back to the server's own cloud credentials or reach its local disk. Each node must select a saved [cloud connection](../visual-editor/tutorials/cloud-connections.md) and a path starting with `s3://`, `az://`, `abfss://` or `gs://`:

- **No connection** is disabled in the node settings, for administrators too. A flow saved with it, including one run on a schedule or from the CLI, fails with *Select a cloud storage connection; server credentials are not available in multi-user mode.*
- A local path such as `/data/out` fails with *Cloud storage path '/data/out' is a local path, which this server does not allow…* An empty or relative path fails in every mode, before anything is read or written.

Four connection authentication methods store no credentials of their own and also authenticate as the server: `aws-cli` (**AWS CLI**), `iam_role` (**IAM Role**, assumed with the server's credentials), `managed_identity` (**Managed Identity**) and `env_vars` (**Application Default Credentials**). Only an administrator can own a connection that uses one of them:

- A user who is not an administrator cannot create a connection with one of these methods, switch a connection to one, or edit one shared with them. The save fails with, for example, *The aws-cli method authenticates with this server's own credentials, which only an administrator's cloud connections may do in multi-user mode. Use an access key, SAS token, service principal or service account instead.*
- A connection of this kind that an administrator owns keeps working, including for members of the groups it is [shared](sharing.md#connections-and-the-credential-re-entry-rule) with.
- A connection of this kind owned by anyone else, such as one saved before an upgrade, is refused wherever it is used: node runs, the storage browser, the Delta table checks and catalog storage.

The storage browser and the Delta table checks in the node settings refuse **No connection** the same way. The desktop app and the pip-installed package keep all of these options.

### Production checklist

- [ ] Replace the compose's insecure dev fallbacks for `JWT_SECRET_KEY` and `FLOWFILE_INTERNAL_TOKEN` (both are literals published in `docker-compose.yml`, and both are effectively required in Docker mode) — generate each with `openssl rand -hex 32`
- [ ] Generate a unique `FLOWFILE_MASTER_KEY`
- [ ] Set a strong `FLOWFILE_ADMIN_PASSWORD`
- [ ] Never commit `.env` to version control
- [ ] Back up `.env` securely (losing the master key = losing all encrypted secrets)
- [ ] Terminate TLS with a reverse proxy (nginx / traefik / Caddy)
- [ ] Restrict access to the Docker socket mount (consider a socket proxy)

!!! info "Storage backend"
    The catalog defaults to SQLite in the `flowfile-internal-storage` volume. Set `FLOWFILE_DB_PATH=/app/internal_storage/database/flowfile_catalog.db` to choose a different SQLite file, or set `FLOWFILE_DATABASE_URL=postgresql+psycopg2://flowfile:password@postgres:5432/flowfile` to use PostgreSQL 16. `FLOWFILE_DATABASE_URL` takes precedence over `FLOWFILE_DB_PATH`. Full SQLAlchemy URLs also work in `FLOWFILE_DB_PATH` for compatibility.

    Pass the variable into the core container's `environment` section (and any standalone scheduler); putting it in `.env` alone does not pass it through Docker Compose. Create the PostgreSQL database and user first, with permission to create and alter its catalog tables. Flowfile applies Alembic migrations and seeds the configured admin on startup. URL-encode special characters in credentials.

    Built-in database snapshots are available only for SQLite. For PostgreSQL, use server backup tools such as `pg_dump` and restore through PostgreSQL. Keep the internal-storage and user-data volumes durable as well: flow files and catalog table data still live outside the metadata database.

## Group-Based Sharing

In Docker (multi-user) mode Flowfile supports sharing resources — secrets, connections, catalog namespaces, tables, and flows — with **user groups** at `use` or `manage` level. The catalog is **private-by-default** in Docker mode: each user sees only what they own, what's shared with a group they belong to, and the seeded public system namespaces. This feature is dormant in the desktop/Electron app.

Sharing is **authorization-only**: granting a group access never copies or re-encrypts a credential. Secrets stay owner-keyed (`$ffsec$1$<owner_id>$…`), so a shared secret decrypts unchanged in both core and the worker.

For the full model — creating groups, the `use`/`manage` levels, how shared secrets and connections resolve, the catalog private-by-default upgrade, and operator notes — see **[Users, Groups & Sharing](sharing.md)**.

## Python Script (Kernel) Nodes

Python-script nodes run inside short-lived kernel containers spawned by `flowfile-core` via the host Docker socket. To enable them, mount the Docker socket into `flowfile-core` (the bundled compose already does). Creating or starting a kernel pulls its image when it is missing, so this step is optional; pull ahead of time on an air-gapped or slow host.

### 1. Pull the kernel image (optional)

Kernel images are versioned independently of the app; the default tag lives in `flowfile_core/flowfile_core/kernel/images.py`. Pull the matching tag:

```bash
docker pull edwardvaneechoud/flowfile-kernel-base:<tag>
# Or, for ML workloads (sklearn, xgboost, lightgbm, statsmodels pre-baked):
docker pull edwardvaneechoud/flowfile-kernel-ml:<tag>
```

### 2. Mount the Docker socket and set the image

On the `flowfile-core` service:

```yaml
flowfile-core:
  # ... existing config ...
  environment:
    # ... existing env vars ...
    - FLOWFILE_KERNEL_IMAGE=${FLOWFILE_KERNEL_IMAGE:-}
  volumes:
    - /var/run/docker.sock:/var/run/docker.sock
    # ... existing volumes ...
```

Leave `FLOWFILE_KERNEL_IMAGE` empty to use the registry default, or set it to point at a local or alternative image. Kernels default to 4 GB of memory.

### What a kernel mounts

A kernel mounts these folders, at the paths `flowfile-core` has them:

- its own folder of the kernels' shared folder, `/app/internal_storage/temp/kernel_shared/kernels/<kernel id>`: its node inputs and outputs, its persisted artifacts and the files core hands it;
- its owner's files, `temp/kernel_shared/owners/<user id>`, at `user_files` in that folder: what `flowfile_ctx.get_shared_location()` writes, shared by that person's kernels only;
- of the user data folder, `/app/user_data`: the `uploads` and `outputs` folders and its owner's own workspace (`workspaces/<user id>`);
- read-only at `/app/user_data/catalog_tables`, the path of the catalog's tables, a folder of its own that holds only the tables its owner may use ([Catalog tables in a kernel](#catalog-tables-in-a-kernel)).

It mounts nothing else of either volume, so one person's kernel cannot read another person's kernel folder or files. A file elsewhere in user data is read with a Read node.

!!! warning "A named volume needs Docker 26.0"
    Mounting one folder of a named volume needs Docker Engine 26.0 or newer. On an older Docker, with internal storage or user data on a named volume as in the bundled compose, a kernel does not start and its error says so. Upgrade Docker, or bind-mount core's internal storage and user data from host folders, which works on any Docker.

!!! note "Upgrading from a release with one shared kernel folder"
    A kernel's persisted artifacts move into its own folder the first time it starts. Files written with `get_shared_location()` stay in `temp/kernel_shared/user_files`, which no kernel mounts any more: an administrator moves each person's files into `temp/kernel_shared/owners/<user id>`.

### Catalog tables in a kernel

A kernel does not mount the catalog's tables folder. When kernel code asks for a table (`flowfile_ctx.read_catalog_table`, `TableRef.read()`) and the kernel's owner may use it, `flowfile-core` puts the table's files into the kernel's folder of tables as hard links, at the place the table has in `catalog_tables`, so the kernel reads it at the path the catalog answers. A read stays lazy and reads an earlier version with `delta_version`, as on a desktop, and through hard links it copies no data. A table leaves the folder when the kernel starts again, when the table is deleted, and when a share, a group membership, a group or the owner's account is removed or disabled.

The folders are in `kernel_tables`, one per kernel, beside `catalog_tables` in the user data folder (`./flowfile_data/kernel_tables` with the bundled compose). Like `catalog_tables`, it is one of Flowfile's own folders: it is not part of the workspace's **Shared** folder and a Read node does not read it. When `catalog_tables` is a mount of its own, `kernel_tables` is in the kernels' shared folder of internal storage instead, and the files are copied there, as a hard link cannot cross filesystems.

A kernel writes a table through `flowfile-core`: `flowfile_ctx.write_catalog_table` hands core the frame as a Parquet file in the kernel's own folder, core checks that the owner may write the table, and the worker writes it as a Write to Catalog node would. See [The flowfile_ctx API](../visual-editor/kernel-api.md#catalog-tables).

!!! note "Kernel image 0.7.2"
    Writing a catalog table from a kernel on a server needs kernel image 0.7.2 or newer. A kernel on an older image reads the tables it names and cannot write one, as the folder it sees is read-only; starting the kernel again runs it on the image this release pins. A custom image built on an older Flowfile kernel image needs rebuilding on 0.7.2.

### Adding extra packages

When you create a kernel from the UI, packages listed in the **Extra Python packages** field are baked into a per-kernel Docker image at creation time (a `FROM <flavour> + RUN pip install` layer pinned against the flavour's constraints file). Subsequent kernel starts reuse that image and boot quickly. The derived image is removed when you delete the kernel.

---

## Workspace

*Docker and server mode only.*

Each person on the server has a folder of their own, beside a **Shared** folder everyone uses. Open **Settings → Workspace** in the side menu to browse both.

- Open folders, make a **New folder**, **Upload** files of any type (or drop them on the page) and **Download** a file.
- An upload whose name a file in the folder already has asks first: **Replace** it, or **Keep both**.
- **Delete** a file, or a folder with what is in it. The top folders themselves cannot be deleted, also where one is a link to another disk.
- The flows folder is Flowfile's own: it is shown in **Shared**, and nothing is uploaded into it or deleted from it there.
- Double-click a flow file, or select it and click **Open in designer**, to open it in the designer.

Files uploaded before this page existed are in the `uploads` folder inside **Shared**. A single upload is at most **500 MB**.

## Troubleshooting

**Setup wizard keeps appearing.** The master key is not configured. Add `FLOWFILE_MASTER_KEY` to your `.env` and restart.

**Invalid master key format.** The master key must be a valid Fernet key. Generate a new one with `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`. Changing the key makes existing encrypted secrets unreadable.

**Container fails to start.** Check the logs: `docker compose logs flowfile-core` / `docker compose logs flowfile-worker`.
