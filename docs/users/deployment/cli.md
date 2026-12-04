# Headless runs and the CLI

This page is for anyone driving Flowfile from a terminal — launching the app, running a saved flow without opening the UI, loading sample data, or scripting project version control. It documents every `flowfile` command and its flags, and walks through a real headless run of the bundled sales pipeline.

Installing Flowfile with `pip install flowfile` puts a `flowfile` command on your path. Run it with no arguments to print the version and a usage summary.

## Command overview

| Command | What it does |
|---|---|
| `flowfile run ui` | Start the web UI with the bundled services (the default way to use Flowfile). |
| `flowfile run flow <path>` | Run a saved flow headlessly and exit. |
| `flowfile run core` | Start only the core API service. |
| `flowfile run worker` | Start only the compute worker service. |
| `flowfile samples list/load/remove` | Load sample data into the catalog: the retail starter set or TPC-H at any scale factor. |
| `flowfile seed-demo` / `remove-demo` | Load or remove the retail sample dataset (shorthand for `samples load/remove retail`). |
| `flowfile project init/open/save/plan/apply` | Git version control for your work (see [Projects](../projects.md)). |

## Start the app

```bash
flowfile run ui
```

This starts the core API with the worker embedded in the same process, its jobs running in a pool of child processes, and opens the web UI in your browser at `http://127.0.0.1:63578/ui`.

Flags:

- `--no-browser` — start the services but don't open a browser tab.
- `--host` and `--port` — where the UI is served, `127.0.0.1` and `63578` by default. A host other machines reach needs `FLOWFILE_MODE=docker` (below).
- A server whose configuration names a server extension (`FLOWFILE_SERVER_EXTENSION`, [Compute protocol](../../for-developers/compute-protocol.md)) also takes that extension's flags; without it `flowfile run` refuses them as any unknown flag.

!!! warning "Other machines reach the UI only in docker mode"
    By default `run ui` binds `127.0.0.1`, which only this machine reaches, and in the default mode it refuses any other host: there everyone who reaches the UI works as this machine's user without signing in. To serve other machines, set `FLOWFILE_MODE=docker` with `JWT_SECRET_KEY`, `FLOWFILE_INTERNAL_TOKEN`, `FLOWFILE_MASTER_KEY`, `FLOWFILE_ADMIN_USER` and `FLOWFILE_ADMIN_PASSWORD`, then `flowfile run ui --host 0.0.0.0`: everyone signs in with a password, the admin with that one, who adds the other users. Or use the [Docker deployment](docker.md).

### Behind a reverse proxy under a sub-path

A reverse proxy can serve the UI under a sub-path: to serve it at `https://tools.example.com/flowfile/ui`, set `FLOWFILE_BASE_PATH` to `/flowfile`. A proxy other machines reach serves the UI to them, so it needs the docker mode the box above describes, with its variables set:

```bash
FLOWFILE_MODE=docker FLOWFILE_BASE_PATH=/flowfile flowfile run ui --no-browser
```

The server writes the sub-path into the UI's page, and the page sends its calls to `/flowfile/api/`. A request may arrive with the sub-path or with the proxy having removed it; both work. Without the variable nothing changes.

The value is a path made only of letters, digits and `. _ ~ - /`, with no `//` and no `.` or `..` segment. Its first segment, or the segment after a leading `/api`, must not be one of the server's own addresses, such as `ui`, `assets` or `catalog`; `/api` on its own is refused for the same reason, because the server has addresses that begin with `/api`. Any other value stops the server before it starts, with a message that names the variable.

An nginx example that passes the sub-path on:

```nginx
location /flowfile/ {
    proxy_pass http://127.0.0.1:63578;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_http_version 1.1;
    proxy_buffering off;
    proxy_read_timeout 300s;
    client_max_body_size 500M;
}
```

Open `https://tools.example.com/flowfile/ui/`. `proxy_buffering off` lets run logs stream as they are written, the timeout keeps a long request open, and the body size lets large files upload.

Servers under sub-paths of one host share the browser's storage, and the UI keeps their sign-ins apart by name only, so run under one host only servers you trust alike.

## Run a flow headlessly

```bash
flowfile run flow <path-to-flow-file>
```

Runs a saved flow to completion and exits with code `0` on success or `1` on failure. This is the command to use in cron jobs, CI, or any non-interactive context.

Accepted file formats are `.yaml`, `.yml`, and `.json`. (The legacy `.flowfile` pickle format is open-only in the app and is not accepted here.)

What a headless run does:

- **Runs on its own worker by default.** The flow computes on a worker embedded in the command's own process, so no worker service needs to be running, unless `--backend <id>`, the flow's saved **Execution location**, when it is a backend id such as `worker:<name>`, or `FLOWFILE_COMPUTE_BACKEND` in the command's environment names a backend; the run then uses that backend, and fails if it cannot be reached. A flow saved as **Auto** runs on the embedded worker unless the variable is set.
- **Runs each job in a child process.** A job that runs out of memory fails its node, not the run, and stopping the command stops its child processes too. Every job has the worker's task time limit: one that runs longer than `FLOWFILE_WORKER_TASK_TIMEOUT` seconds (3600 by default) is stopped and fails its node. Set the variable higher, or to `0` for no limit, in the command's environment. [Where flows run](where-flows-run.md#which-process-computes) has what a child process costs.
- **Skips UI-only nodes.** `explore_data` nodes are dropped before the run (they require the interactive UI); the command reports how many it skipped.
- **Prints progress.** It shows the flow name, node count, the node tree, and a per-node error summary if anything fails. The log lines the embedded worker writes for each node go to standard error, which a scheduled run writes to its run log.

Flags:

- `--param KEY=VALUE` — override a flow parameter. Repeat the flag for several overrides. An override that names a parameter the flow doesn't have is added as a new one.
- `--run-id N` — report the run's result back to a pre-created run record (used by the scheduler). You normally don't set this by hand.
- `--backend ID` — the compute backend the run uses: `local` (the worker embedded in the command's process), `worker` or `worker:<name>`. It takes precedence over the backend id saved in the flow, which takes precedence over `FLOWFILE_COMPUTE_BACKEND`; with none of the three, the run uses `local`.

```bash
# Override two parameters
flowfile run flow pipeline.yaml --param input_dir=/data --param threshold=100
```

## Worked example: run the sales pipeline

The sales pipeline that ships with Flowfile is a runnable artifact you can execute headlessly.

Download [`sales_pipeline.yaml`](../../assets/flows/sales_pipeline.yaml) and run it:

```bash
flowfile run flow sales_pipeline.yaml
```

The downloaded flow reads the sample CSV from its public GitHub URL, so it runs as-is with an internet connection — expect a five-city income summary and exit code `0`. To run fully offline, edit the read node's path to a local copy of [`supermarket_sales.csv`](https://raw.githubusercontent.com/edwardvaneechoud/flowfile/main/data/templates/supermarket_sales.csv), or create the flow from the in-app template browser (which provisions the data locally) and save it to a file.

## Run individual services

For advanced or split deployments you can start each service on its own. These accept `--host` and `--port`:

```bash
flowfile run core                       # core API, default 127.0.0.1:63578
flowfile run core --host 0.0.0.0 --port 63578
flowfile run worker                     # compute worker, default 127.0.0.1:63579
```

When you run the UI the two are combined into one process: `run ui` puts it in single-file mode, where flows compute on the worker embedded in core. That mode is `run ui`'s own; `FLOWFILE_SINGLE_FILE_MODE` set by hand for `run core` makes core compute on an embedded worker but serve none of the worker's routes. When you run `core` and `worker` separately, core reaches the worker at `WORKER_HOST:FLOWFILE_WORKER_PORT`.

## The PyInstaller / packaged path

The desktop app and packaged builds run a saved flow through the core module directly rather than the `flowfile` wrapper:

```bash
python -m flowfile_core.main --run-flow <path> --run-id <N> [--backend <id>]
```

This computes on the worker embedded in its own process unless `--backend`, the flow's saved backend id or `FLOWFILE_COMPUTE_BACKEND` names a backend, and drops `explore_data` nodes, exactly like `flowfile run flow`. Here `--run-id` is required — the packaged path always reports back to a run record. Prefer `flowfile run flow` for your own headless runs; this form exists for the scheduler and installed builds.

## Sample data

```bash
flowfile samples list                       # the datasets and what is loaded
flowfile samples load retail                # orders, customers, products and two flows
flowfile samples load tpch --scale 1        # TPC-H at scale factor 1 (about 6 million line items)
flowfile samples remove tpch --scale 1      # remove one scale with its tables
flowfile seed-demo                          # the same as samples load retail
```

Sample data lands in a `Samples` catalog, one schema per dataset (`tpch_sf1` for TPC-H at scale factor 1). Like `flowfile run flow`, it is generated on the worker embedded in this process unless `--backend` or `FLOWFILE_COMPUTE_BACKEND` names another, in chunks of about half a million rows, so a large scale needs disk space rather than memory. `--scale` takes any factor from 0.001 to 1000; the app offers 0.01, 0.1, 1, 10 and 100. Loading a dataset that is already loaded is refused; remove it first. See [Start with a populated catalog](../visual-editor/catalog/index.md#start-with-a-populated-catalog) for what each dataset holds.

## Projects

```bash
flowfile project init <folder>       # create a project in <folder>
flowfile project open <folder>       # open a project and rebuild it into the database
flowfile project save "<message>"    # save a version with a commit message
flowfile project plan <sha|.>        # list what a restore of <sha>, or a reload of the folder (.), would change
flowfile project apply               # reload: apply the folder's edits to the database
```

These are the headless equivalents of the app's project controls. Opening a project reports what it imported and how many secret values still need to be set. `plan` prints one line per object it would add, change or remove, a removal with its consequence; `apply` runs the reload and prints what it imported per kind, and stops with the message and exit code 1 when the database holds changes the last version does not (save a version first). `open` and `apply` also exit with code 1, after printing them, when steps that run once the database is updated did not finish (a flow file that could not be moved into place, a flow that did not load); run `apply` again to finish them. See [Projects](../projects.md) for the full workflow, and note that in Docker mode the project commands require `FLOWFILE_ENABLE_PROJECTS` to be set.

## Scheduling

To run flows on a timer rather than on demand, use the scheduler. In the desktop app and pip package it runs inside the app; for a standalone service the `flowfile_scheduler` console script polls for due runs and executes each one through the same headless path documented above. Each run is a process of its own that computes on the worker embedded in it, each job in a child process under the worker's task time limit (`FLOWFILE_WORKER_TASK_TIMEOUT`, 3600 seconds by default, which the run inherits from the scheduler's environment), not on the app's worker, which it uses only for a Google Analytics read: in the desktop app it runs beside that worker, and in [Docker](docker.md) inside the core container. Set `FLOWFILE_COMPUTE_BACKEND` in the environment the scheduler runs in (core's, in Docker) to `worker` or a `worker:<name>` id, and every scheduled run computes on that worker instead, with that worker's memory and CPU; a flow whose **Execution location** is a backend id keeps running there. See [Schedules](../visual-editor/catalog/schedules.md) for setup, cron syntax, and the standalone-service mode.

## Related

- [Schedules](../visual-editor/catalog/schedules.md) — run flows automatically on a timer.
- [Projects](../projects.md) — git version control from the CLI.
- [Docker deployment](docker.md) — multi-user and networked deployments.
- [Python API](../python-api/index.md) — build and run flows programmatically instead of from files.
