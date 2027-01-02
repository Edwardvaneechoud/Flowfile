# Catalog

Organize, track, and govern your data flows and tables in a central catalog.

The Catalog is a central place to manage flows and track execution history. It registers data tables (physical and [virtual](virtual-tables.md)), queries data with [SQL](sql-editor.md), shares artifacts across flows, automates pipelines with [schedules](schedules.md), and serves flows as [API endpoints](flow-api.md).

!!! info "Limited in Flowfile Lite"
    The browser-only [Flowfile Lite](../../deployment/lite.md) edition includes only a **lightweight in-browser catalog** (save and reuse CSV tables). The governed catalog described here — Delta-backed storage, version history, virtual tables, lineage, SQL, schedules, and secrets — requires the full desktop/server build.

![Catalog overview](../../../assets/images/guides/catalog/catalog-overview.png)

*The Catalog page with namespace tree, tabs, and dashboard statistics*

---

## Opening the Catalog

Click **Catalog** in the side menu to open the Catalog page.

---

## Start with a populated catalog

A fresh install starts with an empty catalog (only the `General > default` namespace). To explore it with real content, or to benchmark your flows, load a **sample dataset**: open **Catalog** and choose **New → Sample data…**, or **Load sample data…** on the home page's *Browse templates* tile.

Sample data is generated on your machine in seconds, so nothing is downloaded. Everything lands in a `Samples` catalog, one schema per dataset:

| Dataset | Schema | What you get |
|---|---|---|
| **Retail starter** | `Samples > sales_analytics`, `Samples > market` | 250,000 orders over the last two years with `customers`, `products` and `regions`; a **Sales by Region** flow that runs once to fill `sales_by_region`; a **Daily FX Sync** flow scheduled with a `0 6 * * *` cron. |
| **TPC-H benchmark** | `Samples > tpch_sf<scale>` | The eight TPC-H tables (`lineitem`, `orders`, `customer`, `part`, `partsupp`, `supplier`, `nation`, `region`) at the scale factor you pick: 0.01, 0.1, 1, 10 or 100 (about 60 thousand to 600 million line items). Each scale is its own schema, so several can sit side by side. SF 100 takes about 28 GB of disk and a while to generate, and queries over it need a machine with plenty of memory. |

The gallery shows each scale's row count and disk size before you load it, a live progress bar while it loads (closing the window doesn't stop it), and **Remove** to take a dataset out again with its tables, flows and schedules.

Each TPC-H scale also gets four **benchmark flows** in its schema, a mix of the queries below: *TPC-H Q1 · Pricing summary* (a full scan with heavy aggregation), *Q3 · Shipping priority* (a three-way join and top 10), *Q6 · Forecasting revenue change* (a selective scan) and *Q9 · Product type profit* (a six-way join). They are built from the designer's own nodes (catalog readers, filters, joins, formulas, group-bys, sorts and a catalog writer), run in Performance mode and write their answer to a `bench_*` table. They aren't run when the data loads: run one from its catalog page or open it in the designer, and the run history shows how long it took on that scale. In Performance mode the steps before the writer only build the query, so nearly all of the time shows on the Catalog Writer, which runs it.

TPC-H queries 1, 3, 5, 6, 7, 9, 10, 12, 14 and 19 come with each scale as [virtual tables](virtual-tables.md) beside the data (`q01_pricing_summary_report`, `q03_shipping_priority`, ...), so you can preview them, read them in a flow or open their SQL. The other twelve need correlated subqueries, which the SQL editor doesn't run.

!!! note "TPC-H-shaped, not dbgen output"
    The TPC-H tables follow the specification's keys, cardinalities, value domains and dependencies, and the same scale gives the same rows on every machine. The text columns and some distributions differ from the official `dbgen` tool, and prices are floating-point numbers, so timings on this data are useful for comparing your own setups but are not comparable with published TPC-H results.

From the command line:

```bash
flowfile samples list
flowfile samples load retail
flowfile samples load tpch --scale 1
flowfile samples remove tpch --scale 1
```

A `Demo` catalog made by an older Flowfile counts as the retail dataset; remove it from the gallery to load the larger version.

!!! note "Sample flows are the source of truth"
    The retail flows are imported from bundled YAML. Edit them in the designer and re-run them; they persist like any other registered flow until you remove the dataset.

---

## Dashboard

When no item is selected, the Catalog shows an overview dashboard with key metrics and quick-access panels.

| Metric | Description |
|--------|-------------|
| **Registered Flows** | Flows tracked in the catalog |
| **Total Runs** | Number of flow executions recorded |
| **Tables** | Catalog tables (physical + virtual) |
| **Virtual Tables** | [Virtual flow tables](virtual-tables.md) that resolve on demand |
| **Favorites** | Your bookmarked flows and tables |
| **Artifacts** | [Global artifacts](#global-artifacts) published by flows |
| **Schedules** | Configured [schedules](schedules.md) for automated flow execution |

The dashboard also shows **recent runs**, **favorite flows**, and **favorite tables** for quick navigation.

![Dashboard stats](../../../assets/images/guides/catalog/catalog-stats.png)

*Dashboard showing overview metrics*

---

## Namespaces

Namespaces organize your catalog into a two-level hierarchy:

- **Catalog** (level 0) — Top-level container (e.g., `production`, `development`)
- **Schema** (level 1) — Sub-container within a catalog (e.g., `sales`, `analytics`)

Flows, tables, and artifacts are always registered under a **schema**.

### Creating a Namespace

1. Click the **+** button next to "Catalog" in the tree sidebar
2. Choose whether to create a **Catalog** (top-level) or **Schema** (under an existing catalog)
3. Enter a name and optional description
4. Click **Create**

A default catalog (`General`) and schema (`default`) are created automatically on first use.

---

## Tabs

The Catalog view is split into tabs:

| Group | Tab | Description |
|-------|-----|-------------|
| Browse | **Catalog** | Browse the namespace tree with flows, tables, and artifacts |
| Browse | **Favorites** | Your starred flows and tables for quick access |
| Analyze | **SQL** | Query catalog tables — see [SQL Editor](sql-editor.md) |
| Analyze | **Notebook** | Notebooks stored next to the data — see [Notebooks](notebooks.md) |
| Analyze | **Dashboards** | Dashboards, and the charts they are built from, on catalog tables — see [Visualizations](visualizations.md) |
| Operate | **Run History** | Chronological list of all flow executions |
| Operate | **Schedules** | Manage automated flow schedules — see [Schedules](schedules.md) |
| Operate | **Alerts** | Send flow-run notifications to Slack, Teams, Discord, or a webhook — see [Alerts & Notifications](alerts.md) |
| Operate | **APIs** | Publish flows as HTTP endpoints and manage their keys — see [Serve Flows as APIs](flow-api.md) |

**Custom Nodes** and **Community Nodes** are no longer catalog tabs — open them from the **Extend** section of the side menu. See [Settings](../settings.md).

---

## Registering Flows

Register a flow to enable run tracking, artifact lineage, catalog table production, and [virtual tables](virtual-tables.md).

1. Navigate to the desired schema in the tree
2. Click **Register Flow**
3. Select the flow file (`.yaml`) from the file browser
4. Enter a name and optional description. A file that already has a [description](#flow-descriptions) keeps its own
5. Click **Register**

![Register flow](../../../assets/images/guides/catalog/register-flow.png)

*Registering a flow file under a catalog schema*

!!! tip "When a flow joins the catalog"
    A flow appears in the catalog when you **save it into a schema** — via the Save dialog's catalog tab, or **Register Flow** above. Simply opening a `.yaml` in the designer, or starting a flow from a template, leaves it out of the catalog: browsing is read-only.

    Quick-created flows start as unregistered drafts — the file is written to the app's internal folder, but no catalog entry is made. A draft joins the catalog when you run it, or when you save it with **Also register in catalog** checked. Registering is what unlocks run history, schedules and API publishing.

    Accumulated entries under `Unnamed Flows` or `Python Editor` can be cleared in one go: hover the schema in the catalog tree and use the broom action. Flows with published artifacts are kept.

### Flow Detail Panel

Click a registered flow to see its detail panel:

- **Name** (editable inline) and [description](#flow-descriptions)
- **Metrics**: total runs, success rate, last run time, artifact count
- **Actions**: Open in Designer, Modify in notebook (opens the flow with the [canvas notebook](../notebook.md) already showing, where edits sync back to the canvas), Copy (the flow file as YAML, the notebook cells as a `# %%` Python script, or the FlowFrame / Polars export, all read from the flow file without opening it), Run Flow, Cancel Run, Favorite, Delete
- **Recent Runs** table with status, duration, and trigger type
- **Schedules** section — manage schedules for this flow (see [Schedules](schedules.md))
- **Produced Artifacts** list

![Flow detail](../../../assets/images/guides/catalog/flow-detail.png)

*Flow detail panel showing metrics, recent runs, and actions*

!!! warning "Missing Flow File"
    If the flow's `.yaml` file has been moved or deleted, a warning banner appears.
    The flow metadata and run history are preserved, but the flow cannot be opened in the designer.

### Flow Descriptions

A flow's page shows its [description](../building-flows.md#describe-a-flow). Click **Edit** beside the heading, or **Write one**, and then **Apply**. You need to be allowed to manage the flow. **Draft with AI** writes a first version from the steps in the flow's saved file, so save the flow first if you just changed it.

The description belongs to the flow's file, and the catalog shows a copy:

- Applying an edit here also changes the file, and the flow if it is open. Unsaved work on the canvas stays unsaved.
- Saving the flow in the designer updates the catalog.
- If the file cannot be changed, for example because it is missing or read-only, only the catalog changes, and a message says so. The next save of the flow may then replace your text.

The first paragraph is the summary. **Filter catalog…** above the tree finds a flow by its name or its summary, and shows the summary under each flow it finds. A catalog's own page lists its flows with their summaries.

---

## Run History

Every execution of a registered flow is recorded with:

| Field | Description |
|-------|-------------|
| **Status** | Success or failure (with error details) |
| **Started / Ended** | Timestamps |
| **Duration** | Execution time in seconds |
| **Nodes Completed** | Progress (`completed / total`) |
| **Run Type** | How the flow was triggered (manual, scheduled, table trigger) |
| **Flow Snapshot** | YAML snapshot of the flow version at run time |

### Run Detail Panel

Click a run to see its full detail:

- Status badge and metadata
- **Node Results** table: each node's status, duration, and error messages
- **Flow Snapshot**: the exact flow version that was executed
- **Open Snapshot in Designer** button to recreate the flow as it was

![Run detail](../../../assets/images/guides/catalog/run-detail.png)

*Run detail showing node results and snapshot*

---

## Catalog Tables

Register data tables in the catalog for reuse across flows. Catalog tables come in two types:

| Type | Description |
|------|-------------|
| **Physical** | Data materialized as a Delta table on disk — fast reads, version history, full schema preservation |
| **Virtual** | No data on disk — executes a producer flow on demand to produce results. See [Virtual Flow Tables](virtual-tables.md) |

!!! tip "Recommended: Register tables via a flow"
    Use a [Catalog Writer](../nodes/output.md#catalog-writer) node in your flow: it supports more source types, ensures correct data interpretation, and enables lineage tracking.

### Registering a Physical Table

1. Navigate to a schema in the tree
2. Click **Register Table**
3. Select a Parquet file (`.parquet`)
4. Enter a name
5. Click **Register**

The file is materialized as a Delta table and registered with full metadata.

![Register table](../../../assets/images/guides/catalog/register-table.png)

*Registering a new catalog table from a data file*

### Creating a Virtual Table

Virtual tables can be created in two ways: via a [Catalog Writer node](../nodes/output.md#catalog-writer) in virtual mode (flow-based), or via [Save as Virtual Table](sql-editor.md#save-as-virtual-table) in the SQL Editor (query-based). See [Virtual Flow Tables](virtual-tables.md) for the full guide.

### Table Detail Panel

Click a table to view:

- **Metadata**: name, namespace, row count, column count, file size, creation date (a virtual table has no row count or size)
- **Schema**: column names and data types
- **Data Preview**: scrollable preview of the first 100 rows
- **Lineage**: source flow, producing flow, and consumer flows (see [Lineage](#lineage))
- **Query table** opens the table in the SQL editor
- **Share**: **With people or groups…** on a multi-user server, and **Outside Flowfile (Delta Sharing)…** to add the table to a [Delta share](delta-sharing.md). When only one applies, the button opens it directly
- **Favorite** toggle (star icon) to bookmark the table
- **More actions** (⋯): **Optimize…**, **Vacuum…** and **Track changes…** (see [Change tracking](#change-tracking)) for a physical table, and **Delete table** with confirmation

For virtual tables, the detail panel also shows:

- **Table type**: "virtual" badge
- **Producer flow**: the registered flow that produces this table
- **Optimization status**: whether the table uses optimized or standard resolution
- **Table Definition** (flow-based): the producer flow's nodes up to its Catalog Writer, drawn as a tree
- **SQL Definition** (query-based): the stored SQL query

![Table detail](../../../assets/images/guides/catalog/table-detail.png)

*Table detail panel showing schema and data preview*

### Using Catalog Tables in Flows

Use the **Catalog Reader** input node to read a catalog table (physical or virtual) and the **Catalog Writer** output node to write results back. See [Input Nodes](../nodes/input.md#catalog-reader) and [Output Nodes](../nodes/output.md#catalog-writer).

---

## A catalog from elsewhere

Give Flowfile the address of the Iceberg catalog your company already runs and a sign-in, and its schemas and tables
show up in Flowfile's catalog beside your own: nothing is copied, nobody types a storage key, and what you see is what
the other catalog holds right now.

Such a catalog carries a green **Iceberg REST** badge; clicking it shows what a catalog from elsewhere is and its
limits.

**New → Add a catalog from elsewhere** opens the form:

| Field | What to enter |
|---|---|
| **Name** | How Flowfile names the catalog, in the tree and in a flow (`polaris`). No dot. |
| **Address** | The catalog's Iceberg REST address, such as `https://…/api/catalog`. |
| **Warehouse** | The catalog's warehouse (Polaris calls it the catalog's name). |
| **Sign in with** | *No sign-in*, *A token* (a bearer token you paste), or *A client id and secret*. |
| **Scope** (under More) | Polaris: `PRINCIPAL_ROLE:ALL`. |
| **Token endpoint** (under More) | Empty: the catalog's own (`<address>/v1/oauth/tokens`). |

**Test** asks the catalog for its namespaces with that sign-in and says in one sentence what happened: "Signed in. 2
schemas.", or why not (the catalog asks for a sign-in, refused the client id and secret, has no such warehouse, or
nothing answers at the address). **Add catalog** tests again, stores the sign-in as one secret of yours, encrypted, and
brings the catalog's schemas in. The secret is never shown again and never sent to the browser; editing the catalog
keeps it unless you type a new one, and changing the address, the token endpoint or the kind of sign-in asks for it
again.

A token is not renewed: a flow that runs longer than the token lives fails, and says so. A client id and secret is
renewed during a run, so use it for anything that runs on a schedule.

**Schemas are kept in line.** The catalog's top-level namespaces are its schemas in Flowfile. Opening the catalog in
the tree, or its panel, brings them in line (at most once every half minute); **Refresh** does it now. A schema the
other catalog added appears; one it dropped is marked *gone*: it shows only under **Show unavailable**, and you can
remove it. A schema that comes back is the same schema, with the same shares. A catalog that cannot be reached keeps
the schemas it had, and its panel says why. Namespaces nested inside another, and names with a dot, are not shown;
the panel counts them.

**Tables are listed live.** Opening a schema asks the other catalog for its tables and shows them as that catalog
lists them now. The list is kept a minute; the schema's Tables section says when it was listed ("listed 14:05"), and
the ↻ beside that time lists them again at once. The ↻ on the catalog's own row, always visible, brings its schemas in
line now.

### Using its tables in a flow

A table kept elsewhere is read and written with the ordinary catalog nodes:

- [Read from Catalog](../nodes/input.md#a-table-kept-by-another-catalog) offers the catalog's schemas beside your own.
  Picking a table shows its columns at once, before anything runs.
- [Write to Catalog](../nodes/output.md#a-table-kept-by-another-catalog) offers the same schemas to someone who may
  write them, with **Overwrite** and **Append**. The table is created when it does not exist yet.

In Python, the same two calls as for any catalog table, with the schema named `catalog.schema`:

```python
orders = ff.read_catalog_table("orders", namespace_full_name="polaris.sales")
ff.write_catalog_table(orders.filter(ff.col("grp") == 3), "orders_grp3", namespace_full_name="polaris.sales")
```

Each run, the process that reads or writes asks the other catalog for a temporary storage key for that one table,
with the stored sign-in. Nobody types a storage key, and none is saved with the flow. Flows, notebooks and registered
tables are not saved into such a catalog's schemas: the pickers that save those leave it out.

### A table's panel

Click a table under the schema to see what the other catalog says about it:

- its columns, as Flowfile types;
- its Iceberg format version, its location and its partition columns;
- when it last changed: the time of the last commit, and how many snapshots the table keeps (an Append from
  Flowfile adds one; an Overwrite of a table that holds rows adds two, a delete and an append, and of an empty or new
  table one);
- **Read by**: the saved flows that read it, and **Written by**: the flow that last wrote it;
- two Python lines, ready to copy: an import, and a line that reads the table into `frame`:

```python
import flowfile as ff
frame = ff.read_catalog_table("orders", namespace_full_name="polaris.sales")
```

The panel shows no row count, on purpose. Iceberg keeps a count in each snapshot's summary, but that count is wrong
once rows have been deleted, and Flowfile would rather show none than a wrong one. Rows are read when a flow runs.

In the catalog's [notebook](notebooks.md#a-table-kept-by-another-catalog) a cell reads such a table with these two
lines; `flowfile_ctx.read_catalog_table("polaris.sales.orders")` reads the same rows. Each run of the cell reads the
table as it is now, as a snapshot of the whole table, so a very large table is better read in a flow. On a shared
server such a table is read in a flow, not in this notebook. Such a table is written by a flow, with a Write to
Catalog node.

### What such a table does not have

A table kept by another catalog is that catalog's to look after, so some of what a Flowfile table has is not offered:

- no [change tracking](change-tracking.md): a flow reads the whole table, never only what changed;
- no versions and no time travel: a flow reads the table as it is now;
- no optimise or vacuum: the other catalog looks after the table's files;
- no [table trigger](schedules.md#table-trigger): give the flow an interval or cron schedule instead;
- no preview outside a flow, no [SQL editor](sql-editor.md) or SQL mode, and no [charts](visualizations.md);
- for writes: only Overwrite and Append, no virtual table and no partitioning; a write never changes the table's
  columns.

Which tables Flowfile reads: Iceberg format version 2 and 3. A table with equality deletes (rows deleted by value, as
Flink writes them) is refused with a sentence that says so. Writes go to format version 2 tables; a version 3 table
is refused before any file is written.

### What it does not do yet

In plain words:

- Tested with Apache Polaris, with a sign-in, and Lakekeeper, without one. Signing in by token or by client id and
  secret only: not AWS request signing, so not AWS Glue; a separate identity provider's token endpoint (Keycloak,
  Entra, Okta) is the same client code with another address and was not run against one.
- One level of schemas, and names without a dot.
- Tables on S3-compatible storage whose keys the catalog hands out.
- The cloud storage nodes' own forms do not offer Iceberg; use Read from Catalog and Write to Catalog, or
  `ff.read_from_cloud_storage(..., file_format="iceberg", catalog="polaris")` from Python (see
  [An Iceberg table kept by a REST catalog](../../python-api/reference/reading-data.md#an-iceberg-table-kept-by-a-rest-catalog)).
- On a multi-user server only an administrator adds, tests or edits one; its owner or an administrator removes it. It
  is private until shared like any catalog: Use lets a person see it, list its tables and read them in a flow; Manage
  also lets them write. Neither changes the address or the sign-in.
- A project does not carry these catalogs: the address and the sign-in are this install's own.

---

## Lineage

The catalog tracks full data lineage — which flows produce and consume each table:

| Relationship | Description |
|---|---|
| **Source flow** | The registered flow (and specific run) that created or last wrote to the table |
| **Producer flow** | For [virtual tables](virtual-tables.md): the flow that produces data on demand |
| **Consumer flows** | Flows that read from this table via Catalog Reader nodes |

This lineage graph drives automation: when a table is updated, any [table trigger schedule](schedules.md#table-trigger) watching it fires automatically, creating reactive data pipelines.

---

## How Storage Works

### Physical Tables — Delta Format

When you register a table or write via a [Catalog Writer](../nodes/output.md#catalog-writer) node, the data is **materialized as a Delta table**. Delta provides:

- **Version history** — every write creates a new version, enabling time-travel queries
- **Schema evolution** — columns can be added or modified across versions
- **ACID transactions** — writes are atomic and consistent
- **Efficient storage** — columnar Parquet files with metadata tracking

**Materialization process:**

1. The source data is processed by the worker service using Polars
2. The data is written as a Delta table to the catalog storage directory
3. Metadata is extracted: row count, column count, file size, and column schema (names + Polars data types)
4. A database record links the table name, namespace, and file path

**Storage location:** the directory is resolved by `FLOWFILE_USER_DATA_DIR` (or `~/.flowfile` locally).

| Environment | Path |
|-------------|------|
| Desktop / local | `~/.flowfile/catalog_tables/` |
| Docker (code default) | `/data/user/catalog_tables/` |
| Docker (shipped `docker-compose.yml`) | `/app/user_data/catalog_tables/` — the compose file sets `FLOWFILE_USER_DATA_DIR=/app/user_data` |

**File naming:** Each Delta table directory is named `{table_name}_{uuid}` (e.g., `sales_data_a3f1b2c4/`). The UUID suffix ensures uniqueness even when multiple tables share similar names.

!!! info "Flat storage"
    Namespaces (catalogs and schemas) are a **logical hierarchy** stored in the database — not filesystem directories. All Delta table directories live in a single flat storage directory. Table name uniqueness is enforced per namespace, so two schemas can each have a table called `customers` without conflict.

**SCD2-tracked tables** are Delta tables like any other, plus four generated columns holding the row-level version history: `sk` (surrogate key), `valid_from`, `valid_to`, and `is_current`. See [Slowly Changing Dimensions](slowly-changing-dimensions.md) for what each column means and how history is written and read.

!!! warning "Vacuum reaps Delta versions, never SCD2 rows"
    Delta *table* version history (above) and SCD2 *row* version history are unrelated mechanisms. `vacuum` removes old Delta commit versions no longer needed for time travel, but every row an SCD2 write has ever inserted stays in the table's current data — vacuum never removes an SCD2 row version, because each one is live data, not a superseded table snapshot.

### Virtual Tables — No Storage

Virtual tables store **no data on disk**. The catalog entry holds only metadata (name, schema, producer flow reference) and, for optimized tables, a serialized Polars `LazyFrame`. See [Virtual Flow Tables](virtual-tables.md) for details.

---

## Delta Table History

Physical catalog tables stored in Delta format maintain a full version history. You can browse historical versions and preview data at any point in time.

### Viewing History

In the table detail panel, the **History** section shows:

- **Current version** number
- **Version list** with timestamps, operation types, and metadata
- **Preview at version** — select any historical version to see the data as it was at that point

!!! info "Delta versioning is only available for physical tables"
    Virtual tables have no physical storage and therefore no version history. If you need historical snapshots, use a physical table.

### Restoring a version

To roll a table back, click **restore** on a row of the version list, or **Restore this version** while you preview an older version. The restore adds a new version that holds the data and schema the table had at the version you picked. The versions after it stay in the list, so you can restore one of them to undo the restore.

- You need **manage** access to the table.
- A restore counts as a write: [table trigger schedules](schedules.md#table-trigger) watching the table fire, and Catalog Readers read the restored data on their next run.
- A version whose files a vacuum removed can no longer be restored.
- On a table with [change tracking](change-tracking.md), you cannot restore a version from before tracking was turned on, because that would turn the change feed off.

### Change tracking

Version history tells you what the whole table looked like at a past version. **Change tracking** tells you which rows changed between two versions: turn it on for a table and a Catalog Reader can read only the inserts, updates and deletes committed since its last run, keeping a cursor per consumer. It is off by default, enable-only, and only records commits made after it is turned on. See [Change Tracking](change-tracking.md).

!!! warning "Vacuum can strand a cursor"
    A change feed is readable only while the Delta history behind it is still on disk. A vacuum that would drop versions a cursor still needs is refused, with the option to vacuum anyway and reset the affected cursors.

---

## SQL Editor

Query catalog tables directly using SQL. See the dedicated [SQL Editor](sql-editor.md) page for full documentation, examples, and the Save as Flow feature.

---

## Notebooks

Notebooks live in the catalog next to the tables they analyze: Python and Markdown cells with code completions, Python executing on [Docker-isolated kernels](../kernels.md), cells reading and writing catalog tables directly through `flowfile_ctx`. See the dedicated [Notebooks](notebooks.md) page.

---

## Serve flows as APIs

Publish a registered flow as an HTTP endpoint so other systems can run it on demand: `GET /api/data/{slug}` runs the flow synchronously and returns the output of its **API Response** node as JSON, authenticated with API keys, with flow parameters surfaced as query parameters. See the dedicated [Serve Flows as APIs](flow-api.md) page for publishing, keys and consumers, parameters, and run-time behavior.

---

## Favorites

**Favorite** a flow or table (star icon) to bookmark it in the **Favorites** tab for quick access. Favorites are per-user and can be toggled from detail panels or inline in the tree.

---

## Global Artifacts

Global artifacts are Python objects (ML models, DataFrames, configs) persisted in the catalog and accessible from any flow. They are published from [Kernel code](../kernel-api.md#global-artifacts-catalog) using `flowfile_ctx.publish_global()`.

Click an artifact in the tree to view its versions, metadata, and producing flow. Each publish adds a version; the tree shows one row per artifact (with a version count when there is more than one), and the detail panel pages through the full version list (25 at a time).

Version management (available to the artifact's owner and anyone with a manage grant):

| Action | Effect |
|--------|--------|
| **Restore** | Copies an older version forward as a new highest version, so it becomes what "latest" resolves to. History stays append-only — nothing is overwritten. Not offered on the latest version. |
| **Delete version** | Permanently removes that version and its stored data. The latest version is protected; delete the artifact itself to remove it entirely. |
| **Prune versions** | Keeps the newest *N* versions (always including the latest) and deletes the rest. Preview first — the dialog reports how many versions and how much space the prune would free before you commit. |

!!! warning "Deletes are permanent"
    Version deletes and prunes remove the stored object immediately. There is no trash window or undo.

---

## Related Documentation

- [Virtual Flow Tables](virtual-tables.md) — Non-materialized tables with on-demand resolution
- [Change Tracking](change-tracking.md) — Reading only the rows that changed since the last run
- [Visualizations](visualizations.md) — Save Graphic Walker charts on top of catalog tables and SQL queries
- [Schedules](schedules.md) — Automating flow execution with schedules and table triggers
- [SQL Editor](sql-editor.md) — Ad-hoc SQL queries against catalog tables
- [Kernel Execution](../kernels.md) — Publishing global artifacts from Python code
- [Input Nodes](../nodes/input.md#catalog-reader) — Catalog Reader node
- [Output Nodes](../nodes/output.md#catalog-writer) — Catalog Writer node (physical and virtual modes)
- [Building Flows](../building-flows.md) — Creating workflows in the visual editor
- [Reading Data (Python API)](../../python-api/reference/reading-data.md#catalog-reading) — `read_catalog_table()` and `read_catalog_sql()`
- [Writing Data (Python API)](../../python-api/reference/writing-data.md#catalog-writing) — `write_catalog_table()` with virtual mode
