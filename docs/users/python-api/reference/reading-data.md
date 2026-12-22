# Reading Data

Flowfile provides Polars-compatible readers with additional cloud storage integration and visual workflow features.

!!! info "Polars Compatibility"
    All Flowfile readers accept the same parameters as Polars, plus optional `description` for visual documentation. The local CSV, Parquet, and Arrow IPC readers also take `scan_mode` and `include_file_paths` for reading a directory of files.

## Local File Reading

### CSV Files

```python
import flowfile as ff

# Basic usage (same as Polars)
df = ff.read_csv("data.csv")

# With Flowfile description
df = ff.read_csv("data.csv", description="Load customer data")

# Polars parameters work identically
df = ff.read_csv(
    "data.csv",
    separator=",",
    has_header=True,
    skip_rows=1,
    n_rows=1000,
    description="Sample first 1000 customer records"
)
```

**Key Parameters (same as Polars):**

- `separator`: Field delimiter (default: `,`)
- `has_header`: First row contains column names (default: `True`)
- `skip_rows`: Skip rows at start of file
- `n_rows`: Maximum rows to read
- `encoding`: File encoding (default: `utf8`)
- `null_values`: Values to treat as null
- `schema_overrides`: Override column types

### Parquet Files

```python
# Basic usage
df = ff.read_parquet("data.parquet")

# With description
df = ff.read_parquet("sales_data.parquet", description="Q4 sales results")
```

### Arrow IPC / Feather, NDJSON, and Avro Files

Flowfile also reads Arrow IPC/Feather, newline-delimited JSON (NDJSON), and Avro
files. These readers live in `flowfile_frame` and are **not** re-exported on the
`ff` namespace — import them directly:

```python
from flowfile_frame import read_ipc, read_ipc_stream, read_ndjson, read_avro, scan_ipc, scan_ndjson

# Arrow IPC / Feather (lazy scan — like parquet)
df = read_ipc("data.arrow", description="Arrow IPC source")

# Arrow IPC stream (eager read — the footer-less format has no lazy scan)
df = read_ipc_stream("data.arrows")

# Newline-delimited JSON (lazy scan); a gzipped file is decompressed on the fly
df = read_ndjson("events.ndjson")
df = read_ndjson("events.ndjson.gz")

# Avro (eager read — offloaded to the worker so core never holds the dataset)
df = read_avro("data.avro")
```

IPC and NDJSON are scanned lazily, so they also provide `scan_ipc` / `scan_ndjson`.
Avro and the Arrow IPC stream format have no lazy scan in Polars, so their reads are offloaded
to the worker. `read_csv` and `read_ndjson` accept `.gz` files directly.

### Alteryx `.yxdb` Files

`read_yxdb` reads an Alteryx data file, whether the classic engine or the AMP engine wrote it.
Like the other readers above it is imported from `flowfile_frame`:

```python
from flowfile_frame import read_yxdb

df = read_yxdb("customers.yxdb", description="Customers from Alteryx")
```

The column names and types come from the file's header, so the frame knows its schema before
any record is read; the records themselves are read on the worker. Alteryx's types arrive as
their Polars counterparts: the four string types as `String`, `Byte` as `UInt8`, `FixedDecimal`
as `Decimal`, `Date`, `DateTime` and `Time` as the matching temporal types, and `Blob` and
spatial columns as `Binary`.

### Reading a Directory of Files

`read_csv`, `read_parquet`, and `read_ipc` — and their `scan_*` aliases — read every matching file
in a directory as one table. Two parameters control this:

- `scan_mode`: `"single_file"` or `"directory"`. Auto-detected from the path if `None` (the
  default): an existing directory, a trailing separator, or a `*`, `?`, or `[` anywhere in the path
  selects `"directory"`. HTTP(S) URLs are always read as a single file
- `include_file_paths`: name of a `String` column holding each row's source file path. `None` or a
  blank name adds no column. Works in both scan modes; the name must not collide with a column
  already in the data

```python
import flowfile as ff

# Every .csv under the folder, read as one frame and tagged with its source file
sales = ff.read_csv("data/monthly/", include_file_paths="source_file")

# An explicit glob is used as written
q1 = ff.read_csv("data/monthly/2026-0[123]-*.csv")

# Set the mode explicitly when the path does not exist yet
archive = ff.read_parquet("data/archive", scan_mode="directory")
```

`sales` stacks the rows of every file, with the absolute source path in the extra column:

| order_id | amount | source_file |
|---|---|---|
| 1 | 10.0 | `/data/monthly/2026-01.csv` |
| 2 | 20.0 | `/data/monthly/2026-01.csv` |
| 3 | 30.0 | `/data/monthly/2026-02.csv` |

A bare directory expands to a recursive glob for the format's extension — `**/*.csv`,
`**/*.parquet`, `**/*.arrow`, matched case-insensitively. An explicit pattern is used verbatim. A
pattern that matches no files raises `NoFilesMatchedError`.

!!! note "Formats that support directory mode"
    CSV, Parquet, and Arrow IPC only. `read_excel`, `read_ndjson`, `read_avro` and `read_yxdb` do not take
    `scan_mode` or `include_file_paths`. CSV additionally requires a UTF-8 `encoding` (`utf8` or
    `utf8-lossy`); any other encoding raises `DirectoryScanUnsupportedError`.

Parquet and Arrow IPC directory scans compare the column names and dtypes of every matched file
before reading, and fail naming the file that disagrees. CSV uses Polars' own multi-file schema
resolution.

The visual [Read Data node](../../visual-editor/nodes/input.md) exposes the same settings (Source →
Single file / Directory, plus File path column), and the cloud readers take the same `scan_mode`
parameter — see [Cloud Storage Reading](#cloud-storage-reading).

### Scanning vs Reading

Flowfile provides both `read_*` and `scan_*` functions for Polars compatibility:

```python
# These are identical in Flowfile
df1 = ff.read_csv("data.csv")
df2 = ff.scan_csv("data.csv")  # Alias for read_csv

# The lazy IPC/NDJSON scans are imported from flowfile_frame (not ff.*)
from flowfile_frame import scan_ipc, scan_ndjson

df3 = scan_ipc("data.arrow")
df4 = scan_ndjson("events.ndjson")
```

## Cloud Storage Reading

Flowfile extends Polars with specialized cloud storage readers that integrate with secure connection management.

### Unified Cloud Storage Reader

`read_from_cloud_storage()` is a single entry point for reading any supported format from cloud storage. It dispatches to the appropriate format-specific reader internally.

```python
import flowfile as ff

# Read Parquet (default format)
df = ff.read_from_cloud_storage(
    "s3://bucket/data.parquet",
    connection_name="my-conn",
)

# Read CSV
df = ff.read_from_cloud_storage(
    "s3://bucket/data.csv",
    file_format="csv",
    connection_name="my-conn",
    delimiter=",",
    has_header=True,
)

# Read Delta with time travel
df = ff.read_from_cloud_storage(
    "s3://warehouse/my_table",
    file_format="delta",
    connection_name="my-conn",
    delta_version=5,
)
```

**Parameters:**

- `source`: Cloud storage path (e.g., `s3://bucket/path/file.parquet`)
- `file_format`: `"csv"`, `"parquet"`, `"json"`, `"delta"` or `"iceberg"` (default: `"parquet"`)
- `connection_name`: Name of the stored cloud storage connection
- `scan_mode`: `"single_file"` or `"directory"`. Auto-detected from path if `None`
- `delimiter`: CSV field separator (default: `;`). Only used for CSV
- `has_header`: Whether CSV has headers (default: `True`). Only used for CSV
- `encoding`: CSV encoding (default: `utf8`). Only used for CSV
- `delta_version`: Delta table version for time-travel queries. Only used for Delta
- `changes_since`: Read the table's change feed instead of its rows. Only used for Delta; see [Delta Lake Reading](#delta-lake-reading)
- `include_change_preimage`: Keep the before-image rows of each update in the change feed (default: `False`). Only used for Delta
- `description`: Optional description for the node
- `catalog_uri`, `catalog_warehouse`, `catalog_token_secret`: The Iceberg REST catalog's address, its warehouse and the
  name of a stored secret holding a bearer token. Only used for Iceberg; see
  [An Iceberg table kept by a REST catalog](#an-iceberg-table-kept-by-a-rest-catalog)
- `catalog`: The name of a catalog added to Flowfile's catalog, instead of the three above

!!! tip "Recommended Approach"
    `read_from_cloud_storage()` is the recommended way to read from cloud storage. The format-specific `scan_*` functions below still work and are useful when you want a more concise call for a known format.

### An Iceberg table kept by a REST catalog

With `file_format="iceberg"`, `source` is the table's name (`namespace.table`) and `catalog_uri` the address of the
Iceberg REST catalog that keeps it. No connection is named.

```python
import flowfile as ff

orders = ff.read_from_cloud_storage(
    "demo.orders",
    file_format="iceberg",
    catalog_uri="http://127.0.0.1:18181/catalog",
    catalog_warehouse="proof",
)
orders.filter(ff.col("grp") == 3).collect()
```

A catalog added to Flowfile's catalog (see [A catalog from elsewhere](../../visual-editor/catalog/index.md#a-catalog-from-elsewhere))
is named instead of its address, with `catalog="polaris"`; its address, warehouse and sign-in come from there, and
the three `catalog_*` keywords are not given. This is also how a flow reads such a table on a multi-user server.

Columns and filters are pushed into the Iceberg scan. What is supported, in plain words:

- The table's files are on S3-compatible storage and its catalog hands out keys to them (vended credentials). Flowfile
  holds no storage key of its own for the table: the catalog hands one to the process that reads or writes, each run
  (Flowfile's core is also handed one when it asks the catalog for the table's columns, and keeps none).
  The keys last as long as the catalog says (often an hour) and are not renewed during a run; a run with less than a
  minute left on them is refused.
- Iceberg version 2 and 3 tables are read; version 2 tables are written. Tables with equality deletes (rows deleted by
  value, as Flink writes them) are refused with a sentence.
- A write appends, or overwrites the table's rows, and creates a missing table in an existing namespace. There is no
  merge, and a write never changes a table's columns or partitioning: the data's columns must be the table's, and it
  is cast to the table's types.
- A read of a table another engine deleted rows from can be slower: Polars' own reader cannot apply every delete file,
  PyIceberg reads it instead, and the run's log says so.
- A catalog that needs a sign-in takes a bearer token from a stored secret (`catalog_token_secret`, the secret's name;
  the token is never saved with the flow), or a client id and secret when it is named by `catalog=`.
- It runs from Python, and in a flow opened in the designer. The cloud storage nodes' forms do not offer Iceberg; a
  table of a catalog added to Flowfile's catalog is read and written in the designer with Read from Catalog and Write
  to Catalog, and from Python with `ff.read_catalog_table` and `ff.write_catalog_table`. A
  multi-user server refuses a catalog named by its address and runs one named by `catalog=`.

### Format-Specific Cloud Readers

#### Cloud CSV Reading

```python
# Read from S3 with connection
df = ff.scan_csv_from_cloud_storage(
    "s3://my-bucket/data.csv",
    connection_name="my-aws-connection",
    delimiter=",",
    has_header=True,
    encoding="utf8"
)

# Directory scanning (reads all CSV files)
df = ff.scan_csv_from_cloud_storage(
    "s3://my-bucket/csv-files/",
    connection_name="my-aws-connection"
)
```

!!! note "CSV delimiter default"
    The cloud CSV readers default `delimiter=";"`. Pass `delimiter=","` explicitly for comma-separated files (as above).

#### Cloud Parquet Reading

```python
# Single file
df = ff.scan_parquet_from_cloud_storage(
    "s3://data-lake/sales.parquet",
    connection_name="data-lake-connection"
)

# Directory of files
df = ff.scan_parquet_from_cloud_storage(
    "s3://data-lake/partitioned-data/",
    connection_name="data-lake-connection",
    scan_mode="directory"
)
```

#### Cloud JSON Reading

```python
df = ff.scan_json_from_cloud_storage(
    "s3://my-bucket/data.json",
    connection_name="my-aws-connection"
)
```

#### Delta Lake Reading

```python
# Latest version
df = ff.scan_delta(
    "s3://data-lake/delta-table",
    connection_name="data-lake-connection"
)

# Time-travel to a specific version
df = ff.scan_delta(
    "s3://data-lake/delta-table",
    connection_name="data-lake-connection",
    version=5,
)

# Only the rows changed by commits after version 5
changes = ff.scan_delta(
    "s3://data-lake/delta-table",
    connection_name="data-lake-connection",
    changes_since=5,
)
```

**Parameters:**

- `source`: Cloud storage path of the Delta table
- `connection_name`: Name of the stored cloud storage connection
- `version`: Delta table version for time travel
- `changes_since`: Read the table's change feed instead of its rows — an `int` returns the changes committed *after* that version, an ISO-8601 string or a `datetime` the changes committed at or after that instant. The result adds `_change_type`, `_commit_version` and `_commit_timestamp`
- `include_change_preimage`: Keep the `update_preimage` rows (the before-image of each update). Dropped by default
- `description`: Optional description for the node

A change read needs the table to be change-tracked — write it with `track_changes=True` (see [Writing Data](writing-data.md#delta-lake-writing)) or turn tracking on from the visual reader. `changes_since` and `version` are mutually exclusive, `changes_since="last_run"` raises a `ValueError` because cursors exist for catalog tables only, and change reads are not supported for `gs://` paths. [Change Tracking](../../visual-editor/catalog/change-tracking.md#cloud-delta-tables) covers how cloud paths differ from catalog tables and has a tested end-to-end example.

## Catalog Reading

Read tables from the Flowfile catalog. The catalog provides a managed layer for discovering and versioning datasets stored as Delta tables. Both physical and [virtual tables](../../visual-editor/catalog/virtual-tables.md) are supported.

### Read a Table by Name

```python
import flowfile as ff

# Read a catalog table (physical or virtual)
df = ff.read_catalog_table("my_table")

# Scope to a specific schema using a typed reference
schema = ff.CatalogReference("sales").schema("raw")
df = ff.read_catalog_table("my_table", schema=schema)

# Or call read_table directly on the schema handle
df = schema.read_table("my_table")

# Time travel to a specific Delta version (physical tables only)
df = ff.read_catalog_table("my_table", delta_version=5)
```

**Parameters:**

- `table_name`: Name of the catalog table to read (required)
- `schema`: A [`SchemaReference`](catalog-references.md) identifying the catalog/schema to read from. Preferred over `namespace_id`.
- `namespace_full_name`: The schema as a plain `"catalog.schema"` string, resolved when the flow runs. Exported flow code uses this form
- `source`: The catalog that keeps the table. `"local"` (the default) is this Flowfile's own; any other value names a remote catalog this Flowfile is connected to. A remote table is named by `table_name` and `namespace_full_name` only, is read as it is now or by its changes, and gives rows when a flow runs: its storage keys are handed out per run, so code that reads one directly, outside a flow built from it, fails with that catalog's message. Exported flow code writes it for a reader of a remote table
- `delta_version`: Optional Delta version for time-travel queries (physical tables only)
- `description`: Optional description for the node

Returns a `FlowFrame`. Use `.collect()` to materialize, `.data` to access the underlying `LazyFrame`, or `open_graph_in_editor()` to visualize in the UI.

!!! info "Looking up tables by name"
    See [Catalog References](catalog-references.md) for the `CatalogReference` / `SchemaReference` API. The legacy `namespace_id=<int>` keyword is still accepted but discouraged — passing both `schema=` and `namespace_id=` raises `ValueError`.

!!! info "Virtual table resolution"
    When reading a virtual table, the data is resolved on demand from its producer flow. An optimized virtual table builds the producer's lazy plan without computing anything; a non-optimized one executes the producer flow to produce results. See [Virtual Flow Tables](../../visual-editor/catalog/virtual-tables.md) for details.

### Query with SQL

Use `read_catalog_sql()` to execute SQL queries against all catalog tables — both physical and virtual. Tables are registered by name in a Polars SQL context. `read_catalog_sql` is imported from `flowfile_frame` (it is not on the `ff` namespace):

```python
from flowfile_frame import read_catalog_sql

# Query a single table
df = read_catalog_sql("SELECT * FROM customers WHERE region = 'Europe'")

# Join across catalog tables
df = read_catalog_sql("""
    SELECT o.order_id, c.name, o.total
    FROM orders o
    JOIN customers c ON o.customer_id = c.id
    WHERE o.total > 1000
""")

# Aggregate virtual and physical tables together
df = read_catalog_sql("""
    SELECT category, SUM(amount) as total
    FROM sales_summary
    GROUP BY category
""")
```

**Parameters:**

- `sql_query`: SQL query string to execute (required)
- `description`: Optional description for the node

Returns a `FlowFrame` backed by a catalog SQL reader node. The SQL dialect is Polars SQL, which supports standard `SELECT`, `WHERE`, `JOIN`, `GROUP BY`, `ORDER BY`, `HAVING`, `UNION`, subqueries, and window functions.

## Kafka Reading

Read messages from a Kafka topic using a stored Flowfile connection.

```python
import flowfile as ff

df = ff.read_kafka(
    "my-kafka-connection",
    topic_name="events",
    start_offset="earliest",
    max_messages=10_000,
)
```

**Parameters:**

- `connection_name`: Name of the stored Kafka connection (required)
- `topic_name`: Kafka topic to consume from (required)
- `max_messages`: Maximum number of messages to consume (default: `100_000`)
- `start_offset`: Where to start consuming: `"earliest"` or `"latest"` (default: `"latest"`)
- `poll_timeout_seconds`: How long to poll for messages in seconds (default: `30.0`)
- `value_format`: Message value format (default: `"json"`)
- `description`: Optional description for the node

Returns a `FlowFrame`.

## Database Reading

Read data from SQL databases using stored connections.

### Setup Connection

```python
import flowfile as ff

ff.create_database_connection(
    connection_name="my_db",
    database_type="postgresql",
    host="localhost",
    port=5432,
    database="mydb",
    username="user",
    password="pass"
)
```

### Read a Table

```python
df = ff.read_database(
    "my_db",
    table_name="users",
    schema_name="public"
)
```

### Read with SQL Query

```python
df = ff.read_database(
    "my_db",
    query="SELECT id, name FROM users WHERE active = true"
)
```

**Parameters:**

- `connection_name`: Name of a stored database connection (required)
- `table_name`: Table to read from
- `schema_name`: Database schema (e.g., "public")
- `database_name`: Database the table is in, for a connection that reaches several (Snowflake, SQL Server).
  Unset, the connection's default database. With a table the node reads `database_name.schema_name.table_name`,
  so a schema is required; a query runs as written.
- `query`: Custom SQL query (takes precedence over `table_name`)
- `description`: Optional description for the node

!!! note "Return Type"
    `read_database()` returns a `FlowFrame` (not a raw Polars `LazyFrame`). The result supports `.collect()` to materialize data, `.data` to access the underlying `LazyFrame`, and `open_graph_in_editor()` to visualize the pipeline in the UI.

The tested integration example reads a table and a query from PostgreSQL through a stored connection:

```python
--8<-- "docs/examples/integrations/database_read.py:example"
```

### DuckDB

DuckDB connections point at a local file — no host, port, or credentials:

```python
ff.create_database_connection(
    connection_name="local_duckdb",
    database_type="duckdb",
    database="/path/to/analytics.duckdb",
)

df = ff.read_database("local_duckdb", table_name="events")
```

The tested DuckDB example (runs fully in-process):

```python
--8<-- "docs/examples/integrations/database_read_duckdb.py:example"
```

### SQL Server

SQL Server connections use `database_type="mssql"` (default port 1433; the default schema is `dbo`):

```python
ff.create_database_connection(
    connection_name="analytics-sqlserver",
    database_type="mssql",
    host="sqlserver.example.com",
    port=1433,
    database="analytics",
    username="user",
    password="pass",
)

df = ff.read_database("analytics-sqlserver", schema_name="dbo", table_name="events")
```

The tested SQL Server example reads a table and a query through a stored connection:

```python
--8<-- "docs/examples/integrations/database_read_mssql.py:example"
```

### Denodo

Denodo connections use `database_type="denodo"` and go through Denodo's PostgreSQL-compatible
interface (default port 9996) with the standard psycopg2 driver. Use the Virtual DataPort virtual
database as `database`:

```python
ff.create_database_connection(
    connection_name="denodo-vdp",
    database_type="denodo",
    host="denodo.example.com",
    port=9996,
    database="analytics",
    username="user",
    password="pass",
    ssl_enabled=True,
)

df = ff.read_database("denodo-vdp", query="SELECT customer_id, revenue FROM customer_sales")
```

Reads and queries are supported; writing to Denodo has not been verified against a live server.

### Snowflake

Snowflake connections use `database_type="snowflake"`. `host` is the account (an identifier such as
`myorg-myaccount`, its `.snowflakecomputing.com` host, or a Snowsight link) and `password` is the
credential: an access token by default, or the private key file's text with `auth_method="key_pair"`.
`role` and `warehouse` are optional and fall back to the user's defaults in Snowflake:

```python
from pathlib import Path

ff.create_database_connection(
    connection_name="snowflake-sales",
    database_type="snowflake",
    host="myorg-myaccount",
    username="ETL_SERVICE",
    password=Path("rsa_key.p8").read_text(),
    auth_method="key_pair",
    warehouse="COMPUTE_WH",
    database="SALES",
)

df = ff.read_database("snowflake-sales", schema_name="PUBLIC", table_name="ORDERS")
```

The connection's `database` is optional and only a default: the role reaches every database it may use, and
`database_name` reads from another one:

```python
customers = ff.read_database(
    "snowflake-sales",
    table_name="CUSTOMER",
    schema_name="TPCH_SF100",
    database_name="SNOWFLAKE_SAMPLE_DATA",
)
```

For an encrypted key, pass `private_key_passphrase=`; it opens the key once and is not stored.
Browser sign-in (`auth_method="oauth"`) is refused from Python; create such a connection in the app and
read it by name. A pip install needs the driver: `pip install "flowfile[snowflake]"`. The sign-in methods,
the account formats and what the role needs are on the [Snowflake connections](../../visual-editor/connections.md#snowflake)
page.

## Connection Management

Set up cloud and database connections once, then reference them by name. See [Cloud Connection Management](cloud-connections.md).

## Examples

```python
import flowfile as ff

# Read local file
customers = ff.read_csv("customers.csv", description="Customer master data")

# Read from cloud
orders = ff.scan_parquet_from_cloud_storage(
    "s3://data-warehouse/orders/",
    connection_name="warehouse",
    description="Order history from data warehouse"
)

# Continue processing...
result = customers.join(orders, on="customer_id")
```


[← Previous: Introduction](index.md) | [Next: Writing Data →](writing-data.md)
