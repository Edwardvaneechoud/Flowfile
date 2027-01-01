# Output Operations

Output actions write the result of a flow, or show it on screen. Most have no output, so they end a branch.

| Action | What it does | Lite |
|---|---|:--:|
| [Write data](#write-data) | Save to a local CSV, Excel, Parquet, Arrow, NDJSON or Avro file | ● |
| [Write to Database](#database-writer) | Append to, replace, or create a database table | |
| [Write to cloud provider](#cloud-storage-writer) | Write to S3, Azure Data Lake or Google Cloud Storage | |
| [Write to Catalog](#catalog-writer) | Register the result as a catalog table others can query | ● |
| [Explore data](#explore-data) | Build charts interactively on the node's input | ● |
| [Flow Output](#flow-output) | Named exit point when this flow runs inside another | |
| [API response](#api-response) | Return this dataset as the body of an HTTP endpoint | |

● marks the actions that [Flowfile Lite](../../deployment/lite.md), the browser version, includes. There, **Write data** downloads a CSV, Parquet or Excel file.

## ![Write data](../../../assets/images/nodes/output.svg){ width="44" height="44" } Write data

Writes the table to a local file.

| Setting | Description |
|---|---|
| **File Path** | The folder and file name. |
| **File Format** | See the next table. |
| **Write Mode** | `overwrite` replaces the file, `new file` fails if it exists, and `append` adds rows (CSV only). |

### Format options

| Format | Extension | Options |
|---|---|---|
| CSV | `.csv` | **Delimiter** (default `,`) and **Encoding** (default `UTF-8`) |
| Excel | `.xlsx` | **Sheet Name** (default `Sheet1`) |
| Parquet | `.parquet` | Compression: `zstd` (default), `snappy`, `gzip`, `lz4`, `brotli`, `uncompressed` |
| Arrow IPC / Feather | `.arrow` | Compression: `uncompressed` (default), `lz4`, `zstd` |
| NDJSON | `.ndjson` | Compression: `uncompressed` (default), `gzip`, `zstd` |
| Avro | `.avro` | Compression: `uncompressed` (default), `snappy`, `deflate` |

## ![Write to Database](../../../assets/images/nodes/database_writer.svg){ width="44" height="44" } Write to Database { #database-writer }

<div class="ff-split" markdown>

<div markdown>
Writes the table to PostgreSQL, MySQL, SQLite, DuckDB, SQL Server, Snowflake or Denodo (untested).

For a walkthrough, see [Connect to PostgreSQL](../tutorials/database-connectivity.md).
</div>

![Database Writer settings](../../../assets/images/guides/nodes/database-writer-settings.png)

</div>

| Setting | Description |
|---|---|
| **Connection mode** | **Reference** uses a saved [connection](../connections.md) and is recommended. **Inline** takes the credentials in the node. Snowflake needs a [saved connection](../connections.md#snowflake). |
| **Database** | Snowflake only. Empty uses the connection's default. If you set it, set a schema too. |
| **Schema** | For example `public`. |
| **Table** | The table to write. |
| **Write Mode** | **Append** adds rows, **Replace** drops and recreates the table, **Fail** stops if the table exists. |

## ![Write to cloud provider](../../../assets/images/nodes/cloud_storage_writer.svg){ width="44" height="44" } Write to cloud provider { #cloud-storage-writer }

<div class="ff-split" markdown>

<div markdown>
Writes to AWS S3 and S3-compatible services such as MinIO, Azure Data Lake Storage and Google Cloud Storage.

Use a [saved connection](../tutorials/cloud-connections.md), or **No connection** for the credentials of the machine that runs Flowfile. [No connection](../tutorials/cloud-connections.md#no-connection) is not available on a multi-user server.
</div>

![Screenshot of the Cloud Storage Writer configuration](../../../assets/images/ui/screenshot_cloud_writer_output.png)

</div>

| Setting | Description |
|---|---|
| **File Path** | The full path with its scheme, such as `s3://bucket/folder/output.parquet`. For Delta it is the folder of the table. A path without a scheme fails the node. |
| **File Format** | CSV, Parquet, JSON or Delta Lake. |
| **Write Mode** | CSV, Parquet and JSON always replace what is at the path. Delta has the modes below. |
| **Delimiter** / **Encoding** | CSV only. |
| **Compression** | Parquet only: Snappy (default), Gzip, Brotli, LZ4 or Zstd. |

### Delta Lake write modes

| Mode | Description |
|---|---|
| **Overwrite** | Replaces all data in the table. |
| **Error if exists** | Fails if the table exists. |
| **Append** | Adds rows. Without **Track changes**, the columns must match the table's. |
| **Upsert** | Updates rows that match on the key columns and inserts the others. |
| **Update** | Updates rows that match on the key columns. |
| **Delete** | Removes rows that match on the key columns. |

- **Key columns** are required for Upsert, Update and Delete. Upsert and Update add columns the table does not have yet.
- **Partition by** applies when the write creates the table. Later writes must use the same partitioning.
- **Track changes** turns on [change tracking](../catalog/change-tracking.md), starting with this write. Clearing it does not turn tracking off. Not available with Overwrite.
- `gs://` paths do not support Upsert, Update, Delete and Track changes.

## ![Write to Catalog](../../../assets/images/nodes/catalog_writer.svg){ width="44" height="44" } Write to Catalog { #catalog-writer }

Saves the table in the [Catalog](../catalog/index.md), where others can query, chart and schedule it. A **physical** table is stored as a Delta table. A **virtual** table stores no data and is calculated when it is read.

| Setting | Description |
|---|---|
| **Table Name** | The name in the catalog. |
| **Catalog / Schema** | Where to save it. |
| **Description** | Optional. |

### Physical tables and write modes

| Mode | Description |
|---|---|
| **Overwrite** | Replaces all data in the table. |
| **Error if exists** | Fails if the table exists. |
| **Append** | Adds rows. |
| **Upsert** | Updates rows that match on the key columns and inserts the others. |
| **Update** | Updates rows that match on the key columns. |
| **Delete** | Removes rows that match on the key columns. |
| **SCD2** | Keeps the history of each row. See below. |

**Key Columns** are required for Upsert, Update, Delete and SCD2. **Track changes** turns on [change tracking](../catalog/change-tracking.md), starting with this write; clearing it does not turn tracking off. It is not available for Overwrite, SCD2 and virtual tables.

### SCD2: keeping history

Each write closes the rows that changed and adds their new versions, using four generated columns: `sk`, `valid_from`, `valid_to` and `is_current`.

| Setting | Description |
|---|---|
| **Business key columns** | The columns that identify a row. Required. |
| **Compare Columns** | The columns to check for changes. Empty checks all of them. |
| **Full Snapshot** | On, keys that are missing from the input are closed. Off by default, so they stay current. |
| **Output** | What the next node gets: the input rows (default), only the changed versions, or all current rows. Each includes the generated columns. |

An SCD2 table accepts only SCD2 writes, or an Overwrite that rebuilds it without history. An existing table without SCD2 cannot be switched to it: use a new name. See [Slowly Changing Dimensions](../catalog/slowly-changing-dimensions.md).

### Virtual tables

Reading a [virtual table](../catalog/virtual-tables.md) runs the steps of the flow that made it. The tab shows whether that is efficient:

- **Green check:** every step is lazy, so a read calculates only the rows and columns it needs.
- **Yellow warning:** some steps are not, so each read runs the whole flow. The steps are listed.

The flow must be registered in the catalog; otherwise the write fails.

### A table kept by another catalog

An Iceberg REST catalog that is [added to Flowfile's catalog](../catalog/index.md#a-catalog-from-elsewhere) shows its schemas here too. The table is created if it does not exist.

- Only **Overwrite** and **Append** are available. The other modes, **Virtual Table**, **Track changes** and **Partition by** are greyed out.
- The data must have the table's columns, and is cast to its types. A write never changes columns or partitioning.
- Only Iceberg format version 2 is supported.

```python
ff.write_catalog_table(orders, "orders_copy", namespace_full_name="polaris.sales", write_mode="append")
```

## ![Explore data](../../../assets/images/nodes/explore_data.svg){ width="44" height="44" } Explore data

Opens a drag-and-drop chart builder, [Graphic Walker](https://github.com/Kanaries/graphic-walker), on the data. The charts are saved with the node. It has no settings and no output.

Runs without a screen, such as the CLI and the scheduler, skip this node. To share a chart, make a [visualization](../catalog/visualizations.md) in the catalog. In Python this is [`ff.explore(frame)`](../../python-api/reference/native-nodes.md#explore).

## ![Flow Output](../../../assets/images/nodes/flow_output.svg){ width="44" height="44" } Flow Output

The exit point of a [subflow](../subflows.md). It becomes an output of the [Run Flow](combine.md#run-flow) node in the calling flow. A flow can have several.

| Setting | Description |
|---|---|
| **Output name** | The name the calling flow reads. Default `output`. |

## ![API response](../../../assets/images/nodes/api_response.svg){ width="44" height="44" } API response

Returns the table to the caller of a [flow published as an API](../catalog/flow-api.md). A published flow needs exactly one. In other runs it passes the data through.

| Setting | Description |
|---|---|
| **Orientation** | `records` returns a list of rows (default), `columns` a list per column. |
| **Max rows** | Optional. A flow that runs on a worker returns at most 10,000 rows. When rows are left out, the response has `truncated` set. |

---

[← Machine Learning](ml.md) | [Back to all actions](index.md)
