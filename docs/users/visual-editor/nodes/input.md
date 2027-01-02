# Input Sources

Input actions read data into a flow. They have no incoming connection.

| Action | What it does | Lite |
|---|---|:--:|
| [Read data](#read-data) | Load a local CSV, Excel, Parquet, Arrow, NDJSON, Avro or Alteryx `.yxdb` file, gzipped or not | ● |
| [List files](#list-files) | Turn a folder's contents into a table of file metadata | |
| [Manual input](#manual-input) | Type or paste a small dataset directly | ● |
| [Read from Database](#database-reader) | Query a table or write SQL against a database | |
| [Read from cloud provider](#cloud-storage-reader) | Read from S3, Azure Data Lake or Google Cloud Storage | |
| [Read from Catalog](#catalog-reader) | Read a registered catalog table, physical or virtual | ● |
| [REST API](#rest-api-reader) | Fetch JSON from an HTTP endpoint, with auth and pagination | |
| [Kafka Source](#kafka-source) | Consume messages from a Kafka or Redpanda topic | |
| [Google Analytics](#google-analytics-reader) | Run a GA4 report | |
| [Flow Input](#flow-input) | Named entry point when this flow runs inside another | |

● marks the actions that [Flowfile Lite](../../deployment/lite.md), the browser version, includes. Lite also has **External Data**, for datasets the host page provides.

## ![Read data](../../../assets/images/nodes/input_data.svg){ width="44" height="44" } Read data

Reads a local file, or every file of one format in a folder.

| Setting | Description |
|---|---|
| **Path** | The file or folder. Can contain a flow parameter: `${data_dir}/file.csv`. |
| **Read** | **Single file** (default), or a **directory** scan that stacks the files into one table. |
| **File format** | The format of the files in the folder. Directory scan only. |
| **File path column** | Optional. Adds a column with the file each row came from. Directory scan only. |

| Format | Extensions | Notes |
|---|---|---|
| CSV | `.csv`, `.txt`, `.tsv`, and each with `.gz` | Settings below. |
| Excel | `.xlsx`, `.xls` | Settings below. |
| Parquet | `.parquet` | Read lazily. |
| Arrow IPC / Feather | `.arrow`, `.ipc`, `.feather` | Read lazily. |
| Arrow IPC stream | `.arrows` | What `write_ipc_stream` writes. |
| NDJSON | `.ndjson`, `.jsonl`, and each with `.gz` | One JSON record per line. Read lazily. |
| Avro | `.avro` | |
| Alteryx database | `.yxdb` | From the classic or the AMP engine. Not in Lite. |

### CSV settings

| Setting | Description |
|---|---|
| **Has Headers** | `yes` treats the first row as column names; `no` assigns `Column 1`, `Column 2`, … |
| **Delimiter** | The character separating values, such as `,`, `;` or `\t`. |
| **Encoding** | File encoding, such as `UTF-8` or `ISO-8859-1`. |
| **Quote Character** | The character around text fields, so delimiters inside them do not split the field. |
| **New Line Delimiter** | How line ends are detected, such as `\n` or `\r\n`. |
| **Schema Infer Length** | How many rows are scanned to infer column types. |
| **Truncate Long Lines** | Cuts lines that are too long instead of raising an error. |
| **Ignore Errors** | Skips rows that cannot be parsed. |

### Excel settings

| Setting | Description |
|---|---|
| **Sheet Name** | Defaults to the first sheet. |
| **Start Row** / **Start Column** | Zero-based index where reading begins. Default `0`. |
| **End Row** / **End Column** | Zero-based index where reading stops. `0` means read everything. |
| **Has Headers** | Treat the first row as column names. |
| **Type Inference** | On, each column gets a data type. Off, values come back as stored, which is faster. A sheet the fast reader cannot handle is read the slower way, and the run log says so. |

## ![List files](../../../assets/images/nodes/list_files.svg){ width="44" height="44" } List files

Returns one row per file in a folder, with its path, size and dates. It does not read the files; to read a whole folder, use a directory scan in [Read data](#read-data).

| Setting | Description |
|---|---|
| **Folder** | The folder to list. Accepts a flow parameter, e.g. `${data_dir}/incoming`. |
| **File types** | Extensions to keep (`csv`, `parquet`, …). Leave empty to list everything. |
| **Include** | List files, folders, or both. |
| **Hidden files** | Include dotfiles and hidden entries. Off by default. |
| **Search subfolders** | Descend into subfolders, up to **Max depth**. |
| **Max rows** | Cap the number of rows returned. |

The output always has these columns:

| Column | Type | Description |
|---|---|---|
| `file_name` | String | Name including the extension |
| `file_path` | String | Absolute path |
| `directory` | String | Absolute path of the containing folder |
| `relative_path` | String | Path relative to the folder you selected |
| `file_type` | String | Extension without the dot |
| `size_bytes` | Int64 | Size on disk |
| `last_modified` | Datetime | Last modification time |
| `created_date` | Datetime | Creation time |
| `is_directory` | Boolean | `true` for folders |

## ![Manual input](../../../assets/images/nodes/manual_input.svg){ width="44" height="44" } Manual input

A small table you type in or paste.

| Setting | Description |
|---|---|
| **Column name** | Typed in the header cell. |
| **Data type** | String, Date, Datetime, Time, Int64, Int32, Int16, Float64, Float32 or Boolean. String by default, and guessed again when you paste. |
| **Paste CSV/TSV** | Pastes delimited text. Choose the delimiter and whether the first row holds the headers. |
| **Edit JSON** | Shows the table as a JSON array of row objects. |

## ![Read from Database](../../../assets/images/nodes/database_reader.svg){ width="44" height="44" } Read from Database { #database-reader }

<div class="ff-split" markdown>

<div markdown>
Reads a table or a SQL query from PostgreSQL, MySQL, SQLite, DuckDB, SQL Server, Denodo or Snowflake.

**Validate Settings** checks the connection. For a walkthrough, see [Connect to PostgreSQL](../tutorials/database-connectivity.md).
</div>

![Database Reader settings](../../../assets/images/guides/nodes/database-reader-settings.png)

</div>

| Setting | Description |
|---|---|
| **Connection mode** | **Reference** uses a saved [connection](../connections.md) and is recommended. **Inline** takes the credentials in the node. Snowflake needs a saved connection. |
| **Database** | Snowflake only. Empty uses the connection's default. If you set it, set a schema too. |
| **Schema** | For example `public`. |
| **Table** | The table to read. |
| **Custom SQL** | A query to run instead of reading a whole table. The database does the filtering and aggregation in it. |

## ![Read from cloud provider](../../../assets/images/nodes/cloud_storage_reader.svg){ width="44" height="44" } Read from cloud provider { #cloud-storage-reader }

<div class="ff-split" markdown>

<div markdown>
Reads from AWS S3 and S3-compatible services such as MinIO, Azure Data Lake Storage and Google Cloud Storage.

Use a [saved connection](../tutorials/cloud-connections.md), or **No connection** for the credentials of the machine that runs Flowfile. [No connection](../tutorials/cloud-connections.md#no-connection) is not available on a multi-user server.
</div>

![Screenshot of the Cloud Storage Reader configuration](../../../assets/images/ui/screenshot_cloud_reader_input.png)

</div>

| Setting | Description |
|---|---|
| **File Path** | The full path with its scheme, such as `s3://bucket/folder/file.csv`. A path without a scheme fails the node. |
| **File Format** | CSV, Parquet, JSON or Delta Lake. |
| **Scan Mode** | One file, or every matching file in a folder. |
| **Has Headers**, **Delimiter**, **Encoding** | CSV only. |
| **Version** | Delta only. Reads an earlier version of the table. |
| **Read** | Delta only. Reads the whole table or only its changes. |

### Reading only what changed { #cloud-reading-changes }

A Delta table with [change tracking](../catalog/change-tracking.md#cloud-delta-tables) on can return its changes instead of its rows. **Read** offers **Full table** (default), **Changes since version** and **Changes since time**. The changes come with `_change_type`, `_commit_version` and `_commit_timestamp` columns.

- There is no "since last run" here. Use a flow parameter for the starting version or time.
- If tracking is off, the drawer offers **Enable change tracking**, and a run fails.
- Changes and **Version** cannot be combined. `gs://` paths do not support change reads.

## ![Read from Catalog](../../../assets/images/nodes/catalog_reader.svg){ width="44" height="44" } Read from Catalog { #catalog-reader }

<div class="ff-split" markdown>

<div markdown>
Reads a table from the [Catalog](../catalog/index.md): a physical table, or a [virtual table](../catalog/virtual-tables.md) that is calculated when the flow runs.
</div>

![Catalog Reader settings](../../../assets/images/guides/nodes/catalog-reader-settings.png)

</div>

| Setting | Description |
|---|---|
| **Catalog / Schema** | Where the table is. |
| **Table** | The table. Virtual tables have a bolt icon. |
| **History** | [SCD2](../catalog/slowly-changing-dimensions.md) tables only. See below. |
| **Read** | The whole table or only its changes. See below. |
| **SQL mode** | A query over all catalog tables by name, instead of one table. See the [SQL editor](../catalog/sql-editor.md). |

### Reading history from an SCD2 table

| History | Returns |
|---|---|
| **All records** (default) | Every version of every row. |
| **Active records** | The current version of each row. |
| **Active at a point in time** | The version that was current at that moment. |

Choose **Active records** when you want one row per business key.

### Reading only what changed

| Read | Returns |
|---|---|
| **Full table** (default) | The table as it is now. |
| **Changes since last run** | What was committed after the version this reader last processed. |
| **Changes since version** | What was committed after a version. |
| **Changes since time** | What was committed at or after a time. |

Changes come with `_change_type`, `_commit_version` and `_commit_timestamp` columns. Virtual tables, SCD2 tables, SQL mode and a pinned version do not support them. [Change tracking](../catalog/change-tracking.md) explains how to turn it on and how the position is kept.

### A table kept by another catalog

An Iceberg REST catalog that is [added to Flowfile's catalog](../catalog/index.md#a-catalog-from-elsewhere) shows its schemas and tables here too. Picking a table shows its columns, but no row count. The run reads the table with a temporary key from the other catalog, and Flowfile stores no storage key.

Such a table is always read whole and as it is now: **Read**, **Version** and **SQL mode** are not available for it. A table with equality deletes is refused.

```python
orders = ff.read_catalog_table("orders", namespace_full_name="polaris.sales")
```

## ![REST API](../../../assets/images/nodes/rest_api_reader.svg){ width="44" height="44" } REST API { #rest-api-reader }

Reads JSON from an HTTP endpoint and flattens it into a table.

| Setting | Description |
|---|---|
| **Method** | `GET` (default) or `POST`. |
| **URL** | The address to call. |
| **Query parameters** / **Headers** | Name and value pairs. |
| **JSON body** | The body of a `POST` request. |
| **Record path** | Where the list of records is in the response, such as `data.items`. Empty uses the top level. |
| **Authentication** | **None**, **API key**, **Bearer token** or **Basic**. The credential is a stored [secret](../catalog/secrets.md), used by name. |
| **Pagination** | **None**, **Cursor (next-page token)**, **Page number** or **Offset and limit**. |
| **Max pages** / **Max records** | Advanced. Where paging stops. 1000 pages by default, no record limit. |
| **Timeout** / **Max retries** | Advanced. 30 seconds and 3 retries by default. |

**Test request** sends one request and shows the status, the response and the columns. Click a list in the response to use it as the records. Without a test, the columns are found on the first run.

[REST APIs](../../connect/apis.md#rest-apis) covers authentication, [paging with a cursor](../../connect/apis.md#cursor-paging) and [debugging a request](../../connect/apis.md#debugging-a-request).

## ![Kafka Source](../../../assets/images/nodes/kafka_source.svg){ width="44" height="44" } Kafka Source

Reads JSON messages from a Kafka or Redpanda topic.

| Setting | Description |
|---|---|
| **Kafka Connection** | A saved [Kafka connection](../connections.md#kafka-connections). |
| **Topic Name** | The topic. **Fetch Topics** lists what the broker has. |
| **Start Offset** | Where to begin when no position is stored: `latest` (default) or `earliest`. |
| **Max Messages** | The most messages to read in one run. Default `100,000`. |
| **Poll Timeout (seconds)** | Default `30`. |
| **Sync Name** | Optional. Stores the position under this name, so each run reads only new messages. |

**Infer Schema** previews the columns from sample messages. **Reset Offsets** clears the stored position, and the next run starts at **Start Offset** again. See [Kafka](../../connect/kafka.md).

## ![Google Analytics](../../../assets/images/nodes/google_analytics.svg){ width="44" height="44" } Google Analytics { #google-analytics-reader }

Runs a Google Analytics 4 report.

| Setting | Description |
|---|---|
| **Google Analytics Connection** | A saved [connection](../../connect/apis.md#google-analytics), with a service-account key or OAuth. |
| **GA4 Property ID** | The property number, such as `123456789`. Filled from the connection when it has a default. |
| **Start Date** / **End Date** | `YYYY-MM-DD`, or `today`, `yesterday` or `7daysAgo`. Default `7daysAgo` to `yesterday`. |
| **Metrics** | At least one, such as `sessions` or `totalUsers`. |
| **Dimensions** | Optional, such as `date` or `pagePath`. |
| **Filters** | Conditions on the selected metrics and dimensions, combined with AND. Text matching ignores case unless `Aa` is on. |
| **Sort By** | Applied in the order listed. |
| **Row Limit** | Optional. Empty reads every row. |

Turn on **Cache Results** while you build, since reports can be slow.

## ![Flow Input](../../../assets/images/nodes/flow_input.svg){ width="44" height="44" } Flow Input

The entry point of a [subflow](../subflows.md). When another flow calls this one through [Run Flow](combine.md#run-flow), its data comes in here. When the flow runs on its own, the sample data is used.

| Setting | Description |
|---|---|
| **Input name** | The name the calling flow connects to. Default `input`. |
| **Sample data** | The table used when the flow runs on its own. |

---

[← All actions](index.md) | [Next: Transformations →](transform.md)
