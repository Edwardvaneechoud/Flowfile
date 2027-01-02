# Connect your data

Every source Flowfile can read and every place it can write, with a link to the setup.

A connection is saved once under a name. A reader or writer node uses it by that name, and so does the matching `ff.*` function in the [Python API](../python-api/index.md).

## Connector matrix

| Connector | Reads | Writes | Where configured | Setup |
|---|---|---|---|---|
| PostgreSQL / MySQL / SQLite / DuckDB / SQL Server | yes | yes | Connections → Database | [Databases](../visual-editor/tutorials/database-connectivity.md) |
| Denodo | yes | untested | Connections → Database | [Denodo](../visual-editor/connections.md#database-connections) |
| Snowflake | yes | yes | Connections → Database | [Snowflake](../visual-editor/connections.md#snowflake) |
| Cloud storage (S3 / ADLS / GCS) | yes | yes | Connections → Cloud Storage | [Cloud storage](../visual-editor/tutorials/cloud-connections.md) |
| Kafka / Redpanda | yes | no | Connections → Kafka | [Kafka](kafka.md) |
| REST API | yes | no | REST API Reader node (inline) | [REST APIs](apis.md#rest-apis) |
| Google Analytics 4 | yes | no | Connections → Google Analytics | [Google Analytics](apis.md#google-analytics) |
| Data catalog (Delta Lake) | yes | yes | Catalog Reader / Writer nodes | [Catalog](../visual-editor/catalog/index.md) |
| Saved secrets & connections | — | — | Connections page | [Connections](../visual-editor/connections.md) · [Secrets](../visual-editor/catalog/secrets.md) |

[Flowfile Lite](../deployment/lite.md), the browser version, has none of these. It works with files you load in the browser.

## Databases

The **Read from Database** node (`ff.read_database`) reads a table or runs a query. **Write to Database** (`ff.write_database`) writes a table. Passwords are stored encrypted.

See [Databases](../visual-editor/tutorials/database-connectivity.md) for the connection form and worked reader/writer examples. Snowflake signs in with a browser sign-in, an access token or a key-pair instead of a password; [Snowflake](../visual-editor/connections.md#snowflake) covers the three.

## Cloud storage

Read and write CSV, Parquet, JSON and Delta on **Amazon S3**, **Azure Data Lake Storage (ADLS)** and **Google Cloud Storage (GCS)**. A connection uses stored keys or the cloud credentials of the machine.

Iceberg tables work through an Iceberg REST catalog:

- In the designer, [add the catalog to Flowfile's catalog](../visual-editor/catalog/index.md#a-catalog-from-elsewhere) and use **Read from Catalog** and **Write to Catalog**.
- In Python, name the table and the catalog's address. See [An Iceberg table kept by a REST catalog](../python-api/reference/reading-data.md#an-iceberg-table-kept-by-a-rest-catalog).

Paths are full URIs (`s3://`, `az://`, `abfss://`, `gs://`). A node can also run with no connection on the credentials of the machine running Flowfile, except on a multi-user Docker server, where every cloud node needs a saved connection.

See [Cloud storage](../visual-editor/tutorials/cloud-connections.md) for provider-specific setup and [running without a connection](../visual-editor/tutorials/cloud-connections.md#no-connection).

## Kafka

The **Kafka Source** node (`ff.read_kafka`) reads JSON messages from a Kafka or Redpanda topic. The broker keeps the position per consumer group, so a scheduled flow reads only what arrived since its last run. There is no Kafka writer.

See [Kafka](kafka.md) for the connection form, security options, and a runnable example.

## REST APIs and Google Analytics

The **REST API Reader** node (`ff.read_api`) fetches JSON from an HTTP endpoint with configurable authentication and pagination. The **Google Analytics** reader pulls GA4 property reports through a stored OAuth or service-account connection. Both are read-only.

See [REST APIs and Google Analytics](apis.md).

## Catalog

The [catalog](../visual-editor/catalog/index.md) is Flowfile's own storage, in Delta Lake format. **Read from Catalog** reads a table from it and **Write to Catalog** saves one.
