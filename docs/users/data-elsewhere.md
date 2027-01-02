# Work with external data

This guide covers data in databases, cloud storage, Kafka, REST APIs and Google Analytics: connect once, read it in a flow, and write results back. Everything works on the canvas without code. The Python calls do the same from a script.

## 1. Connect once, reference everywhere

A connection holds the host, the credentials and the way to sign in. You save it once under a name, and it is stored [encrypted](visual-editor/catalog/secrets.md). Flows and Python code use the name, so a flow file holds no password, and a new password is changed in one place.

![One encrypted connection store in the middle holds named connections — warehouse, data-lake, events — while flows on the canvas and Python scripts around it reference those connections by name only; rotating a credential once updates every reference.](../assets/images/concepts/connection-store.svg)

A cloud connection can also use the credentials of the machine, such as an `aws-cli` profile. [Connections](visual-editor/connections.md) describes the form for each type, and the [connector matrix](connect/index.md) lists every source and target.

## 2. Read from the source


| Source | Node | Python |
|---|---|---|
| PostgreSQL / MySQL / SQLite / DuckDB / SQL Server / Denodo / Snowflake | Read from Database | `ff.read_database` |
| S3 / ADLS / GCS (CSV, Parquet, JSON, Delta) | Read from cloud provider | `ff.scan_parquet_from_cloud_storage`, … |
| A Kafka / Redpanda topic | Kafka Source | `ff.read_kafka` |
| A REST endpoint | REST API | `ff.read_api` |
| Google Analytics 4 | Google Analytics | — |

Reading a database in Python:

```python
--8<-- "docs/examples/integrations/database_read.py:example"
```

For the same steps in the app, see the [database](visual-editor/tutorials/database-connectivity.md) and [cloud storage](visual-editor/tutorials/cloud-connections.md) walkthroughs.

## 3. Combine sources

After reading, the data is a normal table in the flow: you can join orders from Postgres with a product file from S3. Two things to know:

- **A database can do part of the work.** Read from Database takes a query, so you can filter and aggregate there and read fewer rows.
- **Kafka reads only new messages.** Each run continues where the last successful run stopped. [Reset Offsets](connect/kafka.md) starts over.

## 4. Write the result

Write to a database, to cloud storage, or to Flowfile's [catalog](visual-editor/catalog/index.md). Writing to S3 in Python:

```python
--8<-- "docs/examples/integrations/cloud_storage_s3.py:example"
```

A Delta table on S3 or ADLS can also be updated by key (upsert, update, delete). With **Track changes** on, a later read can return only the rows that changed. See [Change Tracking](visual-editor/catalog/change-tracking.md#cloud-delta-tables).

## 5. Keep it up to date

Make one small flow per source that reads the data and saves it in the catalog, and put each on a [schedule](visual-editor/catalog/schedules.md). Kafka topics can [sync into catalog tables](connect/kafka.md#kafka-to-catalog-sync) the same way. Flows that use those tables can run when a table is updated.

![Postgres, S3, Kafka, and Google Analytics each feed a small scheduled sync flow that publishes into versioned catalog tables; downstream flows, charts, and dashboards hang off those tables via table-triggers and refresh in a cascade whenever fresh data lands.](../assets/images/concepts/sync-architecture.svg)

## 6. Working in a team

On a [server](deployment/docker.md) you can [share a connection with a group](deployment/sharing.md). Members run flows with it but never see the password. Someone who changes the host of a shared connection must enter the credentials again.

---

**Start here:** [Connect to a PostgreSQL database](visual-editor/tutorials/database-connectivity.md).
