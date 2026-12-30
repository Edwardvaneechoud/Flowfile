# Analyze your data

This guide goes from raw data to a chart that stays current: shape the data on the canvas, save it as a catalog table, query and chart that table, and refresh it on a schedule.

![The analyst loop: a flow shapes raw data and publishes it into a catalog table, off which a SQL editor, a chart, and a schedule all hang; a refresh arrow loops from the schedule back to the flow, so the table and everything built on it stays current.](../assets/images/concepts/analyst-loop.svg)

## 1. Get the data in

Read a file with [Read data](visual-editor/nodes/input.md#read-data). For a database, a bucket or an API, use a [saved connection](visual-editor/connections.md); see [Work with external data](data-elsewhere.md).

To try this guide on sample data:

```bash
flowfile samples load retail
```

This creates a `Samples` catalog with 250,000 sales orders, their customers and products, a flow and a schedule. In the app it is under **Catalog → New → Sample data…**.

## 2. Shape it on the canvas

Drop duplicates, filter, join and aggregate, and check the data after each node. Conditions and new columns are [formulas](formulas/index.md). To keep large orders:

```text
[quantity] > 7
```

To label margins:

```text
if [gross_income] > 30 then "high" else "standard" endif
```

The [Quickstart](../quickstart.md#your-first-flow-visually) builds an example, which you can also [open in your browser](../assets/try-sales-pipeline.html).

## 3. Save it as a table

An exported file is a copy: it has no history and does not say how it was made. [Write to Catalog](visual-editor/nodes/output.md#catalog-writer) saves the result as a table that every query and chart reads. It keeps earlier versions, so you can still look up the numbers of March, and it links back to the flow that made it.

![Two ways to hand off a result: on the left a file export forks into v1, v2, and final_v3 emailed around until every inbox differs; on the right one versioned catalog table with lineage back to its flow, read live by the SQL editor, a chart, and a colleague.](../assets/images/concepts/export-vs-publish.svg)

## 4. Query and chart it

- The [SQL editor](visual-editor/catalog/sql-editor.md) queries and joins catalog tables.
- Save a query as a [virtual table](visual-editor/catalog/virtual-tables.md). It is calculated from the current data each time it is read.
- [Visualizations](visual-editor/catalog/visualizations.md) chart a table or a query result, and are stored in the catalog.

![One catalog table fanning out to its consumers — the SQL editor querying it, a chart built on it, and a saved virtual table derived from it: publish once, analyze many ways.](../assets/images/concepts/catalog-fan-out.svg)


To work in Python, open the table in a [notebook](visual-editor/catalog/notebooks.md) in the catalog, or use a script.

<details markdown="1">
<summary>In Python: save a table and read it back with SQL</summary>

```python
--8<-- "docs/examples/catalog_analysis.py:example"
```

</details>

## 5. Refresh it on a schedule

A [schedule](visual-editor/catalog/schedules.md) runs the flow at set times, or when a table it reads is updated. Queries and charts on the table then show the new data.

## 6. Move to code

The [Python API](write-python.md) builds the same flows, and a visual flow [exports as Python](visual-editor/tutorials/code-generator.md). A flow of transformations becomes Polars code without a `flowfile` import, apart from a few nodes that need a small `polars_*` package. A flow that reads or writes through connections keeps an `ff` import. Scripts and notebooks can read the same catalog tables.

---

**Start here:** `pip install flowfile`, then `flowfile samples load retail`, then `flowfile run ui`. Open **Catalog** and query the sample tables.
