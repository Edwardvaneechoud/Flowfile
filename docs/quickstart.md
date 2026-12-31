# Quickstart

Install Flowfile and build one pipeline, on the canvas and in Python. It cleans a sales dataset: remove duplicate rows, keep the bulk orders, and total the income per city. This takes about ten minutes.

## Install

```bash
pip install flowfile
flowfile run ui
```

Your browser opens the Flowfile designer. If it doesn't, go to [http://127.0.0.1:63578/ui#/main/designer](http://127.0.0.1:63578/ui#/main/designer) manually. The desktop app, Docker, the browser version and building from source are on [Installation](installation.md).

## Choose your path

Both build the same pipeline.

<div class="ff-paths">
<a class="ff-path ff-path-teal" href="#your-first-flow-visually">
<strong>Build it visually</strong>
Drag nodes onto the canvas, preview each step, and save the result to the catalog. No code.
</a>
<a class="ff-path ff-path-purple" href="#the-same-pipeline-in-python">
<strong>Write it in Python</strong>
Build the same flow with a Polars-style API, and open it on the canvas.
</a>
</div>

---

## Your first flow, visually

The pipeline: **read → drop duplicates → filter → group by**.

![The finished sales pipeline on the canvas, with the Group by node selected and its five-row result in the data preview](assets/images/quickstart/sales_pipeline_overview.png)

!!! tip "Start from the finished flow"
    It ships with Flowfile: **Help & more → Templates → "Sales pipeline: clean, filter, aggregate"**. You can also [download it](assets/flows/sales_pipeline.yaml) as a `.yaml` file. The steps below build it by hand.

### 1. Create a flow

1. Run `flowfile run ui` and click **New flow** (later, the **+** after the flow tabs).
2. Save it under a name (for example `sales_analysis`).
3. Open **Flow settings** (the sliders icon in the toolbar) and set the options below.

!!! tip "See your data at every step"
    These flow settings give a data preview for every node:

    - **Execution Mode:** Development
    - **Execution location:** Auto (default worker)
    - **Show details during execution:** on

    ![Flow Settings for step-by-step previews: Description, Execution Mode Development, Execution location Auto (default worker), Show details during execution ticked, Parallel workers 4](assets/images/quickstart/flow_settings.png){ width="480px" }

<details markdown="1">
<summary>See it: the empty flow</summary>

![The empty flow after creation](assets/images/quickstart/start_page.png)

</details>

### 2. Read the data

This uses a sample file, [`supermarket_sales.csv`](https://raw.githubusercontent.com/edwardvaneechoud/Flowfile/main/data/templates/supermarket_sales.csv). It has 1,030 rows of sales, of which 30 are duplicates.

1. Drag **Read data** from the Input section onto the canvas.
2. Click the node, then **Browse** to your file.
3. Click **Run** (top toolbar), then click the node to preview the rows in the bottom panel.

<details markdown="1">
<summary>See it: the data preview after reading</summary>

![Preview after reading the CSV](assets/images/quickstart/read_csv.png)

</details>

### 3. Drop duplicates

1. Drag **Drop duplicates** from the Transform section and connect **Read data** to it.
2. Select all columns to compare whole rows.
3. Run — the sample data goes from 1,030 rows to 1,000.

<details markdown="1">
<summary>See it: after deduplication</summary>

![After Drop duplicates](assets/images/quickstart/after_drop_duplicates.png)

</details>

### 4. Filter to bulk orders

1. Drag **Filter data** onto the canvas and connect it.
2. Switch the filter to advanced mode and enter the formula:

    ```text
    [quantity] > 7
    ```

3. Run — 314 rows remain. `[column]` is how a [formula](users/formulas/index.md) refers to a column.

<details markdown="1">
<summary>See it: after the filter</summary>

![After the quantity filter](assets/images/quickstart/after_filter.png)

</details>

### 5. Group by city

1. Drag **Group by** from the Aggregate section and connect it.
2. Configure: group on `city`; aggregate `gross_income` twice — **Sum** named `total_income`, **Median** named `median_income`.
3. Run, and click the node — the preview shows one row per city with its total and median income.

<details markdown="1">
<summary>See it: the grouped result and the complete flow</summary>

![Data after Group by](assets/images/quickstart/after_group_by.png)

![The complete flow](assets/images/quickstart/result.png)

</details>

Save the flow with the **Save** button. A flow is a `.yaml` file, which you can also run without the app: `flowfile run flow <path>`.

### 6. Save the result to the catalog

1. Drag **Write to Catalog** from the Output section, connect it to **Group by**, pick the default namespace, and name the table (for example `sales_by_city`). Run once.
2. Open the **Catalog** tab: your table is there as a Delta table with schema, preview, and history.
3. Query it in the [SQL editor](users/visual-editor/catalog/sql-editor.md), or open it in a [visualization](users/visual-editor/catalog/visualizations.md) and chart income per city.
4. To keep the table current, [schedule the flow](users/visual-editor/catalog/schedules.md).

To get an Excel, CSV or Parquet file instead, use a **Write data** node.

---

## The same pipeline in Python

```python
--8<-- "docs/examples/sales_pipeline.py:example"
```

`result.collect()` returns the same five cities as step 5. Until then nothing runs: each call adds a node to a graph, which you can open on the canvas:

```python
ff.open_graph_in_editor(result.flow_graph)
```

<details markdown="1">
<summary>See it: the code-built pipeline on the canvas</summary>

![The pipeline opened in the visual editor](assets/images/quickstart/python_example.png)

</details>

Continue with the [Python API quickstart](users/python-api/quickstart.md) for expressions, joins, databases and cloud storage.

---

## Troubleshooting

<details markdown="1">
<summary><strong>Port 63578 is already in use</strong></summary>

Use another port with `flowfile run ui --port 8080`, or find what is using this one:

```bash
lsof -i :63578          # macOS/Linux
netstat -ano | findstr :63578   # Windows
```

It is often an earlier Flowfile session.

</details>

<details markdown="1">
<summary><strong>pip install fails</strong></summary>

```bash
pip install --upgrade pip
pip install flowfile
```

Flowfile supports Python 3.11–3.14. Check `python --version` if the resolver complains.

</details>

For anything else: [GitHub Discussions](https://github.com/edwardvaneechoud/Flowfile/discussions) for questions, [Issues](https://github.com/edwardvaneechoud/Flowfile/issues) for bugs.

## Where next

- [Coming from Excel](users/coming-from-excel.md) — VLOOKUP, pivot tables and IF formulas as nodes.
- [Build flows visually](users/build-flows-visually.md) — the canvas, formulas, delivering results and scheduling.
- [Analyze your data](users/analyze-your-data.md) — tables, SQL, charts and refreshes.
- [Work with external data](users/data-elsewhere.md) — databases, S3, Kafka and APIs.
- [Write Python](users/write-python.md) — the API, connections and running in CI.
- [Node Designer](users/visual-editor/node-designer.md) — build a node that Flowfile does not have.
- [Run Flowfile for a team](users/deploy-for-a-team.md) — install, secure, back up and upgrade a server.
