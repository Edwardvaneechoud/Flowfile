---
title: Flowfile documentation
---

# Flowfile documentation

Flowfile is an open-source data platform with deeply integrated [AI](ai/index.md), built on [Polars](https://pola.rs). You build pipelines on a visual canvas or in Python, store the results as versioned tables in a catalog, and run them on a schedule.

## Install

```bash
pip install flowfile
flowfile run ui
```

The desktop app, Docker, the browser version and building from source are on [Installation](installation.md).

## Example

Remove duplicate rows, keep the orders of more than seven items, and total the income per city:

```python
--8<-- "docs/examples/sales_pipeline.py:example"
```

`result.collect()` returns the five cities. `ff.open_graph_in_editor(result.flow_graph)` opens the same pipeline on the canvas:

![The Flowfile designer after a run: a sales pipeline on the canvas, its Group By settings on the right and the five resulting rows below](assets/images/ui/designer-light.png#only-light)
![The Flowfile designer after a run: a sales pipeline on the canvas, its Group By settings on the right and the five resulting rows below](assets/images/ui/designer-dark.png#only-dark)

The [Quickstart](quickstart.md) builds this flow step by step, on the canvas and in Python. You can also [open it in your browser](assets/try-sales-pipeline.html) or [download it as `.yaml`](assets/flows/sales_pipeline.yaml).

## Find your way

| I want to | Read |
|---|---|
| Build my first flow | [Quickstart](quickstart.md) |
| Look up a node and its settings | [Data Actions](users/visual-editor/nodes/index.md) |
| Write a formula | [Formula language](users/formulas/index.md) and its [functions](users/formulas/functions.md) |
| Connect a database, cloud storage, Kafka or an API | [Connect your data](users/connect/index.md) |
| Store, query, chart and schedule tables | [Catalog](users/visual-editor/catalog/index.md) |
| Build pipelines in Python | [Python API](users/python-api/index.md) |
| Use AI to build or explain a flow | [AI Assistant](ai/index.md) |
| Run Flowfile on a server | [Deployment](users/deployment/index.md) |
| Move over from Excel or Alteryx | [Coming from Excel](users/coming-from-excel.md), [Coming from Alteryx](users/coming-from-alteryx.md) |
| Contribute or read the internals | [For developers](for-developers/index.md) |

Questions go to [GitHub Discussions](https://github.com/edwardvaneechoud/Flowfile/discussions), bugs to [Issues](https://github.com/edwardvaneechoud/Flowfile/issues). For a product overview, see [flowfile.io](https://flowfile.io).
