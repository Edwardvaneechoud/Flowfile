# flowfile_core/hub_client/catalog.py, catalog/table_sources.py

From `flowfile_core/CLAUDE.md`.

`flowfile_core/hub_client/catalog.py`, `catalog/table_sources.py` — a remote catalog's rows beside this install's.
Every `/catalog` and `/shares` request passes `routes/catalog.py::_remote_rows`: one that names a negative id (a path segment, a query value or a top-level body key `id`/`*_id`) is answered by the remote catalog's same route with the ids made its own (`table_sources.relayed` → `hub_client.catalog.relay`), and its answer comes back with every key in `_ROW_REFERENCES` negated and rows marked `source: "hub"`.
**Saved work** (a notebook, a chart, a dashboard) is saved into a hub schema this way, with no publish step: `_ROW_REFERENCES` holds a chart's `catalog_table_id` and `dashboard_id` and a dashboard layout's `viz_id`, `table_id`, `datasource_id` and `datasource_viz_id`; a chart's `spec` and a notebook's `cells` (`_OPAQUE`) cross untouched in both directions, since an `id` inside them names no row.
A request for the hub that names a row of this install is a 422 before the hub is asked: a positive reference of saved work (`LocalRowNamed`, `_NEVER_LOCAL`, a tile's `table_id` inside a `layout`, and a positive `namespace_id` on the chart, dashboard and notebook routes), or a request on a local row (the first id in its path is positive) whose body names a remote one (`table_sources.MIXED_ROWS`); sent on, the hub would read the local id as one of its own.
**The remote catalog computes nothing**, so the routes in `_READ_HERE` are answered here: `/visualizations/{id}/compute` and `/fields` read the chart's row from the remote catalog as the person (`table_sources.chart_row`: its 403 is `Refused`, its 404 not found) and draw it like any chart, a table source through `table_row` and a vend, a SQL source through `object_storage_plan`; column stats of a remote table likewise.
`GET /catalog/visualizations`, `/dashboards` and `/notebooks` list the remote catalog's rows after this install's (`merged_rows`; `VisualizationOut`, `DashboardOut`, `NotebookOut` and `NotebookSummaryOut` carry `source`).
`_kept_plan_source` keys a table's plan on its path as well as its id.
Tests: `tests/hub_client/test_hub_saved_work.py` (the fake hub's `charts`/`dashboards`/`notebooks` in `conftest.py`) and `test_hub_charts_drawn.py` (MinIO and the session worker).
