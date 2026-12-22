# Charts that belong to a dashboard

From `flowfile_core/CLAUDE.md`.

**Charts that belong to a dashboard** (`CatalogVisualization.dashboard_id`, migration 043, `catalog/services/visualizations.py`): a chart created with `VisualizationCreate.dashboard_id` (the caller must manage that dashboard) is the dashboard's own; an update never sets or clears it.
Such a chart is left out of the catalog tree (`services/namespaces.py`) and of search (`search/providers.py::visualizations`), while `GET /catalog/visualizations` and a table's chart list return it with `dashboard_id` and `dashboard_name`, the name only for a caller the dashboards list shows that dashboard to (`CatalogService._charts_out`, on every route that answers a chart; reading a chart or its table is not reading its dashboard, so anyone else gets the id alone): the frontend hides it in the Charts list by default, and the dashboard library reads its thumbnail from that listing.
`delete_dashboard` deletes the dashboard's own charts first, and `POST /catalog/dashboards/{id}/prune_charts` (manage on the dashboard; the editor calls it when it is left, since that is when its undo history ends) deletes the ones the stored layout no longer uses.
Both go through `_drop_own_charts`: "uses" is a tile's `viz_id` (chart, KPI and table tiles) and a filter's `datasource_viz_id`, read from the raw layout JSON (`_stored_chart_ids`; a layout that does not read logs a warning and prunes nothing), and a chart another dashboard's layout uses is released (owner cleared), never deleted; the other dashboards' layouts are read only when there is a chart to drop.
`POST /catalog/visualizations/{id}/detach` (manage on the chart or on its dashboard) clears the owner.
The foreign key is `ON DELETE SET NULL`, but SQLite does not enforce it and reuses row ids, so every path that deletes a dashboard row clears the column itself (`repository.delete_dashboard`, `project/importer.py::_delete_dashboards`).
Who may read a chart is unchanged: a dashboard grant does not grant its charts.
In a project folder a chart's file names its dashboard under `dashboard` (the `dashboard_uuid`, absent for a chart of its own), and `importer._assign_chart_dashboards` sets the owner after the dashboards import, since charts import first; a file can attach a chart only to a dashboard of the importing owner.
