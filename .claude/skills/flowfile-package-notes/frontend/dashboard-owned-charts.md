# Charts that belong to a dashboard

From `flowfile_frontend/CLAUDE.md`.

**Charts that belong to a dashboard** (`views/CatalogView/chartLibraryFilter.ts`, pure, vitest beside it): a chart made from inside the dashboard editor carries `dashboard_id` (`CatalogVisualization`), both from an AI build and from "New visualization" (`VisualizationEditor`'s `ownerDashboardId` prop, asked at Save).
A new dashboard has no row until its first edit, so `DashboardEditorView.ensureDashboardCreated` sends that create first (or waits for the autosave's own).
`libraryCharts` hides owned charts in the Charts list (`VisualizationsLibraryPanel.vue`) unless the header's switch is on (remembered in localStorage, shown only while owned charts exist); `chartsForDashboard` keeps another dashboard's charts out of the editor's pickers (`DashboardSidebarPicker.vue`, `TileSourcePicker.vue`, which read the open dashboard's id from `dashboards-store`); `ownerLabel` is the "On <dashboard>" tag on the library's and the table tab's cards.
`visualizationLibrary` still holds every chart, because the dashboard library's card previews and the editor's name map read it. "Keep as a chart" (the tile menu's `keep-chart` emit through `DashboardCanvas`, and the library card's menu) calls `catalogStore.detachVisualization`.
The editor's leave guard calls `catalogStore.pruneDashboardCharts` after a clean flush and never while a local draft is on offer: leaving is when the undo history ends, so a pruned chart cannot come back by undo.
Deleting a dashboard names how many charts go with it.
E2E: `tests/dashboard-ai.spec.ts`, `tests/dashboard.spec.ts`.
