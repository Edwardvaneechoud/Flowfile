# Visualizations

Save interactive charts in the catalog and reopen them whenever you need them. A visualization sits on top of a catalog table or an inline SQL query and is built with [Graphic Walker](https://github.com/Kanaries/graphic-walker), so dragging fields onto axes, switching aggregations, and filtering happen live against the underlying data.

!!! info "Limited in Flowfile Lite"
    The browser-only [Flowfile Lite](../../deployment/lite.md) edition can explore data interactively with Graphic Walker (the **Explore Data** node), but **saving visualizations to the catalog** requires the full desktop/server build.

![Visualizations library](../../../assets/images/guides/catalog/visualizations-library.png)
*The Visualizations library — saved charts as cards with thumbnails, filtered by namespace.*

---

## What a visualization is

A visualization is a saved chart specification — not a copy of the data. It contains:

| Field | What it stores |
|-------|----------------|
| Name and description | How you find it in the library |
| Chart spec | The Graphic Walker layout (axes, marks, filters, multi-tab dashboards) |
| Source | Either a **catalog table** or an inline **SQL query** |
| Namespace | Where it lives in the catalog tree (independent of the source's namespace) |
| Thumbnail | A small PNG captured at save time, used to preview cards in the library |

Because the data isn't embedded, every time you open a saved visualization it queries the **current** state of the source. Updating the underlying table immediately changes what the chart shows.

---

## Creating a visualization

There are two starting points.

### From a catalog table

1. Open a table's detail panel in the Catalog.
2. Switch to the **Visualizations** tab and click **Create Visualization**.
3. The Graphic Walker editor opens with the table's columns already available as fields.
4. Drag fields onto the axes, pick the chart type, set filters and aggregations.
5. Click **Save** and give the visualization a name.

### From a SQL query

1. Open the [SQL Editor](sql-editor.md).
2. Run any query you want as the source.
3. Click **Save as Visualization**.
4. The editor opens with the query's result columns as fields.
5. Build the chart and save.

The chart will re-execute the SQL each time it's opened, so it always reflects the latest data in the referenced tables.

### Describe a chart

With [AI set up](../../../ai/providers.md), a box above the chart builder makes a chart of a catalog table from a description. Type what you want to see and press **Generate**. With a chart open, describe the change instead.

---

## The Visualizations library

The catalog's **Dashboards** tab lists every saved visualization across all namespaces under **Charts** (the tab opens on **Dashboards**). Each card shows:

- The chart's thumbnail
- Name, source type (table / SQL), and the source's name
- Last-edited timestamp

Click a card to open the visualization in viewer mode. From there you can edit, rename, or move it between namespaces.
![Design visual](../../../assets/images/guides/catalog/design-visual.png)

A per-table view is also available from each table's detail panel — that one only lists visualizations whose source is that table.

### Charts that belong to a dashboard

A chart made from inside a dashboard, with **New visualization** in the editor's side panel or by **Build with AI**, belongs to that dashboard:

- It is not listed in the Visualizations library, the catalog tree or search. The switch **Include charts on dashboards** in the library's header lists these charts too, each tagged with its dashboard. A table's detail panel always lists them, tagged the same way, because deleting the table deletes them.
- It is deleted with its dashboard. One that the dashboard no longer uses (its tile was removed, or an AI build was undone) is deleted when you leave the dashboard editor.
- **Keep as a chart**, in the tile's menu and in the chart's menu in the library, makes it a chart of its own: listed in the library and kept when the dashboard goes.
- Other dashboards do not offer it in their chart pickers. Keep it as a chart first to use it on a second dashboard.

A chart made in the library or from a table, and added to a dashboard afterwards, stays a chart of its own.

---

## Build a dashboard page with AI

**Build with AI**, beside **New dashboard** and in the dashboard editor, makes a page that answers a question.

1. Select up to six catalog tables or saved queries. Each chart reads one of them, so save a query first to chart a join.
2. Type your question. Mention a filter if you want one, such as "per month".
3. Press **Build page**.

You can also select tables in the catalog tree, right-click one and choose **Build dashboard with AI**.

The page has up to four KPIs, eight charts and three filters, with a summary at the top. The numbers in the summary come from queries Flowfile runs on your tables. With **Send data values** off, the text describes the charts and draws no conclusions.

The page fills an empty dashboard, or becomes a new tab on one that has charts. One undo removes it. Afterwards the dialog lists the charts it left off and the ones it could not build, with the reason.

---

## Editing and reorganising

From a visualization's detail panel you can:

- **Edit** the chart spec — opens Graphic Walker again with the saved layout pre-loaded.
- **Rename** or change the description.
- **Move** the visualization to a different namespace. The source link is unaffected — a visualization can live anywhere in the catalog tree, regardless of where its source table lives.
- **Update the thumbnail** — saving an edited chart re-captures the thumbnail automatically. Thumbnails are capped at 500 KB; an oversized one is dropped (with a console warning) and the card falls back to the chart-type icon.
- **Delete** — removes only the visualization. The underlying table or SQL is never touched.

---

## What happens when the source changes

A visualization is a pointer to its source, not a copy. Concretely:

- **Source table updated** — the chart shows the new data on next open. No save required.
- **Source table deleted** — the visualization becomes "orphaned". It still appears in the library but the source name shows as missing; opening it for edit will fail until you reassign or delete it.
- **Source schema changed** — fields that no longer exist drop out of the saved spec; the chart re-renders with the remaining ones.
- **SQL source's referenced tables change** — the SQL is re-resolved on every open, so renaming or reassigning a referenced table can either fix or break a visualization depending on the change.

---

## Multi-tab dashboards

Graphic Walker supports multiple chart tabs in a single workspace. Flowfile saves the whole workspace, so a single visualization entry can carry several charts. Switch between them in the editor exactly the way Graphic Walker normally allows; the saved spec round-trips all tabs.

---

## Related documentation

- [Catalog overview](index.md) — namespaces, tables, and registration
- [SQL Editor](sql-editor.md) — building SQL queries as visualization sources
- [Virtual Flow Tables](virtual-tables.md) — using flow-produced tables as visualization sources
- For developers: [Visualizations & Graphic Walker (architecture)](../../../for-developers/visualizations.md)
