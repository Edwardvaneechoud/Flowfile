import type { PageHelpContent } from "../../components/common/PageHelpModal/types";

export const dashboardHelp: PageHelpContent = {
  title: "Dashboards",
  icon: "fa-solid fa-table-cells-large",
  sections: [
    {
      title: "Overview",
      icon: "fa-solid fa-info-circle",
      description:
        "A dashboard composes multiple saved visualizations on a single canvas so you can read them side-by-side and steer them with shared filters. Tiles live on a 12-column grid; every chart is computed live from the catalog table or SQL query behind its visualization.",
      features: [
        {
          icon: "fa-solid fa-table-cells-large",
          title: "Library",
          description:
            "Browse, open, edit, or delete dashboards from the Dashboards tab in the catalog. Each card shows tile count, namespace, and last-updated.",
        },
        {
          icon: "fa-solid fa-border-all",
          title: "Canvas",
          description:
            "A grid with a 40px row height. Drag tiles by their header and resize them from the corner; a tile stays where you put it.",
        },
        {
          icon: "fa-solid fa-shapes",
          title: "Tiles",
          description:
            "Four types: visualization tiles render a saved chart from the catalog, KPI tiles show one headline number, text tiles hold sanitized Markdown for headings and notes, and separators draw a horizontal rule between sections.",
        },
        {
          icon: "fa-solid fa-filter",
          title: "Filters",
          description:
            "Dashboard-wide filters bound to a catalog table. When active, every tile that reads from the same table re-renders with the filter applied. In edit mode, drag a filter by its grip to reorder the strip.",
        },
      ],
    },
    {
      title: "Canvas & grid",
      icon: "fa-solid fa-border-all",
      description:
        "Tiles are positioned on a grid in row units of 40px and stay where you drop them, so you can leave empty space between them. A tile dropped or moved onto others pushes them down. The hatched background only appears in edit mode — it's a guideline grid that disappears in the viewer.",
      features: [
        {
          icon: "fa-solid fa-up-down-left-right",
          title: "Drag to move",
          description:
            "Click and hold any tile's header (the move icon appears in edit mode) to reposition it on the grid.",
        },
        {
          icon: "fa-solid fa-up-right-and-down-left-from-center",
          title: "Drag to resize",
          description:
            "Grab the bottom-right corner of a tile to resize. Minimum size is 2×2 grid cells.",
        },
        {
          icon: "fa-solid fa-arrows-down-to-line",
          title: "Placing tiles",
          description:
            "A tile added from the Insert list with a click goes below the lowest tile; one dropped on the canvas takes that spot and pushes the tiles under it down, and one dropped below every tile lands right under them.",
        },
        {
          icon: "fa-solid fa-ruler-combined",
          title: "Default sizes",
          description:
            "The canvas is a 48-column grid with 40px rows. New visualization tiles spawn at half width and 6 rows; KPI tiles a quarter width and 3 rows; text tiles full width and 3 rows; separators a one-row full-width line, or a narrow 6-row bar when vertical. Reshape them right after dropping.",
        },
      ],
    },
    {
      title: "Tile types",
      icon: "fa-solid fa-shapes",
      description:
        "Each tile is a visualization (a saved chart from the catalog), a KPI (one headline number), a text block (Markdown), or a separator line. The three-dot menu in edit mode lets you edit the underlying chart, edit a KPI, edit text, or remove the tile from the dashboard. Removing a tile here does not delete the visualization from the catalog.",
      features: [
        {
          icon: "fa-solid fa-chart-column",
          title: "Visualization tile",
          description:
            "Renders a saved visualization. Re-fetches data when the underlying viz is edited and applies any dashboard filters that target it.",
        },
        {
          icon: "fa-solid fa-hashtag",
          title: "KPI tile",
          description:
            "One aggregate (sum, average, median, min, max, count or distinct count) of a column from a saved visualization's data source, with the dashboard filters applied — the chart's own filters are not. Optionally compared against a target or the previous period, coloured by whether higher or lower is better. Double-click it in edit mode, or use its menu, to configure the number and its size; right-click it or use Style to set the background and text colour.",
        },
        {
          icon: "fa-solid fa-pen-to-square",
          title: "Text tile",
          description:
            "Markdown with headings, lists, code, links, tables, images, blockquotes, horizontal rules. Sanitized through DOMPurify.",
        },
        {
          icon: "fa-solid fa-image",
          title: "Image tile",
          description:
            "A picture such as a logo, stored in the dashboard itself so it travels when the dashboard is shared or exported. Add one from the Insert list and choose a file, or drop a PNG, JPEG, WebP, GIF or SVG file onto the canvas. A large photo or screenshot is scaled down until it fits; an image may take 300 KB and a dashboard 2 MB of images, and a GIF or SVG is kept as it is. Its menu replaces the image, switches between fitting the whole image and filling the tile, and sets its alt text.",
        },
        {
          icon: "fa-solid fa-minus",
          title: "Separator",
          description:
            "A rule for splitting the page into sections, horizontal (full width) or vertical (one column). Right-click it in edit mode, or use its menu, to set the line colour, thickness and orientation; it renders as a plain line in view mode.",
        },
        {
          icon: "fa-solid fa-mouse-pointer",
          title: "Edit text",
          description:
            "Double-click a text tile (or click the pen icon) in edit mode to enter the editor; click outside or press the check icon to commit.",
        },
        {
          icon: "fa-solid fa-circle-info",
          title: "Tile notes",
          description:
            "Add note… in a chart, KPI, table or filter tile's menu puts a Markdown note (a definition, a source or a caveat) behind an ⓘ beside its title. Readers hover the ⓘ to read it, or click or tap it to keep it open; Esc or a click elsewhere closes it. Links in a note or a text block open in your browser, never in place of the dashboard. Save an empty note to remove it.",
        },
        {
          icon: "fa-solid fa-eye",
          title: "View-mode prose",
          description:
            "In view mode, text tiles render borderless and transparent so they read like part of the page rather than a card.",
        },
      ],
    },
    {
      title: "Datasources & filters",
      icon: "fa-solid fa-filter",
      description:
        "Each visualization tile resolves to one of two source types: a catalog table (filterable from the dashboard) or a SQL query (not filterable). The dashboard walks viz → catalog table on mount and surfaces the unique tables as datasources. Filters are bound to one datasource for their value list; scoped to that datasource they apply to every tile reading from the same table, scoped to all datasources they apply to every targeted tile with a same-named column of a compatible type — SQL-query tiles included.",
      features: [
        {
          icon: "fa-solid fa-calendar-days",
          title: "Date range",
          description:
            "Inferred for temporal columns. Pick a start and end; an empty range disables the filter.",
        },
        {
          icon: "fa-solid fa-arrows-left-right",
          title: "Numeric range",
          description:
            "Default for numeric columns. Min/max placeholders show the column's actual extents. You can switch to categorical for one-of selection.",
        },
        {
          icon: "fa-solid fa-list-check",
          title: "Categorical",
          description:
            "Multi-select with type-ahead. Up to 100 distinct values are loaded; if more exist, a +more hint lets you type custom values.",
        },
        {
          icon: "fa-solid fa-layer-group",
          title: "Scope",
          description:
            "This datasource: only tiles reading from the bound table. All datasources: any tile with a same-named column of a compatible type; other tiles are left alone. The dialog lists every tile with a check, or the reason it is skipped, and the field picker shows how many tiles each column reaches.",
        },
        {
          icon: "fa-solid fa-bullseye",
          title: "Apply to",
          description:
            "Target every eligible tile, or pick specific tiles; tiles the filter cannot reach are greyed out. Empty selection means all.",
        },
      ],
      tips: [
        {
          type: "warning",
          title: "Add filter is disabled until a tile is bound to a catalog table",
          description:
            "SQL-source tiles render but don't participate in dashboard filtering. Add at least one catalog-backed visualization first.",
        },
        {
          type: "warning",
          title: "Previous-period KPIs need a date range filter",
          description:
            "A KPI compared to the previous period uses the dashboard date range filter that applies to it and shifts that window back by its own length. Without one set, the KPI shows only its value.",
        },
        {
          type: "warning",
          title: "Untied filters need a datasource",
          description:
            "A filter showing the untied badge has no datasource bound — click the pencil to bind one.",
        },
      ],
    },
    {
      title: "Editor workflow",
      icon: "fa-solid fa-pen-ruler",
      description:
        "In edit mode the sidebar lets you insert tiles, the filter bar manages dashboard-wide filters, and the toolbar holds undo, redo and revert. Every change saves itself.",
      features: [
        {
          icon: "fa-solid fa-plus",
          title: "Insert sidebar",
          description:
            "Add a Markdown text block, a separator line or a KPI with one click, or pick any saved visualization. Tiles already on the canvas dim but can still be added a second time.",
        },
        {
          icon: "fa-solid fa-sliders",
          title: "Filter bar",
          description:
            "Add, edit, or remove filters. Changing a filter's field or kind clears its current state to avoid mismatched values.",
        },
        {
          icon: "fa-solid fa-pen-to-square",
          title: "Edit chart",
          description:
            "From the tile menu, open the saved-visualization viewer. On close, every tile bound to that viz is remounted and re-fetched.",
        },
        {
          icon: "fa-solid fa-floppy-disk",
          title: "Autosave",
          description:
            "Changes save automatically; the dot beside the name says whether they are saved. A new dashboard is created by its first change, so a New dashboard you leave untouched leaves nothing behind. Revert takes the dashboard back to how it was when you opened it.",
        },
      ],
      tips: [
        {
          type: "warning",
          title: "Leaving with changes that could not be saved asks first",
          description:
            "If a save failed, leaving the editor asks you to confirm before the changes are lost.",
        },
        {
          type: "success",
          title: "Tile state survives layout edits",
          description:
            "Tile IDs are stable across saves, so text-editor focus and filter values stick when you reposition.",
        },
      ],
    },
    {
      title: "Viewing",
      icon: "fa-solid fa-eye",
      description:
        "The viewer is read-only: you can't move tiles, add filters, or edit text. You can change filter values to explore the data — those changes apply immediately to every tile but are scoped to your session and reset on reload.",
      tips: [
        {
          type: "success",
          title: "Click Edit to switch to the editor",
          description:
            "The toolbar's Edit button takes you into the editor with the same dashboard loaded.",
        },
        {
          type: "warning",
          title: "Filter changes are session-only here",
          description:
            "Reload the page or click Back and your filters reset to the saved state. Save them from the editor if you want them to stick.",
        },
      ],
    },
    {
      title: "Quick reference",
      icon: "fa-solid fa-keyboard",
      tips: [
        {
          type: "success",
          title: "Drag tile by its header, resize from the bottom-right",
          description: "Use the move icon in the tile header to drag, and any corner to resize.",
        },
        {
          type: "success",
          title: "Double-click a text tile to edit",
          description:
            "Or click the pen icon in its header. Click outside the textarea or press the check icon to commit.",
        },
        {
          type: "success",
          title: "Tile menu → Edit chart, Remove from dashboard",
          description:
            "The three-dot menu in the tile header offers chart edit and tile removal in edit mode.",
        },
      ],
    },
  ],
};
