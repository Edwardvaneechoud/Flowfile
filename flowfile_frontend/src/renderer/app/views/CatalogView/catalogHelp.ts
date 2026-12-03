import type { PageHelpContent } from "../../components/common/PageHelpModal/types";

export const catalogHelp: PageHelpContent = {
  title: "Data Catalog",
  icon: "fa-solid fa-folder-tree",
  sections: [
    {
      title: "Overview",
      icon: "fa-solid fa-info-circle",
      description:
        "The Data Catalog is your central hub for tables, flows, runs and schedules. Organize assets into catalogs and schemas and explore data with the built-in SQL editor.",
      features: [
        {
          icon: "fa-solid fa-folder-tree",
          title: "Catalogs & Schemas",
          description:
            "Use catalogs for broad groupings (by team or domain) and schemas for finer separation within them",
        },
        {
          icon: "fa-solid fa-table",
          title: "Tables & Artifacts",
          description:
            "Register datasets as catalog tables to preview and track them centrally; artifacts produced by flows are versioned and linked to the run that created them",
        },
        {
          icon: "fa-solid fa-bolt",
          title: "Virtual Flow Tables",
          description:
            "Store no data on disk: a query runs the registered flow on demand. They show a bolt icon and a virtual badge in the tree",
        },
        {
          icon: "fa-solid fa-diagram-project",
          title: "Register Flows",
          description: "Publish flows to the catalog so they can be scheduled and monitored",
        },
        {
          icon: "fa-solid fa-clock-rotate-left",
          title: "Run History",
          description:
            "Every registered flow tracks its runs: status, duration, node-level progress, and snapshots of past states",
        },
        {
          icon: "fa-solid fa-calendar-days",
          title: "Schedules",
          description:
            "Run registered flows automatically with cron-based or table-trigger schedules",
        },
        {
          icon: "fa-solid fa-database",
          title: "SQL Explorer",
          description: "Query catalog tables directly using SQL to explore and validate your data",
        },
        {
          icon: "fa-solid fa-flask",
          title: "Sample Data",
          description:
            "Load a retail starter set with ready-made flows, or the TPC-H benchmark at the scale you need",
          link: { name: "catalog", query: { tab: "catalog", samples: "1" } },
        },
      ],
    },
    {
      title: "Quick Tips",
      icon: "fa-solid fa-lightbulb",
      tips: [
        {
          type: "success",
          title: "Use namespaces to organize assets",
          description:
            "Group related tables and flows into namespaces for a cleaner catalog structure.",
        },
        {
          type: "success",
          title: "Check run history for debugging",
          description:
            "The run history panel shows execution logs and errors for each registered flow.",
        },
        {
          type: "warning",
          title: "Flows must be saved before registering",
          description:
            "Save your flow in the Designer first, then register it here for scheduling.",
        },
      ],
    },
  ],
};
