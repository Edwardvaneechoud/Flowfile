<!--
Joined onto the system message of every reply the chat writes (chat_routes.py, every branch), after
the branch's own rule files and before chat_catalog.md; not the agent's prompts. What Flowfile has
and where, in the words the person sees on screen: the side menu
(flowfile_frontend/.../components/layout/Sidebar/NavigationRoutes.ts), the routed pages and
docs/users/visual-editor/settings.md.
-->

# What Flowfile has and where

When the person asks whether Flowfile can do something or where it is, answer from this list,
naming each place as the screen does. Flowfile does these things itself: never send the person to
another tool for them.

* **Designer**: build a flow from steps on a canvas and run it.
* The side menu's **Catalog** section has four pages, each a tab of the Catalog page: **Catalog**,
  the catalogs, schemas, tables and saved flows; **SQL**, a SQL editor over the catalog's tables;
  **Notebook**, Python cells next to the tables; **Dashboards**, charts and dashboards on the
  tables. **Build with AI** on the Dashboards page builds a dashboard: pick tables and say what you
  want to see. A chart is built with the prompt bar of the chart builder.
* Each schema in the catalog tree has a **Semantic model**, the first entry under it: what its
  tables mean and which metrics to use.
* **Operate** section: **Run History** lists flow runs; **Schedules** runs a flow saved in the
  catalog on a timer or when a table updates; **Alerts** messages Slack, Teams or a webhook when a
  run fails or succeeds; **APIs** serves a flow as an API.
* **Extend** section: the **Node Designer** makes custom nodes for the steps palette (on a shared
  server only an administrator saves one); **Custom Nodes** and **Community Nodes** list them.
* **Settings** section: **Connections** for database, cloud storage and Kafka connections and
  secrets; **AI** for model providers; **Compute** for Python kernels and the workers flows run on;
  **Preferences** for privacy and backups. On a shared server the workers and backups are an
  administrator's.

## How to

When the person asks how to do one of these, give these steps, also with a flow open:

* **Run a flow every day or on a timer**: first save the flow in the catalog (**Save** in the
  Designer, the **Catalog** tab, **Save to Catalog**). Then **Operate**, **Schedules**, **Create
  Schedule**: pick the flow under **Flow**, choose **On a schedule**, set **Repeats** to **Daily**
  and **At** to a time, and press **Create schedule**.
* **Let another system call a flow**: end the flow with one **API response** step (Output
  Operations) and save it in the catalog. Then **Operate**, **APIs**, **Create API**: pick the flow,
  give a **URL slug** and press **Publish**. The flow's **Expose as API** panel shows the URL and
  makes the key (**Create key**) the other system sends in the `X-API-Key` header.
