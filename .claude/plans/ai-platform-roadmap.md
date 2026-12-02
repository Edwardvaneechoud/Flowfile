# Flowfile as an AI platform: roadmap

Written 2026-12-02 from six read-only code audits of branch `improve/ai-chat` (same as `main`). Updated the same day to include the design note "a metric defined as a flow". What changed is listed in section 12.

**How to read the evidence.** Findings marked *checked* were confirmed by me against the code. Everything else is a scout's reading or the design note's. Line counts and success targets are estimates set before any work; none are measurements. Nothing was run in the app.

---

## 1. The idea in one paragraph

Today Flowfile is a visual tool with AI features attached to individual pages. The goal is the reverse: an agent that can do everything Flowfile can do, with the canvas, catalog, runs and dashboards as the places where a person watches, reviews and approves its work. That needs two things that do not exist yet: **one set of actions** the agent can call across the whole product, and **one runtime** that runs a task independently of any open page. The semantic model is what makes the agent's answers trustworthy, and the **metric loop** in section 5 is how it grows.

---

## 2. Where Flowfile is today

### What already points the right way

- **A safe way for a model to build flows.** Simple build has the model write FlowFrame code. Core turns that code into nodes without ever executing it. It works with the on-device model.
- **Staged changes.** The planner agent stages its steps and bundles them into one diff that a person accepts or rejects as a whole. It becomes one undo step.
- **A change feed.** Every window follows edits made elsewhere, so a person can watch an agent work on a flow.
- **A semantic model with review built in.** Descriptions, joins and metrics are proposals until a person accepts them. Anything written by AI is recorded as such and always waits for review.
- **A flow's output is already a dataset.** A catalog writer in virtual mode registers a virtual table, and the semantic model can put a metric on it. A flow that is lazy up to its writer is inlined as a plan, with nothing run. *(checked)*
- **Asking a metric already works.** The model picks a metric, dimensions and an intent from a menu. Code builds the query, runs it on the worker and writes the sentence. No result row reaches the model. *(checked)*
- **Access and confidentiality rules.** The catalog is private by default on a server, and one function (`read_withheld`) decides what may never be shown to a model.
- **Stable addresses.** Search results carry `flowfile://` links, and the frontend can already open any such link as a page.
- **A propose-only MCP server in glosslayer** with four tools: search the model, get its context, propose a fact, read review status. *(checked)*
- **Headless runs and a scheduler.**

### What is in the way

- **The agent can only touch a flow.** Its tools are graph edits, schema reads and code generation. There is nothing for the catalog, runs, schedules, SQL or dashboards. *(checked)*
- **No AI surface on the canvas knows the catalog.** It cannot see which tables exist, what columns mean, or which metrics are defined. *(checked)*
- **A metric is one expression over one table.** Anything that needs a filter, a join and a derived column first has to be prepared somewhere else. There is no way to say "this flow is the metric".
- **Agent sessions are stored per flow**, and the change feed is per flow. A task that spans several flows has nowhere to live. *(checked)*
- **Charts can only be made in a browser.** The step that turns the model's chart request into a saved chart exists only in TypeScript. *(checked)*
- **Dashboard AI ignores the semantic model.** A chart request can express one column under one of seven aggregates, so an approved metric or a ratio cannot be a tile.
- **Flowfile serves no MCP endpoint of its own.** Only a tool definition for search exists; nothing serves it. *(checked)*
- **Every page built its own AI plumbing.** Eight frontend stores each keep their own "AI is off" flag, and the backend has five separate provider-resolution functions. *(checked)*
- **Nothing measures flow-building quality.** An eval tool exists for charts only. *(checked)*
- **Global search cannot answer a question.** Every word must match a name, and it indexes no descriptions, metrics or synonyms. *(checked)*

---

## 3. Fix first: three confidentiality gaps

These exist now and are independent of the roadmap. All are small.

1. **Canvas samples and live agent observations.**
   Sample rows sent to the model are not checked against Confidential or Restricted columns. The paths are `_attach_samples` in `ai/context/builder.py` and `_extract_sample_rows` in `ai/agents/live_observation.py`. *(checked: neither calls the rule)*

2. **Dashboard story route.**
   It runs a query the browser supplies. The filter looks for confidential column names as exact strings, so a measure written as an expression such as `SUM(salary)` passes and its result reaches the model. It needs a crafted request from someone who can already read the table, so it leaks to the model provider, not between users. *(checked by reading; not run)*

3. **Filter values when data sending is off.**
   Values typed into chart filters still reach the model in chart and story prompts. *(scout's reading)*

Related: the developer doc says nothing is withheld when glosslayer is missing, while the code withholds everything. And no test covers a column that is only *proposed* as Confidential. *(both checked)*

Gap 2 is the same question the design note leaves open: may an aggregate over a withheld column, such as `sum(salary)` by department, be sent to a model? PR 1 answers "no" everywhere, which matches "fails closed". Allowing it above a minimum group size would be a later, deliberate relaxation.

---

## 4. The target architecture

Read top to bottom:

```
 in-app agent | MCP agent | unattended agent
                    |
              Agent runtime
        (tasks, budgets, task feed)
                    |
              Action surface
   validate > policy > handler > filter > audit
                    |
     existing services (catalog, semantic,
     search, flows, runs, dashboards)
                    |
               Review layer
   (diffs, proposals, approvals: a person accepts)
```

### Action surface

A new package in core, kept outside `ai/` so external agents can use it even when the in-app AI is switched off.

An **action** is one typed operation, for example "describe this table" or "propose an edit to this flow". Every action:

- runs as the calling user, with that user's access;
- passes its output through the confidentiality rule;
- writes one audit row.

Each action has a **tier**:

- **Read.** Looks, changes nothing.
- **Propose.** Creates something a person must accept.
- **Apply.** Changes something that can be undone.
- **Outward.** Irreversible or reaches outside (run a flow with writers, delete a table, share, push). Always needs a person.

### Three callers, one surface

- **In-app agent:** up to apply.
- **External agent over MCP** (Claude Code and others): read and propose by default.
- **Unattended agent** (triggered by a schedule or an event): never above propose.

### Code is how the agent builds; the diff is how a person reviews

The agent writes FlowFrame cells. The interpreter that never executes code turns them into a staged diff. A person accepts. One dialect serves on-device and cloud models, and one review screen serves every build path.

### Tasks replace flow-bound sessions

A task is stored in the database. It survives a restart, can touch several flows, and streams its progress to any window.

### The rules a model works under

Taken from the design note and adopted for the whole action surface:

- It names metrics and dimensions from a menu. It never writes SQL.
- It proposes facts. It never accepts them.
- It receives aggregates and distinct values, capped. It never receives raw rows. *(This one conflicts with today's canvas; see section 8.)*
- Confidential and Restricted columns are kept from it, and the check fails closed.
- Values it reads are data, not instructions. They arrive as JSON in a tool result, cut and scrubbed.

### Kept out of the surface entirely

Secrets and connection credentials, raw SQL writes, custom node install, kernel code execution, admin routes, git push, publishing shares, and accepting semantic facts.

---

## 5. The metric loop

This is the part of the platform where AI and people build shared meaning.

```
 define        person, rules, or AI
    |
 proposal      a metric, join or description
    |
 review        a person accepts
    |
 accepted      the model of the business
    |
 ask           Ask tab (people), query tool (agents)
    |
 read          a sentence and rows; rows in context
    |
 (the agent proposes a new or better metric: back to the top)
```

### The missing input side: a Metric node

A metric today is one expression over one catalog table. The proposal: that table may be the output of a flow, declared by a **Metric node** at the flow's end.

```
 Read orders
   > Filter paid
   > Join customers
   > Formula net
   > Metric: revenue
        measure     sum(net)
        time        order_date
        dimensions  country, segment
```

- **The flow hands over rows, not the number.** "Sales by city" needs `city` to be a column at ask time. So the metric stays an expression over the flow's rows, and every question that works today works unchanged.
- **The node is a virtual catalog writer plus a declaration.** Saving it registers the flow's output as a dataset and proposes the metric. Review, history, the compiler and the Ask tab stay as they are.
- **The declared dimensions are the menu** a question may group by or list.
- **Code form:** `frame.as_metric("revenue", measure="sum(net)", time="order_date", dimensions=[...])`, so a metric written in code opens on the canvas and back.

### Why this matters for the agent

Defining a hard metric becomes a flow-building task, which is what the agent does. It stages a flow ending in a Metric node. A person accepts the diff. The metric lands in the review queue. That is two review gates, and both already exist.

### What I checked in the note

- Virtual tables, lazy inlining (`held_virtual_flow_table`) and the producer fingerprint (`_producer_fingerprint`) exist as described.
- glosslayer's `register_attribute` exists, so Flowfile can store the flow's file hash with the fact without changing glosslayer.
- **glosslayer already has a `stale` status** meaning "the underlying data changed; needs re-review". Flowfile's reads already treat stale facts as live, and the confidentiality rule counts them. A changed flow can mark its metric stale instead of inventing a new state.

### Where the note differs from today's code

1. **Registration happens when the flow runs, not when it is saved.** The virtual write sits in the run-time write path and needs the flow linked to a catalog registration. *(my reading of `catalog_write.py`; I did not trace the caller)* Registering at save is new behaviour. It matters because agents may not run flows.
2. **The agent may not place catalog writers.** `catalog_writer` is on the blocked list for AI. A Metric node writes no data, so it should be allowed as a propose-tier action, but that is an explicit exception to make.
3. **glosslayer's MCP server has no execute hook** in 0.2.2. The query tool needs a change in glosslayer, or Flowfile serves the tool itself (see PR 5).
4. **The fingerprint only exists for lazy producers.** That fits the note's recommendation to refuse flows with a kernel or Python script node in the first version.

---

## 6. The sequence

Each item is one pull request under 4,000 lines unless it says two.

### Foundations

**PR 1. Trust fixes** (about 2,000 lines)
- The three gaps in section 3, the missing test, the doc fix.
- Audit rows for chat, Simple build, chart and dashboard calls, which write none today.
- A page where a person can read the AI audit trail. None exists.
- A test pinning that AI-placed nodes act as the right user (see section 9).
- *Done when:* zero leaking cases in a fixed test matrix.

**PR 2. Evals** (two PRs, about 1,800 and 2,000 lines)
- A benchmark of about 30 flow-building tasks over the built-in sample data. It scores whether the diff applies and whether the result equals a reference.
- The same for dashboards, plus map charts, which are unscored today.
- *Done when:* a baseline is committed for one cloud model and the on-device model.
- *Why now:* every later claim about quality depends on it.

### The metric loop (can run in parallel from here)

These depend on nothing in the action surface. Sizes are my estimates, not a scout's.

**PR M1. Metric node** (roughly 3,000 to 3,500 lines)
- A new node type: settings, drawer, the `as_metric` method and its stubs, the notebook allowlist, both code exports. In share links and the browser version it is a locked placeholder, like every catalog writer.
- Saving registers the dataset and proposes the metric. The ledger write happens after the catalog commit, as the existing rule requires.
- Flows that cannot be inlined are refused with one sentence naming the node.
- *Done when:* a metric on a lazy flow answers the same Ask questions as a metric on a table, nothing runs at definition time, and code to canvas to code is stable.

**PR M2. A changed flow goes back to review** (roughly 1,000 to 1,500 lines)
- Store the producer flow's file hash with the accepted fact. When it moves, mark the metric stale.
- While it waits: answer with the new flow and a flag, or refuse (your decision).
- *Done when:* editing the flow of an accepted metric always shows it as changed, in every reader.

### The action surface

**PR 3. Catalog context** (about 2,300 lines)
- One function that returns, for a user and a question: the relevant tables, column names, types, meanings and roles, accepted joins, and accepted metrics. Access-checked, confidentiality-filtered, sized to a token budget.
- Flow-backed datasets and their declared dimensions come for free, since they are tables in the model.
- Retrieval uses glosslayer's own index of accepted facts, which understands questions, but only behind Flowfile's stricter access and confidentiality checks.

**PR 4. Actions core and read actions** (about 3,000 lines)
- The registry, tiers, policy and audit.
- About twelve read actions: search, describe a table, catalog context, list and read flows, runs, schedules, metrics, dashboards.
- **The query tool from the design note**, as two actions with one result shape:
  - `query_metric`: a metric by dimensions, filtered, by grain.
  - `list_values`: the distinct values of one declared dimension, with counts. This answers "which cities are in the data", which the Ask tab cannot answer today.
  - Result: a small table with columns, types, rows, the real total, a truncated flag and a "read as" line.
  - Checks, in order: the caller's access; the data-sending switches (off means shape and counts only); the confidentiality rule on every table the query reads, where a withheld dimension is refused, not masked; a cap of 40 rows and 40 characters per value; an audit line with the real row count.
- *Done when:* every action returns what its existing route returns, and passes a two-user isolation test.

**PR 5. MCP server** (about 2,000 lines)
- **One endpoint, served by Flowfile**, exposing the actions. It wraps glosslayer's four tools behind Flowfile's own filters instead of mounting glosslayer's server as it is (see section 8 for why).
- Tools that return data (`query_metric`, `list_values`) are **off by default per catalog**, because Flowfile cannot know which model an MCP client runs.
- Proposals arriving over MCP are recorded as such, so they queue for review even on a solo desktop.
- *What you see:* Claude Code answers "which tables hold customer_id and what do they mean" against your catalog, with no custom code.
- This is the first visible proof of the thesis.

**PR 6. Propose actions** (about 3,500 lines)
- Propose a flow edit: cells in, staged diff out. This adds edits and deletes; today Simple build can only add nodes.
- The dialect gains `as_metric`, so **the agent can stage a flow that ends in a Metric node**.
- Propose a semantic fact.
- Catalog lookups that check the user's grants. This is what lets the agent read catalog tables in a flow, which Simple build refuses today.
- The other direction stays: an accepted metric becomes catalog readers plus a SQL Query node; an accepted join becomes a native join.
- *Target:* edit tasks on the benchmark go from 0% to at least 40% with a cloud model.

### Dashboards the agent can build

**PR 7. Server-side chart compiler** (about 2,600 lines)
- Turns a chart request into a query in Python, so charts can be made without a browser.
- The story route stops accepting browser-supplied queries, which removes gap 2 at the root.

**PR 8. Metric tiles** (about 3,200 lines)
- A dashboard tile bound to an accepted metric. It shows the metric's approver.
- It flags when the definition has changed, including when the flow behind a flow-backed metric changed (PR M2).
- *What you see:* pin a semantic answer to a dashboard; the tile stays correct when the metric is redefined.

**PR 9. Dashboard actions with revisions** (about 3,600 lines)
- Typed operations (add, replace, remove a tile; set a filter; arrange).
- Server-side revision history, which dashboards lack today: undo lives only in browser memory.
- A review bar showing what the agent changed, with accept and reject.

### Runtime and shell

**PR 10. Agent runtime** (about 3,800 lines)
- Tasks in the database, budgets per task, a task feed, resume after restart.
- Two ways to drive a model: tool calling for cloud models, and one-action-at-a-time JSON for the on-device model.
- *Target:* at least 40% of 20 multi-step tasks (find data, build a flow, preview it) finish without a person, and all survive a restart.

**PR 11. Workspace shell** (about 3,500 lines, possibly two PRs)
- The conversation moves out of the canvas drawer into the app layout, available on every page.
- Each page tells the agent what it is showing, using the `flowfile://` links.
- One review inbox: flow diffs, semantic proposals, approvals.
- The eight AI stores collapse into a task store and a review store.

**PR 12. Unattended agents** (two PRs, about 2,500 and 2,200 lines)
- A failed scheduled run gets an explanation and a staged fix.
- New tables get draft descriptions.
- Dashboards with broken or stale tiles get flagged with a proposed fix.
- Runs as the owner, never above propose, behind an admin switch.

### After that

- SQL drafts from a question, run under the caller's rights.
- Schedule and project actions with undo.
- A custom node written from a description.
- Dashboards defined by a brief and regenerable.
- Semantic hits in global search.
- Caching for the access and confidentiality reads on large catalogs.

---

## 7. What gets retired

- **The Cmd+K command palette.** Nothing can open it any more. *(checked)*
- **The JSON build modes**, if the benchmark shows code mode is at least as good. They send the request with no canvas context at all. *(checked)*
- **The staged tool-calling planner**, only if the benchmark supports it (see section 8).
- **Per-page AI stores and their separate "AI is off" flags.**
- **Browser-side orchestration of dashboard builds.**
- **The four separate "describe this data to a model" renderers**, replaced by one.

---

## 8. Where the idea collides with the code

1. **A workspace agent realistically needs a cloud model.**
   The planner refuses the on-device model, and the code path gives it one repair attempt. That is in tension with on-device use and the data-sending switch.

2. **Agents running flows was deliberately refused.**
   A comment in the executor calls it unsafe: flows write data, commit Kafka offsets and call external systems. The proposal is that preview runs without writers or source commits count as reversible, and anything else needs a person.

3. **"Never raw rows" is not true on the canvas today.**
   The design note's rule is aggregates and distinct values only. But canvas prompts can carry sample rows, and the live agent reads rows of each node's result, both gated only by the data-sending switch. My first draft also had a capped result-preview action. Either the rule is platform-wide, and those paths change to aggregates and value lists, or it applies to semantic queries only. Debugging a wrong result is the job that suffers most under the strict version.

4. **glosslayer's own tools apply weaker rules than Flowfile's.**
   Its search scopes by path prefix, so tables hidden inside a public schema can match. Its redaction counts accepted confidentiality levels only, while Flowfile also withholds on a proposal. *(scout's reading)* That is why PR 5 wraps those tools behind Flowfile's filters instead of exposing glosslayer's server directly.

5. **"Code as the only build medium" is a recommendation, not a result.**
   Abandon it if code mode trails the staged planner by more than 15 points on the PR 2 benchmark.

6. **The security model assumes people drive the routes.**
   The Python API's catalog lookups do not check grants, which is why notebook sync is admin-only on a server. Every action has to re-establish its gate.

7. **Every node type gains one more thing to keep in step:** settings, Python method, interpreter allowlist, code rendering, and now an action spec. The Metric node pays this cost first.

---

## 9. One finding I rejected

A scout reported that AI-placed nodes carry no acting user, so a catalog reader placed by the planner would skip the grant check on a server.

That is wrong for flows open in an editor. `add_node_step` in `flow_graph/graph.py` stamps the session's person on every node it places in server mode, overwriting anything the model supplied. *(checked)*

It does matter later: background tasks in PR 10 work on flows no editor session holds, so the runtime must stamp the user itself. Two scouts read this differently, so PR 1 pins it with a test.

---

## 10. Known drawer bugs that would otherwise wait for PR 11

Found by reading code; each needs a look in the running app.

- A diff staged on flow A stays visible after switching to flow B, and Accept applies it to A.
- Stop does not cancel a Simple build request.
- Agent errors are stored but never shown; the thinking dots just stop.
- A failed providers load shows "No providers configured yet".
- The chat reopens at the oldest message, and auto-scroll pulls you down while reading.
- "Add to canvas" disappears after switching flows and back.

The first three are worth a small fix now (roughly 250 to 900 lines) if PR 11 is months away.

---

## 11. Decisions only you can make

### Platform

1. **On-device model.** Is the workspace agent cloud-only, with the on-device model kept for Simple build and narrow helpers? Or must it stay first-class?
2. **Running flows.** Is "preview runs yes, everything else needs a person" acceptable?
3. **Raw rows.** Is "aggregates and distinct values only" a rule for every AI surface, including the canvas, or for semantic queries only?
4. **External agents.** MCP on the desktop first, or on servers too? Servers need a new token that identifies a user; today's API keys identify a consumer.
5. **Retirements.** Do the staged planner and the JSON modes go when the benchmark says so?
6. **Raw SQL.** May agents run read-only SQL through the worker, or is it forbidden like in the Ask tab?

### Metric loop

7. **A changed flow waiting for review:** answer with a flag, or refuse? The note suggests a flag on a desktop and refusal under team review.
8. **Registration at save.** Is it acceptable that saving a Metric node creates a catalog table and a proposal, where today a virtual table appears only when the flow runs?
9. **Aggregates over withheld columns:** refuse outright (what PR 1 does), or later allow above a minimum group size?
10. **Large dimensions.** May a values query list a dimension with thousands of values, or only declared categories?
11. **Pending facts.** Does the agent read accepted facts only, or pending ones marked as unreviewed?

### Dashboards

12. **Charts.** Does the chart request become the stored form of AI-made charts (PR 7), with the chart spec derived from it?
13. **Metric tiles and access.** What does a viewer see who may open the dashboard but not the semantic model?

PRs 1 to 5 and M1 are the same whichever way most of these go. Decision 1 shapes PR 6 and PR 10 most. Decision 3 shapes PR 4.

---

## 12. What changed in this version

- Added the metric loop (section 5) and two PRs for it: M1 (Metric node) and M2 (a changed flow goes back to review).
- PR 4 now contains the note's query tool: `query_metric` and `list_values`, with its checks and caps. The capped raw-row preview is no longer assumed; it waits on decision 3.
- PR 5 is now one Flowfile endpoint that wraps glosslayer's tools, with data-returning tools off by default per catalog.
- PR 6 lets the agent stage a flow that ends in a Metric node.
- PR 8 tiles flag a changed flow as well as a changed definition.
- The model's rules from the note are adopted for the whole action surface.
- Two new collisions (raw rows, glosslayer's weaker filters) and four new decisions (3, 7, 8, 10).
