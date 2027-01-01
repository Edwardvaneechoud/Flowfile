# AI Integration Architecture

This page is for contributors who add or change an AI feature. It covers how a request travels from the renderer to a model and back, the shared pieces every AI feature uses, and how the agent changes a flow. For what users see, read [AI Assistant](../ai/index.md), [The Assistant](../ai/assistant.md) and [Provider Setup](../ai/providers.md).

The code lives in three places:

| Path | Holds |
|---|---|
| `flowfile_core/flowfile_core/ai/` | Routes, providers, the agent, tools, prompts, and the shared pieces |
| `flowfile_core/flowfile_core/assistant/` | The answer cards: questions about data, table profiles, Explain and fix, Paste |
| `flowfile_frontend/src/renderer/app/features/ai/` and `features/assistant/` | The chat, the review panel and the dock |

`assistant/` imports `ai/`, never the other way round. `tests/ai/test_import_direction.py` checks this.

## Layers

```mermaid
flowchart TD
    UI[Renderer stores]
    R[Routes<br/>ai/*_routes.py · assistant/*routes.py]
    C[Shared pieces<br/>call · policy · data_rule · record · node_policy]
    X[Context<br/>ai/context]
    A[Agent<br/>agents/planner · agents/one_call.py]
    T[Tools<br/>tools/executor · tools/registry.py]
    P[Providers<br/>ai/providers]
    L[litellm]

    UI --> R
    R --> C
    R --> X
    R --> A
    A --> X
    A --> T
    A --> C
    T -. staged change .-> A
    C --> P
    A --> P
    P --> L
```

| Directory or module in `ai/` | Role |
|---|---|
| `*_routes.py` | One router per feature, collected in `routes.py` |
| `context/` | What a prompt says about the flow, the page and the catalog |
| `agents/planner/` | The step-by-step agent loop |
| `agents/one_call.py` | The one-call agent path for strong models |
| `tools/` | The tools the agent can call, and the executor that runs them |
| `providers/` | One class per provider, over litellm |
| `prompts/` | System prompts, in Markdown |
| `local_model/` | The on-device model and Simple build |
| `sessions.py`, `session_store.py` | Agent sessions |
| `diff.py`, `diff_store.py`, `diff_checks.py` | Staged changes and their checks |
| `streaming.py`, `scheduler.py`, `prompt_log.py`, `audit.py`, `safety.py` | Streaming, rate limits, logs and scrubbing |

## Shared pieces

Every AI feature uses the pieces below. A new feature uses them too and adds no copy of its own. The features are the `KINDS` in `ai/record.py`.

### The call: `ai/call.py`

- `resolve(db, user_id, provider=, model=, surface=)` picks the provider and model. It takes the named provider, else the first configured one, else the on-device model. When nothing can answer it raises `AiNotSetUp`, a `409` with the code `AI_NOT_SET_UP`.
- `ask_model` makes one call with a time limit, under the rate-limit scheduler. `ask_json` also parses the answer and allows one repair round. `stream_model` streams.
- A failed call raises `ModelUnavailable`, with one sentence for the user and a `reason`.

A **surface** is the name of the task a call is for, such as `explain` or `agent_staged`. Each provider can set a model per surface.

### The policy: `ai/policy.py`

Only for multi-user servers. An administrator can offer one provider to everyone, limit the providers and models, turn personal keys or data values off, and limit AI to some groups. A refusal is a `403` with one sentence. It is never a `401`, because the browser reads that as an expired session.

### The data rule: `ai/data_rule.py`

The one place that decides whether data values go to a model, and which columns are kept back.

- `may_send_values(request_allows, provider)` is true when the server allows it and the request does. The on-device model may get values without the request allowing it. Pass the provider that `resolve` returned.
- `withheld_for` lists the columns a [semantic model](../users/visual-editor/catalog/semantic-models.md) marks Confidential or Restricted. `kept_columns` finds them in a flow, also after a rename or a formula.
- `settings_without_values` removes typed-in data from node settings: manual input rows, filter values, and text and numbers in formulas and code.
- `error_for_model` sends an error in full only when values may go. Otherwise it sends only the error's class.

### The record: `ai/record.py`

One row in `assistant_tasks` per request: what was asked, which model answered, what was sent (`Sent`), the tokens (`Usage`) and the outcome. It never holds the prompt text. Write it through `place_record`: a failed write is logged and never fails the request. The response carries the row's id as `record_id`, which the thumbs and History use. A row expires after 30 days, or after a year when the user gave an answer a verdict.

### The node policy: `ai/node_policy.py`

Decides what an AI may do to a node, per node type, operation (`add`, `update`, `delete`) and surface (`staged`, `live`, `key`). The answer is `propose`, `person`, `apply` or `refuse`.

- Writers are refused, with one exception: a new catalog table can be proposed.
- Code nodes, Run Flow, Train Model and custom nodes are always left for a person to accept.
- A node type without a row is refused, and a test fails when a registered type has none.

### The frame: `features/ai/frame/`

Every AI result in the renderer sits in `AiResultFrame.vue`. It shows the waiting and error states, the result, what was sent, the model and the thumbs. `aiError.ts::aiErrorText` turns an error into text, and `AiNotSetUp.vue` handles the `409`.

## Providers

`providers/base.py` defines the `Provider` protocol: `chat` returns a whole answer and `stream` returns chunks. `LiteLLMProvider` in `_litellm_base.py` implements both. Each provider subclass sets class fields: `name`, `model_prefix`, `default_model` and `surface_models`. `providers/registry.py` lists the classes.

!!! warning "Import litellm inside functions"
    No module under `ai/` may import `litellm` at the top. The import is slow, and tests fail when one is added.

`byok.get_configured_provider` picks the model in this order:

1. The model named in the request
2. The default model the user saved for the provider
3. The provider's model for the surface, if it is in the user's list of models
4. The first model in the user's list
5. The provider's model for the surface
6. The provider's `default_model`

Without a saved key it uses the provider's environment variable. Keys are stored as encrypted [secrets](../users/visual-editor/catalog/secrets.md), one row per user and provider.

## Context

`context/builder.py::render_prompt_context` describes the flow: each node's id, type, settings and columns, starting from the selected or mentioned nodes and cut to a token budget.

- It adds sample rows only when values may be sent, and only rows that core already holds in memory. Building a prompt never runs a step.
- Column names are written exactly as they are, because the model writes them back into settings.
- `context/page.py` describes the page the user is on, and `context/catalog.py` the catalog tables. Both read as the user, so a table they cannot open is left out.
- `ai/memory.py` adds the earlier chat, cut by size, not by number of turns.

## Sorting a chat message

`POST /ai/route` sorts a message before the browser sends it on. A small model gets the message, the kind of page and counts, but no names, and answers one of three verdicts:

| Verdict | What the browser does |
|---|---|
| `chat` | Opens `/ai/chat/stream` |
| `agent` | Starts the agent on the open flow |
| `ask` | Starts a data question through `/ai/assistant/ask` |

Every failure or timeout is `chat`.

## The agent

A run starts with `POST /ai/agent/start` and streams events. Nothing changes in the flow until the user accepts, except in Live mode.

| Surface | How it works | Changes |
|---|---|---|
| `agent_staged` (default) | A strong model rewrites the flow in one call. Other models work step by step, with one small choice per call. | Staged |
| `agent_complex` | The model gets all tools at once and makes several calls. | Staged |
| `agent_live` | Step by step. Each allowed step is applied and run, and the model sees the result. | Applied, except steps the node policy leaves for a person |

### One call: `agents/one_call.py`

`providers/strength.py::strength_of` calls a model strong when its name is on a short list. Such a model gets the flow as a [canvas notebook](../users/visual-editor/notebook.md) script and returns the whole script. Nothing in the script is executed: the notebook interpreter reads it, and the difference becomes a staged change.

- A step is removed only when the script names it on a `# removes:` line.
- When the script does not build after one repair round, or the flow holds something this path may not touch, the step-by-step agent takes over.

### Step by step: `agents/planner/`

`run_planner_session` in `loop.py` is an async generator of `PlannerEvent`s. Small models are unreliable with many tools, so each round offers only the tool for the current stage:

```
plan → classify → pick_type → pick_upstream → fill_settings → classify → …
          └→ single_stage_op (change, delete, connect, disconnect) → classify
```

A run is offered only tools that have something to work on: an empty flow offers sources only. `tools/availability.py` holds that rule, and `planner/catalog.py::turn_tools` applies it for each call.

### Sessions

`AgentSession` keeps the messages, the stage, the staged steps and a snapshot of the flow's node ids and types. Sessions are written to disk, so a run can be resumed after a restart.

- **Drift.** Before each tool call the planner compares the flow with the snapshot. If nodes were added, removed or changed type, the session pauses and asks the user to resume or discard. Changed settings do not count.
- **Follow-up.** A new message, or a rejection with a reason, continues the same session.

## Tools

`tools/executor/` runs every tool call. The name's prefix picks the handler:

| Prefix | Tools |
|---|---|
| `flowfile.graph.*` | Add, change, delete and connect nodes |
| `flowfile.schema.*` | Rename or retype a column, read a step's columns |
| `flowfile.codegen.*` | Rewrite the code of a code node |
| `flowfile.meta.*` | The planner's own choices, such as the node type |

In `stage` mode the executor validates the settings, predicts the output columns and returns the change without touching the flow. In `apply` mode it changes the flow. A refused call returns the reason, which the model gets as the tool's answer so it can try again.

## Staged changes

`diff.bundle_staged_results` turns the staged steps into one `GraphDiff`. `diff_checks.finish` adds the checks and warnings the user sees, such as a missing file or a join on a repeated key. `POST /ai/diff/{id}/accept` checks for drift and applies the whole change as one undo step. `reject` discards it.

## The assistant

`assistant/` answers with a card instead of a flow change:

| Module | Does |
|---|---|
| `ask.py` | Answers a question over up to six files and tables. The model writes the code; Flowfile runs it. |
| `find_tables.py` | Finds the tables when the question names none, from names and columns only |
| `sandbox.py` | Builds and runs that code on a temporary flow that writes nothing |
| `render.py` | Writes the answer's sentence from the result rows, so every number comes from the data |
| `profile.py` | Describes what is in a table |
| `knowledge.py` | Saves facts and metrics from a good answer into the semantic model, as the user |
| `fix_run.py`, `paste_flow.py` | Explains and fixes a failed run; turns SQL or Python into a flow |

## Routes

Request and response models are next to each route. With core running, `http://localhost:63578/docs` lists all of them.

| Routes | File in `ai/` |
|---|---|
| `/ai/chat/stream`, `/ai/route` | `chat_routes.py`, `intent_router_routes.py` |
| `/ai/agent/start`, and `/{id}/resume`, `/followup`, `/abort` | `agent_routes.py` |
| `/ai/diff/stage`, `/ai/diff/{id}/accept`, `/reject` | `diff_routes.py` |
| `/ai/inline_action`, `/ai/command_palette`, `/ai/suggest_next_node`, `/ai/autocomplete/*` | One file each |
| `/ai/lineage_question`, `/ai/explain_run_failure`, `/ai/generate_documentation` | `lineage_routes.py`, `run_failure_routes.py`, `docgen_routes.py` |
| `/ai/flow_description` | `flow_description_routes.py` |
| `/ai/generate_chart`, `/ai/plan_dashboard`, `/ai/dashboard_story` | `chart_routes.py`, `dashboard_routes.py` |
| `/ai/providers`, `/ai/policy`, `/ai/records` | `byok_routes.py`, `policy_routes.py`, `record_routes.py` |
| `/ai/assistant/*` | `assistant/routes.py`, `build_routes.py`, `knowledge_routes.py` |
| `/system/feature_flags/ai`, `/system/ai_policy`, `/system/ai_activity` | `admin_routes.py` |

With `FEATURE_FLAG_AI` off, the AI routes answer `503`. An administrator can switch the flag while core runs, through `POST /system/feature_flags/ai`. Streams send a keepalive every 15 seconds.

## Rate limits

Set `FLOWFILE_AI_<PROVIDER>_RPM` and `_RPD` to limit requests per minute and per day, for example `FLOWFILE_AI_ANTHROPIC_RPM=30`. After a `429`, the scheduler waits as long as the provider asks.

## Prompt log

The prompt log shows exactly what a model was sent. It is off by default.

```bash
export FLOWFILE_AI_LOG_PROMPTS=true
export FLOWFILE_AI_LOG_PROMPTS_SCRUB=true  # optional: remove personal data from user and tool messages
```

Each call is one line in `~/.flowfile/ai_prompts/YYYY-MM-DD.jsonl`; the date is UTC. Read it with:

```bash
python -m flowfile_core.ai.prompt_log tail 20
python -m flowfile_core.ai.prompt_log grep "quantity" agent_staged
```

## Adding a new surface

1. Add its kind to `KINDS` in `ai/record.py`. This needs no migration.
2. Add a prompt under `ai/prompts/`, and a model per provider in `surface_models` if the default does not fit.
3. Write a route whose request takes `provider`, `model` and `send_values`. In the handler:
    - pick the provider with `call.resolve`
    - decide what to send with `data_rule.may_send_values`, and `withheld_for` or `kept_columns`
    - open the record with `place_record`, call the model with `ask_model`, `ask_json` or `stream_model`, and close the record
    - to change a flow, stage tool calls through `execute_tool_call(..., mode="stage")` and return the `diff_id`
4. Include the router in `ai/routes.py`, which adds the feature flag and policy checks. A router under `assistant/` is mounted in `main.py`.
5. In the renderer, show the result in `AiResultFrame`, and take the provider and model from `requestFor(surface)` in `ai-settings-store.ts`. Add the task to `TASK_GROUPS` in `AssistantPanel.vue` if users should be able to choose its model.
6. Update [AI Assistant](../ai/index.md).

Good examples to copy: `chat_routes.py` for streaming, `command_palette_routes.py` for a staged change, and `cron_routes.py` for a small helper.
