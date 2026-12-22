# An agent's tools follow the flow's state

From `flowfile_core/CLAUDE.md`.

**An agent's tools follow the flow's state** (`ai/tools/availability.py`): a run is offered a tool only when the flow has something for it, by one rule over a `FlowState` (`live` steps on the canvas, `own` steps the run staged or applied, `adds_only`): with no step at all only source steps (`classify_node_type == "source"`) and a reply; with a step to read from also transforms, joins and the `flowfile.schema.*` reads; with a step the run may change (any step, or on an `adds_only` run one it added itself) also `update_node_settings`, `delete_node`, `connect` and `delete_connection`.
A staged step counts like a live one, so a source and a transform fit in one run.
`agents/planner/catalog.py::turn_tools(session, flow)` is the one selection for a model call (the stage's candidates through `available`, the classify `op_kind` and pick-type `node_type` enums cut too, each narrowed spec's description saying why); the loop sends it to the provider and passes it to `_refresh_system_prompt_for_stage`, and `assemble_system_prompt(offered=)` renders the tool catalog from it (`availability.documented`), on Single-shot full as well, whose system prompt is refreshed each turn, so no prompt explains a tool the call cannot use; the formula function list is left out when no offered tool can write a formula.
`_follow_plan_step` follows a plan's step only to a type `availability.node_types` allows now.
A call a model makes anyway is refused in the loop before dispatch (`availability.refusal`, read per call so a source staged earlier in the same reply counts; event reason `not_available`), and the executor's checks stay as they are.
Add a tool that needs a step to `_CHANGES_A_STEP` or the `_READS_A_STEP_PREFIXES`; a custom node with no input is not offered on an empty flow (only the registry's sources are).
The run's first message opens with `## The flow you are editing` (`planner/messages.py::_current_flow`, never `## Current flow`, which is the one-call path's heading for its script of the canvas: the tab's name, that what the conversation mentions is background unless it is in this flow, then the `## Subgraph` block, or for a flow with no step that it is empty and starts with a source); the `## User request\n@flow` line the `@flow` mention used to leave is taken out.
`agent_menu` lists the known sources first: the tables in `table_ids` and those the request names in full (`_names_in_full`) stop the search, and only a request whose source is unknown gets the found tables; `_menu_intro` is its one opening, worded for a flow with or without steps.
A follow-up that sends no `table_ids`, or an empty list, keeps the session's `catalog_table_ids`.
Tests: `tests/ai/test_tool_availability.py`.
