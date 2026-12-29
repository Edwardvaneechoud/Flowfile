# AI Integration Architecture

This page is the developer's tour of the AI subsystem under `flowfile_core/flowfile_core/ai/`, the assistant built on it under `flowfile_core/flowfile_core/assistant/`, and their frontend under `flowfile_frontend/src/renderer/app/features/ai/` and `features/assistant/`. Read [AI Assistant](../ai/index.md), [The Assistant](../ai/assistant.md) and [Provider Setup](../ai/providers.md) first if you need user-facing context.

The AI integration is organised in five layers: **routes** translate HTTP into Pydantic shapes, **sessions/context** hold per-run state and assemble prompts, the **planner** runs the agent loop, **tools** validate and stage graph edits, and **providers** abstract the LLM. A handful of cross-cutting modules — feature flag, prompt log, scheduler, audit, safety — wrap the whole thing. Across all of them, every AI place goes through the same shared pieces (see [One way of doing AI](#one-way-of-doing-ai)): one call, one data rule, one record, one node policy, one frame on screen. A new AI feature uses them; it does not add its own copy.

---

## Module map

```
flowfile_core/flowfile_core/ai/
├── routes.py                     # Aggregates all sub-routers; flag gate; GET /ai/data_policy
├── feature_flag.py               # FEATURE_FLAG_AI dependency, send_data_allowed()
├── admin_routes.py               # POST /system/feature_flags/ai, a server's AI policy and activity
│
├── call.py                       # resolve, ask_model, ask_json, stream_model; AiNotSetUp (409)
├── data_rule.py                  # may_send_values, withheld_for, kept_columns, settings_without_values
├── record.py                     # The AI record: one row per request (assistant_tasks)
├── place_record.py               # write_record / open_record / close_record / write_after
├── record_routes.py              # GET /ai/records, GET /ai/records/{id}, /ai/records/{id}/verdict, DELETE
├── node_policy.py                # What the AI may do to a node, per type, operation, surface
├── json_payload.py               # The one tolerant JSON parser
├── assist_stream.py              # Shared streaming + record for the assist places
│
├── chat_routes.py                # /ai/chat/stream + /ai/chat/preview
├── agent_routes.py               # /ai/agent/* (start/resume/followup/abort/state)
├── inline_action_routes.py       # /ai/inline_action
├── command_palette_routes.py     # /ai/command_palette
├── autocomplete_routes.py        # /ai/autocomplete/{formula,join_keys}
├── suggest_next_node_routes.py   # /ai/suggest_next_node
├── lineage_routes.py             # /ai/lineage_question
├── run_failure_routes.py         # /ai/explain_run_failure
├── docgen_routes.py              # /ai/generate_documentation
├── intent_router_routes.py       # /ai/route (chat, agent or ask)
├── diff_routes.py                # /ai/diff/{stage,{id}/accept,{id}/reject}
├── byok_routes.py                # /ai/providers (CRUD + test)
│
├── sessions.py                   # AgentSession, snapshot, drift detection
├── session_store.py              # In-memory + disk-backed repos
├── byok.py                       # get_configured_provider, env fallback
├── credentials.py                # ProviderCredential CRUD, Fernet
├── memory.py                     # What a request carries of the chat before it, cut by size
├── diff_checks.py                # What a staged change says of itself: checks, warnings, words
├── intent_router.py              # Sorts a chat message: chat (marked catalog or dashboard), a change to the flow, or a data question
├── command_palette.py            # Cmd+K orchestration
├── autocomplete.py               # Formula / join-key suggestions
├── suggest_next_node.py          # Ghost-node suggestions
│
├── agents/
│   ├── planner/                  # run_planner_session — the agent loop (loop.py and its helpers)
│   ├── one_call.py               # The one-call path: a strong model rewrites the flow as a script
│   ├── copilot.py                # Chat surface helpers
│   ├── assist.py                 # Inline / cmd_k assist helpers
│   └── live_observation.py       # agent_live runtime feedback
│
├── context/
│   ├── builder.py                # render_prompt_context
│   ├── budget.py                 # Token-budget truncation
│   ├── mentions.py               # @flow / @node:id parsing
│   ├── page.py                   # The chat's page block: what is on the person's page, read as them; and the tables the chat is about
│   ├── catalog.py                # The chat's catalog block, and the table finder's candidates it shares
│   ├── source_facts.py           # What a flow's sources hold: types, values, ranges, repeats
│   └── catalog_targets.py        # Where a proposed new catalog table may go
│
├── tools/
│   ├── executor/                 # execute_tool_call dispatcher and its handlers
│   ├── registry.py               # build_tool_catalog (per-surface narrowing)
│   ├── graph_ops.py              # add_*, connect, delete_*
│   ├── schema_ops.py              # update_column_*
│   ├── codegen_ops.py            # regenerate / refactor for code nodes
│   ├── meta_ops.py               # classify_intent, pick_*, fill_*, verify
│   ├── classification.py         # node-type classifier
│   ├── step_menu.py              # Which steps a call reads whole and which as one line
│   ├── predictor.py              # Schema prediction (mirror + dry-run)
│   ├── dry_run.py                # Polars / Python dry-run cache
│   └── node_docs.py              # NODE_AGENT_PAYLOAD_EXAMPLES
│
├── providers/
│   ├── base.py                   # Provider Protocol, Message, ToolCall, ToolSpec
│   ├── _litellm_base.py          # LiteLLMProvider base
│   ├── registry.py               # PROVIDERS dict, provider_factory
│   ├── anthropic.py              # AnthropicProvider
│   ├── openai.py                 # OpenAIProvider
│   ├── google.py                 # GoogleProvider
│   ├── groq.py                   # GroqProvider
│   ├── openrouter.py             # OpenRouterProvider
│   ├── ollama.py                 # OllamaProvider
│   ├── local.py                  # LocalProvider (the on-device model)
│   ├── strength.py               # strength_of(provider, model) -> "strong" | "small"
│   └── endpoints.py              # Where a provider may send prompts on a shared server
│
├── prompts/                      # Markdown system prompts
│   ├── base.md, copilot.md, planner.md, assist.md, agent_one_call.md, code_build.md
│   ├── chat_page.md, chat_no_flow.md, chat_in_flow.md, chat_catalog.md, chat_follow_tables.md, chat_product.md
│   ├── assistant_{ask,find_tables,profile,paste,fact}.md
│   └── stage_{plan,classify,pick_type,pick_upstream,fill_settings,fill_settings_live,verify_completion}.md
│
├── diff.py                       # GraphDiff, bundle_staged_results, apply_diff
├── diff_store.py                 # Diff persistence
├── audit.py                      # AuditEvent + record_event
├── safety.py                     # PII regex scrub, samples prep
├── streaming.py                  # SSE wrapping for async generators
├── scheduler.py                  # Per-provider RPM/RPD scheduler
├── prompt_log.py                 # Daily JSONL prompt log
└── replay_buffer.py              # Per-session replay buffer

flowfile_core/flowfile_core/assistant/   # imports ai/; ai/ never imports assistant/
├── routes.py                     # /ai/assistant: ask, profile, tasks, open, rerun, verdict (404 where sharing is on)
├── build_routes.py               # /ai/assistant/fix_run, /ai/assistant/paste_flow
├── knowledge_routes.py           # /ai/assistant/tasks/{id}/knowledge, fact/draft, fact, remember, metric
├── ask.py                        # A question over files and catalog tables
├── find_tables.py                # The tables for a question that names none: a menu of names and columns
├── sandbox.py                    # Builds model-written FlowFrame code and runs it where nothing is written
├── render.py                     # The sentence, written by code from the result rows
├── knowledge.py                  # Facts, joins and metrics from a judged answer, into the semantic model
├── profile.py                    # "What's in this table?"
├── fix_run.py, paste_flow.py     # Explain and fix; paste SQL or Python
├── tasks.py                      # The assistant's rows, written through ai/record.py
├── contract.py                   # Kinds, outcomes, shapes, reasons, note kinds (plain sets)
└── model.py                      # The assistant's call and clock, over ai/call.py
```

Frontend mirror:

```
flowfile_frontend/src/renderer/app/
├── api/ai.api.ts                              # Axios client for /ai/*
├── stores/
│   ├── ai-settings-store.ts                   # Device-wide AI settings: providers, picks, sendsData, aiDisabled
│   ├── ai-store.ts                            # The one chat, per flow: the mode, the router call, the cards
│   ├── assistant-{ask,fix,paste}-store.ts     # Data questions and profiles, Explain and fix, Paste
│   ├── ai-agent-store.ts                      # Agent session state + events
│   ├── ai-autocomplete-store.ts               # Formula/join suggestions
│   ├── ai-command-palette-store.ts            # Cmd+K state
│   ├── ai-diff-store.ts                       # Pending diffs
│   └── ai-ghost-node-store.ts                 # Ghost-node suggestions
├── features/ai/
│   ├── AiAssistant.vue                        # The dock's one chat: chat, agent, Simple build, answer cards
│   ├── AiMessage.vue                          # One message; a card message is drawn as AnswerCardHost
│   ├── catalogTables.ts                       # The table row under a reply written from the catalog
│   ├── AiAgentRun.vue / AiAgentEvent.vue / agentProgress.ts
│   ├── AiCommandPalette.vue
│   ├── AiInlineActions.vue
│   ├── AiDiffPanel.vue / AiDiffPreview.vue / StagedCodeBlock.vue / stagedCode.ts
│   ├── AiGhostNode.vue
│   ├── AiMentionAutocomplete.vue / mentionVocabulary.ts
│   └── frame/                                 # AiResultFrame, SentPills, VerdictThumbs, AiNotSetUp, aiError, sentLine, modelLine
├── features/assistant/                        # AssistantDock (mounted once in AppLayout), assistantPlacement,
│                                              # AskSources, AskTablePicker, AnswerCardHost, AnswerCard,
│                                              # AnswerKnowledge, HistoryPanel, HistoryChange, history,
│                                              # FixRunCard, PasteCard, pageContext, contextCheck
└── views/AiSettingsView/                      # Settings → AI page: ProvidersPanel (BYOK + OnDeviceProviderRow), AssistantPanel
```

---

## Layer overview

```mermaid
flowchart TD
    UI[Frontend stores<br/>ai-store / ai-agent-store / ai-diff-store]
    R[Routes layer<br/>chat / agent / inline_action / cmd_k / autocomplete /<br/>suggest_next_node / lineage / run_failure / docgen / diff / byok]
    S[Sessions + Context<br/>sessions.py · session_store.py · context/builder.py]
    P[Planner loop<br/>agents/planner.py — run_planner_session]
    T[Tools<br/>tools/executor.py · registry.py · predictor.py · meta_ops]
    PR[Providers<br/>providers/_litellm_base.py + per-vendor subclasses]
    L[litellm → LLM]

    UI --> R
    R --> S
    R --> P
    P --> T
    P --> PR
    T -.staged_payload.-> P
    PR --> L
    S --> P
```

The agent loop calls into both **tools** (to stage graph edits) and **providers** (to ask the LLM what to do next). Sessions and context are read by both routes (for setup) and the planner (during the loop).

---

## One way of doing AI

Every AI place — the `KINDS` in `ai/record.py`, from the assistant's ask to the ghost-node suggestions — is built from the same pieces, and each piece carries one rule. A new place uses them rather than a copy of its own.

### The call: `ai/call.py`

- **`resolve(db, user_id, *, provider, model, surface)`** is the one rule for the provider and model: the named provider (an unknown name is a `404`; Ollama only with a saved row; a named provider with no key is not set up), else the first configured provider in `PROVIDERS` order, else the on-device model when it is installed, else **`AiNotSetUp`**. The model is the one sent, else the surface's preset, else the provider's default, through `byok.get_configured_provider`'s order. Where `sharing_enabled()`, the on-device model is started only for an administrator; anyone else gets it only while it runs (`LocalProvider(may_start=False)`).
- **`AiNotSetUp`** is an `HTTPException`: `409` with `{"code": "AI_NOT_SET_UP", "message": …, "local_available": bool}`. The frontend's `aiError.ts::aiNotSetUp` reads it and `AiNotSetUp.vue` shows the one notice, with the on-device offer when `local_available`.
- **`ask_model(provider, messages, *, surface, user_id, usage, …)`** is the one call: under the rate-limit scheduler and a time limit (`TIME_LIMIT_SECONDS`, longer for the on-device model), with `surface` and `user_id` passed to the provider so the scheduler and the prompt log name both, the call counted in `usage` before it goes and its tokens after. Any failure is **`ModelUnavailable`**: one sentence and a `reason` (`timeout`, `provider_error`, and from `ask_json` `empty_response`, `parse_error`, `validation_error`), never provider internals.
- **`ask_json`** is `ask_model` plus `json_payload.parse_json_payload` and at most one repair round; **`stream_model`** is the call streamed, under one time limit for the whole reply.

Nothing calls a provider any other way, and the only call into litellm stays in `providers/_litellm_base.py`, imported lazily.

### A server's provider and policy: `ai/policy.py`, `ai/byok.py`

Only where `sharing_enabled()`. A desktop has neither, and `policy.effective()` answers `None` there.

- **A provider for everyone.** `ai_provider_credentials.for_everyone` (migration 051) marks a row an administrator offers to everyone; only an administrator sets it (`POST /ai/providers/{name}`, a 422 otherwise) and it counts only while its owner is one (`credentials.server_credential`). `byok.server_provider(db, name)` is what the server offers: what its extension answers (`ai_provider`), else that row. `get_configured_provider` takes the person's own row when it has a key (any row for Ollama) and the policy lets personal keys be used, else the server's provider whole (key, address, default model, models), else the environment variable. The key stays encrypted under the administrator who saved it, and `GET /ai/providers` answers `status: "server"` with the provider's `default_model` and `served_models`, never the key or the address.
- **The policy.** `AiPolicy` is `providers` (`None` for any; `local` is the on-device model), `models` per provider (an empty list for any), `personal_keys`, `send_values` and `groups` (`None` for everyone). `policy.effective()` is the one the server's extension answers (`ai_policy`), else the one row of `ai_server_policy`, kept two seconds per process, else one that narrows nothing; an extension's answer core cannot read lets no provider answer and sends no values.
- **What holds a request to it.** `policy.require_ai_allowed` (who may use AI: a dependency on every AI and assistant router beside `require_ai_enabled`, a 403 with one sentence; `/ai/health`, `/ai/data_policy` and `/ai/policy` stay outside it), `call.resolve` (a named provider or model the policy does not allow is a 403 with `policy.refusal`'s sentence, a provider it does not allow is skipped when none is named, and an unnamed model outside a listed set becomes the first listed, `policy.model_for`; models compare without the provider's litellm prefix), `byok.own_credential` (personal keys) and `feature_flag.send_data_allowed` (`policy.sends_values()` after the environment switch, so every caller of the data rule follows it). No refusal is a 401, which the browser reads as an expired session. An administrator is held to the providers, models and data rule and is never refused AI as a whole or a key of their own.
- **Routes.** `GET /ai/policy` answers what applies to the caller (also for a person the policy leaves out); `GET`/`PUT /system/ai_policy` are the administrator's (`admin_routes.py`; the `PUT` is a 409 off a server and when the extension sets the policy); `GET /system/ai_activity` lists every person's AI requests through `record.activity`: who, when, kind, provider, model, outcome, the level sent, tokens, and each source's name and column counts, never `request_json`, a sentence or a row. A person's own record stays readable only by them.
- **The hooks.** `ai_policy()` and `ai_provider(name)` in `shared/server_extension.py::HOOKS`, with `ai_policy_set_by` as the words that say who sets it. Neither is stored, and the key of an answered provider is returned by no route.

Tests: `tests/sharing/test_sharing_ai_policy.py`, which also sends a Manual Input value and a filter literal through chat, the agent and Simple build with the policy's data switch off.

### The data rule: `ai/data_rule.py`

The one place that decides whether data values go to a model and which columns are kept back.

- **What a request remembers** is one module, `ai/memory.py`: the browser sends the whole chat (`history` on the agent's start and follow-up and on the router, `turns` on an ask and a node turn), `turns_that_may_go` drops what may not leave, and `remember(turns, room, turn_room)` fits the rest in a number of characters, never a number of turns. While it is too long, older assistant replies are shortened, then left out, then the person's older words; the newest four turns go last. A list of things the assistant offered stays whole or goes whole. A turn about another flow says so (`elsewhere`), and one the person took back says so (`undone`). The app's `[Accepted]` and `[Rejected]` lines are joined to the staged change they are about, and a reason to reject stays the person's own turn; a decision on a change no run staged (Cmd+K, a paste) goes in other words, so it is never taken for the run's. `agent_prompt` writes the agent's message from it, and a session that keeps its messages gets what was said since its last run (`said_since`, `follow_up_prompt`), a rejection with a reason too. Only the first call of a step-by-step run reads all of that (Single-shot sends it with every call); the later ones get `later_request`, at most 8,000 characters of the chat (`LATER_CHARS`), and in a planned run the calls that write nothing get only the person's own words when the chat is longer than that. With the switch off a reply the browser marks `values: false` still goes. The names kept back count for the flow and for every catalog table the run was given, offered or adds.
- **`may_send_values(request_allows, provider)`** is the server's switch (`FLOWFILE_AI_SEND_DATA`, read through `feature_flag.send_data_allowed()`), the person's and the model that answers together. `provider` is the name or the provider the request resolved to: the on-device model (`providers.local.is_on_device`) may get values whatever the person says, any other only when `request_allows` is true, `None` — a request that does not say — counting as no, and the server's switch off stops every model. Every caller passes the provider it resolved and takes the answer; no call site asks whether the model is on-device. Text written with values (a follow-up's earlier lines, worked examples, an agent session's history, a routing request's earlier replies) goes again only where the answer for the request at hand is yes. `Sent.on_device` is set when values went to the on-device model. Every request that can send data takes `send_values: bool | None`; the browser sends `useAiSettingsStore().sendsData`.
- **`withheld_for(db, table_ids)`** wraps `catalog/semantic/confidentiality.py::read_withheld`: the Confidential and Restricted columns, whole tables, and tables whose level could not be read (fail closed). The places that read catalog tables (the ask, the profile, the fact draft, charts, dashboards, the semantic AI) all read `read_withheld`, through this wrapper or directly, before a column's name, value, description or synonym goes into a prompt.
- **`kept_columns(db, graph)`** / **`flow_kept_columns(graph)`** are the kept-back columns a flow's Catalog Reader nodes read (by id or named in their SQL), with every name the flow derives from one (**`with_derived`**: a rename, an aggregate's new name, a formula's output, a joined copy). **`without_names`** replaces them with the mark `<kept back>` in settings and text. Flow places (chat, the agent, Simple build, the node actions, docgen, lineage, Explain and fix, code help, the palette) ask it, through `context/builder.py::render_prompt_context(send_values=, kept_columns=)` or directly.
- **`settings_without_values(settings)`** is a node's settings with the data typed into them left out: a Manual Input's rows, a basic filter's values, the literals of every expression field and of code and queries (`mask_literals`, `mask_code`, comments dropped), the node's description, and every list or mapping the rule has no entry for, since what it does not know may hold data.
- **`HiddenLiterals`** is the same rule for code a model has to give back: `hide` puts a numbered mark (`"<value 3>"`) in the place of each text, number and comment, `restore` puts them back into the answer, and `left_hidden` finds a mark that did not come back right. Code help uses it when values may not go or a column is kept back.
- **`error_for_model(error, values, kept)`** is a run's error whole only when values may go and nothing is kept back; otherwise its Polars exception class alone.
- The marks (`<value>`, `<kept back>`, `<left out>`, `<N rows left out>`) are told by **`is_mark`**. A settings change from the model that holds one keeps the live value at that place, and is refused when there is none (`tools/executor/handlers/update.py::put_back_marks`), so a mark never lands in a node.

Facts people approved in a semantic model go whatever the switch says; a fact that names a kept-back column does not. What went is recorded as the record's `Sent.level`.

### The record: `ai/record.py`, `ai/place_record.py`, `ai/record_routes.py`

- **One row per AI request**, in the table `assistant_tasks` (migration 049; 050 moved the verdict into columns and dropped what nothing wrote). `kind` (one of `KINDS`) and `outcome` (one of `OUTCOMES`) are plain strings checked in code before anything is written, never a database enum, so a new kind needs no migration.
- **`Sent`** (`level`: `nothing`, `structure` or `values`; `sources` with columns, sampled rows and kept-back columns, marked when they hold `open` (the flow open in the Designer), `chosen`, `offered` and `near` (the finder's menu), `row_count` (a page table's count went), `used` (the columns an answer's code read) and `error` (a failed step's error text went whole); a `node` source per node a request named, under its node type's display name as the chip shows it; the semantic `facts` used, `examples` among them; one word per model `calls`; `on_device` when values went to the on-device model; `turns`, the earlier chat turns sent; `left_out`, page items left out; `looked_first`, where the finder looked first) and **`Usage`** (`calls`, `prompt_tokens`, `completion_tokens`, `total_tokens`) are one shape for every place. `as_dict` leaves out `turns`, `left_out` and `looked_first` while empty. The frontend's `sentLine.ts::sentPills` turns it into the footer's pills and words.
- Places write through **`place_record`**: `write_record` on the caller's session before the model call, `open_record` on a session of its own, `close_record` / `fail_record` after, and `write_after` for the quick helpers (the answer carries the id at once, a background task writes the row). **A record never makes a place fail**: every write is wrapped, logged and dropped on error.
- The browser gets the row's uuid as **`record_id`**: a top-level key of a JSON answer, a key of a stream's `done` event, a key of the agent's `complete` event. `diff_routes` calls `record.note_change(diff_id, "accepted" | "rejected")` on the row that staged the change.
- **What a flow change keeps.** `open_record(..., flow=)` adds `flow_name` to the request (`place_record.flow_name`: the name the Designer's tab shows, the catalog registration's display name, else `flow_settings.name`); the agent (every start, resume and follow-up) and Simple build pass the flow, a fix puts the name in its request and a paste in its state. A staged change's `steps` go into the state (`place_record.staged_steps` over the closing event's or build result's `diff_payload`: `{added, changed, removed}`, the additions by node type display name in order, at most `MAX_NAMED_STEPS` (12), the rest counts), written by the agent's `_end_run` on both paths, Simple build in all three modes and a paste; names and counts only, never a setting, a column or a value. `POST /ai/agent/start` takes `asked` (`AgentStartRequest.asked`, at most 5,000 characters): the person's own words without what the app added after them, such as `DATA_QUESTION_NOTE` or `HANDED_NOTE`, kept as the record's `request.question`; the model still gets `prompt`. The browser sends it on every start; a follow-up's record keeps its own `message`, and a resumed run's record reads the session's prompt as its question, the note included, since the session does not keep `asked`.
- **Listing and reading.** `record.listed(owner_id, kinds, limit=, before=, shape=line_of)` is the one listing: the owner's unexpired rows of `kinds`, newest first (`created_at`, then `id`), at most `limit`, and whether older ones exist (`limit + 1` fetched); `before` (a record uuid) lists only rows older than that row, and an anchor that is not the caller's lists nothing. The assistant's `tasks.list_own` reads through it with a `shape` of its own. `record.line_of` is the line: `question` (the request's `question`, else Simple build's `user_request`, else an agent run's `prompt`), an answer's or a profile's `sentence` and `message` (`ANSWER_KINDS`), `flow_id`, `flow_name`, `op_count` (`STAGING_KINDS`: the state's, a paste's `nodes`, else 0; `None` for other kinds), `steps`, `change`, `verdict`; a part a row did not keep is `None`. `record.read` adds `request`, `sent`, `usage`, `diff_id`, the error and `finished_at`. Both read the status through `record.status_of(row, after=STALE_AFTER)`, so a row still queued or running past `STALE_AFTER` reads failed (`interrupted`); `tasks._status` passes its own clock.
- **Retention.** A row expires `ASSISTANT_CONTENT_DAYS` (30) after it was written, its result rows after `RESULT_HOURS` (24). A verdict on one of the assistant's kinds (`VERDICT_KEEPS`) keeps the row and its scratch flow `KEPT_DAYS` (365) from the verdict; taken back, the row goes back to the 30 days. `forget` deletes a row with its flow, `delete_for_user` runs inside the user delete, `sweep` runs at startup and at most hourly on `create`, `close_interrupted` closes at startup the rows a stopped process left queued or running. Every reader treats a row past `expires_at` as gone.
- **Where `sharing_enabled()` no record is written**: `create` answers `None`, `write_after` returns no id, so a server sends no `record_id` and shows no thumbs.
- **Routes** (`record_routes.py`, mounted in `main.py` under `/ai`): `GET /ai/records` (`limit` 1 to 200, default 50; `before`, a record id; answers `RecordsOut {records, more}`: the caller's rows of `LISTED_KINDS`, answers, profiles and the places that change a flow (`ask`, `profile`, `agent`, `simple_build`, `paste_flow`, `fix_run`), through `record.listed`; the caller's own rows in every mode), `GET /ai/records/{id}` (`RecordOut`, `record.read`), `POST /ai/records/{id}/verdict` (`{verdict: "right" | "not_right" | null, note}`; `null` takes it back; answers the same `RecordOut`) and `DELETE /ai/records/{id}`. JWT, the caller's own rows only (another person's is a `404`), behind `FEATURE_FLAG_AI`, no trailing slash. The panel's History reads the first two.

The record is not the prompt log: it keeps what was sent as `Sent`, never the prompt text.

### The node policy: `ai/node_policy.py`

The one place that decides what an AI may do to a node: a decision (`propose`, `person`, `apply`, `refuse`) per node class, operation (`add`, `update`, `delete`) and surface (`staged`, `live`, `key`). Every AI path reads it: the executor's handlers, the agent's tool catalogs, Simple build (`refused_by_simple_build`, and in code mode `refused_by_code_build`, which also drops every reader of a stored resource), paste (`refused_by_paste`, which lets a Polars Code or SQL Query node through), Live (`live_choice`), Live observation, the one-call path (`refused_by_one_call`: code mode's rule, except a Read from Catalog step of this install), the assistant's sandbox, and the re-check when a person accepts a diff. Writers and `promise` are refused everywhere, and so is adding a `python_script`; a `catalog_writer` that can only make a table that is not there yet (`makes_a_new_table`: write mode `error`, this machine's catalog) is staged for a person, Live included, and never changed or deleted by an AI (`ai/context/catalog_targets.py::new_table` finds its schema among those the person may write to and refuses a taken name, at staging and again at accept); code nodes, `run_flow`, `train_model` and custom nodes are staged for a person and never applied by Live; a type with no row is refused, and a test checks that every registered node type has one (`missing_rows`).

The executor refuses no Read from Catalog step for its table, on any surface that goes through it (the planner in every variant, Cmd+K, `/ai/diff/stage`, Simple build's one-shot mode). Its add handler calls `node_policy.named_catalog_read`, so a step an AI adds by the table's id alone names its table as a step a person adds does: the namespace, name and full name are filled in where they are missing, when the step reads one table of this catalog, physical or virtual, plainly (source `local`, no `sql_query`) that the caller may use and of which `read_withheld` keeps nothing; any other step stays as given. That condition is `node_policy.catalog_read_check(settings, user_id)`, which answers the settings pinned to the table or `None`, and which the one-call path asks before it adds a reader, a step that path could not add at all before.

### The canvas agent's path: `ai/agents/one_call.py` and `ai/providers/strength.py`

`strength_of(provider_name, model)` answers `strong` or `small` from a short list of model families (`STRONG_FAMILIES`); any other model, and any model of a provider on the person's own machine (`local`, `ollama`), is `small`. `agent_routes._takes_one_call` sends every staged run with a strong model down the one-call path (with a pick the user message ends with a `## Selected on the canvas` section naming the statements that hold the picked nodes, `selected_steps`, and `_run_sent` records them as `node` sources). Its message also carries `## What the data holds` (`context/source_facts.py`: one row of measures per source, computed on the compute backend over at most 200,000 rows, kept per version of the data, waited for at most five seconds; values only where `send_values` holds). A step the script has no call for is one fixed line, `ff.fixed_step(...)`, which `check_fixed` keeps word for word and `match` replaces by the canvas's own code. `code_build.in_dialect` rewrites a chained `.when` and a formula without a type into the forms the interpreter takes, and `ai/diff_checks.py` predicts every changed step (`first_failure`, a repair round), closes the change (`finish`, on every agent's change: the warnings, the app's `summary` as its first line and the model's note). In that path: the model gets the canvas as the notebook renders it and answers with the whole script, which passes Simple build's pre-scan (the canvas's own catalog reads aside, below) and the notebook's exec-free interpreter; `plan_push` turns the difference into editor operations that become one `GraphDiff`, nothing applied. A step leaves the canvas only when the script names its statement on a `# removes:` comment line (`named_removals`): `match(removes=)` keeps a canvas cell no statement took unless it is named, and `_keep_unnamed` keeps every unnamed cell the reconcile would take a node from (`plan.deletions`: a step taken out of a chain, another kind of step under the cell's name) and plans the push again, the cell's statement then a new cell; the rationale is then `kept_steps(n)` in place of the script's comment, which may describe the removal, and a change to a step's own settings stays a change. A run with `adds_only` (a question about the data: `AgentStartRequest.adds_only`, on the session until a typed follow-up turns it off in `_restart_request`) reads no removes line: every canvas cell is pinned as the canvas has it whatever the reply leaves out, rebinds or names, the reply's other statements are new cells, the rationale is `KEPT_EVERY_STEP` when the reply left a step aside, and `stage` refuses a delete, change or rewire as a repair-round message (`KEEP_EVERY_STEP`). On every run an added step never takes the `node_reference` of a step that stays (`stage` drops it), and a script with nothing to stage ends with the app's `note` on `complete` (`UNCHANGED`, or `kept_steps(n)`); beside `UNCHANGED`, when the script changed nothing at all and no `adds_only` reply left a step aside (either would let the comment claim a removal that did not happen), `rationale` carries the script's first comment line (`_leading_comment`, the removes line skipped), the model's own reason, and is `null` otherwise, and `session.rationale` keeps `<note> The model says: <line>` (`_Outcome.told_later`, cut at `RATIONALE_MAX_LEN`). The prompt asks for that line when the flow already does what was asked, and gives the row count that builds (`with_row_index(...).group_by([]).agg(ff.col(...).count())`), since `ff.len()` inside `.agg` does not. The Staged and Single-shot full loops do not read `adds_only`. `prepare` raises `FallBack` (one sentence for the person) for a canvas holding a node `node_policy.refused_by_one_call` refuses, a cell the pre-scan refuses, a canvas too long to rewrite, data values off or a column kept back; a script that does not build after one repair round falls back too, and the staged agent runs instead. A request the listed calls cannot do is answered with `{"needs_other_steps": ...}` instead of a script and falls back at once (`OTHER_STEPS`); a script that changes nothing is asked about once (`NOTHING_CHANGED`): `{"already_gives": ...}` ends the run with `UNCHANGED`, a second unchanged script falls back. After these two and a script that did not build, the run goes on as `agent_complex` (`_agent_events`), which sees every step and only stages; `path` stays `staged`. That rule is code mode's, except that the canvas may hold a local Read from Catalog step, read by the clean run only as the person may: `_catalog_reads_refusal` then falls back unless every table it reads is a physical or virtual table of this catalog of which the semantic model keeps nothing back and a table reader's stored name is its table's (anything it cannot tell falls back too), the pre-scan lets a catalog read in the reply through only as the canvas has it or as one of the calls the message offers, argument for argument (`check_catalog_reads`), and `stage` never changes a reader of the canvas (it removes one only when the removes line names it) and adds one only for an offered table (`_admitted_read`: a plain read with no version, history view or change feed, `node_policy.one_call_adds_catalog_read`, then `node_policy.catalog_read_check`, pinned to that table). The offered calls come from the session's catalog tables (`session.catalog_offered`, built as the person may read them by `ai/context/catalog.py::agent_menu` at the start and on each typed follow-up): `prepare` writes them under `## Catalog tables you may read`, one exact `ff.read_catalog_table(<name>, namespace_full_name=<schema>)` per table (`offered_reads`), and leaves the section out when the canvas and the list together pass the length budget. Both paths send `started` with `{"path": "one_call" | "staged"}` before the first model call and the same `path` on `complete`. The runner makes only the lookups of the canvas's own reads and the offered ones, each as the person, so a table that is not theirs to use is not read.

The planner gets the same tables: `agent_routes._take_catalog_menu` builds `agent_menu` once per goal (the start, with the person's own words as the question, and each typed follow-up) and keeps its text on `session.catalog_menu`; `messages._build_initial_messages` puts it between the flow and `## Goal` as `## Catalog tables you can add`, so Single-shot full, every stage of the staged loop and Live see it. It lists at most 6 tables of this catalog the person may read, each with its `catalog_table_id`, in one order of priority: the tables in `table_ids` (attached to the request, or carried over from the conversation) and the tables the request names itself, by full name or by their own name as a whole name, are the sources the request is known to be about, and when there is any, only those are listed and nothing is searched for. Only a request whose source is unknown gets the tables a word of it names, the search finds or that sit in a schema of a table the flow reads (never the newest tables that fill the chat's list; on a flow that already has steps only the first of these). The list's opening says what the tables are to the flow (`_menu_intro`): where a flow with no step starts, or for a flow with steps when another table is wanted at all; the flow's own tables and every table of which anything is kept from AI are left out. It is structure only and goes whatever the values switch says; a menu that fails to build is logged and the run goes on without it. The run's `Sent` lists each table it showed as an `offered` source with its catalog `id` and marks `chosen` the one a staged Read from Catalog step reads (`agent_routes._add_catalog_tables`).

### The frame on screen: `features/ai/frame/`

Every AI result in the renderer sits in `AiResultFrame.vue` (props `state`, `recordId`, `model`, `sent`, `error`): the waiting, error or not-set-up line, the result in its slot, and a footer with what the result was given (`SentPills.vue`: the pills of the row above the assistant's box, drawn by `features/assistant/ContextChip.vue` without its remove button, each table's used columns as smaller pills, then the words, all from `sentLine.ts::sentPills`), the model (`modelLine.ts`) and `VerdictThumbs.vue` (Right / Not right, "why" on Not right, the lit thumb again takes it back). `aiError.ts::aiErrorText` is the one place an AI error becomes a sentence; `AiNotSetUp.vue` is the one notice. A place sends the provider and model from `useAiSettingsStore().resolveSurface(surface)` and `send_values` from `sendsData`. A place that gets no `record_id` (a server, an older core) shows the frame without thumbs.

---

## The assistant

The dock holds one chat. A message is sorted by [`POST /ai/route`](#intent-router) into chat, a change to the flow or a question the data answers; the browser then opens `/ai/chat/stream`, which reads the person's page ([The page](#the-page-aicontextpagepy)), the tables the chat was just about and, for a question about which data there is, the catalog ([The catalog block](#the-catalog-block-aicontextcatalogpy)), starts the agent, or puts an answer card in the chat. A card shows one of the assistant's tasks: an answer over the sources row the dock shows, or over the tables the assistant finds when the row is empty, or the profile of a table or file.

`flowfile_core/flowfile_core/assistant/` is the engine behind the cards (a question the data answers, **What's in this table?**) and the panel's **Paste SQL or Python** and **Explain and fix**. It imports `ai/`; `ai/` never imports `assistant/` (`tests/ai/test_import_direction.py`), so whatever every AI place needs lives in `ai/`.

- **Routes** under `/ai/assistant` (`routes.py`, `build_routes.py`, `knowledge_routes.py`, mounted in `main.py`): behind `FEATURE_FLAG_AI`, no trailing slashes, never a `401` of their own, and every one answers a signed-in person in every mode, from what is theirs: a file, a table, a flow or a task that is not the caller's answers as the route says for a missing one.
- **What an ask reads.** `POST /ai/assistant/ask` starts a task over the files and catalog tables of the sources row (at most six). With `follows` it changes the caller's earlier answer, over that answer's sources when it names none; with `find_tables` and no source the assistant first finds the tables (below), those `near` names first. A request with no source, no `follows` and no `find_tables` is a `422`.
- **The chat so far.** An ask the chat starts sends `turns`, the whole chat before the question, oldest first, which core cuts to a size (`ai/memory.py`). They reach the run in memory and are never stored with the task. Which of them go to a model is decided like the router's: all where `may_send_values` allows it, else the person's own and the app's fixed card lines (`data_rule.turns_that_may_go`), and for every model no assistant turn naming a column kept from AI. The ask's model reads them as `## The chat so far` just before the question, and so does the finder's pick; an answer asked with them is never a checked answer or a worked example, since its words may lean on turns no one kept.
- **A reply's tables stay at hand.** After a written reply that names catalog tables, the browser shows those tables as dashed chips above the box while the sources row is empty and no answer card or flow chip is there to follow (`ai-store.ts::latestReply`, `replyFollowTables`). A message the router marks `follow` is asked over them; any other message is a new question. The chat's own replies read them too: the browser sends `follow_tables` (`ai-store.ts::followTables`: the latest reply's catalog tables, else the most recent card's among the last six messages, at most six, none while the flow chip is in the row or those chips were removed; `latestReply` counts a table a reply was given as `followed` as that reply's own only when the reply `named` it, or it is `chosen`, so the tables drop out once the replies stop naming them and a reply that named none of them reads as the reply before it), which core describes as the page's tables are, in a message of their own ([The page](#the-page-aicontextpagepy)), so "how do those sources align?" is answered about them; with them and a route answer that is not a catalog question the chat request says `catalog: false`.
- **A retry reads the card it retries.** Right after a card that ended without an answer over files and tables of its own, those show as its dashed chips (`retryable`), and a `follow` asks that card's question again with the message (`_withEarlierQuestion`) over them while the sources row is empty (`_retriedOver`, `_askedOver`); a card that found no table, or whose own sources could not answer (`SOURCES_COULD_NOT_ANSWER`: `model_cannot`, `source_unreadable`, `kept_from_ai`), is retried over the sources a new question would read.
- **A build request with no flow open** comes from the router as `ask` with `kind` `build`. The browser asks it as a card marked as a build: with `follow`, over the reply's tables like any follow-up; without, as a new question (the row's sources, else the finder, with the turns). When the task ends as an answer with a flow, while the card is still the chat's last message and the page has not changed, the flow opens in the Designer as **Open the flow** would.
- **Finding the tables** (`find_tables.py`, prompt `assistant_find_tables.md`): `candidate_tables` (in `ai/context/catalog.py` with `_offered`, `Offered`, `TableSource`, `Near` and `one_line`, because the chat's catalog block reads them too and `ai/` may not import `assistant/`; `find_tables.py` and `ask.py` import them back) lists the physical tables kept by this install (no virtual table, no table of a catalog kept elsewhere) that the caller may read: those `near` names first (a schema's tables, the tables a dashboard's tiles read through `context/page.py::dashboard_tiles`, the tables the Catalog Readers of the caller's open flow read), then those whose names hold words of the question (`_name_rank`: the name split at anything that is no letter or digit, glosslayer's content words of the question of at least `MIN_NAME_WORD` (3) letters, plurals folded on both sides, the more words the earlier, a whole name before a part on a tie), then the semantic model's search hits for the question, then its hits for the person's own earlier turns among the turns that may go (newest first; an assistant turn's words are never searched), the search's hits taking turns with the other tables of the schemas the open flow's Catalog Readers read (`_near_ids`' second tier, never marked `near`), then the newest; at most 20 tables and 12 columns each, 8 and 8 for the on-device model. `menu_for` writes the menu, structure only (qualified name, accepted description, column names with types; never a count, a value or a statistic), after one `read_withheld` over every candidate. `pick` is one `call.ask_json` call under a clock of its own (`seconds`: 20 s, 60 s on-device) that names up to `MAX_PICKED` (3) tables on the menu or says why none fits. The picked tables become the ask's tables and the task keeps them as `picked`; none picked ends the task with `no_table_found`. The menu's tables go into the task's `Sent` marked `offered` (`near` for those from where it looked first, which `Sent.looked_first` names; `_with_offered`), and the tables it chose marked `chosen`, also on a follow-up over them, so the card can say how many it looked at, where first and which it chose. A remote catalog's tables join the menu only through `candidate_tables(remote=True)`, which `menu_for` alone passes (`_remote_tables`): the physical tables of the person's remote tree (`table_sources.listed_tree`) in the schema or catalog `near` names, those the question names, and as fill only where that catalog is of record; what is kept from AI and each description come from the person's facts of them (`read_withheld`, `remote.descriptions`), and a menu asked for from one of this install's own pages waits `REMOTE_SECONDS` for the tree and goes on without it.
- **The ask** (`ask.py`): code writes one source line per file or table; each source is read once in the sandbox for its types and, when `may_send_values` allows, a few masked sample rows (a table a remote catalog keeps, a negative id that `routes._table_source` reads as the person, is written with `source=` and not read for this when no values go: its row lists its columns and each read costs that catalog a vend); kept-back columns are taken out where a source's column list is made; the accepted semantic facts of the tables' schema models go with the prompt, a table's and a column's own list of facts after its instructions as `facts: a; b` (`ask._said`: newest first, at most `FACTS_SAID` (5), each cut like a description, one naming a kept-back column left out on its own and counted as kept back, the rest counted as `Sent.facts.notes`); the model writes the new lines only, pre-scanned so it can start no frame of its own; a check before the run refuses code that can state a wrong number without saying so; one repair round with feedback written by code (never a run error's text), whose script is no answer when it only picks columns and orders rows after a first try that grouped or measured (`_gave_up`: the ask then ends as with no retry left, with the first try's reason and no rows); `render.render` writes the sentence from the result rows and `_code_notes` the notes beside it. A question only the names and types in `## Data` answer gets no script: the model's `{"names": "..."}` block ends the ask as `explanation` with no reason, code, flow, rows, repair round or ask-back, its text kept as `model_said` under the `{"answer"}` block's number check (`_shown_said`), which for it also takes each source's column count, their sum and the number of sources; a text that still holds another number abstains with `names_not_shown`. With no flow such a task is never a worked example or a checked answer, and Run again and Open the flow answer `404`. A question the columns can measure more than one way is answered with the likeliest reading in `# Assumes:` and up to two other readings as `# Or:` comment lines; one with no likelier reading gets the `{"answer"}` block with up to four `options`. `_options` keeps them as the task's `options`, the model's text: at most 120 characters each, none twice, none repeating the question or an assumption, none holding a number the block's check refuses or a sample cell that went, since a click asks one as the person's question; they change neither the outcome nor the reason, and no later prompt reads the `# Or:` lines (`_without_options`). A question over catalog tables first tries the semantic ask's pick of an approved metric. A follow-up sends the earlier question and lines, never the earlier result.
- **The sandbox** (`sandbox.py`): Simple build's pre-scan with `ff.read_catalog_table` let through, the notebook's clean run on a fresh graph that executes nothing, a positive list of node types and a cap on nodes, a graph that lives for the call (no tab, no feed event, no run record), Performance mode with `commit_sources=False` inside `registry.acting_for`, one capped read made before the run ends (`run_graph(before_end=)`), and a wall clock. A reader of a table a remote catalog keeps (`source`, named by its qualified name) is let through when that catalog answers the person for it (`RemoteCatalog.table_named`), its run is given the table's storage keys as any flow's run is, and the read happens inside the run because a remote reader's plan is released when the run ends. Where sharing is on it reads as the person it runs for: the clean run's catalog lookups keep what is not theirs from them (`flowfile_frame/_metadata.py::_access`) and `_catalog_refusal` words a table they may not use like one that does not exist. `SandboxResult.unreachable` marks a run or read that failed on `ComputeUnavailable` (the first failed node's `compute_error`, or the error caught around it), which the ask, the profile and `_judge` end as `worker_unreachable`, with no repair round.
- **The sentence** (`render.py`): the shape comes from the result alone; every number in the sentence is a cell, a count or a difference, each a fact with its place in the sentence; a cell it cannot state refuses the result.
- **Knowledge** (`knowledge.py`): what a judged answer offers (joins its code made, measures it worked out, places a fact can go, each place with the texts kept there, `PlaceOut.kept`), `save_fact`, `remember` and `save_metric` writing through `SemanticModelService` as the person (AI only drafts the words, `fact_draft` record; a fact on a table or column goes first in that subject's list of facts, the ledger kind `notes` of `catalog/semantic/notes.py` (`{text, question, at}` entries, newest first, at most 50, no text twice as `notes.comparable` compares them), with the answer's question and today's date, the whole list proposed as one fact, never into its description or `ai_instructions`; on a schema as the first line of its instructions, so the start the ask reads holds it; a text the place holds already writes nothing and answers `kept`; the route's `label` says where it went, `saved_where`), and `examples_for` / `same_question` reading the person's answers judged right. A measure (`_measures`) is one `sum`, `mean`, `min`, `max`, `count` or `n_unique` of one `ff.col("x")` inside `group_by(...).agg(...)` or a `select` of aggregates only, on a frame that reaches one catalog table of a writable schema through steps that keep every row (`sort`, a `select` of plain or renamed columns, `rename` with a literal mapping, `with_columns` that overwrites nothing followed) with the column still leading back to it; anything else between offers nothing. It carries the expression glosslayer's rules would write (`SUM("amount")`; `n_unique` counts an empty value as one more value, as Polars does), `known` when a live metric on its table holds that expression with no filter, and `taken`, its schema's metric names. `POST …/metric` finds the measure among those the read offers and never takes an expression from the browser, snakes the name and proposes the metric with `source_comment(question)`; the service gives the 409 for a taken name and the 422 for a metric its check refuses, and a known measure writes nothing (`kept`, or `waiting` while its metric waits for review). Every `glosslayer` import stays inside a function.
- **Tasks** (`tasks.py`) write through `ai/record.py` and read back only the assistant's kinds (`contract.TASK_KINDS`); the short strings it checks are in `contract.py`.

---

## Feature flag

`flowfile_core/flowfile_core/ai/feature_flag.py` exposes:

- `is_ai_enabled() -> bool` — live read of `settings.FEATURE_FLAG_AI`, a `MutableBool` initialised from the `FEATURE_FLAG_AI` env var at process start (default `"1"` — **on**; set `FEATURE_FLAG_AI=false` to opt out).
- `require_ai_enabled()` — FastAPI dependency raising `HTTPException(503)` when the flag is off.

The dependency is wired once on the aggregate router:

```python
# flowfile_core/flowfile_core/ai/routes.py
router = APIRouter(dependencies=[Depends(require_ai_enabled)])
router.include_router(byok_router)
router.include_router(chat_router)
# ... all other AI sub-routers
```

So every AI endpoint inherits the gate without per-route boilerplate. The MutableBool can also be flipped at runtime via `POST /system/feature_flags/ai` (see `admin_routes.py`) without restarting the process — useful for incident response.

---

## Routes catalog

!!! info "Verify against the package"
    The routes and Pydantic model names below are a snapshot of the `ai/*_routes.py` files. Request/response model names in particular drift as the surface evolves — treat this table as a map, and read the matching `*_routes.py` for the authoritative signature before depending on one.

| Route | Method | Request | Response | Source |
|-------|--------|---------|----------|--------|
| `/ai/health` | GET | — | `{"status": "skeleton"}` | `routes.py` |
| `/ai/chat/stream` | POST | `ChatStreamRequest` | SSE text stream | `chat_routes.py` |
| `/ai/chat/preview` | POST | `ChatStreamRequest` | `ChatPreviewResponse` (no LLM call) | `chat_routes.py` |
| `/ai/agent/start` | POST | `AgentStartRequest` | SSE planner events | `agent_routes.py` |
| `/ai/agent/{session_id}/resume` | POST | `AgentResumeRequest` | SSE planner events | `agent_routes.py` |
| `/ai/agent/{session_id}/followup` | POST | `AgentFollowupRequest` | SSE planner events | `agent_routes.py` |
| `/ai/agent/{session_id}/abort` | POST | — | `AgentAbortResponse` | `agent_routes.py` |
| `/ai/agent/{session_id}` | GET | — | `AgentStateResponse` | `agent_routes.py` |
| `/ai/inline_action` | POST | `InlineActionRequest` | SSE text stream | `inline_action_routes.py` |
| `/ai/command_palette` | POST | `CommandPaletteRequest` | `CommandPaletteResponse` | `command_palette_routes.py` |
| `/ai/route` | POST | `RouteRequest` | `RouteResponse` | `intent_router_routes.py` |
| `/ai/autocomplete/formula` | POST | `FormulaAutocompleteRequest` | JSON | `autocomplete_routes.py` |
| `/ai/autocomplete/join_keys` | POST | `JoinKeyAutocompleteRequest` | JSON | `autocomplete_routes.py` |
| `/ai/suggest_next_node` | POST | `SuggestNextNodeRequest` | `NextNodeSuggestionsResponse` | `suggest_next_node_routes.py` |
| `/ai/lineage_question` | POST | `LineageQuestionRequest` | SSE text stream | `lineage_routes.py` |
| `/ai/explain_run_failure` | POST | `ExplainRunFailureRequest` | SSE text stream | `run_failure_routes.py` |
| `/ai/generate_documentation` | POST | `GenerateDocumentationRequest` | SSE markdown stream | `docgen_routes.py` |
| `/ai/diff/stage` | POST | `StageDiffRequest` | `StageDiffResponse` | `diff_routes.py` |
| `/ai/diff/{id}/accept` | POST | `AcceptDiffRequest` | `AcceptDiffResponse` | `diff_routes.py` |
| `/ai/diff/{id}/reject` | POST | — | `RejectDiffResponse` | `diff_routes.py` |
| `/ai/providers` | GET | — | `list[ProviderListItem]` | `byok_routes.py` |
| `/ai/providers/{name}` | POST | `ProviderCredentialInput` | `ProviderCredentialPublic` | `byok_routes.py` |
| `/ai/providers/{name}` | DELETE | — | `204` | `byok_routes.py` |
| `/ai/providers/{name}/test` | POST | — | `ProviderTestResult` | `byok_routes.py` |
| `/system/feature_flags/ai` | POST/GET | `FeatureFlagState` | `FeatureFlagState` | `admin_routes.py` |
| `/system/ai_policy` | GET/PUT | `AiPolicy` | `PolicyState` | `admin_routes.py` |
| `/system/ai_activity` | GET | `limit`, `before` | `ActivityOut` | `admin_routes.py` |
| `/ai/policy` | GET | — | `MyPolicy` | `policy_routes.py` |
| `/ai/data_policy` | GET | — | `{send_data_allowed}` | `routes.py` |
| `/ai/records` | GET | — | `RecordsOut` | `record_routes.py` |
| `/ai/records/{id}` | GET | — | `RecordOut` | `record_routes.py` |
| `/ai/records/{id}/verdict` | POST | `VerdictIn` | `RecordOut` (or `null`) | `record_routes.py` |
| `/ai/records/{id}` | DELETE | — | `204` | `record_routes.py` |
| `/ai/assistant/ask`, `/profile` | POST | `AskIn`, `ProfileIn` | `StartedOut` (the task runs after the response) | `assistant/routes.py` |
| `/ai/assistant/tasks`, `/tasks/{id}` | GET | — | `list[TaskLine]`, `TaskOut` | `assistant/routes.py` |
| `/ai/assistant/tasks/{id}/open`, `/rerun`, `/verdict` | POST | — / — / `VerdictIn` | `OpenedOut`, `TaskOut` | `assistant/routes.py` |
| `/ai/assistant/tasks/{id}/knowledge` | GET | — | `KnowledgeOut` | `assistant/knowledge_routes.py` |
| `/ai/assistant/tasks/{id}/fact/draft`, `/fact`, `/remember` | POST | `DraftIn`, `FactIn`, `RememberIn` | `DraftOut`, `SavedOut` | `assistant/knowledge_routes.py` |
| `/ai/assistant/tasks/{id}/metric` | POST | `MetricIn` | `MetricSavedOut` | `assistant/knowledge_routes.py` |
| `/ai/assistant/fix_run`, `/paste_flow` | POST | `FixRunIn`, `PasteIn` | `FixRunOut`, `PasteOut` | `assistant/build_routes.py` |

Streaming endpoints emit Server-Sent Events with a 15-second keepalive frame so the connection survives long thinking. See `streaming.py`.

The record and assistant routers are mounted in `main.py` beside the aggregate router, each with `require_ai_enabled` of its own. Every `/ai/assistant` route answers in every mode. Every route that resolves a provider answers `409 AI_NOT_SET_UP` when nothing can answer, and an AI answer that wrote a record carries its `record_id`.

---

## Provider abstraction

The `Provider` Protocol lives in `providers/base.py`:

```python
class Provider(Protocol):
    name: ClassVar[str]
    default_model: ClassVar[str]
    supports_tools: ClassVar[bool]
    supports_streaming: ClassVar[bool]
    surface_models: ClassVar[dict[str, str]]

    async def chat(
        self,
        *,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        max_tokens: int | None = None,
        ...
    ) -> ChatResponse: ...

    async def stream(
        self,
        *,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        ...
    ) -> AsyncIterator[StreamChunk]: ...
```

`LiteLLMProvider` (in `_litellm_base.py`) is the concrete base. It builds a litellm-compatible kwargs dict, calls `litellm.acompletion` (lazily imported — the module deliberately keeps `litellm` out of the import graph until first use), and translates the response back into `ChatResponse` / `StreamChunk`. The base class is also where the [prompt log](#prompt-logging-debug) hooks in.

Per-vendor subclasses override class-level fields:

| Class | `name` | `model_prefix` | `default_model` | Notable surface defaults |
|-------|--------|----------------|-----------------|--------------------------|
| `AnthropicProvider` | `anthropic` | `anthropic/` | `claude-sonnet-5-5` | Sonnet 5.5 for `explain` / `docgen` / `lineage`; Haiku 4.5 for Cmd+K / ghost / autocomplete / agent_staged; Opus 4.7 for `agent_complex` |
| `OpenAIProvider` | `openai` | `""` | `gpt-6-luna` | All surfaces; `reasoning_effort="none"` for Chat Completions tool use |
| `GoogleProvider` | `google` | `gemini/` | `gemini-2.5-flash` | `gemini-2.5-pro` for `agent_complex` |
| `GroqProvider` | `groq` | `groq/` | `qwen/qwen3-32b` | `qwen/qwen3-coder-30b-a3b-instruct` for most surfaces (ghost / explain / agent_* / docgen / lineage / …); `qwen/qwen3-32b` for `cmd_k` |
| `OpenRouterProvider` | `openrouter` | `openrouter/` | `qwen/qwen3.6-35b-a3b` | same for `agent_staged`; `anthropic/claude-sonnet-5.5` / `claude-haiku-4.5` / `claude-opus-4.7` mirror the Anthropic adapter |
| `OllamaProvider` | `ollama` | `ollama_chat/` | `qwen3.5:9b` | `qwen3.6:35b-a3b` for `agent_complex`. `default_api_base="http://localhost:11434"`; `extra_params={"reasoning_effort": "none"}` (thinking off) |

!!! note "`default_model` vs surface models"
    `default_model` is the terminal fallback the class uses when no other rule fires (see the resolution order below). It is **not** the model most surfaces run on — `surface_models[surface]` usually shadows it. Groq is a good example: the class default is `qwen/qwen3-32b`, but every surface except `cmd_k` maps to `qwen/qwen3-coder-30b-a3b-instruct`. The model names in this table rot as vendors rename releases; check each provider's `surface_models` dict in `providers/{name}.py` for the current values.

`provider_factory(name, *, model, surface, api_key, api_base)` in `providers/registry.py` is the construction entry point. The `PROVIDERS` dict registers all six classes; `list_supported_providers()` returns the names in registration order.

---

## BYOK and model resolution

Routes do not call this layer themselves: they call `call.resolve` ([The call](#the-call-aicallpy)), which picks the provider and hands a named one to `flowfile_core/flowfile_core/ai/byok.py::get_configured_provider(db, user_id, provider, *, surface=None, model=None)`. The resolution rules inside it:

**Credential lookup.** `get_provider_credential(db, user_id, provider)` returns the (encrypted) credential row. If a row exists, the API key is decrypted via Fernet, `api_base` is read from the row, and `cred.default_model` is consulted.

**Model resolution order**:

1. Explicit `model=` argument (caller wins — e.g., per-request override from the chat drawer).
2. `cred.default_model` (user preference).
3. `cls.surface_models[surface]` **if it appears in the user's curated `cred.models` list**.
4. First entry of `cred.models` (curated list default).
5. `cls.surface_models[surface]` (class-level per-surface default).
6. `cls.default_model` (terminal fallback).

Steps 3 and 4 make multi-model curation work for OpenRouter and similar providers — users can pin a list of free-tier models and still get sensible per-surface routing when one of those models matches the surface preference.

**Env-var fallback.** If no credential row exists, `provider_factory(name)` is called with no `api_key` / `api_base`; litellm picks up the standard env var (e.g., `ANTHROPIC_API_KEY`). `detect_env_fallback(provider)` exists separately so `GET /ai/providers` can show users the distinction between "configured via key" and "configured via env" in the UI.

**Failure mode.** `ProviderNotConfiguredError` is raised when the provider is *completely* unset — no row, no env var, and not Ollama (which has a sensible `default_api_base`) — and, where sharing is on, for a stored `api_base` whose owner is not an administrator and for a non-administrator who would use a class default address (Ollama's, on the server itself). `call.resolve` turns it into `AiNotSetUp`. `providers/endpoints.py` checks a stored address when it is saved and again before each call on a server; on a desktop neither check runs.

Credentials live in `flowfile_core.ai.credentials`. The DB row is keyed `(user_id, provider)`. The encrypted key is stored in the secrets table; the credential row carries `api_key_secret_id`. Deletion drops both atomically.

---

## Sessions and context

### `AgentSession`

Defined in `flowfile_core/flowfile_core/ai/sessions.py`. The shape (abridged):

```python
class AgentSession(BaseModel):
    session_id: str
    flow_id: int
    user_id: int
    surface: PlannerSurface  # "agent_complex" | "agent_staged" | "agent_live"
    status: SessionStatus    # "running" | "paused_drift" | "paused_user_action" |
                             # "awaiting_user_input" | "completed" | "aborted" | "failed"
    samples_mode: SamplesMode  # "off" | "regex"
    stage: PlannerStage       # "plan" | "classify" | "pick_type" | "pick_upstream" |
                              # "fill_settings" | "single_stage_op" | "verify_completion"
    picked_op_kind: PlannerOpKind | None  # "add" | "modify" | "delete" | "connect" |
                                          # "disconnect" | "other"
    picked_node_type: str | None
    messages: list[Message]            # full LLM conversation
    snapshot: GraphSnapshot            # graph state at start, for drift detection
    staged_results: list[ToolExecutionResult]
    diff_id: str | None
    step_count: int
    max_steps: int
    rationale: str | None
    pause_reason: str | None
    drift_detail: DriftDetail | None
```

Sessions are persisted via `session_store.py`. The default repo is in-memory; a disk-backed `DiskSessionRepository` writes JSON files under `base_directory/ai_sessions/` so a session survives a backend restart and the user can re-attach via `POST /ai/agent/{session_id}/resume`.

### Drift detection

`GraphSnapshot` captures the set of node ids and node types at session start. Before each tool dispatch, the planner re-snapshots the live graph and compares — if the id set changed (or a node type flipped) the session flips to `paused_drift`, emits a `drift_detected` event, and waits for the user to pick *Resume* or *Discard*. This is intentionally id-set-only — settings drift was deliberately removed because it produced too many false-positive pauses.

### Context assembly

`context/builder.py::render_prompt_context(flow, pinned_node_ids, surface, samples_mode)` produces:

- A **system prompt** assembled from `prompts/base.md` plus the surface-specific overlay (`prompts/copilot.md`, `prompts/planner.md`, `prompts/stage_*.md`).
- A **user message** containing a deterministic JSON-markdown rendering of the flow: every node's id, type, settings, predicted output schema, plus optional sample rows. The walk is BFS upstream from pinned nodes (or the whole flow when nothing is pinned), bounded by `context/budget.py`'s token budget. `send_values=False` sends no sample rows and each node's settings through `data_rule.settings_without_values`; `kept_columns` (by default `data_rule.flow_kept_columns(graph)`) replaces the kept-back names and sends no sample rows either. The flow chat, the agent, Explain and fix and the run-failure explanation ask for `samples_mode="regex"` with `CONTEXT_SAMPLE_ROWS` (3) rows whenever `may_send_values` holds and the model is not the on-device one. Sample rows are only those already in core's memory (`_sample_in_memory`: never a sink, a node with named outputs or a sample the compute backend has not been asked for yet), so building a prompt never reaches the worker and never collects. A column's name is written character for character, since the model writes it back into settings and code: bare when it is plain, else as a JSON string (`_shown_column_name`, with `QUOTED_NAMES_NOTE` once in the header); only control characters and line separators are removed and a name is cut at 128 characters, and such a name is marked as not exact. A node without columns of its own says whose schema is missing (`_unknown_schema_line`): its own, known once it runs, when every input's schema is listed, else the upstream's. `run_errors=True` (the flow chat and the agent) adds under each node the error it last failed with (`node.results.errors`, which a change to the node clears), through `data_rule.error_for_model`: whole only when values may go and nothing is kept back, else its exception class, and `flow_sent` then marks the source `error`.

`context/mentions.py` parses `@flow` and `@node:42` references in user messages; mentions become pin signals for the BFS.

### The page: `ai/context/page.py`

The chat reads what is on the person's page. `POST /ai/chat/stream` takes `page`, a `PageContext`: the page's route name and at most `MAX_REFS` (8) references, each a kind (`table`, `namespace`, `flow`, `schedule`, `artifact`, `dashboard`) and a catalog id. The dock sends its chips this way, never a label. `describe(db, user, page, values=)` reads each reference as the caller, through a `CatalogService` with the caller's `AccessResolver` (a model through `accessible_ids("global_artifact")`), one describer per kind, and writes a few lines per item, structure only: up to 40 columns of a table; a schema's tables the caller may read (a catalog's schemas); a registered flow said to be a flow, not a table, with the tables it reads and writes and how its last run ended; a schedule's flow, when it runs, whether it is on and its last run; a model's version, kind and flow; a dashboard's tabs and each chart's name with the table it reads (`dashboard_tiles`, which the table finder's `near` uses too). A row count goes only when `may_send_values` allows. A reference that is gone or not the caller's is left out and counted. A table or a schema of a remote catalog (a negative id) is read as that catalog answers the person: the table's row through `table_sources.table_row`, the schema from the tree kept for them; no other kind is read there.

What is kept from AI stays out: a table kept back whole is named as kept back and nothing more, kept-back columns are left out, a description naming one is left out (`data_rule.names_any`), and such a name inside a flow's, schedule's, model's, dashboard's, tab's or chart's name becomes `without_names`' mark. The names checked are those kept back in every table the item touches, tables the caller may not read included (their stored column names are read only to mask); when those cannot be read, a name is the mark alone and no description goes.

The block goes as its own user message after the flow context and the earlier turns, right before the newest user turn (so "this" in it reads as the page), with `prompts/chat_page.md` joined onto the system message; a chat with neither a flow nor a page item gets `prompts/chat_no_flow.md` instead, and no Chat-mode footer override (`_chat_mode_footer_override`, which points at agent mode): that file's last section says how such a reply ends, never naming agent mode. A flow chat in *Auto-agent* on a model other than the on-device one also gets `prompts/chat_in_flow.md` (kept out of `assist.md`, which explain and docgen read): a question that needs the data's values is answered with the step that would work it out and where it starts, and the file replaces `assist.md`'s footer, pointing at **Do this in the flow** when the reply describes steps. `chat_routes._add_page_sent` names the items in the record's `Sent` (`values` when a row count went, else at least `structure`) and counts a table's description that went as `facts.descriptions` by the ask's rule: when it is the table's description in `SemanticModelService.snapshot(accepted_only=True)`, which glosslayer gives as the accepted description, else the catalog's own (so a description the model still has to review counts on both). `PAGE_WORDS` names each page twice, once for the router's page line and once for the chat's block, and the router takes the same `PageContext` ([Intent router](#intent-router)). Every reply the chat writes, in both branches, also gets `prompts/chat_product.md` (about 580 tokens): what Flowfile has and where, in the side menu's words, so a question about Flowfile itself is answered with its page, never another tool, and under **How to** the steps in screen labels to run a flow on a schedule and to let another system call one, each starting from saving the flow in the catalog.

`ChatStreamRequest.follow_tables` names the catalog tables the chat was just about (the browser's `followTables`; the validator keeps positive integers, each once, at most `MAX_FOLLOW_TABLES` (6), and drops anything else, never a `422`). `describe_tables(db, user, table_ids, values=, skip=)` reads each exactly as a table on the page is read, skipping one the page's refs name and leaving out and counting one that is gone or not the caller's, under `FOLLOW_HEADING` (`## The tables this chat is about`), as one more user message after the catalog's, right before the newest user turn (`chat_routes._turns_with_page`), with `prompts/chat_follow_tables.md` joined onto the system message in both branches: "those" and "these" in the newest message mean these tables, a question how they relate, align or join compares their listed columns, and no other catalog table comes in unless the question asks for other data. `_add_page_sent` adds their sources as it adds a page table's, never `offered`, each marked `followed`, and their left-out count. The stream's `on_text` (`chat_routes._marks_named`) marks `named` each of them the reply names by its full name as a whole name, through `page.mark_named_sources`, the rule `CatalogBlock.mark_named` uses for `chosen`, in the same pass; a source the catalog block shares gets both marks. The browser reads the two marks only to decide which tables a reply had of its own; the pills, the looked line and the catalog row under a reply read neither.

### The catalog block: `ai/context/catalog.py`

`ChatStreamRequest.catalog` says whether the chat reads the catalog: `true` or `false` as sent; left out, only when the request has no `flow_id` and the page described nothing (`chat_routes._reads_catalog`), which covers a server's chat without a flow, where the router is not asked. `describe(db, user, question, near=, local=, earlier=, sent_tables=)` writes the `## The catalog` message for the newest user turn, after `maybe_sync()`, structure only and therefore whatever `may_send_values` says:

- A header with how many tables the caller may read, in how many schemas and catalogs, or that they may read none.
- Each catalog the caller may see, reads a table in or sees a schema of, those holding readable tables first: one line per schema holding readable tables with its count (`Candidates.counts`, from the rows `candidate_tables` already reads), one naming the schemas that hold none, at most `MAX_SCHEMAS` (40) schemas. Under the line of each catalog and listed schema that holds readable tables, a `tables:` line names every one the caller may read by its name, sorted, a table kept back whole left out (`_overview` over `Candidates.named`, the same rows): at most `MAX_NAMES_PER_SCHEMA` (40) names a namespace and `MAX_NAME_CHARS` (3,000) characters in all, then `… (N more)`. Catalogs kept elsewhere are left out. A catalog's or schema's description goes only for one the caller may see and when it names no kept-back column of any table under the catalogs shown, those the caller may not read included (`page._Reader.kept`, `page._description`).
- Up to `MAX_TABLES` (12) tables from `candidate_tables` (those `near` the page's first schema or dashboard ref or the open flow first, then those whose names hold words of the question, then the ledger's search for the question, then for the person's own last three earlier messages, newest first (`earlier`, `chat_routes.EARLIER_SEARCHED`), taking turns with the other tables of the open flow's schemas, then the newest), through `_offered` with `MAX_COLUMNS` (12) columns, or up to `AGENT_MAX_COLUMNS` (40) for the first `WIDE_NAMED_TABLES` (3) listed tables whose name holds a word of the question, a near table included, on a non-local model. `withheld_for` runs once over every readable table and goes to `_offered` and `_overview`: a table kept back whole is left off the listed tables and the `tables:` lines, and every such readable table is counted in the line saying how many are kept back from AI; kept-back columns are left out and counted, a description naming any candidate's kept-back column is left out. The header says how the tables were chosen, adding that a table whose name holds words of the question comes before the search's hits (`Candidates.by_name`) and that the other tables of the open flow's schemas take turns with them (`Candidates.beside`) when a listed table came there so; a flow's or dashboard's name in it is masked with `page._name`.
- Per table at most `MAX_METRICS` (8) accepted metrics by name and description, read with one `view.find(kind="metric", statuses=[ACCEPTED])` per schema among the listed tables (never `snapshot()`, whose scope reads every table of the catalog), kept only for a listed table's dataset and where `may_read` holds, left out when their name, expression, filter or time column names a kept-back column; the expression and filter never go.

The on-device model gets 6 tables, 6 columns, 3 metrics and 12 schemas, and `tables:` lines of at most `LOCAL_MAX_NAMES_PER_SCHEMA` (12) names and `LOCAL_MAX_NAME_CHARS` (700) characters. Row counts, field examples, joins, virtual tables and a hub's rows never go. The block is its own user message after the page's, right before the newest user turn (`_turns_with_page`), with `prompts/chat_catalog.md` joined onto the system message after the other rules, before only `chat_follow_tables.md` and a no-flow chat's ending (it wins over `chat_no_flow.md`'s "no table" lines for a question about which data there is). Its bullets say that a table on a `tables:` line exists and is named by its full name, its columns said not to be listed; that no reply says there is no table, or none shown, while only some are named; and that a question which other tables a table of the open flow or the conversation relates to, links to or joins with (one naming no table means the flow's catalog tables, listed first, else the table the conversation named last) names the listed tables holding a column that could join it, both columns (the same name, or names differing only by a table's prefix, such as `ps_partkey` and `p_partkey`), and those on its schema's `tables:` line that may relate by name, with one sentence that a match needs the values. `_add_catalog_sent` adds each listed table to `Sent.sources` as `chart_routes.table_source(...)` with `offered: true`, the catalog `id` and `near` where it holds, the facts (`descriptions`, `metrics` as the names sent, `kept_back`), `looked_first`, and at least `structure`; a listed table the follow message sent is that message's source (`sent_tables`), added once, its description not counted again. `chat_stream` passes `chat_routes._marks_named`, which calls `CatalogBlock.mark_named`, as `assist_stream.answer_stream(on_text=)`, called with the whole reply before the record is closed and `done` sent, so both carry `chosen` on each listed table the reply names by its qualified name as a whole name (`shop.sales.orders` is not named by `shop.sales.orders_by_day`); a table of `CatalogBlock.names_only` (named on a `tables:` line, not listed with its columns, not one the follow message sent) that the reply names so gets a source of its own, `offered` and `chosen` with its `id` and no column, which `mark_named` answers and `_marks_named` adds to `Sent.sources`. A block that fails to build is logged and the chat answers without it. The chat record's request keeps `catalog`. Tests: `tests/ai/test_chat_catalog.py`, `tests/sharing/test_sharing_chat_catalog.py`.

---

## The planner state machine

`agents/planner.py::run_planner_session(session, flow, provider, max_tokens, max_retries) -> AsyncIterator[PlannerEvent]` is the agent loop. It's an async generator that yields one `PlannerEvent` per significant step.

### Event types

```python
PlannerEventName = Literal[
    "thinking",
    "tool_call_proposed",
    "tool_call_staged",
    "tool_call_warned",
    "tool_call_rejected",
    "tool_call_applied",
    "drift_detected",
    "paused",
    "retry",
    "abort",
    "complete",
    "awaiting_user_input",
    "stage_advanced",
    "error",
    "info",
]
```

`awaiting_user_input` is emitted *instead of* `complete` when the planner ends with no tool calls AND no staged results AND the last assistant message looks like a clarifying question. A classify that picks `other` is a `stage_advanced` from `classify` to `classify` with `op_kind: "other"` whose `rationale` is the sentence for the person; with nothing staged the run then ends on that same text (`question`, or `complete`'s `rationale`). The frontend shows such words once: `features/ai/agentWords.ts::agentWords` names the words an event carries for the person (a `thinking` reply, that `rationale`, the `question`, a nothing-staged `complete`'s `rationale`), `AiAgentRun.vue::wordsShownAt` marks an event whose words an earlier one showed, and `AiAgentEvent.vue` renders them through `renderSafeMarkdown`, so a question back shows as itself, with no "Nothing to stage." line, and an event with nothing to say draws no bar. A one-call `complete` that staged nothing may carry its `rationale` beside `note`; `agentWords` returns it then too, and `AiAgentEvent.vue` shows it under "Nothing to stage. <note>" after the label "The model says:" (`wordsLabel`), unless an earlier event of the run showed it.

### Three surfaces

The `surface` field on the start request picks the loop shape. The backend default on `POST /ai/agent/start` and the frontend default (a device-wide preference under Settings → AI → Assistant, persisted in localStorage) are both `"agent_staged"`. A staged run with a strong model first takes the [one-call path](#the-canvas-agents-path-aiagentsone_callpy-and-aiprovidersstrengthpy). A request with `surface="agent_complex"` against a `supports_tools=False` model returns `422` at validation.

**`agent_staged`.** The big idea: smaller models can't reliably function-call against a wide tool catalog. Solution: expose **one tool per LLM round** so each round is a tightly-scoped enum / shape decision. Mode is `"stage"` — proposals accumulate and are bundled into a `GraphDiff` for accept/reject. State machine:

```
plan ──▶ classify ─[op_kind=add]──▶ pick_type ──▶ pick_upstream ──▶ fill_settings ──▶ classify
                  ├─[modify/delete/connect/disconnect]──▶ single_stage_op ──▶ classify
                  └─[other]──▶ (terminate or → verify_completion if opted in)
```

- `plan` exposes `flowfile.meta.emit_plan` — the LLM outlines the full multi-step plan as a structured narrative. Skipped (`skip_plan=True`) when the session was promoted from chat (the chat-mode response already produced a plan-shaped narrative).
- `classify` exposes `flowfile.meta.classify_intent` and asks the LLM to pick a `PlannerOpKind` for the next step.
- `pick_type` exposes `flowfile.meta.pick_node_type` (add path only).
- `pick_upstream` exposes `flowfile.meta.pick_upstream` with the upstream id enum populated from `live_ids ∪ session.staged_node_ids`.
- `fill_settings` exposes the picked node type's `flowfile.graph.add_<type>` tool with planner-injected fields stripped from its parameter schema.
- `single_stage_op` (non-add path) exposes exactly one ops tool — `update_node_settings`, `delete_node`, `connect`, or `delete_connection`.
- `verify_completion` (opt-in via `verify_plan_completion=True`) runs one extra round at the end so the LLM can confirm `is_complete=true` against the chat-mode plan or send control back to `classify`.

**`agent_complex`.** Single-shot: the node tools and the graph and schema tools in one call, not the staged loop's step tools, whose handlers run on Staged and Live only, and not the `flowfile.codegen.*` stubs, which write no code (a call to one stages nothing and answers with a hint). Each node tool's settings schema leaves out the fields the planner fills (the upstream ids kept), `$schema` and titles, and an add with no other wiring takes its inputs from `depending_on_ids`: a join's left first, then its right (`planner/insertion.py::_join_inputs`), any other step's in the order listed (`_listed_inputs`). Each staged add's tool reply says which nodes the step reads from (`llm_replies.py::_inputs_for_reply`); A run sends the 19 common steps whole (`tools/step_menu.py::IN_FULL`) and every other step, installed custom nodes included, as one line of `flowfile.graph.place_step`, whose call becomes the `add_<type>` call it stands for (`as_add`) before anything reads it; `flowfile.schema.describe_step` answers one step's settings, and a refused step the model had no schema for gets them with the refusal (`help_after`). The split depends on the installed nodes and on whether the flow has a step, never on the request, so the prompt's start stays cached. On gpt-6-luna a call is about 21,000 prompt tokens (2026-12). Best for big models (Sonnet, Opus, GPT-4.1, Gemini Pro). The state machine field is unused; the planner runs each round as a free-form tool-using turn. Same `mode="stage"` and accept/reject GraphDiff flow as `agent_staged`. Higher rate-limit pressure, fewer round-trips.

**`agent_live`.** Same state machine as `agent_staged`, but `mode="apply"` — each tool call the node policy lets Live apply (`node_policy.live_choice`) **mutates the live graph immediately**, the affected subgraph is run (Performance) or a sample is evaluated (Development), and the runtime observation is fed back as the next tool reply; sample rows go only when `may_send_values` allows. On runtime failure the just-added node is auto-deleted and the LLM retries up to `max_retries_per_step`. A step Live may not apply (a code node, a stored-resource reader, a flow output or API response, a delete, a read of a file neither on the canvas nor in the person's request) is staged, and those steps become the `GraphDiff` the run ends with; `applied_results` on the session records what was applied.

### Session lifecycle

Cold start: a `running` session with no live SSE stream is detected by `_looks_cold_started` and flipped to `paused_user_action`. The user re-attaches via `POST /ai/agent/{session_id}/resume?action=continue`. This avoids two SSE streams racing against the same session.

Followups: after `complete` or `awaiting_user_input`, the user can send another message via `POST /ai/agent/{session_id}/followup` with `action="user_message"`. Rejecting a staged diff fires the same endpoint with `action="rejected_diff"` and an optional rejection note that becomes context for the next round.

---

## Tool execution

`flowfile_core/flowfile_core/ai/tools/executor/` (`execute_tool_call(tool_name, tool_args, mode, ...)`) is the single entry point for every tool the LLM emits. It dispatches by the tool-name domain prefix:

| Domain | Operations | Handler |
|--------|------------|---------|
| `flowfile.graph.*` | `add_<node_type>`, `connect`, `delete_node`, `delete_connection`, `update_node_settings` | `graph_ops.py` |
| `flowfile.schema.*` | `update_column_name`, `update_column_type` | `schema_ops.py` |
| `flowfile.codegen.*` | `regenerate_polars_code`, `refactor_python_script` | `codegen_ops.py` |
| `flowfile.meta.*` | `classify_intent`, `emit_plan`, `pick_node_type`, `pick_upstream`, `fill_<node>_settings`, `verify_completion` | `meta_ops.py` |

`mode` is one of:

- **`stage`** (default for the agent). Validate the args via the Pydantic settings model, run schema prediction, build a `StagedToolEntry`, and **return** it without touching the live graph. The planner accumulates these into `session.staged_results` and bundles them into a `GraphDiff` at the end of the run.
- **`apply`**. Validate, then mutate the live graph immediately. Used by `agent_live` and by the Cmd+K palette / inline actions when the user accepts a staged diff.

The result shape is `ToolExecutionResult`:

```python
class ToolExecutionResult(BaseModel):
    status: Literal["staged", "applied", "rejected"]
    staged_node_payload: dict[str, Any] | None
    refusal_detail: str | None
    audit_id: str | None
    ...
```

### Schema prediction

`tools/predictor.py` predicts the output schema of an `add_<node>` *before* the node is added, so the planner can keep building on a node without committing first. Two strategies:

- **Mirror** for static / source / passthrough nodes — read settings, return the deterministic schema.
- **Kernel dry-run** for dynamic nodes (`polars_code`, `python_script`, `sql_query`) — execute the code in a sandboxed kernel, capture the output schema, cache the result by `(code_hash, input_schema_hash)` in `tools/dry_run.py`'s `DryRunCache`.

### Refusal paths

The executor rejects rather than passes through certain shapes:

- Anything the [node policy](#the-node-policy-ainode_policypy) refuses for that node type, operation and surface (`node_policy.refusal_detail` is the message).
- A Live add onto an id already on the canvas. A settings change always lands on the node its call names: the call's flow and node ids are written over any ids inside the settings, and accepting a staged change whose settings name another node is refused.
- `polars_code` bodies containing `import` statements (security boundary — the kernel runtime is sandboxed but Flowfile-level bans are clearer).
- Node settings that fail Pydantic validation (with a fully-formed error message including the JSON path and an example payload pulled from `tools/node_docs.py::NODE_AGENT_PAYLOAD_EXAMPLES`).
- Sink nodes used as upstreams (`_detect_sink_upstreams` / `_format_sink_upstream_refusal`).

Refusals come back as `ToolExecutionResult(status="rejected", refusal_detail=...)`, which the planner echoes to the LLM as the next tool reply. The model can correct course and retry within `max_retries_per_step`.

### Tool catalog narrowing

`tools/registry.py::build_tool_catalog(*, surface=None)` returns the `list[ToolSpec]` to expose for the current surface. `agent_complex` gets the catalog minus the refused node tools and the staged step tools, its node tools cut to what the model fills (`_single_shot_catalog`; Single-shot full's prompt and the staged pick-type block render their tool lists from it), of which a run sends the common ones whole and the rest through `place_step` (`tools/step_menu.py`); `agent_staged` gets one or two tools depending on the current `PlannerStage`; `cmd_k` and inline surfaces get the single tool they need.

### Tools follow the flow's state

An agent run is not offered a tool that has nothing to work on. `tools/availability.py` holds the rule once, over a `FlowState` (the steps on the canvas, the steps the run staged or applied itself, and whether the run only adds steps):

| The flow holds | Offered |
| --- | --- |
| no step at all | source steps, a reply |
| a step to read from | also transforms, joins, schema reads |
| a step the run may change | also settings changes, deletes, connects, disconnects |

A step the run staged counts like a step on the canvas, so a source followed by a transform works in one run. On a run that only adds steps (`adds_only`) the steps it may change are the ones it added itself.

`agents/planner/catalog.py::turn_tools(session, flow)` is the one selection for a model call: the surface and stage pick the candidates and `availability.available` cuts them, the classify step's `op_kind` enum and the pick-type step's `node_type` enum included. The provider gets that list, and the system prompt describes it: `assemble_system_prompt(..., offered=)` renders the tool catalog from the same list (`availability.documented`), so Single-shot full on an empty flow describes the eleven source tools instead of all 88 (a system prompt of about 28,000 characters instead of 64,000) and gets the whole catalog as soon as a source is staged. A call a model makes anyway is refused by the planner before it is dispatched (`availability.refusal`, reason `not_available`, one sentence naming the way on), and the executor's own checks stay the last word on every call.

The run's first message opens with `## The flow you are editing`: the flow's name and that what the conversation mentions is background unless it is in this flow, then its steps, or for a flow with no step that it is empty and starts with a source (`messages._current_flow`).

---

## GraphDiff and accept/reject

`diff.py::GraphDiff` is the unit of stageable change:

```python
class GraphDiff(BaseModel):
    diff_id: str
    flow_id: int
    operations: list[StagedToolEntry]   # tool_name + audit_id + staged_node_payload
    applied_results: list[AppliedNodeRecord] = []
    drifted_at: datetime | None = None
    ...
```

`bundle_staged_results(staged_results)` packs the planner's `session.staged_results` into a `GraphDiff` at session end. `apply_diff(flow, diff)` is the atomic apply — drift check first, then mutate, then create one undo point. Reject just discards the diff.

`diff_store.py` keeps a UUID-keyed dict of pending diffs, with optional disk persistence so restarts don't lose work.

`diff_routes.py` exposes:

- `POST /ai/diff/stage` — used by Cmd+K / inline surfaces to stage a non-agent diff.
- `POST /ai/diff/{diff_id}/accept` — drift-checks then applies.
- `POST /ai/diff/{diff_id}/reject` — discards. Body optionally includes a rejection note that the agent reads on its next round.

---

## Audit, safety, scheduler

**Audit** (`audit.py`). Every tool call records an `AuditEvent` (`session_id`, `user_id`, `tool_name`, `result_status`, `provider`, `model`, redacted args), as do the semantic AI calls and the intent router, in every mode. It is separate from the [AI record](#the-record-airecordpy-aiplace_recordpy-airecord_routespy), which keeps one row per request on a single-user install only.

**Safety** (`safety.py`). `scrub_value_regex(value)` runs a configurable set of regexes for common PII patterns (emails, credit cards, SSNs, etc.) and replaces matches with markers. Also exposes `prepare_samples(...)` which the agent uses when `samples_mode="regex"` to scrub sample rows before they're shown to the LLM.

**Scheduler** (`scheduler.py`). `RateLimitScheduler` enforces per-provider RPM/RPD via in-memory deques. Read from env: `FLOWFILE_AI_<PROVIDER>_RPM` / `FLOWFILE_AI_<PROVIDER>_RPD` (e.g., `FLOWFILE_AI_ANTHROPIC_RPM=30`). On 429 the scheduler honors `Retry-After` independently of the local caps. `with_provider_retry(provider, ...)` and `stream_with_provider_retry(provider, ...)` are the opt-in wrappers; `byok.get_configured_provider` is **not** auto-wrapped — callers compose explicitly. A `RateLimitHint` callback piped into the SSE stream surfaces *"rate-limited, retrying in Ns"* toasts to the UI.

---

## Prompt logging (debug)

`prompt_log.py` is the dev-mode "what did the model actually see?" hatch. Off by default, also in production. When it is off, Flowfile still keeps the [AI record](#the-record-airecordpy-aiplace_recordpy-airecord_routespy) on a single-user install: what was sent as a summary, never the prompt text.

**Enable** (env vars on the core process):

```bash
export FLOWFILE_AI_LOG_PROMPTS=true        # daily JSONL writes
export FLOWFILE_AI_LOG_PROMPTS_SCRUB=true  # optional: scrub PII in user/tool messages
```

Both flags are also `MutableBool`s and can be flipped at runtime via the settings module without restart.

**Log location**. `{base_directory}/ai_prompts/YYYY-MM-DD.jsonl` — one file per day, one line per LLM round-trip. `{base_directory}` is the same dir that owns `master_key.txt` / `temp/` / `system_logs/` (see `shared.storage_config.storage.base_directory`); on a local install this resolves to `~/.flowfile/`.

**One line per LLM call.** For streaming calls the wrapper accumulates content + tool-call deltas as the iterator yields and emits the entry at stream-end. If the stream errors mid-flight, the entry still lands with whatever was accumulated and `error` set.

**Truncation.** Entries past 256 KiB get older user/assistant message bodies replaced with `[...truncated, len=N chars]` markers, preserving the system prompt and the most recent 5 turns. Each line stays parseable by `jq`.

**Scrubbing.** When `FLOWFILE_AI_LOG_PROMPTS_SCRUB=true`, user/tool message bodies are run through `safety.scrub_value_regex` before write. System and assistant content are *not* scrubbed — those are exactly what you need to read to debug model behaviour.

**Failure isolation.** A logging error never crashes the LLM call; the wrapper swallows + warns on file-IO / serialisation failures.

**CLI**:

```bash
# tail the last 20 entries
python -m flowfile_core.ai.prompt_log tail 20

# grep for a substring across recent entries (optional surface filter)
python -m flowfile_core.ai.prompt_log grep "filter for Q4"
python -m flowfile_core.ai.prompt_log grep "agent_staged" agent_staged
```

The CLI emits one JSON object per line; pipe through `jq` for ergonomic filtering.

---

## Streaming

`streaming.py` exposes:

- `make_streaming_response(generator)` / `sse_stream(generator)` — wrap an async generator of strings or events as an SSE response.
- `planner_events_sse(events)` — same shape but specialised for `PlannerEvent`, including the `event:` SSE header per event type so frontend handlers can dispatch on `EventSource.addEventListener('tool_call_staged', ...)`.

A 15-second keepalive frame is emitted on every stream so connections survive long thinking.

---

## Intent router

`POST /ai/route` (`intent_router_routes.py`, surface `intent_classifier`) sorts a chat message before the browser dispatches it. `intent_router.py::classify_intent` asks one short JSON-mode question of a small fast model, which answers a kind (`build`, `chat`, `ambiguous`, `data`, `catalog` or `dashboard`) and a confidence; `verdict_for` turns that into the verdict:

```python
class RouteResponse(BaseModel):
    verdict: Literal["chat", "agent", "ask"]
    kind: str
    confidence: float
    reason: str
    latency_ms: int
    record_id: str | None = None
    follow: bool = False   # with "ask": the message changes the answer just given or leans on the chat before it
    profile: bool = False  # with "ask": it asks what a table or file in view holds as a whole
    data_question: bool = False  # the model read a question the data answers, sure enough, also where no ask is answered
    catalog: bool = False  # a question about which data there is; only with verdict "chat"
    dashboard: bool = False  # a request for a dashboard, or whether or how one can be made; only with verdict "chat"
```

- **`agent`** only for `build` at `PROMOTION_CONFIDENCE_THRESHOLD` and never when `has_flow` is false; **`ask`** only for `data` at the same threshold; everything else is **`chat`**. A browser that knows only `agent` reads the rest as chat.
- **A build with no flow open.** A sure `build` while the request says no flow is open is `ask` with `kind` still `build`, and the browser asks it as an answer card whose flow opens in the Designer once the task ends with one. `follow` says whether it builds what the conversation described: the model's own `follow` is kept with `build` only when no flow is open (`_read_payload`), and the regex fast path's bare confirmation ("do it" right after a reply that offered to build) always has it, since it has no subject of its own. The prompt's conversation rule (c) tells the model that "implement it in a flow" or "you do it" after such a reply follows it, and that a request saying itself what to build and from which tables does not, also right after a reply about other tables.
- **`catalog`** and **`dashboard`** (`is_catalog_question`, `is_dashboard_question`: the kind at the same threshold) fall through `verdict_for` to `chat`, with `data_question`, `follow` and `profile` false, never both, and are kept in the record's state; an absent flag is false, so a browser and a core from before them read as before.
- **The page as kinds and counts.** `RouteRequest` carries `has_flow`, `sources_in_context`, `page` (the chat's own [`PageContext`](#the-page-aicontextpagepy)), `selected_nodes` and `steps_addable` (with a flow: whether the agent can add steps there; `None` leaves the context line as it was). The model is told one context line (whether a flow is open, how many sources the row holds and, with `steps_addable` sent, "steps can be added to the flow" or "steps cannot be added to the flow here") and one page line (`page_line`: the page's words from `page.PAGE_WORDS`, a count per kind in view, the Designer's count of selected nodes), never a name or an id. The record (kind `intent`) keeps the page line. Earlier turns go as the person's own and the assistant turns that are exactly one of the app's five fixed card lines (`data_rule.APP_LINES`, which carry no value; `data_rule.turns_that_may_go`, which the assistant's ask applies to its turns too), unless `may_send_values` allows every reply; a request that sent no other reply is recorded at level `nothing`. The prompt's flow-change, flow-values, text, steps, catalog, dashboard and selected-step rules are added text, the regex fast path untouched: with a flow open a statement of what the flow or its output should hold is `build`, a question answered by the data's values is `data` also when it names a step, a request for code, a formula or SQL to copy is `chat`, and where the context line says steps cannot be added a question that names a step or the flow's output and asks what it produces is `chat`, one about the input or naming no step stays `data`, and a line silent about steps leaves every rule as written. A question about which tables, datasets or sources exist, what data there is on a subject or which table to use is `catalog`, with or without a flow and on any page, except a question about a schema in view that says "this", "it" or "here" (`chat`); one that also asks for a number or rows stays `data`. A message pointing at tables the conversation already named ("how do those sources align?") is never `catalog`, also when it asks how they relate, join or differ: it is `chat`, or `data` when it needs the values, and an order to build from them stays `build` with `follow`. A question for the other tables or data a table of the open flow, a selected step or the conversation relates to, links to, joins with or goes with ("how does it relate to other data?", "what else could this be combined with?") is `catalog`, with or without a flow and with a node selected, winning over the line on the tables the open flow reads and the SELECTED NODES line; how the named tables relate to each other stays as above, and which steps a step is wired to stays `chat`. A request for a dashboard, or whether or how one can be made, is `dashboard` anywhere; one chart, one number or rows stay `data`, a question about a dashboard in view `chat`, an order to change the open flow `build`. With a node selected and steps addable, a question about what "this step" puts out is `data`, also right after a rejected change, which asks for no written answer. Right after the app's line that a data question could not be answered, a message that asks for it again or only makes sense with it is `data` with `follow`.
- **Time limit** (`time_limit`): `ON_DEVICE_TIMEOUT_SECONDS` for the on-device model, `COLD_START_TIMEOUT_SECONDS` until that provider has answered once in this process, else `DEFAULT_TIMEOUT_SECONDS`. Every failure (timeout, parse error, provider error) is `chat`: routing is a convenience, not a correctness requirement.

The browser asks only where the verdict can change what happens: in *Auto-agent* and *Chat* mode, on a desktop (where an ask is possible), else in *Auto-agent* with a flow open and a model other than the on-device one. *Agent* mode and *Simple build* skip it; after the banner's **Continue as agent** every send is still sorted and later promotions show no banner. With the page's flow the request sends `steps_addable`: true in *Auto-agent*, not on the on-device model, with no table or file in the sources row. `agent` starts the agent with a promotion banner (in *Auto-agent*, with a flow open, not on the on-device model); in the same place a `data_question` (an `ask`, or on a server the model's `data` kind at the threshold) starts it too, with `DATA_QUESTION_NOTE` after the person's words and `adds_only: true`, unless it follows the answer card just above, asks again over the own sources of an unanswered card just above, or the sources row holds a table or file; `ask` puts a card in the chat on a desktop ([Frontend integration](#frontend-integration)); anything else, a failed call included, opens `/ai/chat/stream`, carrying the route's `catalog` (left out where the router was not asked or failed, and where it said false in a chat with no flow chip, no page ref and no tables the chat was just about, so [core's default](#the-catalog-block-aicontextcatalogpy) reads the catalog there), and a `dashboard` marks the reply `dashboardReply`, under which the browser alone decides to offer the dashboard builder. A run started from the chat always stages (Live runs as Staged). The banner's **Keep this as chat instead** stops the run, withdraws the change that run's session staged and the line its ending left (`_withdrawRun`, which rejects the change in core without a "[Rejected]" turn and leaves another run's change alone), then answers that one message as Chat mode would (the route's `ask`, kept on the banner as `RoutedAsk`, gives the answer card on a desktop, else a written reply) and keeps the mode; for a reply handed over with **Do this in the flow** it only stops and withdraws.

---

## Frontend integration

The frontend is Vue 3 + Pinia. The store / component split:

- **`stores/ai-settings-store.ts`** — the device-wide AI settings (localStorage `flowfile.ai.settings.v1`): providers, the main pick, per-task picks (`surfaceModels`, read through `resolveSurface(surface)` and `requestFor(surface)`), the data switch (`shareData`, the server's `sendDataAllowed` from `GET /ai/data_policy`, and `sendsData`, both together), the agent variant (default `agent_staged`), the on-device model's status, and `aiDisabled`, the one flag every AI place reads after a 503.
- **`stores/ai-store.ts`** — the one chat, kept per flow (`flowfile.ai.chat.v1.<flow id>`, and `flowfile.ai.chat.v1.unscoped` for every page but the Designer), the mode (Chat / Auto-agent / Agent / Simple build), in-flight stream handle, the dock's page context (`setPageContext`, sent as `page` to `/ai/route`, and to `/ai/chat/stream` as `chatPage`: the same refs followed by the catalog tables added to the sources row by hand, positive ids only, at most eight) and the dispatch after the [router](#intent-router) (`services/aiStreamClient.ts::routeMessage`). An `ask` verdict becomes the profile of the one source shown when `profile` is set, else an ask that `follows` the chat's last card when the router says `follow` and every source shown is one that answer read, or none is (`assistant-ask-store.ts::followsAnswer`), else an ask over the sources shown, else, with the flow chip in the row, one over the tables the flow's local Read from Catalog steps read by id (`_flowTables`, `find_tables` false), else one with `find_tables` and `near` (the page's schema or dashboard chip, the open flow as `flow_id`); `findsTables` (the **Any table** chip) is false while the flow chip is in the row, whatever that chip's removed state; with no provider for `requestFor("assistant_ask")`, the chat answers instead. A card is a message holding only `askTaskId`, drawn by `AiMessage.vue` as `AnswerCardHost`; `ai-store-persistence.ts` keeps the id alone, so a reload reads the task again. Later turns send a card as `askTurnText`: one line naming its tables, with its sentence or summary only when values may go to that model and no source kept a column back; the router reads only that the data answered, or that the names and types did. An ask answered from the names and types (`answerCard.ts::answeredFromNames`, outcome `explanation`) leaves "I answered that from the names and types of <tables>." whether or not values may go, never the model's words, and is no card that ended without an answer. A card whose task failed, abstained or was refused, or whose wait was stopped (`endedWithoutAnswer`), leaves one line with no name, reason or error for both, and a `follow` right after it, with no answer card to follow, asks that card's own question again with the message (`_withEarlierQuestion`), over that card's own files and tables while the sources row is empty (`_retriedOver`). `keepAgentEnding` gives a run's ending `wireContent` from `agentEndingLine` (what it did in the app's words, then its rationale, or core's `note`, followed by "The model says:" and the rationale when both came), which later requests carry under the same rule as any reply, so the chat, the router and a handed run see that request as taken. `handToAgent` backs **Do this in the flow** under the last reply `_openChatStream` wrote for a typed message (`ChatMessage.typedReply`, not stored; `AiMessage.vue`, never under a reply whose `sent` holds an `offered` table, one written from the catalog): the message that reply answered (`questionOf(replyId)`) goes to the agent, staged, with `HANDED_NOTE` after it in the prompt while `asked` keeps the person's words. `sendMessage` ends with `_openChatStream({ catalog, dashboard, followTables })`: `catalog` goes on the chat request only when given (true when the route said catalog, false when it said not, left out with no route answer and in a chat with no flow chip, no page ref and no follow tables), `follow_tables` when there are any (`followTables` as they were when the message was sent), and `dashboard` marks the reply `dashboardReply` (stored by `answerFields`); **Keep this as chat instead** calls it with neither. The promotion banner (`PromotionBanner`) carries the `variant` the run uses and, once the run ends, its `sessionId` and `diffId`; a sync watch removes it when either moves on, `keepAgentEnding` when its run ends with no `diff_id` (nothing staged, a question back), and a second watch when the agent's status turns `aborted` while it shows (a failed run keeps it). `undoPromotion` records the run's window (`withdrawals`, read by `wasWithdrawn`, session only), so the run reads as taken back; `_withdrawRun` also marks the run's ending `agentWithdrawn`, and `noteRunChange(flowId, diffId, change, step)` marks the ending that staged a diff `agentChange` (`accepted`/`rejected`) and `agentAnswerStep`, in its flow's trail (the one shown, else the stored one, written back; a change no run of the trail staged marks nothing), so with `answerFields` storing all three a run reads the same after a reload or a restart (a run taken back before its ending has nothing to mark); `dataQuestion` is stored with the message (`ai-store-persistence.ts::answerFields`). Every agent start sends `asked`, the person's words without `DATA_QUESTION_NOTE` or `HANDED_NOTE` (`_dispatchPromotedAgent`, for a promoted run, a data question and **Do this in the flow**; `AiAssistant.vue::handleSend` in Agent mode; `assistant-fix-store.ts::explainAndFix` with the line the chat shows as the person's message), which core keeps as the record's question. `answerFromTables(question, flowId)` puts an answer card for a question in the chat (`find_tables`, `near` the page's chips plus the flow as `flow_id`, no files or tables, no router), and `showAnswer(id)` puts an earlier answer's card at the end of the trail, which History's **Continue in the chat** calls. `carryToFlow(taskId, flowId, shownWith)` puts a card whose flow opens into that flow's trail (the one shown, else the stored one), and from the unscoped trail into a flow whose trail holds nothing yet the conversation too (`_storedTrail`: up to the first pending message, without the person's unanswered message at its end, each message a copy under an id of its own, a reply without its record and verdict; a checked answer opened under a card, `shownWith`, comes last).
- **`stores/assistant-ask-store.ts`** — the tasks behind the cards, followed by id (`followTask`, `putTask`, `forgot`), and the tables and files added to the sources row, cleared when the page changes. **`assistant-fix-store.ts`**, **`assistant-paste-store.ts`** — Explain and fix, Paste SQL or Python. All three over `api/assistant.api.ts`.
- **`stores/ai-agent-store.ts`** — agent session id, current `stage` / `picked_op_kind` / `picked_node_type`, event timeline, staged diff id. Also handles SSE subscription, including reconnect on cold-start.
- **`stores/ai-diff-store.ts`** — pending diffs by id, accept/reject actions, and per accepted change `appliedNodeIds`, the accept's `applied_node_ids` in the order of its additions (in memory only): `apply_diff` moves an addition whose staged id was taken after staging (`renumber_taken_additions`), so a staged id alone can name the wrong step. `accept` and `reject` also call `aiStore.noteRunChange` (`_noteRunChange`), an accept with the step `features/ai/answerStep.ts::answerStep` picks while the change is at hand, so the run that staged the change keeps what became of it with the chat; `_withdrawRun`'s own reject goes through `aiDiffClient.rejectDiff` and marks no `rejected`.
- **`stores/ai-autocomplete-store.ts`** — formula / join-key suggestion cache with timeouts and degraded-flag handling.
- **`stores/ai-command-palette-store.ts`** — palette state.
- **`stores/ai-ghost-node-store.ts`** — edge-stub suggestion cache.

Components:

- `features/assistant/AssistantDock.vue` — the dock, mounted once in `layouts/AppLayout.vue` (left out in a dashboard's present mode), toggled by the top bar's **Assistant** button, the Designer's **Ask AI** and `⌘K` / `Ctrl+K` (`features/search/globalSearchHotkey.ts::isAssistantShortcut`). Where it sits (docked left or right with a drag edge, or floating over the page) is the pure `assistantPlacement.ts`, saved in localStorage `flowfile.assistantDock.v1`. It turns the page into removable chips (`pageContext.ts`, checked through the routes their pages use by `contextCheck.ts`) for `aiStore.setPageContext`, and mounts `FixRunCard.vue` and `PasteCard.vue` above one chat, `features/ai/AiAssistant.vue`, whose `context` slot holds the sources row, `AskSources.vue`: the page's chips, the tables added with **Add a table** (`AskTablePicker.vue`) and the files chosen or dropped on the panel, at most six, with **What's in this table?** when exactly one is shown. The add links, the profile, History, fix and paste show only in desktop mode, since core answers their routes, and writes the records History lists, only there; elsewhere the row shows the page's chips alone.
- `features/assistant/AnswerCardHost.vue` — takes a card's task and does what a card does (open its flow, run it again, run a checked answer again, forget, a verdict, a question a profile suggests, the card's question asked again with a picked table or one of the model's readings), sending each change out as an event; `AnswerCard.vue` (+ `answerCard.ts`), `AnswerKnowledge.vue` and `AnswerChart.vue` draw it. A card whose ending no model reply decided (`answerCard.ts::decidedByReply`) passes the frame no model and no record id, so it shows neither the model line nor the thumbs. A task `answeredFromNames` is drawn as an answer in writing: `namesLine` ("Read from the names and types. No rows were read.", or "… No flow was run." when sample rows went), then the model's words under The model wrote, with no failure headline, ask-back, table, **Open the flow** or verdict hint; the pills, the model line, the thumbs and **Forget this** stay. A card that asks back for a table suggests up to four (`answerCard.ts::suggestedTables`, those the finder looked through first, `lookedAt`) with the whole list behind **More tables** / **Fewer tables**. A done ask with `options` shows them as buttons (`readingsOf`: "Which do you mean?" on a card that abstained `model_cannot`, "Another way to read it:" under an answer; only where that model saw no values or values may go to the ask's model now, `readingsMayGo`), and a click asks again (`readingAsk`: on a card without an answer its question with the reading under it over its own sources, under an answer the reading as that answer's follow-up).
- `features/assistant/HistoryPanel.vue` — **History**, the third tab of the AI page (`views/AiSettingsView/HistoryTab.vue`, `ai?tab=history`, on a desktop), which the chat toolbar's clock button (`chat-history`) opens: `GET /ai/records` a page at a time (**Show more** with `before`), rows under day headings, the wording, filters and grouping in the pure `history.ts` (`secondLine`, "Answered from the names and types." for an ask answered so, `byDay`, `filtersShown`, `withoutAskedAgain`, `changeFacts`). A row opens inside History, the list kept mounted and the opened row scrolled back into view on **Back to History**, and **opening it adds nothing to the chat and sends nothing** (`HistoryPanel.test.ts` checks the messages, the stored trail and what a later turn sends): an answer or a profile is read by id into `assistant-ask-store.ts` with a poll of its own, so the chat's follow of the same id is never cut short, and drawn as `AnswerCardHost` with no `opening` handler, so opening its flow carries the card into no trail; a flow change is `HistoryChange.vue` (`GET /ai/records/{id}` in `AiResultFrame` with its record id, **Go to the flow** only when `/active_flowfile_sessions/` lists the record's `flow_id` under the tab name it kept, since an id can be reused after a restart, and **Forget this**). Only **Continue in the chat** (`aiStore.showAnswer`) and a new question from a card (`askFromCard`) close History and touch the chat.
- `features/ai/frame/` — the one frame every AI result sits in (see [The frame on screen](#the-frame-on-screen-featuresaiframe)).
- `AiAgentRun.vue` / `AiAgentEvent.vue` — agent panel and per-event renderers; `agentProgress.ts` words the path ("in one step", "step by step") and a fall-back's reason. A read-only `flowfile.schema.*` call (`read_node_schema`) comes as a staged or warned event with `op_kind` `schema` and stages nothing, so it reads "Looked at a step's columns" in muted colours (`AiAgentEvent.vue::looksOnly`). A run after a message marked `dataQuestion` gets `answers-question`: while its change is staged it says "Accept the change to see the answer.", once accepted it shows **Show the answer**, which `AiAssistant.vue::showAnswerStep` answers with `drawerStore.selectNodeForPreview` and `triggerNodeFetch` on the step the run's ending kept (`agentAnswerStep`; `AiAssistant.vue::keptEnding` passes that ending as `kept` while the run's events are here, and it comes as `ending` once they are gone), else the one `answerStep.ts::answerStep` picks from the closing event's `diff_payload` (the addition no other addition reads from, the last of several), mapped by position onto `appliedNodeIds`, and where it cannot tell the step it says how to reach it by hand; `changeOf` reads the kept `agentChange` before this session's `acceptedDiffIds`, so "Accepted" stays too, a change marked `rejected` says nothing of an answer, and an ending without a mark, its events gone (one stored before these marks), says nothing, as before; `showAnswerStep` says "That step is no longer in the flow." when an undo took the step away. A run taken back (`withdrawn`, or its kept ending marked `agentWithdrawn`) shows "Taken back: answered in the chat instead." in place of its ending. A run that staged nothing ends "Nothing to stage." when its words already showed, else adds the model's words through `renderSafeMarkdown`, or core's `note` in their place, under which the model's reason, when core sends it beside the note, follows "The model says:". A run with `answers-question` that ended with nothing staged and no question back (`AiAgentRun.vue::stagedNothing`: from its last ending event, else from its kept ending, with no `agentDiffId` and no line starting as a question back, `ai-store.ts::endingAskedBack`), not taken back, shows **Answer from the tables instead** (`agent-run-ask-tables`) while `AiAssistant.vue::canAskTables` holds (a desktop, the run is the chat's last turn, an accept or reject line after it aside, nothing streaming or running, an ask model); its `ask-tables` calls `aiStore.answerFromTables` with the `dataQuestion` message above the run, whose words are asked after the person's message before them (`ai-store.ts::_tablesQuestion`; the ask reads no chat), and the trail's flow, and the card that lands after the run takes the button away.
- `AiDiffPanel.vue` / `AiDiffPreview.vue` — diff review UI; `StagedCodeBlock.vue` / `stagedCode.ts` show a staged code node's code and the lines a change touched. The panel (`ai-diff-panel`) is the last child of `AiAssistant.vue`'s chat, under the message list and right above the error line, the sources row and the box, at most half the chat area (`max-height: 50%`; the preview scrolls inside it with its sticky Accept/Reject footer), its preview keyed by `diff_id` so a replacing change starts fresh; a new change or an Applied notice scrolls the trail to its end. The banners stay at the top.
- `AiMessage.vue` — under a settled reply whose `sent` holds `chosen` tables with an `id`, the table row (`catalogTables.ts::catalogTables`, at most six, `chat-catalog-tables`): the short name, **Add to next question** (`askStore.addTable`; Added once the table is in the sources row, off while the row is full) and **Open** (`tablePageLocation`). Under a reply marked `dashboardReply`, while `aiDashboardStore.available`, **Build a dashboard with AI** (`chat-build-dashboard`) hands `aiStore.questionOf` to `aiDashboardStore.handQuestion` (memory only, never a URL or storage) and pushes `dashboard-new` with `ai=1` and, as `tables`, the sources row's tables of this install, then those the reply named (`dashboardTables`, each once, at most `MAX_AI_SOURCES`); the builder takes the words once when it opens (`takeQuestion`) and selects them in its Question field.
- `AiInlineActions.vue` — the inline-actions (sparkle) menu on a node.
- `AiCommandPalette.vue` — the palette overlay, mounted by `Canvas.vue`.
- `AiGhostNode.vue` — edge-stub suggestions.
- `AiMentionAutocomplete.vue` (+ `mentionVocabulary.ts`) — `@flow` / `@node:id` completion.

The BYOK panel lives in `views/AiSettingsView/ProvidersPanel.vue` (the Providers tab of Settings → AI) and talks to the BYOK routes through `views/AiSettingsView/api.ts`; the same directory holds the Assistant tab (`AssistantPanel.vue`: the main model, **Models per task**, **Data sent to the AI**, Simple build's output, the agent variant and verification, all device-wide in `ai-settings-store.ts`) and the on-device model as a row inside Providers (`OnDeviceProviderRow.vue` over `localModelApi.ts`).

---

## Adding a new surface

A typical recipe for a new AI feature:

1. Decide whether it's read-only (chat-shape) or mutating (agent-shape), and add its kind to `ai/record.py::KINDS` (a plain string; no migration).
2. Pick a surface name (e.g. `my_new_feature`) and add a per-surface entry to each provider's `surface_models` dict in `providers/{anthropic,openai,...}.py` where a preset helps; without one the provider's default answers.
3. Add a system prompt under `flowfile_core/flowfile_core/ai/prompts/`. Reuse `base.md` as a foundation.
4. Add a route file `flowfile_core/flowfile_core/ai/my_feature_routes.py` (or under `assistant/` when it is the assistant's) with a Pydantic request model that takes `provider`, `model` and `send_values: bool | None`, and a handler that:
    - Resolves the provider with `call.resolve(db, current_user.id, provider=payload.provider, model=payload.model, surface="my_new_feature")`, which answers `404` and `409 AI_NOT_SET_UP` for you.
    - Decides what it may send with `data_rule.may_send_values(payload.send_values, provider)`, `withheld_for` for catalog tables, and `kept_columns` (or `render_prompt_context(send_values=, kept_columns=)`) for a flow.
    - Writes its record through `place_record` before the model call and closes it with a `Sent` and the `Usage` after, returning the id as `record_id`.
    - Calls the model through `call.ask_model`, `ask_json` or `stream_model` with its surface and the user.
    - For mutating features: build a tool catalog via `tools.registry.build_tool_catalog(surface="my_new_feature")`, dispatch tool calls through `tools.executor.execute_tool_call(..., mode="stage")` (which applies `node_policy`), accumulate into `staged_results`, bundle into a `GraphDiff` via `diff.bundle_staged_results(...)`, register with `diff_store`, put the `diff_id` on the record, and return it so the frontend can render an accept/reject UI.
5. Mount the new sub-router on `routes.py::router.include_router(my_feature_router)` — the `require_ai_enabled` dependency is inherited automatically. An assistant router is mounted in `main.py` and adds `_desktop_only`.
6. On the frontend, put the result in `AiResultFrame` with the `record_id`, the model that answered and `sent`; send `requestFor(surface)` from `ai-settings-store`; turn errors into text with `aiErrorText`; and add the task to `TASK_GROUPS` in `AssistantPanel.vue` when it should have a model of its own.
7. Don't forget to update [AI Assistant overview](../ai/index.md) and [Provider Setup](../ai/providers.md) once the user-visible behaviour is finalised.

Existing surfaces are good templates — `chat_routes.py` for streaming chat, `command_palette_routes.py` for stage-and-return-diff, `agent_routes.py` for the full agent loop, `cron_routes.py` for a quick helper that records with `write_after`.
