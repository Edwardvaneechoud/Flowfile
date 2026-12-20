# Debugging the AI: full runbook

When an agent run misbehaves (tool-name loops, planner self-loops, surprising
column references, etc.), the fastest way to inspect what the model actually
saw is the prompt log:

1. Set `FLOWFILE_AI_LOG_PROMPTS=true` in your env (accepts `true`/`1`/`yes`/`on`).
2. Re-run the failing flow / chat / agent session.
3. Tail the latest entries: `python -m flowfile_core.ai.prompt_log tail 20`
4. Or search them: `python -m flowfile_core.ai.prompt_log grep PATTERN [SURFACE]`
   (regex over the day's entries, optionally scoped to one AI surface).
5. Or open the file directly. It lives under the storage base dir:
   `<base>/ai_prompts/YYYY-MM-DD.jsonl` — `~/.flowfile/ai_prompts/...` by
   default, `$FLOWFILE_STORAGE_DIR/ai_prompts/...` when set, or
   `/app/internal_storage/ai_prompts/...` in Docker. One line per LLM call,
   parseable with `jq`. The file rolls on the **UTC** date.

Each line carries the full system prompt, message history, tool catalog, model
response, and timing. All vendor providers route through the shared
`LiteLLMProvider` seam, so every LLM call is captured. Runaway-loop lines over
256 KiB keep the system prompt plus the most-recent turns verbatim and stub
older message bodies with `[...truncated, len=N chars]` (and set `truncated:
true`) so each line stays `jq`-parseable.

When sharing transcripts externally, set `FLOWFILE_AI_LOG_PROMPTS_SCRUB=true` to
mask PII in user / tool messages (system + assistant content stays verbatim —
that's what you're debugging). Both flags default off, so no prompt text is written. The AI record is separate: on a single-user install every AI request writes one `assistant_tasks` row (`ai/record.py`: the person's words, provider and model, what was sent as a summary, usage, outcome, verdict; a reply or result rows for 24 h), and where sharing is on none.
