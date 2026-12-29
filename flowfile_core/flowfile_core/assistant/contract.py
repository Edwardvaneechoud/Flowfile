"""The short strings the assistant checks: task kinds, outcomes, answer shapes, fact kinds, reason codes, error codes
and verdicts. Plain sets, never a database enum, so a new kind needs no migration. ``tasks`` checks a task's kind when
it is written, its outcome and reason when it is finished and its error code when it fails."""

from __future__ import annotations

from flowfile_core.ai import record

TASK_KINDS: frozenset[str] = frozenset({"ask", "profile", "fix_run", "paste_flow"})

OUTCOMES: frozenset[str] = frozenset({"answer", "abstain", "refused", "explanation", "proposed"})
"""``proposed``: a change staged for a person to accept or reject. ``explanation``: words with no rows, such as a
failed run explained, or an ask the names and types of its sources answered, with no code run."""

SHAPES: frozenset[str] = frozenset({"value", "row", "ranking", "grouping", "trend", "names", "table"})
"""How the renderer states a result: one value, one row, a ranking of up to 6, a larger grouping summarised, a trend,
a list of names, or a table it describes without stating a cell."""

FACT_KINDS: frozenset[str] = frozenset({"cell", "count", "difference"})

COUNTS: frozenset[str] = frozenset({"rows", "columns", "groups"})
"""What a ``count`` fact counts."""

RENDER_REASONS: frozenset[str] = frozenset({"result_not_renderable", "empty_result"})
"""Why the renderer states no sentence."""

REASONS: frozenset[str] = RENDER_REASONS | frozenset(
    {
        "source_unreadable", "kept_from_ai", "model_unavailable", "timeout", "no_code", "model_cannot", "not_built",
        "run_failed", "sandbox_refused", "no_summary", "code_check", "no_rows_match", "count_skips_empty",
        "no_table_found", "worker_unreachable", "names_not_shown", "virtual_table",
    }
)  # fmt: skip
"""Why a task gave no answer: the renderer's reasons and the engine's. ``no_summary``: a profile whose model wrote
no usable summary or questions. ``code_check``: code the check before the run refused, as it could state a wrong
number without saying so. ``no_rows_match``: the last aggregate, not a count, read no rows, so its 0 or empty value is
no answer (a count's 0 is). ``count_skips_empty``: a total count of a column that is empty in some of the rows it
counts, so it is not the number of rows. ``no_table_found``: a question that named no table, for which the assistant
found no table that fits. ``worker_unreachable``: a source could not be read, or the model's flow not run, because
the compute backend could not be reached. ``names_not_shown``: a reply in words from the names and types whose text
held a number they do not, so none of it is shown. ``virtual_table``: a source is a virtual table, which the
assistant never reads, since reading one runs its producer flow or its query."""

NOTE_KINDS: frozenset[str] = frozenset(
    {
        "rows", "join", "fan_out", "retry", "period", "sheet", "ties", "metric_reading", "empty", "assumption",
        "shown", "filter",
    }
)  # fmt: skip
"""What a line code writes beside an answer says: the rows the answer covers, a join and whether it was approved, a
join that returns more rows than its left side before a sum, what a second try changed, the period read, the sheet of
a workbook read, groups that share a value, how a metric answer read the question, the step that left no rows for a
count of 0, an assumption the model stated that is not shown, and how many rows of how many an answer read from a
``head`` shows (not a warning: those rows are the answer). ``filter``: what one of the code's filters keeps or leaves
out."""

ERROR_CODES: frozenset[str] = frozenset({"internal", "interrupted"})
"""Why a task failed: something nobody expected went wrong, or the process running it stopped before it finished."""

VERDICTS: frozenset[str] = frozenset(record.VERDICTS)
"""What a person says of an answer."""
