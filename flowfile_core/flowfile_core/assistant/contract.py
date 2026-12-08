"""The short strings the assistant checks: task kinds, statuses, outcomes, trust labels, answer shapes, fact kinds
and reason codes. Plain sets, never a database enum, so a new kind needs no migration."""

from __future__ import annotations

TASK_KINDS: frozenset[str] = frozenset({"ask", "profile", "fix_run", "paste_flow"})

STATUSES: frozenset[str] = frozenset({"queued", "running", "done", "failed"})

OUTCOMES: frozenset[str] = frozenset({"answer", "abstain", "refused", "explanation", "proposed"})
"""``proposed``: a change staged for a person to accept or reject."""

TRUST_LABELS: frozenset[str] = frozenset({"new"})

SHAPES: frozenset[str] = frozenset({"value", "row", "ranking", "grouping", "trend", "names", "table"})
"""How the renderer states a result: one value, one row, a ranking of up to 6, a larger grouping summarised, a trend,
a list of names, or a table it describes without stating a cell."""

FACT_KINDS: frozenset[str] = frozenset({"cell", "count", "difference"})

COUNTS: frozenset[str] = frozenset({"rows", "columns", "groups"})
"""What a ``count`` fact counts."""

RENDER_REASONS: frozenset[str] = frozenset({"result_not_renderable", "empty_result", "withheld_for_key"})
"""Why the renderer states no sentence."""

REASONS: frozenset[str] = RENDER_REASONS | frozenset(
    {
        "source_unreadable", "kept_from_ai", "model_unavailable", "timeout", "no_code", "model_cannot", "not_built",
        "run_failed", "sandbox_refused", "no_summary", "code_check", "no_rows_match",
    }
)  # fmt: skip
"""Why a task gave no answer: the renderer's reasons and the engine's. ``no_summary``: a profile whose model wrote
no usable summary or questions. ``code_check``: code the check before the run refused, as it could state a wrong
number without saying so. ``no_rows_match``: the last aggregate read no rows, so its 0 or empty value is no answer."""

FLAG_KINDS: frozenset[str] = frozenset({"mostly_empty", "one_value", "mixed_dates", "key_repeats"})
"""What a table's profile says looks off in a column."""

ERROR_CODES: frozenset[str] = frozenset({"internal"})
"""Why a task failed: something nobody expected went wrong."""

VERDICTS: frozenset[str] = frozenset({"right", "not_right"})
"""What a person says of an answer."""
