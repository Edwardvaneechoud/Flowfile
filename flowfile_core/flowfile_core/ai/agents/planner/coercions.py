"""Tool-arg coercions applied at the planner seam.

These coercions sit between the LLM's emitted ``tool_args`` and the
executor's strict Pydantic validation. They handle the recoverable
wrong-shape cases that smaller open-weights models routinely emit, so
the executor's refusal pipeline only sees genuinely-bad payloads.

Per the project rule ("normalize at the executor seam, not in the
prompt"), each helper here corresponds to a recoverable-shape pattern
the LLM consistently produces. Adding more prompt text to fix these
cases hits diminishing returns; coercion is faster, cheaper, and
deterministic.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any

# Never a name unless quoted, as in "as before" or "a new column with the tax".
_NOT_A_NAME = (
    "a|an|the|new|column|data|in|on|of|by|to|as|and|from|it|is|i|we|you|with|for|that|which|using|well|before|above"
    "|expected|text|something|anything|whatever|better|differently|again|please|like"
)
_NAME = rf"""(?!(?:{_NOT_A_NAME})\b)(["'`]?)([A-Za-z_]\w*)\b\1"""
_FORMULA_NAME_PATTERNS = (
    rf"(?<!not )(?<!n't )\b(?:call|(?:re)?name)\s+(?:it|(?:the|this|that)\s+column)\s+(?:(?:to|as)\s+)?{_NAME}",
    rf"\b(?:column|be)\s+(?:called|named)\s+{_NAME}",
    rf"(?<!not )(?<!same )\bas\s+(?!['\"]){_NAME}",
    rf"(?<!it )\ba\s+{_NAME}\s+column\b",
    rf"\bnew\s+column\s+{_NAME}",
)


def _derive_formula_output_column_name(user_prompt: str | Sequence[str]) -> str:
    """Best-effort extraction of the user's intended output-column name
    for the formula bare-string coercion. Falls back to ``"derived"``
    when no recognizable pattern fires.

    ``user_prompt`` is one message, or the person's messages with the latest
    first: the first message that names a column wins.
    """
    for text in [user_prompt] if isinstance(user_prompt, str) else user_prompt:
        for pattern in _FORMULA_NAME_PATTERNS:
            if m := re.search(pattern, text or "", flags=re.IGNORECASE):
                return m.group(2)
    return "derived"


def _coerce_formula_bare_string_args(
    tool_args: dict[str, Any],
    *,
    user_prompt: str | Sequence[str],
) -> dict[str, Any]:
    """Auto-coerce the LLM's *bare-expression-string* shape for
    ``add_formula`` at agent_staged ``fill_settings``.

    Smaller models routinely confuse the FunctionInput envelope's
    inner ``function`` field (a string expression) with the OUTER
    ``function`` parameter (a FunctionInput object). They emit
    ``{"function": "[first] + ' ' + [last]"}`` — only the expression
    string keyed under the wrapper-field name, no ``field``
    descriptor. The downstream Pydantic validation then refuses with
    *"function expects FunctionInput, got str"*; the cleanest UX is
    to recognise the intent and fill in the missing ``field`` rather
    than refuse.

    Coercion rule (narrow):

    * ``tool_args`` is a single-key dict ``{"function": <str>}`` AND
      the value is a non-empty string (the formula text).
    * Synthesize ``{"field": {"name": <derived>, "data_type":
      "String"}, "function": <the string>}``.
    * ``field.name`` is derived from the user prompt, the latest
      message first (best-effort extraction of *"as <name>"* / *"a <name> column"*); falls
      back to ``"derived"`` so the user can rename in the diff
      review.
    * The result is the OUTER envelope (``{"function": {...}}``).
      ``NodeFormula`` exposes both ``function`` and ``functions`` at
      stage 3, so it is a multi-field type and the planner performs
      no inner-input wrap for it.

    Returns ``tool_args`` unchanged when the coercion doesn't apply.
    Defensive: a future LLM that does emit the right shape sails
    through unchanged.
    """
    if not isinstance(tool_args, dict):
        return tool_args
    candidate = tool_args.get("function")
    if not isinstance(candidate, str) or not candidate.strip():
        return tool_args
    # Only fire when the bare-string shape is the *complete* inner
    # payload — i.e. the LLM didn't already supply ``field``. If
    # ``field`` is present we leave it for normal validation to
    # surface the more specific error.
    if "field" in tool_args:
        return tool_args

    derived_name = _derive_formula_output_column_name(user_prompt)
    coerced = dict(tool_args)
    coerced["function"] = {
        "field": {"name": derived_name, "data_type": "String"},
        "function": candidate,
    }
    return coerced


def _looks_like_outer_envelope_value(value: Any) -> bool:
    """Does ``value`` look like an outer-envelope's inner-class value
    (a dict, possibly JSON-encoded)?

    Returns True for ``{...}`` and for ``"{\\"...\\": ...}"`` (JSON
    string that parses to a dict). The universal unwrap converts the
    JSON-string variant to a dict at the executor seam, so both cases
    mean *"the LLM provided the outer envelope"* — no planner-side
    wrap needed. Returns False for scalars (bare expression strings,
    ints, lists), which are inner-schema collision noise that DOES
    need the wrap.
    """
    if isinstance(value, dict):
        return True
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or stripped[0] != "{":
            return False
        try:
            parsed = json.loads(stripped)
        except (TypeError, ValueError):
            return False
        return isinstance(parsed, dict)
    return False
