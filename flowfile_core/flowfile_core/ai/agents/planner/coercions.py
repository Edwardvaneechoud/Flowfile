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

_WORD = r"(?P<name>[A-Za-z_][A-Za-z0-9_]*)\b(?P=quote)"
_NAME = rf"""(?P<quote>[`"']?){_WORD}"""
# After "as" single and double quotes mostly hold a value ("as 'high'"), so only backticks mark a name there.
_NAME_AFTER_AS = rf"(?P<quote>`?){_WORD}"
_NOT_A_NAME = frozenset(
    "new column data a an the in on of by for from to with is it this that before after well usual and or but so if "
    "not no like again instead please something anything else differently whatever my your our their its too better "
    "using".split()
)
# Words for an earlier request or a type ("as above", "as text"); "a column called last" is still a name.
_POINTS_ELSEWHERE = _NOT_A_NAME | frozenset(
    "above below earlier previous previously last always follows soon long much many i you we they requested asked "
    "discussed mentioned described shown needed possible separate text string number integer".split()
)
# In a later message also kinds of values and files, and words for how a column is made ("as currency", "as agreed").
_KIND_OR_MANNER = _POINTS_ELSEWHERE | frozenset(
    "strings numbers integers numeric int float double decimal decimals date dates datetime time boolean bool currency "
    "money percent percentage null nulls none empty zero one csv json excel xlsx parquet file table agreed given known "
    "said told written seen per some other another extra additional similar different single second third normal "
    "necessary appropriate useful helper simple own there here now then default missing positive negative nullable "
    "lowercase uppercase input output".split()
)
_ASIDE = r"(?:instead|please|now|again|too|and|or|but|then|not|for)\b"
_ENDS_CLAUSE = rf"(?=\s*(?:$|[.,;:!?)\n]|{_ASIDE}))"
_COLUMN = r"(?:(?:the|this|that)\s+(?:new\s+|output\s+)?(?:column|result|field)|it|this|that)"
_MAKES = (
    r"\b(?:add|save|store|put|write|keep|create|return|output|label|compute|calculate|derive|do|round|multiply|divide|"
    r"subtract|sum|lowercase|uppercase)\b"
)
# Wordings that give a column its name in any message, each with the words that are no name where it matches.
_NAMING_PATTERNS: tuple[tuple[re.Pattern[str], frozenset[str]], ...] = tuple(
    (re.compile(pattern, re.IGNORECASE), no_names)
    for pattern, no_names in (
        (rf"(?<!not )(?<!n't )(?<!never )\b(?:re)?name\s+{_COLUMN}\s+(?:(?:to|as)\s+)?{_NAME}", _NOT_A_NAME),
        (rf"(?<!not )(?<!n't )(?<!never )\bcall\s+{_COLUMN}\s+{_NAME}", _NOT_A_NAME),
        (rf"\b(?:column|(?:should|must|has\s+to)\s+be)\s+(?:called|named)\s+{_NAME}", _NOT_A_NAME),
        (rf"\bas\s+(?P<quote>`){_WORD}", frozenset()),
        (rf"\b(?:save|store|label)\s+{_COLUMN}\s+as\s+{_NAME_AFTER_AS}", _KIND_OR_MANNER),
    )
)
# In a message after the first only where the words around it say a column is made and named.
_LATER_PATTERNS = _NAMING_PATTERNS + tuple(
    (re.compile(pattern, re.IGNORECASE), _KIND_OR_MANNER)
    for pattern in (
        rf"{_MAKES}(?:(?!\bsame\s+(?:\w+\s+)?as\b)(?:[^.,;:!?\n]|[.,](?=\d))){{0,200}}?\bas\s+{_NAME_AFTER_AS}{_ENDS_CLAUSE}",
        rf"\b(?:add|create)\s+an?\s+(?:new\s+)?{_NAME}\s+column\b",
        rf"\bnew\s+column\s+{_NAME}{_ENDS_CLAUSE}",
    )
)
_FIRST_PATTERNS = _NAMING_PATTERNS + tuple(
    (re.compile(pattern, re.IGNORECASE), no_names)
    for pattern, no_names in (
        (rf"\bas\s+{_NAME_AFTER_AS}", _POINTS_ELSEWHERE),
        (rf"\ba\s+{_NAME}\s+column\b", _POINTS_ELSEWHERE),
        (rf"\bnew\s+column\s+{_NAME}", _NOT_A_NAME),
    )
)
# "as suggested", "a rounded column": how a column is made, never where a message says what it is called.
_PARTICIPLE = re.compile(r"[a-z]{2,}[^e\W]ed", re.IGNORECASE)


def _named_column(text: str, patterns: tuple[tuple[re.Pattern[str], frozenset[str]], ...]) -> str | None:
    """The column name ``text`` gives in one of ``patterns``, the first that gives one."""
    for pattern, no_names in patterns:
        for m in pattern.finditer(text):
            name = m["name"]
            manner = no_names is _KIND_OR_MANNER and _PARTICIPLE.fullmatch(name)
            if m["quote"] or not (manner or name.lower() in no_names):
                return name
    return None


def _derive_formula_output_column_name(user_prompt: str | Sequence[str]) -> str:
    """Best-effort extraction of the user's intended output-column name
    for the formula bare-string coercion. Falls back to ``"derived"``
    when no recognizable pattern fires.

    ``user_prompt`` is one message, or the person's messages with the latest
    first: the first message that names a column wins, so a follow-up is not
    answered with an older request's name. A stopword (*"as before"*, *"same
    as above"*) counts as a name only in backticks or quotes.

    The message a run started on is read loosely, since nothing else can name
    the column. A later one mostly says what to do differently (*"the result
    is not as expected"*, *"a rounded column"*), so it names a column only in
    words that make or name one (:data:`_LATER_PATTERNS`); otherwise the older
    name stays.
    """
    messages = [user_prompt] if isinstance(user_prompt, str) else list(user_prompt or ())
    for i, text in enumerate(messages, start=1):
        patterns = _FIRST_PATTERNS if i == len(messages) else _LATER_PATTERNS
        if (name := _named_column(text or "", patterns)) is not None:
            return name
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
