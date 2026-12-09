"""Chat → Agent auto-promotion classifier.

Sits in front of the chat surface: when the user types a build /
modify request in the chat drawer (e.g. *"add a group_by node
grouping by status"* or a follow-up *"can you implement?"* after the
chat explained how) without flipping the Agent toggle, the
:func:`classify_intent` helper detects build intent and the route
layer promotes the dispatch to ``/ai/agent/start`` instead of
``/ai/chat/stream``. Read-only chat is the safe fallback whenever
the classifier is uncertain.

Strategy: **one LLM call, with conversation history**. We
deliberately do not maintain a regex / verb-list / noun-list ladder
— that approach is brittle (the chat *"how do I X"* → *"can you
implement?"* pattern reveals how much classification depends on
prior turns, which a regex can't see) and the cost of a small / fast
model (Haiku-class via the ``intent_classifier`` surface bucket) is
well under a second. The LLM is asked for strict JSON; the prompt
explicitly tells it to weight the conversation context.

Conservative failure modes — :func:`classify_intent` never raises.
Any provider error / timeout / parse failure surfaces as
``IntentClassification(kind="chat", confidence=0.0, reason=…)`` so
the chat-drawer dispatch keeps working when the classifier is
unavailable. The route layer maps ``kind="ambiguous"`` (regardless
of confidence) and low-confidence ``build`` to a chat verdict for
the same reason — auto-promoting on uncertainty breaks user trust.

Lazy-litellm contract preserved: this module does **not** import
``litellm`` at load time. Provider calls flow through the
:class:`~flowfile_core.ai.providers.base.Provider` Protocol seam.
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Literal

from flowfile_core.ai.call import ModelUnavailable, ask_json
from flowfile_core.ai.providers.base import Message, Provider

logger = logging.getLogger(__name__)


_FAST_PATH_IMPERATIVES: frozenset[str] = frozenset({
    "do", "do it", "do this", "do that", "just do it",
    "implement", "implement it", "implement that", "implement this",
    "apply", "apply it", "apply this",
    "yes", "yes please", "yes do it",
    "go", "go ahead", "execute",
    "make it so", "make it happen", "run it",
})


_BUILD_SHAPE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\badd_\w+\s*\(", re.IGNORECASE),
    re.compile(r'"type"\s*:\s*"\w+"', re.IGNORECASE),
    re.compile(r"\bI'?ll add\b", re.IGNORECASE),
    re.compile(r"\bLet me add\b", re.IGNORECASE),
    re.compile(r"\bI'?ll place\b", re.IGNORECASE),
    re.compile(r"\bAdding the node\b", re.IGNORECASE),
    re.compile(r"\bdrag\s+\*?\*?\w[\w ]*\*?\*?\s+from\b", re.IGNORECASE),
    re.compile(r"\bsay ['\"]?do it['\"]?\b", re.IGNORECASE),
    re.compile(r"\bsay ['\"]?implement['\"]?\b", re.IGNORECASE),
    re.compile(r"\bswitch to agent mode\b", re.IGNORECASE),
)


def _normalize_user_message(text: str) -> str:
    if len(text) > 64:
        return ""
    return text.strip().lower().rstrip(" \t\n\r\f\v.!?,;:'\"")  # noqa: B005


def _regex_fast_path_classify(
    user_message: str,
    history: list[Message] | None,
) -> IntentClassification | None:
    if not user_message:
        return None
    normalized = _normalize_user_message(user_message)
    if normalized not in _FAST_PATH_IMPERATIVES:
        return None
    if not history:
        return None
    last_assistant: str | None = None
    for msg in reversed(history):
        if msg.role == "assistant" and (msg.content or "").strip():
            last_assistant = msg.content
            break
    if last_assistant is None:
        return None
    if not any(p.search(last_assistant) for p in _BUILD_SHAPE_PATTERNS):
        return None
    return IntentClassification(
        kind="build",
        confidence=0.95,
        reason=f"regex fast-path: imperative {normalized!r} after build-shaped assistant turn",
    )


SURFACE: str = "intent_classifier"


DEFAULT_TIMEOUT_SECONDS: float = 5.0


ON_DEVICE_TIMEOUT_SECONDS: float = 30.0


DEFAULT_MAX_TOKENS: int = 96


PROMOTION_CONFIDENCE_THRESHOLD: float = 0.6


DEFAULT_HISTORY_TURNS: int = 4


DEFAULT_HISTORY_CHARS_PER_TURN: int = 1_000


_KIND_VALUES = ("build", "chat", "ambiguous", "data")
ClassifiedKind = Literal["build", "chat", "ambiguous", "data"]
RouteVerdict = Literal["chat", "agent", "ask"]


@dataclass(slots=True, frozen=True)
class IntentClassification:
    """Classifier output.

    ``kind`` is the LLM's bucket; ``confidence`` lets the route layer
    apply :data:`PROMOTION_CONFIDENCE_THRESHOLD`. ``reason`` is a
    one-sentence rationale that ends up in the frontend promotion banner
    ("Switched to Agent mode — *<reason>*. Click here to keep this as
    chat instead.") so users can see *why* their message was routed.
    ``follow`` is true only for a ``data`` message that changes the data answer just given.
    """

    kind: ClassifiedKind
    confidence: float
    reason: str
    follow: bool = False


_LLM_SYSTEM_PROMPT = (
    "You are an intent classifier for the Flowfile chat drawer. Given the "
    "conversation so far (if any), classify the user's MOST RECENT message "
    "as exactly one of:\n"
    "- 'build' — the user wants to add, modify, configure, or remove nodes "
    "or steps in their flow. Two patterns count as build:\n"
    "  (1) DIRECT REQUEST — the message itself names an action verb AND a "
    "target. These are build regardless of prior context:\n"
    "    * Bare imperatives: 'add a sort node', 'implement a left join', "
    "'build the pipeline', 'create a filter on active users', 'remove "
    "that node'.\n"
    "    * Polite imperatives wrapped in a question form: 'can you add a "
    "sort node?', 'could you implement a join', 'would you set up a "
    "group_by'.\n"
    "    * Directive phrasing: 'I want you to add a filter', 'I need you "
    "to remove the join', 'please create a group_by'.\n"
    "    The 'can you' / 'I want you to' wrapper is courtesy, not a real "
    "question — the action verb + target is what classifies the message.\n"
    "  (2) BARE CONFIRMATION of a prior suggestion — short messages with "
    "NO target of their own (e.g. 'yes do it', 'go ahead', 'apply', "
    "'implement that', 'can you implement?'). These are build only when "
    "a prior assistant turn has build-shaped content; otherwise ambiguous "
    "(see below).\n"
    "- 'chat' — the user wants explanation, schema info, lineage, debugging "
    "help, or any other read-only answer. Questions starting with 'how', "
    "'what', 'why', 'is', 'does' are typically chat.\n"
    "- 'ambiguous' — the message could go either way and there isn't enough "
    "context to choose.\n"
    "- 'data' — the user wants a number, a list or rows worked out from a "
    "catalog table or a file: 'how much did we sell last year?', 'which "
    "customers ordered the most?', 'how many orders per region?'. The DATA "
    "RULE at the end decides this kind, and it wins over the 'chat' line "
    "above.\n\n"
    "Conversation context is decisive ONLY for the bare-confirmation case "
    "(pattern 2 above). A short message like 'yes please', 'go ahead', "
    "'apply', or 'can you implement?' (no target of its own) is build "
    "intent when it follows an assistant turn suggesting concrete nodes / "
    "steps — the user is asking the assistant to execute the suggestion. "
    "The same words with no prior build-shaped suggestion are ambiguous. "
    "Direct requests (pattern 1) that name their own action verb + target "
    "are build regardless of prior context.\n\n"
    "Short-imperative rule. When the user's MOST RECENT message is one of:\n"
    "  'do', 'do it', 'do this', 'just do it', 'implement', 'implement it',\n"
    "  'implement that', 'apply', 'apply it', 'yes', 'yes please',\n"
    "  'yes do it', 'go', 'go ahead', 'execute', 'make it so'\n"
    "AND the prior assistant turn contains build-shaped content — any of:\n"
    "  - tool-call-shaped pseudocode like `add_<node_type>(...)`\n"
    "  - JSON node settings like `{\"id\": ..., \"type\": ..., \"settings\": {...}}`\n"
    "  - first-person action prose like \"I'll add\", \"Let me add\",\n"
    "    \"Here's the new node:\", \"I'll place it ...\"\n"
    "THEN return {\"kind\": \"build\", \"confidence\": 0.9, ...}. Do NOT return\n"
    "'ambiguous' for these — the imperative is the user confirming the prior\n"
    "build-shaped suggestion.\n\n"
    "Examples:\n\n"
    "A: \"I'll add a manual_input. add_manual_input(node_id=5, ...)\"\n"
    "user: \"do it\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9,\n"
    "   \"reason\": \"imperative confirms prior add_manual_input suggestion\"}\n\n"
    "A: \"You'd add a Sort node from the sidebar.\"\n"
    "user: \"do it\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85,\n"
    "   \"reason\": \"imperative escalates explanation to actual build\"}\n\n"
    "A: \"What columns does node 3 produce?\" (no build-shaped content)\n"
    "user: \"do it\"\n"
    "→ {\"kind\": \"ambiguous\", \"confidence\": 0.4,\n"
    "   \"reason\": \"imperative without prior build-shaped suggestion\"}\n\n"
    "(no prior conversation)\n"
    "user: \"can you add a sort node on the customer column?\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9,\n"
    "   \"reason\": \"direct request — 'can you add' carries action verb 'add' with target 'sort node'\"}\n\n"
    "(no prior conversation)\n"
    "user: \"I want you to remove the filter\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9,\n"
    "   \"reason\": \"directive 'I want you to' with action 'remove' on target 'filter'\"}\n\n"
    "(no prior conversation)\n"
    "user: \"implement a left join between users and orders\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9,\n"
    "   \"reason\": \"bare imperative with action verb + target — build is unambiguous\"}\n\n"
    "Reply with strict JSON only: "
    '{"kind": "build" | "chat" | "ambiguous", '
    '"confidence": <float in [0, 1]>, '
    '"reason": "<one-sentence rationale, plain text, no quoting issues>"}\n'
    "No prose outside the JSON. Be conservative — when truly unsure, prefer "
    "'chat' or 'ambiguous'.\n\n"
    "DATA RULE. This rule wins over the line above that says questions "
    "starting with 'how', 'what', 'why', 'is', 'does' are typically chat, and "
    "over 'any other read-only answer'. Return 'data' when the answer the user "
    "wants is a number, a list or rows worked out from a catalog table or a "
    "file: a total, a count, an average, a top 10, the rows that match. A "
    "question that starts with 'how much', 'how many', 'what', 'which' or "
    "'who' is still data when that is the answer it wants. It is data with or "
    "without a table in the context: when none is there, one can be found.\n"
    "These stay 'chat', also when a table is in the context:\n"
    "  - a question about the open flow: its nodes, their settings, their "
    "columns or their output ('what does the filter node do?', 'why is node "
    "3 empty?').\n"
    "  - a 'how do I' question about Flowfile ('how do I add a filter?', 'how "
    "do I join two tables?').\n"
    "  - a question about what a column or a table means, with no number, "
    "list or rows wanted.\n\n"
    "Add \"follow\" to every reply. It is true only with 'data', when the "
    "message only makes sense as a change to the data answer just given, such "
    "as 'and by region?', 'only for 2024' or 'now per month'. A question that "
    "stands on its own is \"follow\": false, also right after a data "
    "answer.\n\n"
    "A context line may come at the very end of these instructions. It says "
    "whether a flow is open and how many tables are in the chat's context. It "
    "never names a table or a column.\n\n"
    "Data examples:\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "user: \"How much sales did we make last year?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": false,\n"
    "   \"reason\": \"asks for a number worked out from a table\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"which customers ordered the most in March?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false,\n"
    "   \"reason\": \"asks for rows worked out from the data; a table can be found\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "user: \"what columns does the group_by node output?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false,\n"
    "   \"reason\": \"asks about a node of the open flow\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "user: \"how do I add a filter in Flowfile?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false,\n"
    "   \"reason\": \"a how-do-I question about Flowfile, not about the data\"}\n\n"
    "user: \"How much sales did we make last year?\"\n"
    "A: \"Total sales in 2025 were 1,204,330, read from sales.orders.\" "
    "(an earlier answer may be left out)\n"
    "user: \"and by region?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": true,\n"
    "   \"reason\": \"changes the data answer just given: the same total split by region\"}\n\n"
    "user: \"How much sales did we make last year?\"\n"
    "A: \"Total sales in 2025 were 1,204,330, read from sales.orders.\"\n"
    "user: \"how many customers do we have?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false,\n"
    "   \"reason\": \"a new question for the data, not a change to the last answer\"}\n\n"
    "The full reply shape is: "
    '{"kind": "build" | "chat" | "ambiguous" | "data", '
    '"confidence": <float in [0, 1]>, '
    '"follow": <true | false>, '
    '"reason": "<one-sentence rationale, plain text, no quoting issues>"}\n'
    "No prose outside the JSON."
)


def _context_line(has_flow: bool | None, sources_in_context: int) -> str:
    """What the router is told about the page: whether a flow is open and how many tables are in context, no names."""
    if has_flow is None and not sources_in_context:
        return ""
    flow = "" if has_flow is None else ("a flow is open; " if has_flow else "no flow is open; ")
    return f"Context: {flow}tables in the chat's context: {sources_in_context}."


def _clip_message(msg: Message, max_chars: int) -> Message:
    """Return ``msg`` with content trimmed to ``max_chars`` (ellipsis on overflow).

    Preserves ``role``; never raises. Used to bound the per-turn payload
    the classifier sees so a multi-thousand-char assistant explanation
    doesn't consume the entire prompt budget.
    """
    content = msg.content
    if content is None or len(content) <= max_chars:
        return msg
    if max_chars <= 3:
        return Message(role=msg.role, content=content[:max_chars])
    return Message(role=msg.role, content=content[: max_chars - 3].rstrip() + "...")


def _bound_history(
    history: list[Message] | None,
    *,
    turns: int,
    chars_per_turn: int,
) -> list[Message]:
    """Last ``turns`` non-empty user/assistant messages, each clipped.

    System messages are dropped — the classifier injects its own system
    prompt and a stale chat-side system message would just compete with it.
    """
    if not history:
        return []
    filtered = [m for m in history if m.role in ("user", "assistant") and (m.content or "").strip()]
    return [_clip_message(m, chars_per_turn) for m in filtered[-turns:]]


def _coerce_kind(raw: object) -> ClassifiedKind | None:
    if not isinstance(raw, str):
        return None
    value = raw.strip().lower()
    return value if value in _KIND_VALUES else None  # type: ignore[return-value]


def _coerce_confidence(raw: object) -> float | None:
    if isinstance(raw, bool):
        # Python's ``bool`` is a subclass of ``int``; treat True/False as
        # malformed rather than 1.0 / 0.0.
        return None
    if isinstance(raw, int | float):
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return None
        if 0.0 <= value <= 1.0:
            return value
    return None


def _read_payload(payload: dict[str, Any]) -> IntentClassification | None:
    """The classification in the model's JSON object, or ``None`` when it breaks the contract.

    ``None`` makes the caller fall back to a chat verdict: the classifier should fail-quiet, not 5xx.
    """
    kind = _coerce_kind(payload.get("kind"))
    if kind is None:
        return None
    confidence = _coerce_confidence(payload.get("confidence"))
    if confidence is None:
        # Default to a low-but-non-zero confidence so the verdict layer
        # still folds this into "chat" — better than treating as a hard
        # parse error and losing the kind signal in the audit log.
        confidence = 0.3
    reason_raw = payload.get("reason")
    reason = (
        reason_raw.strip() if isinstance(reason_raw, str) and reason_raw.strip() else "classifier returned no reason"
    )
    # Keep reasons short — they end up in a UI banner.
    if len(reason) > 200:
        reason = reason[:197].rstrip() + "..."
    follow = kind == "data" and payload.get("follow") is True
    return IntentClassification(kind=kind, confidence=confidence, reason=reason, follow=follow)


async def classify_intent(
    message: str,
    *,
    history: list[Message] | None = None,
    provider: Provider | None = None,
    user_id: int | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    history_turns: int = DEFAULT_HISTORY_TURNS,
    history_chars_per_turn: int = DEFAULT_HISTORY_CHARS_PER_TURN,
    usage: dict[str, int] | None = None,
    has_flow: bool | None = None,
    sources_in_context: int = 0,
) -> IntentClassification:
    """Classify ``message`` as ``build`` / ``chat`` / ``ambiguous`` / ``data``; a model call is counted in ``usage``.

    ``has_flow`` and ``sources_in_context`` go to the model as one context line, and nothing else about the page.

    The contract is *fail-quiet*: any provider failure / timeout / parse
    error returns ``IntentClassification(kind="chat", confidence=0.0,
    reason=…)`` so the route layer can always fall back to chat dispatch.
    Callers that want to act on the kind (e.g. promote to agent mode)
    should also check ``confidence >= PROMOTION_CONFIDENCE_THRESHOLD``
    via :func:`verdict_for`.

    ``history`` carries the recent chat turns (oldest first, capped at
    :data:`DEFAULT_HISTORY_TURNS`). Conversation context is decisive for
    short follow-ups like *"can you implement?"* — the LLM's verdict
    flips with the prior assistant turn.

    When ``provider`` is ``None`` the LLM is skipped entirely and the
    caller gets a chat fallback so the chat drawer keeps working when
    no provider has been configured yet.
    """
    if not message.strip():
        return IntentClassification(kind="chat", confidence=1.0, reason="empty message")

    fast = _regex_fast_path_classify(message, history)
    if fast is not None:
        return fast

    if provider is None:
        return IntentClassification(
            kind="chat",
            confidence=0.0,
            reason="no provider available for classifier; defaulting to chat",
        )

    bounded_history = _bound_history(
        history,
        turns=history_turns,
        chars_per_turn=history_chars_per_turn,
    )
    context = _context_line(has_flow, sources_in_context)
    llm_messages: list[Message] = [
        Message(role="system", content=f"{_LLM_SYSTEM_PROMPT}\n\n{context}" if context else _LLM_SYSTEM_PROMPT),
        *bounded_history,
        Message(role="user", content=message),
    ]

    try:
        payload = await ask_json(
            provider,
            llm_messages,
            surface=SURFACE,
            user_id=user_id,
            max_tokens=max_tokens,
            timeout=timeout,
            usage=usage,
        )
    except ModelUnavailable as exc:
        if exc.reason == "timeout":
            logger.info("intent classifier timed out after %.1fs", timeout)
            return IntentClassification(
                kind="chat",
                confidence=0.0,
                reason=f"classifier timed out after {timeout:.0f}s",
            )
        if exc.reason == "provider_error":
            return IntentClassification(
                kind="chat",
                confidence=0.0,
                reason="classifier call failed",
            )
        payload = None

    parsed = _read_payload(payload) if payload is not None else None
    if parsed is None:
        logger.info("intent classifier returned malformed JSON; defaulting to chat")
        return IntentClassification(
            kind="chat",
            confidence=0.0,
            reason="classifier returned malformed JSON",
        )
    return parsed


def verdict_for(
    classification: IntentClassification, *, has_flow: bool | None = None, may_ask: bool = True
) -> RouteVerdict:
    """Map a classification to the route verdict the frontend dispatches on.

    Only ``kind="build"`` with ``confidence >= PROMOTION_CONFIDENCE_THRESHOLD``
    promotes to agent, and never when ``has_flow`` is false. ``kind="data"`` at
    the same threshold is ``ask`` while ``may_ask``. Everything else (``chat``,
    ``ambiguous``, or low confidence) stays as chat — the safe default.
    """
    sure = classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD
    if classification.kind == "build" and sure and has_flow is not False:
        return "agent"
    if classification.kind == "data" and sure and may_ask:
        return "ask"
    return "chat"


def message_preview(message: str, *, max_chars: int = 200) -> str:
    """Truncate ``message`` for audit-log storage.

    The audit row keeps a *preview* of the user's message — never the
    whole thing — so chat content never lands in the audit table at full
    fidelity. Mirrors the audit module's :data:`MAX_ARGS_BYTES`
    posture for the same reason.
    """
    norm = message.strip()
    if len(norm) <= max_chars:
        return norm
    return norm[: max_chars - 3].rstrip() + "..."


def now_ms() -> int:
    """Monotonic millisecond timestamp helper for ``latency_ms`` capture.

    Exposed as a module-level helper so tests can patch it without poking
    at ``time.monotonic_ns`` globally.
    """
    return int(time.monotonic() * 1000)


__all__ = [
    "ClassifiedKind",
    "DEFAULT_HISTORY_CHARS_PER_TURN",
    "DEFAULT_HISTORY_TURNS",
    "DEFAULT_MAX_TOKENS",
    "DEFAULT_TIMEOUT_SECONDS",
    "IntentClassification",
    "ON_DEVICE_TIMEOUT_SECONDS",
    "PROMOTION_CONFIDENCE_THRESHOLD",
    "RouteVerdict",
    "SURFACE",
    "classify_intent",
    "message_preview",
    "now_ms",
    "verdict_for",
]
