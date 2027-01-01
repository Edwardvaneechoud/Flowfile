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
import math
import re
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from flowfile_core.ai.call import ModelUnavailable, ask_json
from flowfile_core.ai.context.page import PAGE_WORDS
from flowfile_core.ai.context.source_facts import names_a_file
from flowfile_core.ai.memory import OLD_REPLY_CHARS, Memory, Turn, left_out_line, remember, without_middle
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.ai.providers.local import is_on_device

logger = logging.getLogger(__name__)


_FAST_PATH_IMPERATIVES: frozenset[str] = frozenset({
    "do", "do it", "do this", "do that", "just do it",
    "implement", "implement it", "implement that", "implement this",
    "apply", "apply it", "apply this",
    "yes", "yes please", "yes do it",
    "go", "go ahead", "execute",
    "make it so", "make it happen", "run it",
    "fix it", "fix this", "fix that", "fix this issue", "fix the issue", "fix the error",
    "apply the fix", "implement the fix",
})


_BUILD_SHAPE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\badd_\w+\s*\(", re.IGNORECASE),
    re.compile(r'"type"\s*:\s*"\w+"', re.IGNORECASE),
    re.compile(r"\bI'?ll add\b", re.IGNORECASE),
    re.compile(r"\bLet me add\b", re.IGNORECASE),
    re.compile(r"\bI'?ll place\b", re.IGNORECASE),
    re.compile(r"\bAdding the node\b", re.IGNORECASE),
    # the length limit keeps a reply that repeats "drag" from being read again from every one of them
    re.compile(r"\bdrag\s+\*{0,2}\w(?:[\w ]{0,200}\w)?(?: *\*{1,2})?\s+from\b", re.IGNORECASE),
    re.compile(r"\bsay ['\"]?do it['\"]?\b", re.IGNORECASE),
    re.compile(r"\bsay ['\"]?implement['\"]?\b", re.IGNORECASE),
    re.compile(r"\bswitch to agent mode\b", re.IGNORECASE),
    # an explanation of a failed step that names its fix: "use to_integer instead", a line of Polars code
    re.compile(r"\buse\b[^.\n]{0,80}\binstead\b", re.IGNORECASE),
    re.compile(r"\binstead,? use\b", re.IGNORECASE),
    re.compile(r"\boutput_df\s*="),
    re.compile(r"\b(?:replace|change|rewrite) (?:it|this|that|the \w+(?: \w+)?) (?:with|to)\b", re.IGNORECASE),
)


def _normalize_user_message(text: str) -> str:
    if len(text) > 64:
        return ""
    return text.strip().lower().rstrip(" \t\n\r\f\v.!?,;:'\"")  # noqa: B005


def _regex_fast_path_classify(
    user_message: str,
    history: Sequence[Any] | None,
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
    # a bare confirmation has no subject of its own: it builds what the reply offered
    return IntentClassification(
        kind="build",
        confidence=0.95,
        reason=f"regex fast-path: imperative {normalized!r} after build-shaped assistant turn",
        follow=True,
    )


SURFACE: str = "intent_classifier"


DEFAULT_TIMEOUT_SECONDS: float = 10.0


ON_DEVICE_TIMEOUT_SECONDS: float = 30.0


COLD_START_TIMEOUT_SECONDS: float = 20.0


# the providers whose call has answered once in this process
_answered: set[str] = set()


DEFAULT_MAX_TOKENS: int = 96


PROMOTION_CONFIDENCE_THRESHOLD: float = 0.6


# a custom node is offered only when the model is very sure that is what was asked
NODE_CONFIDENCE_THRESHOLD: float = 0.8


HISTORY_CHARS: int = 12_000


# at most: the fixed instructions take most of the on-device model's window, see _chat_before
LOCAL_HISTORY_CHARS: int = 4_000


# below what the instructions measure on Qwen3.5's vocabulary, 3.62 to 3.70; a rule in the note is 3.57 or more
LOCAL_FIXED_CHARS_PER_TOKEN: float = 3.5
# what the chat template writes around a turn
LOCAL_TOKENS_PER_TURN: int = 5
LONGEST_WORD: int = 24
_WORD_OR_SPACE: re.Pattern[str] = re.compile(r"[A-Z]?[a-z]+| (?=[A-Za-z])")
# the note on a cut chat is written after the chat's size is known
EARLIER_CHAT_LINE_CHARS: int = 250
LOCAL_MESSAGE_CHARS: int = 1_000


HISTORY_TURN_CHARS: int = 1_000


APP_NOTE: str = "[App note]"


FILE_PATH_RULE: str = (
    "FILE PATH RULE. When the message names a file by its path and asks to read or load that file, with or without "
    "something to work out from it, it is 'build': the steps that read that file have to be made. The tables and "
    "attached files the context line counts are other data, so such a message is never a 'data' question about them. "
    "It wins over the DATA RULE and over the line about attached files, also with no flow open. For example, 'load "
    "C:\\reports\\stock.xlsx and total the stock per warehouse' is 'build'."
)
"""Sent in the note before a message that may name a file by its path (:func:`_may_name_path`)."""


_MAY_BE_PATH: re.Pattern[str] = re.compile(r"[/\\]\S|\S[/\\]|([\"'`])[^\"'`/\\\n]*[/\\][^\"'`\n]*\1")


def _may_name_path(message: str) -> bool:
    """Whether ``message`` holds anything that can be a path: a separator with something beside it (``data/my orders``,
    ``s3://lake/orders/``), a separator between quotes, or the name of a file of a kind Flowfile reads.

    It is wide on purpose. A wrong no would lose the rule with no way back; a wrong yes, as for ``revenue/orders``,
    costs a few hundred characters of a rule that says when it goes. Only a ``/`` that stands alone, outside quotes,
    is no path."""
    return _MAY_BE_PATH.search(message) is not None or names_a_file(message)


_KIND_VALUES = ("build", "chat", "ambiguous", "data", "catalog", "dashboard", "node", "undo", "run", "mode")
ClassifiedKind = Literal["build", "chat", "ambiguous", "data", "catalog", "dashboard", "node", "undo", "run", "mode"]
RouteVerdict = Literal["chat", "agent", "ask"]
ExecutionMode = Literal["Development", "Performance"]

_MODE_WORDS: dict[str, ExecutionMode] = {
    "development": "Development",
    "debug": "Development",
    "performance": "Performance",
}
"""What the model may write as ``mode``, and the flow setting each names."""


@dataclass(slots=True, frozen=True)
class IntentClassification:
    """Classifier output.

    ``kind`` is the LLM's bucket; ``confidence`` lets the route layer
    apply :data:`PROMOTION_CONFIDENCE_THRESHOLD`. ``reason`` is a
    one-sentence rationale that ends up in the frontend promotion banner
    ("Switched to Agent mode — *<reason>*. Click here to keep this as
    chat instead.") so users can see *why* their message was routed.
    ``follow`` is true for a ``data`` message that changes the data answer just given, or that asks again, or
    only makes sense with, a data question the app could not answer, or that, right after a written reply about
    particular tables, asks to see what that reply described or only makes sense with that conversation; and, with
    no flow open, for a ``build`` request to build what the conversation described rather than something it says
    itself. The regex fast path's ``build`` always has it, since a bare confirmation has no subject of its own; the
    route keeps it only with an ``ask`` verdict. With ``node`` it is true for a bare yes to the app's question
    whether to build a custom node, never for a request that says itself which node to build.
    ``profile`` is true only for a ``data`` message that asks what a table or file in view holds as a whole.
    ``undo`` asks to take back the last change of the open flow as a whole (:func:`is_undo_request`).
    ``run`` orders the open flow to be run now (:func:`is_run_request`) and ``mode`` only how it runs from now on
    (:func:`is_mode_request`); ``execution_mode`` is the mode either names, ``None`` for a run that names none.
    """

    kind: ClassifiedKind
    confidence: float
    reason: str
    follow: bool = False
    profile: bool = False
    execution_mode: ExecutionMode | None = None


_RULES = (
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
    "RULE below decides this kind, and it wins over the 'chat' line "
    "above.\n\n"
    "Conversation context is decisive ONLY for the bare-confirmation case "
    "(pattern 2 above). A short message like 'yes please', 'go ahead', "
    "'apply', or 'can you implement?' (no target of its own) is build "
    "intent when it follows an assistant turn suggesting concrete nodes / "
    "steps — the user is asking the assistant to execute the suggestion. "
    "The same words with no prior build-shaped suggestion are ambiguous. "
    "Direct requests (pattern 1) that name their own action verb + target "
    "are build regardless of prior context.\n\n"
    "<<always>>"
    "Examples:\n\n"
    "<<always>>"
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
    "<<always>>"
    "APP NOTE. A note from the app may come just before the user's most recent message. It starts with '[App note]'. "
    "The person did not write it and it is no turn of the conversation: never classify it, and read a message after it "
    "as coming right after the turn before it. What it says holds for that message. The note may hold a context line. "
    "It says whether a flow is open and how many tables are in the chat's context. It "
    "never names a table or a column.\n\n"
    "Only the rules that can apply are given here. A rule that another rule names but that is not given does not "
    "apply.\n\n"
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
    "<<always>>"
    "The full reply shape is: "
    '{"kind": "build" | "chat" | "ambiguous" | "data", '
    '"confidence": <float in [0, 1]>, '
    '"follow": <true | false>, '
    '"reason": "<one-sentence rationale, plain text, no quoting issues>"}\n'
    "No prose outside the JSON.\n\n"
    "PAGE LINE. A page line may come after the context line, in the same note. It says "
    "which page of Flowfile the person is on (the catalog, the Designer, a "
    "dashboard, the home page) and how many things of each kind are in view "
    "there: catalog tables, catalogs or schemas, registered flows, schedules, "
    "models, dashboards. It never names one. The same words can mean "
    "something else on another page: read 'this', 'it' and 'here' as what is "
    "in view. The chat reads what is in view, so a question about a "
    "dashboard, a schedule, a registered flow, a model or a schema in view "
    "(what it shows, when it runs, how its last run ended, which tables it "
    "holds) is 'chat'. A number, a list or rows worked out from a table is "
    "still 'data'.\n\n"
    "PROFILE RULE. Add \"profile\" to every reply. It is true only with "
    "'data', when the message asks what a catalog table or a file in view "
    "holds as a whole: 'whats in this table', 'describe this table', "
    "'describe this file', 'profile it', 'wat zit er in deze tabel', 'what "
    "does this data look like'. A question about what a table in view is, "
    "what it is for or what it means is not a profile: it stays 'chat', as "
    "the line above says, because the chat reads the table in view, its "
    "description and its columns, and answers it ('what is this?', 'what is "
    "this table for?', 'what does the status column mean?'). "
    "It stays 'chat' when it is about one column's "
    "meaning, or about what to do with the table (share it, rename it, export "
    "it, who can see it), and when nothing is in the chat's context and no "
    "table is in view. A question for a number, a list or rows is "
    "\"profile\": false.\n\n"
    "BARE ORDER RULE. With a flow open, a bare order that names a step on "
    "the data (filter, sort, group, join, rename, drop or add a column, "
    "remove duplicates), in any language, is 'build', also without 'add' or "
    "a node named: 'filter op 2024', 'sorteer op datum', 'nach Region "
    "gruppieren', 'drop the email column'. Right after a data answer, when "
    "it changes that answer, it is 'data' with \"follow\": true instead. With "
    "no flow open there is no flow to change: on a page with a table in view "
    "the order asks for those rows, 'data'.\n\n"
    "Page examples:\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"whats in this table\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": false, \"profile\": true,\n"
    "   \"reason\": \"asks what the table in view holds as a whole\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"wat zit er in deze tabel?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": false, \"profile\": true,\n"
    "   \"reason\": \"asks, in Dutch, what the table in view holds\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"what is this?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"'this' is the table in view; the chat reads its description and columns\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"what is this table for?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks what the table in view is for, which its description answers; no rows wanted\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"what does the status column mean?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks what one column of the table in view means\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"describe this table\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": false, \"profile\": true,\n"
    "   \"reason\": \"asks what the table in view holds as a whole\"}\n\n"
    "<<page>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: a dashboard; in view: 1 dashboard)\n"
    "user: \"what is this?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"'this' is the dashboard in view; the chat reads its charts and the tables they read\"}\n\n"
    "<<flow>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"what is this?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"'this' is the open flow or its selected node\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"why is this empty?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks why a node of the open flow has no output\"}\n\n"
    "<<page>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: a dashboard; in view: 1 dashboard)\n"
    "user: \"why is this empty?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks why a chart of the dashboard in view shows nothing\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 schedule)\n"
    "user: \"show me the last runs\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"the runs of the schedule in view, which the chat reads; not rows of a table\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 schedule)\n"
    "user: \"show me the latest\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"the latest runs of the schedule in view\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"show me the latest\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"the newest rows of the table in view\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 catalog or schema)\n"
    "user: \"how many are there?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"counts the tables of the schema in view, which the chat reads\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"how many are there?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"counts the rows of the table in view\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: a dashboard; in view: 1 dashboard)\n"
    "user: \"what was the revenue last month?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a number worked out from a table; one near the dashboard can be found\"}\n\n"
    "<<flow>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"filter op 2024\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a bare order, in Dutch, to filter the data of the open flow\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"sorteer op datum\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a bare order, in Dutch, to sort the data of the open flow\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "user: \"drop the email column\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a bare order to change the open flow\"}\n\n"
    "<<page>>"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "(page: the catalog; in view: 1 catalog table)\n"
    "user: \"filter op 2024\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"no flow to change; asks for the 2024 rows of the table in view\"}\n\n"
    "<<always>>"
    "The full reply shape, with profile, is: "
    '{"kind": "build" | "chat" | "ambiguous" | "data", '
    '"confidence": <float in [0, 1]>, '
    '"follow": <true | false>, '
    '"profile": <true | false>, '
    '"reason": "<one-sentence rationale, plain text, no quoting issues>"}\n'
    "No prose outside the JSON.\n\n"
    "<<flow>>"
    "RESULT PHRASE RULE. In the Designer with a flow open, a short phrase "
    "that only names a result (a total, a count, a top 10, a list) and gives "
    "no order to change the flow is 'data': 'top 10 customers', 'total per "
    "region', 'omzet per maand'. It is answered from the tables the flow "
    "reads, so it is 'data' also when no table is in the chat's context. An "
    "order for the flow stays 'build': it names a step to add or change ('add "
    "total per region', 'filter op 2024', 'sorteer op datum'), or tells the "
    "flow to keep or reshape its rows ('keep only the orders from 2024', 'make "
    "it the top 5'). Right after the assistant changed the flow, a short "
    "message that changes that step again is 'build'; right after a data "
    "answer, one that changes it is 'data' with \"follow\": true.\n\n"
    "<<page>>"
    "SCHEMA PAGE RULE. On the catalog with a catalog or schema in view, a "
    "question for a number, a list or rows worked out from the data ('totaal "
    "per regio', 'revenue per month', 'top 10 customers') is 'data': a table "
    "in that schema can be found. Only a question about the schema itself, "
    "such as which tables it holds or how many, stays 'chat'.\n\n"
    "<<always>>"
    "Examples for these rules:\n\n"
    "<<flow>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"top 10 customers\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"names a result and gives no order; answered from the tables the flow reads\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"omzet per maand\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"names a result, in Dutch: revenue per month, from the tables the flow reads\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"add total per region\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"an order to add a step to the open flow\"}\n\n"
    "<<page>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 catalog or schema)\n"
    "user: \"totaal per regio\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a total per region, in Dutch, worked out from a table in the schema in view\"}\n\n"
    "<<always>>"
    "Reply with the full reply shape, with profile. No prose outside the JSON.\n\n"
    "<<flow>>"
    "FLOW CHANGE RULE. With a flow open, a message that says what the flow, its output or one of its "
    "steps should hold, keep or leave out is 'build', also with no order verb and no step named: 'it "
    "should be EUR not USD', 'we don't need the amount column', 'the output should have one row per "
    "currency', 'EUR as well'. It tells the flow to keep or reshape its rows, as the RESULT PHRASE RULE "
    "says. A short correction right after the assistant described the open flow or one of its steps is "
    "'build' too: it changes that step. Right after a data answer, a message that changes that answer "
    "stays 'data' with \"follow\": true.\n\n"
    "FLOW VALUES RULE. This rule wins over the line in the DATA RULE that keeps a question about the "
    "open flow's columns or output 'chat'. With a flow open, a question whose answer is in the values of "
    "the data is 'data': how many rows, how many or which values a column holds, a total, an average, "
    "the latest date, whether a column has empty values. It is 'data' also when it says 'the input', "
    "'the output' or 'this data', or names a step: steps that work it out can be added to the flow. A "
    "question about what the steps are or do, their settings, which columns a step makes, which step "
    "reads a table, or why a step failed or is empty, stays 'chat'.\n\n"
    "<<always>>"
    "TEXT RULE. A request for code, a formula, SQL, a regular expression or an explanation to read or "
    "copy is 'chat', also with a flow open and also when it says 'here' or 'add': 'write the python code "
    "I can copy paste', 'what would the SQL look like', 'give me the formula'. The person wants words to "
    "read, not a change to the flow.\n\n"
    "Examples for these rules:\n\n"
    "<<flow>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"it should be 2025, not 2024\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"says what the open flow should keep: a change to its step\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"we don't need the notes column\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"says what the output should leave out\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"GBP too\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.8, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"says what the open flow should also keep\"}\n\n"
    "<<flow>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"how many rows are in the source?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a count of rows in the data the flow reads\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"which regions are in the output?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"the values a column holds in the flow's data\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"which step drops the empty rows?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks what a step of the open flow does\"}\n\n"
    "<<always>>"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"write the SQL here so I can paste it in my database tool\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks for code to copy, not a change to the flow\"}\n\n"
    "Reply with the full reply shape, with profile. No prose outside the JSON.\n\n"
    "<<flow>>"
    "STEP ORDER RULE. This rule wins over the TEXT RULE. With a flow open, an order to add, insert, put in, "
    "use or apply a step, a node or a kind of step is 'build', also when the kind of step has 'code', "
    "'formula' or 'SQL' in its name and also right after the assistant showed that code or described that "
    "step: 'add the polars code', 'add the polars code step', 'use the formula node', 'do it with a polars "
    "code block', 'add that step', 'put that in the flow', 'apply it'. Polars code, Formula, SQL query and "
    "Python script are kinds of step in a flow, so the person wants the step added to the flow, not words to "
    "read. The TEXT RULE keeps a message that asks to see, write, show, explain or copy the code, the "
    "formula or the SQL.\n\n"
    "Examples for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"Convert the date column to a real date\"\n"
    "A: \"I staged a Polars code step that parses Date with the %m/%d/%Y format.\"\n"
    "user: \"Add the polars code\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"orders a Polars code step added to the open flow\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer, 1 node selected; in view: no catalog item)\n"
    "user: \"Use the polars formula tool\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"orders the change made with a named kind of step\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"show me the polars code for that\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks to see code, not to add a step\"}\n\n"
    "Reply with the full reply shape, with profile. No prose outside the JSON.\n\n"
    "<<always>>"
    "CATALOG RULE. This rule wins over the DATA RULE's \"a list\", over \"schema info\" in the 'chat' line and over "
    "the "
    "SCHEMA PAGE RULE, except where it says below. Return 'catalog' when the person asks which data there is: which "
    "tables, datasets or data sources exist, what data there is about a subject, whether there is data on something, "
    "where some data is kept, or which table to use for something, in any language. The answer names the tables that "
    "fit and what each holds, which the chat reads from the catalog; nothing is worked out from the data, so 'catalog' "
    "never starts the agent or an answer card. It is 'catalog' with or without a flow open and on any page.\n"
    "These stay as the rules above say:\n"
    "  - a question for a number, a list of values or rows worked out from the data is 'data', also when it names the\n"
    "    data it is about ('how many invoices are there?', 'which suppliers deliver late?').\n"
    "  - a message that asks which data there is and also asks for such a number or rows is 'data'.\n"
    "  - a question about the open flow, its steps or the tables it reads is 'chat'.\n"
    "  - a message that points at tables the conversation already named, such as 'how do those sources align?' or "
    "'what do these tables have in common?', is not 'catalog' on any page, also when it asks how they relate, join or "
    "differ: it is 'chat', or 'data' when it needs the values. An order to build something from them, such as "
    "'join those two tables into one' or 'make a flow that merges these', is never 'catalog' either: it is 'build' "
    "with \"follow\": true, also with no flow open, when the reply only named the tables and when the order says what "
    "to build, since 'them', 'those' and 'these' name no table and the tables come from the conversation.\n"
    "  - a question for the other tables or data that a table of the open flow, a selected step or the conversation "
    "relates to, links to, joins with or goes with ('how does it relate to other data?', 'what other tables go with "
    "this?', 'what can I join this with?') is 'catalog', with or without a flow open and with a node selected: it "
    "asks for data beyond the tables already named, which the catalog lists. It wins over the line above about the "
    "tables the open flow reads and over the SELECTED NODES rule. How the named tables relate to each other stays as "
    "the line above says, and a question about which steps of the flow a step is wired to stays 'chat'.\n"
    "  - on the catalog with a catalog or schema in view, a question about that schema itself that says 'this', "
    "'it' or\n"
    "    'here' ('which tables does it hold?', 'how many are there?') is 'chat'. Without 'this', 'it' or 'here' it is "
    "'catalog' there too.\n"
    "  - a question about a table in view ('what is this table for?', 'whats in this table') follows the PROFILE "
    "RULE.\n"
    "  - a question whether a table the person names by its name exists, is known or what it is, where the "
    "conversation has not described that table and it is not in view ('do you know this one? "
    "Samples.sales.returns', 'is there a table called returns?', 'what is the top_customers table?'), is 'catalog', "
    "also right after a reply about other tables and with a flow open: the catalog names every table, virtual ones "
    "included. A question for its numbers or rows stays 'data'.\n"
    "  - a question about the flows saved in the catalog is 'catalog', since the catalog lists the registered flows "
    "with the tables each reads and writes: which flows, workflows or pipelines there are or are available ('what "
    "workflows are available?', 'which flows do we have?'), which flow writes or reads a table, or what a saved flow "
    "the person names does ('what does the liquor sales flow do?'), with or without a flow open. So is which flow to "
    "use, run or open for a question, a task or advice, or whether there is a flow for it ('which flow should I use "
    "for our stock levels?', 'is there a flow that helps with pricing?'): the catalog holds each flow's description, "
    "and the answer names a flow, so it is not 'data', also when what the flow is for is a number. With a flow open, a "
    "question that says 'this flow' or 'the flow' and names none, or asks about its steps, stays 'chat', and an order "
    "to build, run or change a flow is never 'catalog'.\n"
    "\"follow\" and \"profile\" are false with 'catalog'.\n\n"
    "Examples for this rule:\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"what data do we have on invoices?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks which data there is about invoices; the catalog lists the tables\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"which data sources can I use?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks which data sources exist, not about the open flow\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 catalog or schema)\n"
    "user: \"welke tabellen hebben we over voorraad?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks, in Dutch, which tables hold stock data\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"what supplier data do we have and how many suppliers are there?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"also asks for a count worked out from the data\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer, 1 node selected; in view: no catalog item)\n"
    "user: \"what else could this be combined with?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks which other tables go with the data of the flow; the catalog lists them\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 catalog or schema)\n"
    "user: \"what workflows are available?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks which saved flows there are; the catalog lists them\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"which flow should I use to see who stopped ordering?\"\n"
    "→ {\"kind\": \"catalog\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks which saved flow fits a question; the catalog describes them\"}\n\n"
    "DASHBOARD RULE. Flowfile has an AI dashboard builder. Return 'dashboard' when the person asks for a dashboard "
    "to be made, asks for ideas or a prompt for a dashboard, or asks whether or how one can be made, with or without "
    "AI, in any language, with or without a flow open and on any page. It wins over the 'how do I' line, the TEXT "
    "RULE, and the BARE ORDER, RESULT PHRASE and FLOW CHANGE rules: a dashboard is not a step of the flow. One chart, "
    "one number or rows, also for a dashboard, stay 'data'; a question about a dashboard in view stays 'chat'; an "
    "order to change the open flow stays 'build'.\n\n"
    "Examples for this rule:\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"could the assistant put together a dashboard of our stock levels?\"\n"
    "→ {\"kind\": \"dashboard\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks whether a dashboard can be made\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 1)\n"
    "user: \"can you write a prompt first for a good dashboard about this data?\"\n"
    "→ {\"kind\": \"dashboard\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks to draft a prompt for a dashboard\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"maak een dashboard met de omzet per maand\"\n"
    "→ {\"kind\": \"dashboard\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"an order, in Dutch, for a dashboard\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"plot weekly sales as a line chart\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"one chart, not a dashboard\"}\n\n"
    "<<always>>"
    "NODE RULE. Flowfile has a Node Designer, where a person builds a custom node: a new kind of step, written "
    "once and then offered in the Designer's palette beside the built-in ones. Return 'node' only when the person "
    "plainly asks for such a custom node to be created, designed or written, or asks whether or how one can be "
    "made, in any language, with or without a flow open and on any page. The words must say it: a custom node, a "
    "new kind or type of node, a node of their own, a reusable node, or the Node Designer by name. It wins over the "
    "'how do I' line and the BARE ORDER and FLOW CHANGE rules: a custom node is not a step added to the open flow. "
    "The steps on a flow's canvas are also called nodes, so a request to add, change or remove a node or a step of "
    "a flow ('add a filter node', 'add a node that sorts by date', 'I would like a step that gets the length of a "
    "string column') is never 'node': it is classified as it was before this rule. A question about a custom node "
    "that exists ('what does my Trim node do?') stays 'chat'. Right after the app's line 'I asked whether to build "
    "this as a custom node.', a bare confirmation ('yes', 'yes please', 'do it', 'build it', 'go ahead') is 'node'; "
    "any other message there is classified on its own. \"follow\" is true with 'node' only for that bare "
    "confirmation; a message that asks for a custom node itself is \"follow\": false, also right after that line. "
    "When in doubt, never 'node'.\n\n"
    "Examples for this rule:\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"create a custom node that removes the spaces around text\"\n"
    "→ {\"kind\": \"node\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks for a new custom node\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"can I make my own node that masks email addresses?\"\n"
    "→ {\"kind\": \"node\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks whether a node of their own can be made\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"bouw een eigen node in de Node Designer die telefoonnummers opschoont\"\n"
    "→ {\"kind\": \"node\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"an order, in Dutch, for a custom node in the Node Designer\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer; in view: no catalog item)\n"
    "user: \"add a node that sorts by date\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"adds a step to the open flow; a node on the canvas is a step, not a custom node\"}\n\n"
    "<<always>>"
    "The full reply shape is: {\"kind\": \"build\" | \"chat\" | \"ambiguous\" | \"data\" "
    "| \"catalog\" | \"dashboard\" | \"node\", \"confidence\": <float in [0, 1]>, \"follow\": <true | false>, "
    "\"profile\": <true "
    "| false>, \"reason\": \"<one-sentence rationale, plain text, no quoting issues>\"}\n"
    "No prose outside the JSON."
    "\n\n"
    "<<flow>>"
    "FIX RULE. With a flow open and steps addable, a short order to make a fix ('implement', 'fix it', 'fix this "
    "issue', 'do it', 'apply the fix', 'fix all of them') right after a reply of the assistant that explains why a "
    "step failed and names what to change (a corrected formula, a setting to change, a function to use instead, a "
    "step to add) is 'build': the person wants that fix made in the flow, not explained again. It wins over the "
    "BARE CONFIRMATION line's 'ambiguous'. A message that is itself the corrected text of a formula or a setting, "
    "sent right after such a reply or after a step failed ('to_float(replace([Cost], \"$\", \"\"))'), is 'build' "
    "too: the person wants it put into the step. A question about the fix ('why does that work?', 'is replace a "
    "real function?') stays 'chat'.\n\n"
    "<<flow>>"
    "Reply with the full reply shape, with profile. No prose outside the JSON.\n\n"
    "STATEMENT RULE. A message that only says what a word means or how to name things from now on, and asks for no "
    "change now, is 'chat': it stays in the chat for the requests that follow. It is 'build' when the message itself "
    "also asks for a step or a change ('from now on it is five days, change the filter too'), or when it answers a "
    "question the assistant just asked about a change it is making. When it corrects what the flow does now ('it "
    "should be five days, not seven'), the FLOW CHANGE RULE holds.\n\n"
    "Examples for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"for us a late delivery is one that takes more than five days\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"says what a word means, asks for no change\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"mark deliveries that took more than five days as late\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"orders a column that marks the deliveries\"}\n\n"
    "UNDO RULE. With a flow open, return 'undo' when the person asks to take back the last change of the flow as a "
    "whole: 'undo', 'undo that', 'undo the last change', 'take that back', 'go back to how it was before', 'put it "
    "back', 'maak dat ongedaan', in any language. The app then offers its own Undo, and no model changes the flow. It "
    "wins over the BARE ORDER and FLOW CHANGE rules. It is not 'undo' but 'build' when the person names what to take "
    "out or change ('remove the filter', 'undo the rename in step 3', 'go back to grouping by month'), names a change "
    "from before the last one, or asks for something else in its place ('undo that and sort by date instead'). A "
    "question how undo works is 'chat'. With no flow open it is never 'undo'. \"follow\" and \"profile\" are false "
    "with 'undo'.\n\n"
    "Examples for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"oops, revert the last change\"\n"
    "→ {\"kind\": \"undo\", \"confidence\": 0.95, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks to take back the last change\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"never mind, put it back the way it was\"\n"
    "→ {\"kind\": \"undo\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks to take back the last change\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"undo the join I asked for this morning\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"names one step to take out, not the last change as a whole\"}\n\n"
    "<<runs>>"
    "RUN RULE. With a flow open, return 'run' when the person orders the open flow to be run now ('run the flow', "
    "'run it now', 'start the flow', 'execute this flow', 'run it again', 'voer de flow uit'), in any language: the "
    "app then asks the person whether it may run the flow, and no model changes the flow. Return 'mode' when the "
    "person orders only how the flow runs from now on, and no run ('switch to development mode', 'turn debugging "
    "off'). With both add \"mode\" to the reply: \"development\" for the mode that keeps the data of every step to "
    "look at (development mode, debug mode, debugging on), \"performance\" for the mode that does not (performance "
    "mode, debug mode off, non-debug), and null for a 'run' that names no mode. A message that names no mode is "
    "never 'mode'. Both win over the BARE ORDER and FLOW CHANGE rules. It is 'build' when the message also orders a "
    "step or a change ('add a filter and run it'), and a bare 'run it' or 'execute' right after a reply of the "
    "assistant that suggests steps is the BARE CONFIRMATION of it, 'build'. It is 'chat' when it orders one step or "
    "a part of the flow to be run, orders a run at set times ('run this every morning'), or asks how to run a flow "
    "or how a run went. \"follow\" and \"profile\" are false with both.\n\n"
    "Examples for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"run the flow\"\n"
    "→ {\"kind\": \"run\", \"confidence\": 0.95, \"follow\": false, \"profile\": false, \"mode\": null,\n"
    "   \"reason\": \"orders the open flow to be run\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"can you run it in debug mode so I can look at every step?\"\n"
    "→ {\"kind\": \"run\", \"confidence\": 0.9, \"follow\": false, \"profile\": false, \"mode\": \"development\",\n"
    "   \"reason\": \"orders a run that keeps the data of every step\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"switch this flow to performance mode\"\n"
    "→ {\"kind\": \"mode\", \"confidence\": 0.95, \"follow\": false, \"profile\": false, \"mode\": \"performance\",\n"
    "   \"reason\": \"orders how the flow runs, and no run\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"add a sort on order date and run it\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"orders a new step, so it is a change to the flow\"}\n\n"
    "<<no_flow>>"
    "UNDO. With no flow open a message is never 'undo'. A question how undo works is 'chat'.\n\n"
    "<<flow>>"
    "SAVE RULE. With a flow open and steps addable, an order to save, store, keep or publish the flow's result as a "
    "table in the catalog ('store this as stock_per_warehouse', 'put the result in the catalog', 'bewaar dit als "
    "tabel in de catalogus') is 'build': it adds the step that makes the table. It wins over the lines about "
    "'catalog', which are for questions about what the catalog holds. Asking how to save something is 'chat'.\n\n"
    "Example for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "user: \"keep this as a catalog table called returns_per_week\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.95, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"orders the step that saves the result as a table\"}\n\n"
)
"""What every message gets, a first message too; ``"<<when>>"`` starts a part that is sent only then."""


_AFTER_A_CHAT = (
    "<<chat>>"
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
    "Examples for this rule:\n\n"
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
    "\"follow\" is also true with 'data' right after the app's line that the data question before it could not "
    "be answered ('I could not answer that from the data.' or 'I could not show what the data holds.'), when the "
    "message asks for that question again or only makes sense together with it: that question is then asked "
    "again, with the message. A new question that stands on its own is still "
    '"follow": false there, and a '
    "'how do I' question is still 'chat'.\n\n"
    "Data examples:\n\n"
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
    'user: "Which product sold best in May?"\n'
    'A: "I could not answer that from the data."\n'
    'user: "could you have another go?"\n'
    '→ {"kind": "data", "confidence": 0.85, "follow": true,\n'
    '   "reason": "asks for the data question before it again, which could not be answered"}\n\n'
    "Example for the BARE ORDER RULE:\n\n"
    "(context: a flow is open; tables in the chat's context: 1)\n"
    "user: \"orders per region last year\"\n"
    "A: \"I answered that from the data.\"\n"
    "user: \"sorteer op aantal\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"changes the data answer just given: the same rows sorted\"}\n\n"
    "<<flow_chat>>"
    "Example for the FLOW CHANGE RULE:\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "user: \"What does this flow do?\"\n"
    "A: \"It reads the orders table and keeps the rows where region is EU.\"\n"
    "user: \"no, all regions\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"corrects the step the assistant just described\"}\n\n"
    "<<chat>>"
    "A rejected change is no data answer and asks for no written one, so a question right after it is no "
    "follow-up.\n\n"
    "Examples for the NODE RULE:\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "A: \"I asked whether to build this as a custom node.\"\n"
    "user: \"yes please\"\n"
    "→ {\"kind\": \"node\", \"confidence\": 0.9, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"confirms the app's question about building a custom node\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "A: \"I asked whether to build this as a custom node.\"\n"
    "user: \"actually, make it a custom node that turns text into upper case\"\n"
    "→ {\"kind\": \"node\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks for a custom node of its own, not a yes to the app's question\"}\n\n"
    "<<no_flow_or_chat>>"
    "CONVERSATION RULE. The earlier turns come before the message. A written reply of the assistant may be left "
    "out; the person's earlier messages then say what the conversation was about. These lines are for the message "
    "right after a written reply (not one of the app's lines) that named or described particular tables, or described "
    "what to do with them (such as how to join, filter or add them up):\n"
    "<<no_flow_chat>>"
    "  (a) With no flow open, a short message that asks to see, show, run or try what that reply described doing "
    "with the data ('can you show this?', 'run it for me', 'show me') is 'data' with \"follow\": true: the tables "
    "of that reply are read again. It wins over the PAGE LINE's reading of 'this' as what is in view.\n"
    "<<chat>>"
    "  (b) \"follow\" is also true with 'data' when the message is a question for a number, a list or rows that "
    "points back at the table(s) the reply just named or described, or only makes sense with that conversation "
    "('how many rows does this table have?', 'show me the top 10 from it', 'how many records join' after a reply on "
    "joining two tables), also when no table is in view on the page. A new question that stands on its own stays "
    "\"follow\": false there.\n"
    "<<no_flow>>"
    "  (c) With no flow open, a request to build, implement or do what the reply described ('implement it in a "
    "flow', 'you do it', 'do it', 'build it'), to add or use the table the conversation was about in a flow ('add "
    "this table to a flow', 'put it in a flow'), or to clean, fix, convert, prepare or transform the data the "
    "conversation was about ('I think we first have to clean the data, can you do this?', 'can you fix these issues "
    "(date is not a date)?', 'clean this table for me', 'parse Date and Sale into proper types'), is 'build' with "
    "\"follow\": true, also when the reply was left out: the app then opens a new flow and stages the steps from the "
    "tables of that conversation. It wins over the BARE CONFIRMATION line that the same words with no build-shaped "
    "suggestion are ambiguous, over the BARE ORDER RULE's no-flow line when the person wants a data-preparation step "
    "built rather than a quick row lookup, and over the line that \"follow\" is true only with 'data'. A build "
    "request that says itself what to build and from which tables ('build a flow that counts customers per country "
    "from the customers table') is 'build' with \"follow\": false, also right after a reply about other tables: the "
    "app builds it from the tables it names.\n"
    "<<no_flow_or_chat>>"
    "\nExamples for this rule:\n\n"
    "<<no_flow_chat>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: the catalog; in view: 1 catalog or schema)\n"
    "user: \"How do I join sales to the regions?\"\n"
    "A: \"Read sales and regions with two Read from Catalog steps, then join them with a Join step on "
    "region_id.\"\n"
    "user: \"can you show this?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks to see the join the reply just described\"}\n\n"
    "<<chat>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"How do I join sales to the regions?\"\n"
    "user: \"how many records join\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"a count that only makes sense with the join the chat was about\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"How do I join sales to the regions?\"\n"
    "A: \"Read sales and regions, then join them with a Join step on region_id.\"\n"
    "user: \"how many customers do we have?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a new question that stands on its own\"}\n\n"
    "<<no_flow_chat>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"How do I join sales to the regions?\"\n"
    "user: \"Implement it in a flow\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks to build what the chat described; the app builds it as a new flow\"}\n\n"
    "<<no_flow>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: a dashboard; in view: 1 dashboard)\n"
    "user: \"I think we first have to clean the data. Can you do this?\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks to clean the table the conversation is about; the app builds a cleaning flow\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "(page: a dashboard; in view: 1 dashboard)\n"
    "user: \"can you fix these issues (date is not a date)?\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks to fix column type issues in the table; the app opens a cleaning flow\"}\n\n"
    "<<chat>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"Can you read top_orders?\"\n"
    "A: \"Yes. Samples.sales.top_orders is a virtual table with columns City and total_sales.\"\n"
    "user: \"How many rows does this table have?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.9, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks for the row count of the table the reply just named\"}\n\n"
    "<<no_flow_chat>>"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"Can you read top_orders?\"\n"
    "A: \"Yes. Samples.sales.top_orders is a virtual table with columns City and total_sales.\"\n"
    "user: \"Can you add it to a flow?\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": true, \"profile\": false,\n"
    "   \"reason\": \"asks to build a flow reading the table the chat just named\"}\n\n"
    "(context: no flow is open; tables in the chat's context: 0)\n"
    "user: \"How do I join sales to the regions?\"\n"
    "A: \"Read sales and regions, then join them with a Join step on region_id.\"\n"
    "user: \"Build a flow that counts customers per country from the customers table\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a build request that names its own table, not the ones the chat was about\"}\n\n"
    "<<flow_chat>>"
    "Examples for the FIX RULE:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "A: \"The second formula calls to_int64, which is not a formula function. Use to_integer([Bottle Volume (ml)]) "
    "instead.\"\n"
    "user: \"Fix this issue\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.95, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks to make the fix the reply just named in the open flow\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "A: \"The cost formula is written as Polars code. In a Formula step write "
    "to_float(replace([State Bottle Cost], '$', '')).\"\n"
    "user: \"Implement\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.95, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a bare order to apply the fix the reply described to the failed step\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer, 1 node selected; in view: no catalog item)\n"
    "A: \"The cost formula is written as Polars code, which a Formula step does not take.\"\n"
    "user: \"to_float(replace([State Bottle Cost], '$', ''))\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"the corrected formula text for the selected step, to be put into it\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "A: \"Use to_integer([Bottle Volume (ml)]) instead of to_int64.\"\n"
    "user: \"is to_integer a real function?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a question about the fix, not an order to make it\"}\n\n"
    "PICKED IDEA RULE. When an assistant turn anywhere in the conversation offered things to make, in a list or in "
    "one sentence ('you could split the names, flag the late deliveries or count the returns per week'), a "
    "message that picks one ('do the second one', 'build the third idea', 'the first one please', 'go with number 2') "
    "is 'build' with a flow open, also when other questions were asked and answered since: the offer still stands. "
    "Asking to explain an idea ('tell me more about the first one') stays 'chat'.\n\n"
    "Example for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "assistant: \"You could remove the empty rows, average the price per product or count the shops per city.\"\n"
    "user: \"where do I find the logs?\"\n"
    "assistant: \"Under Logs, below the canvas.\"\n"
    "user: \"let's go with the third\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"picks the third thing the assistant offered\"}\n\n"
)
"""The parts that need a chat before the message, and the conversation rule, which a first message gets one part
of with no flow open. They come after everything a first message gets, so the next message's instructions start
with the first message's and a provider reuses what it has read (:func:`system_prompt`)."""


_REPLY_SHAPE = (
    "The full reply shape, with every kind, is: {\"kind\": \"build\" | \"chat\" | \"ambiguous\" | \"data\" "
    "| \"catalog\" | \"dashboard\" | \"node\" | \"undo\" | \"run\" | \"mode\", \"confidence\": <float in [0, 1]>, "
    "\"follow\": <true | false>, \"profile\": <true | false>, \"reason\": \"<one-sentence rationale, plain text, no "
    "quoting issues>\"}\n"
    "Only with \"run\" or \"mode\" the reply also has \"mode\": \"development\" | \"performance\" | null.\n"
    "No prose outside the JSON."
)
"""The reply shape with every kind, where a run can be ordered (:func:`system_prompt`): the last thing the model
reads, with or without a chat."""


_REPLY_SHAPE_WITHOUT_RUNS = (
    "The full reply shape, with every kind, is: {\"kind\": \"build\" | \"chat\" | \"ambiguous\" | \"data\" "
    "| \"catalog\" | \"dashboard\" | \"node\" | \"undo\", \"confidence\": <float in [0, 1]>, \"follow\": <true | "
    "false>, \"profile\": <true | false>, \"reason\": \"<one-sentence rationale, plain text, no quoting issues>\"}\n"
    "No prose outside the JSON."
)
"""The reply shape where no run can be ordered: with no flow open, and for the on-device model."""


STEPS_RULE: str = (
    "STEPS RULE. This rule is only for a question, never for an order to change the flow, and only when "
    "the context line says that steps cannot be added to the flow here: then a question that names one "
    "step or the flow's output or result and asks what that step or the flow produces (a count, a total "
    "or the values of that result) is 'chat', because the chat names the step that would work it out, "
    "while a question that names no step and no output or result, or that names the input, the source "
    "table or the data the flow reads, stays 'data'; when the context line says nothing about steps, or "
    "says that steps can be added, every rule above holds exactly as written."
    "\n\n"
).strip()
"""Sent in the note under a context line that says steps cannot be added (:func:`_context_line`), and under no
other: the rule is about that line."""


SELECTED_NODES_RULE: str = (
    "SELECTED NODES. In the Designer the page line may also say how many "
    "nodes of the open flow are selected, as in '(page: the Designer, 2 nodes "
    "selected; in view: no catalog item)'. It never names one. 'this', 'it' "
    "and 'these' then mean the selected nodes: a question about them, their "
    "settings, their columns or their output is 'chat', and an order for them "
    "is 'build'. A number, a list or rows worked out from the data is still "
    "'data'.\n\n"
    "Examples for this rule:\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer, 1 node selected; in view: no catalog item)\n"
    "user: \"what does this do?\"\n"
    "→ {\"kind\": \"chat\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"asks about the selected node of the open flow\"}\n\n"
    "(context: a flow is open; tables in the chat's context: 0)\n"
    "(page: the Designer, 2 nodes selected; in view: no catalog item)\n"
    "user: \"join these on customer_id\"\n"
    "→ {\"kind\": \"build\", \"confidence\": 0.9, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"an order for the two selected nodes of the open flow\"}\n\n"
).strip() + "\n"
"""Sent in the note under a page line that says nodes are selected (:func:`page_line`), and under no other. It ends
with a line break, so a blank line parts its examples from what follows in the note."""


SELECTED_STEP_RULE: str = (
    "SELECTED STEP RULE. It wins over the SELECTED NODES line on the selected nodes' output. With a node selected "
    "and the context line saying that steps can be added, a question about what 'this step' puts out (its rows, a "
    "total, the values left) is 'data', though it names a step. Where steps cannot be "
    "added, a question about a step ('this step' too) or the output is 'chat'; one naming neither, or the input, stays "
    "'data'.\n\n"
    "Example for the SELECTED STEP RULE:\n\n"
    "(context: a flow is open; tables in the chat's context: 0; steps can be added to the flow)\n"
    "(page: the Designer, 1 node selected; in view: no catalog item)\n"
    "A: \"(The person rejected this change; it is not in the flow.) I staged a change to the flow.\"\n"
    "user: \"how many orders does this step keep?\"\n"
    "→ {\"kind\": \"data\", \"confidence\": 0.85, \"follow\": false, \"profile\": false,\n"
    "   \"reason\": \"a count of the selected step's output\"}\n\n"
).strip() + "\n"
"""Sent with :data:`SELECTED_NODES_RULE` unless the browser says no flow is open."""


_PARTS: list[str] = re.split(
    r"<<(\w+)>>",
    f"<<always>>{_RULES}{_AFTER_A_CHAT}<<runs>>{_REPLY_SHAPE}<<no_runs>>{_REPLY_SHAPE_WITHOUT_RUNS}",
)[1:]


def system_prompt(
    has_flow: bool | None = None,
    page_name: str | None = None,
    page_kinds: Sequence[str] = (),
    chat: bool = True,
    runs: bool = True,
) -> str:
    """The router's instructions, with only the rules and examples that can apply to the message.

    What is left out is chosen by three facts that hold while a person works on one flow: whether a flow is open,
    whether anything but the open flow can be on the page, and whether the message has a ``chat`` before it. A fact
    not said sends the part. The conversation rule's part (c) goes without a chat too: it makes "clean this table" with
    no flow open a build, not the rows of the table in view.

    A provider reuses its cache for the start of a request that is the same as an earlier one. So there are few system
    messages, and the parts a chat adds (:data:`_AFTER_A_CHAT`) come after everything a first message gets: with a
    flow open the first message's instructions, less the closing reply shape, are the start of the next message's, and
    with no flow open all of it but the conversation rule's own part is. Anything that changes per message (the
    selection, what is attached, whether steps can be added) is in the note before the message instead
    (:func:`_app_note`). So is a rule about one such fact, sent only while the note states that fact:
    :data:`FILE_PATH_RULE`, :data:`STEPS_RULE`, :data:`SELECTED_NODES_RULE` with :data:`SELECTED_STEP_RULE`, and
    what a cut chat means (:func:`_earlier_chat_line`).

    ``runs`` says a run of the open flow can be ordered through this model, which the on-device model is not asked
    (:func:`classify_intent`): the RUN RULE and the reply shape with its kinds go only with it and a flow open, so
    without either the instructions hold no word of a run.
    """
    flow, no_flow = has_flow is not False, has_flow is not True
    holds = {
        "runs": flow and runs,
        "no_runs": not (flow and runs),
        "always": True,
        "flow": flow,
        "no_flow": no_flow,
        "page": no_flow or page_name != "designer" or bool(page_kinds),
        "chat": chat,
        "no_flow_or_chat": no_flow or chat,
        "flow_chat": flow and chat,
        "no_flow_chat": no_flow and chat,
    }
    return "".join(text for when, text in zip(_PARTS[::2], _PARTS[1::2], strict=True) if holds[when])


_KIND_WORDS: dict[str, tuple[str, str]] = {
    "table": ("catalog table", "catalog tables"),
    "namespace": ("catalog or schema", "catalogs or schemas"),
    "flow": ("registered flow", "registered flows"),
    "schedule": ("schedule", "schedules"),
    "artifact": ("model", "models"),
    "dashboard": ("dashboard", "dashboards"),
}


def _context_line(has_flow: bool | None, sources_in_context: int, steps_addable: bool | None = None) -> str:
    """What the router is told about the page: whether a flow is open and how many tables are in context, no names.

    With a flow open and ``steps_addable`` said, also whether steps can be added to that flow where the person asks;
    ``None`` leaves the line as it was before the browser said so.
    """
    if has_flow is None and not sources_in_context:
        return ""
    flow = "" if has_flow is None else ("a flow is open; " if has_flow else "no flow is open; ")
    steps = ""
    if has_flow and steps_addable is not None:
        steps = "; steps can be added to the flow" if steps_addable else "; steps cannot be added to the flow here"
    return f"Context: {flow}tables in the chat's context: {sources_in_context}{steps}."


def page_line(page_name: str | None, page_kinds: Sequence[str], selected_nodes: int = 0) -> str:
    """What the router is told about the page: its words and how many things of each kind are in view, never a name
    or an id. A page name the router does not know is not said; no page, no line. On the Designer's line, how many
    nodes are selected when any are."""
    counts = Counter(kind for kind in page_kinds if kind in _KIND_WORDS)
    words = PAGE_WORDS[page_name][0] if page_name in PAGE_WORDS else None
    if words is None and not counts:
        return ""
    if page_name == "designer" and selected_nodes > 0:
        words = f"{words}, {selected_nodes} {'node' if selected_nodes == 1 else 'nodes'} selected"
    in_view = ", ".join(f"{counts[k]} {_KIND_WORDS[k][counts[k] != 1]}" for k in _KIND_WORDS if counts[k])
    return f"Page: {words or 'not named'}; in view: {in_view or 'no catalog item'}."


def _rules_for(
    has_flow: bool | None, page_name: str | None, selected_nodes: int, steps_addable: bool | None
) -> list[str]:
    """The rules that are about a fact the note states for this message, each only under the line that states it:
    :data:`STEPS_RULE` when the context line says steps cannot be added, :data:`SELECTED_NODES_RULE` when the page
    line says nodes are selected, and with it :data:`SELECTED_STEP_RULE` unless no flow is open. Each rule is about
    what its line says, so with the line not written (a browser that does not say, another page) it cannot apply."""
    rules = [STEPS_RULE] if has_flow and steps_addable is False else []
    if page_name == "designer" and selected_nodes > 0:
        rules.append(SELECTED_NODES_RULE)
        if has_flow is not False:
            rules.append(SELECTED_STEP_RULE)
    return rules


def _earlier_chat_line(memory: Memory) -> str:
    """What the router is told when part of the chat is not shown: how many earlier messages are left out, or that
    some are cut short, and that an order pointing at that part is still a build. Empty when the chat goes whole."""
    if memory.whole:
        return ""
    if memory.left_out:
        missing, about = left_out_line(memory.left_out)[1:-1], "one of them"
    else:
        missing, about = "Some earlier messages are cut short.", "what was cut"
    return (
        f"({missing} A message that points at something not shown here was about {about}; an order to build it is "
        "still 'build'.)"
    )


def _app_note(lines: Iterable[str]) -> list[Message]:
    """What the app says about this one message, as a turn of its own just before it; none when there is nothing to say.

    A ``user`` turn, marked as the app's in its first line: a local model's chat template may refuse a system message
    that is not the first, while two user turns in a row already go when the reply between them is held back.
    """
    said = [line for line in lines if line]
    return [Message(role="user", content="\n".join([APP_NOTE, *said]).rstrip("\n"))] if said else []


def time_limit(provider: Provider) -> float:
    """How long the router waits for ``provider``: the on-device model's limit; else a cold start's until this
    provider has answered once in this process, then the default."""
    if is_on_device(provider):
        return ON_DEVICE_TIMEOUT_SECONDS
    return DEFAULT_TIMEOUT_SECONDS if getattr(provider, "name", None) in _answered else COLD_START_TIMEOUT_SECONDS


def _typed_tokens(text: str) -> int:
    """The tokens what people write takes on the on-device model, counted on the high side: a third of a token for a
    letter of a word, none for the space before one, and one for every other character. Measured on Qwen3.5's
    vocabulary, prose in English, Dutch, German, Finnish and Polish and Python code take 3.3 to 5.2 characters a token
    and count at 2.3 to 3, a pasted table of numbers takes 1.2 and counts at 1.1. A run of small letters longer than
    a word (:data:`LONGEST_WORD`) counts whole. Abbreviations without vowels, emoji and a few languages can take up to
    about a third more than they count at; a request that then does not fit is refused by the model's server, never
    cut."""
    count = len(text)
    for found in _WORD_OR_SPACE.finditer(text):
        size = found.end() - found.start()
        if found[0] == " ":
            count -= 1
        elif size <= LONGEST_WORD:
            count -= size - math.ceil(size / 3)
    return count


def _window_left(fixed: int, max_tokens: int) -> int:
    """How many tokens of chat and message the on-device model's window holds beside ``fixed`` characters of our own
    instructions and notes and room for the reply.

    The server refuses a request over its window whole, and the message then reads as a chat. Our own text is known,
    so it counts at the rate it measures (:data:`LOCAL_FIXED_CHARS_PER_TOKEN`); what people write counts by what its
    characters are (:func:`_typed_tokens`), since prose and a pasted table of numbers differ by a factor of three.
    """
    from flowfile_core.ai.local_model.manager import get_ctx_size

    return get_ctx_size() - max_tokens - math.ceil(fixed / LOCAL_FIXED_CHARS_PER_TOKEN)


def _less(room: int, taken: int, left: int) -> int:
    """A smaller ``room`` in characters for a text that takes ``taken`` tokens where ``left`` are."""
    return min(room - 1, room * max(left, 0) // taken)


def _message_that_fits(message: str, provider: Any, fixed: int, chat: int, max_tokens: int) -> str:
    """``message``, for the on-device model without its middle when it takes more than the window has left beside
    ``fixed`` characters of our own text and ``chat`` tokens of the chat (:func:`_window_left`). At least
    :data:`LOCAL_MESSAGE_CHARS` of it go."""
    if not is_on_device(provider):
        return message
    left = _window_left(fixed, max_tokens) - chat
    sent, room = message, len(message)
    while (taken := _typed_tokens(sent)) > left and room > LOCAL_MESSAGE_CHARS:
        room = max(_less(room, taken, left), LOCAL_MESSAGE_CHARS)
        sent = without_middle(message, room)
    return sent


def _chat_before(history: Sequence[Any], provider: Any, fixed: int, message: str, max_tokens: int) -> Memory:
    """The chat as the router is sent it beside ``fixed`` characters of instructions and notes and the ``message``:
    :data:`HISTORY_CHARS` of it, and for the on-device model what its window has left (:func:`_window_left`), at most
    :data:`LOCAL_HISTORY_CHARS`, what its template writes around each turn (:data:`LOCAL_TOKENS_PER_TURN`) counted
    too. The last turn keeps an old reply's length even then: a bare "yes" says nothing without it."""
    if not is_on_device(provider):
        return remember(history, HISTORY_CHARS, HISTORY_TURN_CHARS)
    left = _window_left(fixed, max_tokens) - _typed_tokens(message)
    room = LOCAL_HISTORY_CHARS
    while True:
        memory = remember(history, room, HISTORY_TURN_CHARS)
        taken = sum(_typed_tokens(turn.content) + LOCAL_TOKENS_PER_TURN for turn in memory.turns)
        if taken <= left or room <= OLD_REPLY_CHARS:
            return memory
        room = max(_less(room, taken, left), OLD_REPLY_CHARS)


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


def _read_payload(payload: dict[str, Any], has_flow: bool | None = None) -> IntentClassification | None:
    """The classification in the model's JSON object, or ``None`` when it breaks the contract.

    ``None`` makes the caller fall back to a chat verdict: the classifier should fail-quiet, not 5xx. The model's
    ``follow`` is kept with ``data``, with ``build`` only when ``has_flow`` says no flow is open, and with ``node``,
    where it says the message is a bare yes to the app's question whether to build one. Its ``mode`` is read only
    with ``run`` and ``mode``, as one of :data:`_MODE_WORDS`; anything else there is no mode.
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
    follows = kind in ("data", "node") or (kind == "build" and has_flow is False)
    follow = follows and payload.get("follow") is True
    profile = kind == "data" and payload.get("profile") is True
    mode_raw = payload.get("mode") if kind in ("run", "mode") else None
    execution_mode = _MODE_WORDS.get(mode_raw.strip().lower()) if isinstance(mode_raw, str) else None
    return IntentClassification(
        kind=kind, confidence=confidence, reason=reason, follow=follow, profile=profile, execution_mode=execution_mode
    )


async def classify_intent(
    message: str,
    *,
    history: Sequence[Any] | None = None,
    provider: Provider | None = None,
    user_id: int | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    usage: dict[str, int] | None = None,
    has_flow: bool | None = None,
    sources_in_context: int = 0,
    files_in_context: int = 0,
    flow_output_available: bool = False,
    page_name: str | None = None,
    page_kinds: Sequence[str] = (),
    selected_nodes: int = 0,
    steps_addable: bool | None = None,
    chat_before: bool = False,
    sent: list[Turn] | None = None,
    message_sent: list[str] | None = None,
) -> IntentClassification:
    """Classify ``message`` as ``build`` / ``chat`` / ``ambiguous`` / ``data`` / ``catalog`` / ``dashboard`` /
    ``node`` / ``undo`` / ``run`` / ``mode``; a model call is counted in ``usage``.

    ``has_flow``, ``sources_in_context`` and ``steps_addable`` go to the model as one context line, and ``page_name``
    with the kinds in view and the Designer's count of ``selected_nodes`` as the page line (:func:`page_line`);
    nothing else about the page. Both are in the note before the message (:func:`_app_note`), followed by the
    rules that are about what it says (:func:`_rules_for`), and the instructions are those that can apply there
    (:func:`system_prompt`). ``chat_before`` says the message has a chat before it of which
    no turn may be in ``history``. A call the provider answered, even with an answer that does not read, counts for
    :func:`time_limit`. ``sent`` receives the earlier turns the model was given and ``message_sent`` the message as
    it was given it, for the record.

    The contract is *fail-quiet*: any provider failure / timeout / parse
    error returns ``IntentClassification(kind="chat", confidence=0.0,
    reason=…)`` so the route layer can always fall back to chat dispatch.
    Callers that want to act on the kind (e.g. promote to agent mode)
    should also check ``confidence >= PROMOTION_CONFIDENCE_THRESHOLD``
    via :func:`verdict_for`.

    ``history`` carries the chat before the message, oldest first
    (:func:`_chat_before` says to what size it is cut, and the model is told how
    many messages that left out, or that some are cut short, with what
    that means for a message that points at them: :func:`_earlier_chat_line`).
    A message that may name a file by its path gets :data:`FILE_PATH_RULE` in
    the same note. Conversation context is decisive for short follow-ups
    like *"can you implement?"* — the LLM's verdict
    flips with the prior assistant turn. For the on-device model a message its window cannot hold goes without its
    middle (:func:`_message_that_fits`).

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

    history = list(history or ())
    lines = [
        _context_line(has_flow, sources_in_context, steps_addable),
        page_line(page_name, page_kinds, selected_nodes),
    ]
    if files_in_context:
        lines.append(
            f"Of those sources, {files_in_context} are attached files. Only 'data' can read their schemas. "
            "For a question about the columns, names or types of an attached file, including "
            "'What columns does this file have?', choose 'data' with profile false. "
            "For an overview of the whole file keep the profile rule. General how-to questions stay 'chat'."
        )
    lines += _rules_for(has_flow, page_name, selected_nodes, steps_addable)
    if has_flow and flow_output_available and not sources_in_context:
        lines.append(
            "The assistant can read the selected step or final flow output directly. This overrides the STEPS RULE. "
            "Choose 'data' for questions about those rows, values or counts, even when steps cannot be added. "
            "A follow-up changing a previous calculation is 'data' with follow true. "
            "Only choose 'build' when the user asks to change the flow."
        )
    if _may_name_path(message):
        lines.append(FILE_PATH_RULE)
    said = any(turn.role in ("user", "assistant") and (turn.content or "").strip() for turn in history)
    chat = said or chat_before
    system = system_prompt(has_flow, page_name, page_kinds, chat, runs=not is_on_device(provider))
    fixed = len(system) + sum(map(len, lines)) + EARLIER_CHAT_LINE_CHARS
    least_chat = OLD_REPLY_CHARS + LOCAL_TOKENS_PER_TURN if said else 0
    message = _message_that_fits(message, provider, fixed, least_chat, max_tokens)
    memory = _chat_before(history, provider, fixed, message, max_tokens)
    lines.append(_earlier_chat_line(memory))
    if sent is not None:
        sent.extend(memory.turns)
    if message_sent is not None:
        message_sent.append(message)
    llm_messages: list[Message] = [
        Message(role="system", content=system),
        *[Message(role=turn.role, content=turn.content) for turn in memory.turns],
        *_app_note(lines),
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
    _answered.add(provider.name)

    parsed = _read_payload(payload, has_flow) if payload is not None else None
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

    ``kind="build"`` with ``confidence >= PROMOTION_CONFIDENCE_THRESHOLD``
    promotes to ``agent`` when a flow is open (or unspecified), and when
    ``has_flow`` is false while ``may_ask`` (the browser opens a new draft flow
    and runs the staged agent over its catalog tables); with ``may_ask=False``
    a no-flow build stays ``chat``.
    ``kind="data"`` at the same threshold is ``ask`` while ``may_ask``. Everything
    else (``chat``, ``ambiguous``, ``catalog``, ``dashboard``, ``node``, ``undo``, ``run``, ``mode``, or low
    confidence) stays as chat — the safe default.
    """
    sure = classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD
    if classification.kind == "build" and sure:
        if has_flow is not False:
            return "agent"
        return "agent" if may_ask else "chat"
    if is_data_question(classification) and may_ask:
        return "ask"
    return "chat"


def is_data_question(classification: IntentClassification) -> bool:
    """Whether the model read the message as a question the data answers, sure enough to act on, whether or not an
    ask can be made where it was sent."""
    return classification.kind == "data" and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD


def is_catalog_question(classification: IntentClassification) -> bool:
    """Whether the model read the message as a question about which data there is, sure enough to act on; the chat
    then answers it from the catalog, and the verdict stays ``chat``."""
    return classification.kind == "catalog" and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD


def is_dashboard_question(classification: IntentClassification) -> bool:
    """Whether the model read the message as asking for a dashboard, or whether or how one can be made, sure enough to
    act on; the chat answers it and the browser offers the dashboard builder, and the verdict stays ``chat``."""
    return classification.kind == "dashboard" and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD


def is_node_request(classification: IntentClassification) -> bool:
    """Whether the model read the message as asking for a custom node to be built, or whether or how one can be made,
    very sure (:data:`NODE_CONFIDENCE_THRESHOLD`); the browser then asks whether to build it in the Node Designer in
    place of a written reply, and the verdict stays ``chat``."""
    return classification.kind == "node" and classification.confidence >= NODE_CONFIDENCE_THRESHOLD


def is_undo_request(classification: IntentClassification, *, has_flow: bool | None) -> bool:
    """Whether the model read the message as asking to take back the open flow's last change as a whole, sure enough
    to act on: the browser then offers its own Undo in place of a reply, and the verdict stays ``chat``. Never without
    an open flow."""
    return (
        classification.kind == "undo"
        and has_flow is True
        and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD
    )


def is_run_request(classification: IntentClassification, *, has_flow: bool | None) -> bool:
    """Whether the model read the message as an order to run the open flow now, sure enough to act on: the browser
    then asks the person whether it may run the flow and starts the run itself, and the verdict stays ``chat``. Never
    without an open flow. The on-device model is never given the rule, so the route reads no run from it."""
    return (
        classification.kind == "run"
        and has_flow is True
        and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD
    )


def is_mode_request(classification: IntentClassification, *, has_flow: bool | None) -> bool:
    """Whether the model read the message as an order to change only how the open flow runs, sure enough to act on
    and naming the mode: the browser then sets the flow's execution mode itself, and the verdict stays ``chat``.
    Never without an open flow."""
    return (
        classification.kind == "mode"
        and classification.execution_mode is not None
        and has_flow is True
        and classification.confidence >= PROMOTION_CONFIDENCE_THRESHOLD
    )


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
    "COLD_START_TIMEOUT_SECONDS",
    "ClassifiedKind",
    "ExecutionMode",
    "HISTORY_CHARS",
    "HISTORY_TURN_CHARS",
    "LOCAL_HISTORY_CHARS",
    "DEFAULT_MAX_TOKENS",
    "DEFAULT_TIMEOUT_SECONDS",
    "IntentClassification",
    "NODE_CONFIDENCE_THRESHOLD",
    "ON_DEVICE_TIMEOUT_SECONDS",
    "PROMOTION_CONFIDENCE_THRESHOLD",
    "RouteVerdict",
    "SURFACE",
    "classify_intent",
    "is_catalog_question",
    "is_dashboard_question",
    "is_data_question",
    "is_mode_request",
    "is_node_request",
    "is_run_request",
    "is_undo_request",
    "message_preview",
    "now_ms",
    "page_line",
    "system_prompt",
    "time_limit",
    "verdict_for",
]
