"""A flow's description as text: what may be stored, and the one-line summary read from it.

The description is one Markdown text and its first paragraph is the summary the catalog's lists, its filter and the
AI use. Import-free of the rest of core, so the catalog's schemas and ``ai/`` share it.
"""

import re
from functools import lru_cache

MAX_DESCRIPTION_LENGTH = 10_000
DESCRIPTION_TOO_LONG = f"A flow description can hold at most {MAX_DESCRIPTION_LENGTH:,} characters."

_BLOCK_BREAK = re.compile(r"\n[ \t]*\n")
_ATX_HEADING = re.compile(r"^ {0,3}#{1,6}(?:[ \t]+|$)")
_SETEXT_RULE = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
_RULE = re.compile(r"^ {0,3}(?:(?:\*[ \t]*){3,}|(?:-[ \t]*){3,}|(?:_[ \t]*){3,})$")
_FENCE = re.compile(r"^ {0,3}(?:`{3,}|~{3,})[^`\n]*$")
_LINE_MARK = re.compile(r"^[ \t]*(?:>[ \t]?|[*+-][ \t]+)+")
_CODE = re.compile(r"(`{1,3})(?!`)(.{1,500}?)(?<!`)\1(?!`)")
_LINK = re.compile(r"!?\[([^\[\]]*)\](?:\((?:[^()\s]|\([^()\s]*\)){0,2000}(?: \"[^\"]{0,500}\")?\)|\[[^\[\]]*\])")
_AUTOLINK = re.compile(r"<((?:https?://|mailto:)[^<>\s]+)>")
_STARS = re.compile(r"(\*{1,3})(?=[^\s*])(.{1,500}?)(?<=[^\s*])\1")
_UNDERSCORES = re.compile(r"(?<!\w)(_{1,3})(?=[^\s_])(.{1,500}?)(?<=[^\s_])\1(?!\w)")
_ESCAPED = re.compile(r"\\([\\`*_{}\[\]()#+\-.!>])")


def clean_flow_description(text: str) -> str:
    """``text`` as a description is stored: without the space around it or characters no file or database takes.

    Raises:
        ValueError: with one sentence, when it is longer than ``MAX_DESCRIPTION_LENGTH``.
    """
    text = text.replace("\x00", "").replace("\x85", "\n").encode("utf-8", "ignore").decode("utf-8").strip()
    if len(text) > MAX_DESCRIPTION_LENGTH:
        raise ValueError(DESCRIPTION_TOO_LONG)
    return text


def _unmarked(text: str) -> str:
    text = _AUTOLINK.sub(r"\1", _LINK.sub(r"\1", text))
    for marks in (_STARS, _UNDERSCORES):
        for _ in range(3):
            text = marks.sub(r"\2", text)
    return text


def _plain(text: str) -> str:
    """``text`` on one line without Markdown's marks. A star or underscore that marks nothing stays, as in
    ``2 * 3`` and ``order_id``, and so do an escaped character and everything inside a code span."""
    text = " ".join(" ".join(_LINE_MARK.sub("", line) for line in text.split("\n")).split())
    spans: list[str] = []

    def _keep(match: re.Match) -> str:
        spans.append(match[match.lastindex].strip())
        return f"\x00{len(spans) - 1}\x00"

    text = _unmarked(_ESCAPED.sub(_keep, _CODE.sub(_keep, text.replace("\x00", ""))))
    return " ".join(re.sub(r"\x00(\d+)\x00", lambda m: spans[int(m[1])], text).split())


def _without_closing_marks(heading: str) -> str:
    """A heading's text without the hashes that may close it, as in ``Title ##``."""
    text = heading.rstrip(" \t")
    title = text.rstrip("#")
    return title if title[-1:] in (" ", "\t") else heading


def _split_block(block: str) -> tuple[list[str], str]:
    """The headings of one block, and its other text; a heading may be followed by text without a blank line."""
    headings: list[str] = []
    body: list[str] = []
    for line in block.split("\n"):
        if _SETEXT_RULE.match(line) and body:
            headings.append(" ".join(body))
            body = []
        elif _ATX_HEADING.match(line):
            if body:
                break
            headings.append(_without_closing_marks(_ATX_HEADING.sub("", line)))
        elif not (_RULE.match(line) or _FENCE.match(line)):
            body.append(line)
    return headings, "\n".join(body)


@lru_cache(maxsize=1024)
def _first_paragraph(description: str) -> tuple[str, str] | None:
    """The part of a description its summary comes from, as written and as plain text."""
    text = description[:MAX_DESCRIPTION_LENGTH].replace("\r\n", "\n").replace("\r", "\n")
    first_heading = None
    for block in _BLOCK_BREAK.split(text):
        headings, body = _split_block(block)
        if summary := _plain(body):
            return body, summary
        first_heading = first_heading or next(((h, plain) for h in headings if (plain := _plain(h))), None)
    return first_heading


def flow_summary(description: str | None) -> str | None:
    """The one-line summary of a description: its first paragraph as plain text, ``None`` for an empty one.

    The first block holding more than a heading is taken; a text of headings alone gives its first heading.
    """
    found = _first_paragraph(description) if description else None
    return found[1] if found else None


def summary_source(description: str | None) -> str:
    """The text :func:`flow_summary` reads, with its Markdown marks: a name such as ``__salary__`` is whole here."""
    found = _first_paragraph(description) if description else None
    return found[0] if found else ""
