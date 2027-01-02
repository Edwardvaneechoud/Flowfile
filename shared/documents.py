"""The one reader of a YAML or JSON file that somebody else may have written: a flow, a file of a project, a template.

Two files are small and still too much. One nested tens of thousands deep ends the process inside PyYAML's C loader,
which calls itself for each level and leaves no error to catch. And YAML may name a part of itself again (``&a``,
``*a``), so a few hundred characters can stand for more than memory holds: loading them is cheap, and the first
validation, comparison or write goes through every repeat. Both are refused here before a value is built, as an
:class:`UnreadableDocument`, which is a ``yaml.YAMLError`` and a ``ValueError``: whatever refuses a malformed file
refuses these too. JSON names nothing twice, so only its depth is looked at.

Import-pure: stdlib and PyYAML only (``flowfile-merge`` runs once per file git merges).
"""

from __future__ import annotations

import json
import re
from typing import Any

import yaml

DEEPEST = 200  # levels; no file Flowfile writes comes near it
REPEATS = 10  # how many times its own length a text that repeats parts may stand for, over FREE
FREE = 1_000_000

_NAMED, _NAMED_AGAIN = re.compile(r"&\S"), re.compile(r"\*\S")
_BEFORE_A_VALUE = "\n\r\x85\u2028\u2029\ufeff-?:[{,"  # YAML reads ``*name`` as a repeat only after one of these
_FLATTER = "Write it flatter, or take an earlier version of it."
_WRITTEN_OUT = "Write those parts out, or take an earlier version of it."


class UnreadableDocument(yaml.YAMLError, ValueError):
    """A text that is not read because of what it stands for. ``problem`` is what is wrong with it and what to do."""

    def __init__(self, problem: str, where: str | None = None):
        super().__init__(f"{where} cannot be read: {problem}" if where else problem)
        self.problem = problem


def _too_deep() -> UnreadableDocument:
    return UnreadableDocument(f"it nests values more than {DEEPEST} levels deep. {_FLATTER}")


def _too_much() -> UnreadableDocument:
    return UnreadableDocument(
        f"it repeats parts of itself (&name and *name) until it stands for far more than it holds. {_WRITTEN_OUT}"
    )


class DocumentLoader(getattr(yaml, "CSafeLoader", yaml.SafeLoader)):
    """PyYAML's safe loader, the C one where it is built, that raises :class:`UnreadableDocument`."""

    def __init__(self, stream):
        text = stream.read() if hasattr(stream, "read") else stream
        try:
            super().__init__(text)
        except UnicodeEncodeError as e:
            raise yaml.YAMLError(f"it holds half a character at position {e.start}") from None
        self._text = text
        self._level = 0

    def descend_resolver(self, current_node, current_index):
        """Called before each value is read, one level inside its parent."""
        self._level += 1
        if self._level > DEEPEST:
            raise _too_deep()
        super().descend_resolver(current_node, current_index)

    def ascend_resolver(self):
        super().ascend_resolver()
        self._level -= 1

    def construct_document(self, node):
        if _may_repeat(self._text):
            _refuse_repeats(node, FREE + REPEATS * len(self._text))
        return super().construct_document(node)


def load_yaml(text: str, where: str | None = None) -> Any:
    """``text`` as plain data. ``where`` names the file in the refusal ("The flow file a.yaml"); any other problem is
    PyYAML's own ``yaml.YAMLError``."""
    try:
        return yaml.load(text, Loader=DocumentLoader)
    except UnreadableDocument as e:
        raise UnreadableDocument(e.problem, where) from None


def load_json(text: str, where: str | None = None) -> Any:
    """``text`` as plain data. Python's reader gives up on a deep text with a ``RecursionError``, or from 3.14 on reads
    it for whatever walks the value next to fall over; here it is an :class:`UnreadableDocument`."""
    try:
        data = json.loads(text)
        level = [data] if isinstance(data, dict | list) else []
        for _ in range(DEEPEST + 1):
            if not level:
                return data
            level = [
                part
                for parent in level
                for part in (parent.values() if isinstance(parent, dict) else parent)
                if isinstance(part, dict | list)
            ]
    except RecursionError:
        pass
    raise UnreadableDocument(_too_deep().problem, where)


def _may_repeat(text: str | bytes) -> bool:
    """Whether ``text`` can name a part of itself again; False spares most texts the walk over their nodes."""
    if not isinstance(text, str):
        return True
    named = _NAMED.search(text)
    if named is None:
        return False
    for again in _NAMED_AGAIN.finditer(text, named.end()):
        before = again.start() - 1
        while text[before] in " \t":
            before -= 1
        if text[before] in _BEFORE_A_VALUE:
            return True
    return False


def _refuse_repeats(root: yaml.Node, most: int) -> None:
    """Refuse ``root`` when, with every repeat written out, it is more than ``most`` (each value counts one and its
    characters) or deeper than ``DEEPEST``, which a chain of names reaches in a flat text. No part is walked twice, and
    one that holds itself is more than any."""
    counted: dict[int, tuple[int, int] | None] = {}  # each part's weight and its levels, None while it is counted
    waiting = [root]
    while waiting:
        node = waiting[-1]
        key = id(node)
        if counted.get(key) is not None:  # named again beside itself, and counted since
            waiting.pop()
            continue
        if isinstance(node, yaml.ScalarNode):
            counted[key] = (1 + len(node.value), 1)
            waiting.pop()
            continue
        parts = [part for pair in node.value for part in pair] if isinstance(node, yaml.MappingNode) else node.value
        if key not in counted:
            counted[key] = None
            for part in parts:
                if id(part) not in counted:
                    waiting.append(part)
                elif counted[id(part)] is None:
                    raise _too_much()
            continue
        inside = [counted[id(part)] for part in parts]
        weight = 1 + sum(weight for weight, _ in inside)
        levels = 1 + max((levels for _, levels in inside), default=0)
        if levels > DEEPEST:
            raise _too_deep()
        if weight > most:
            raise _too_much()
        counted[key] = (weight, levels)
        waiting.pop()
    if counted[id(root)][0] > most:
        raise _too_much()
