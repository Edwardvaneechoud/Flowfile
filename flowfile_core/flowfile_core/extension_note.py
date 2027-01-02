"""What a server's extension says in words on a page: a hook answers a note, core checks its shape.

A note is an extra on the page it stands on, so an extension that fails, or whose answer is not the shape asked for,
is logged and nothing is said. ``project/note.py`` and ``ai/policy.py`` each name their hook and their shape.
"""

from __future__ import annotations

import logging
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, HttpUrl, StringConstraints, ValidationError

from shared import server_extension

logger = logging.getLogger(__name__)

NoteText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
Note = TypeVar("Note", bound=BaseModel)


class NoteLink(BaseModel):
    """``url`` is an http or https address: the page makes it a link as it is."""

    label: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]
    url: HttpUrl


def ask(hook: str, shape: type[Note], *args: Any) -> Note | None:
    """What the extension's ``hook`` answers as a ``shape``; ``None`` when it says nothing, fails or answers
    something else."""
    try:
        answered = server_extension.call(hook, *args)
    except Exception:
        logger.warning("The server extension's %s failed; it is left out", hook, exc_info=True)
        return None
    if answered is None:
        return None
    try:
        return shape.model_validate(answered)
    except ValidationError as exc:
        wrong = ", ".join(sorted({".".join(map(str, error["loc"])) or "the answer" for error in exc.errors()}))
        logger.warning("The server extension's %s answered no note (%s); it is left out", hook, wrong)
        return None
