"""What a server's extension says about the open project: ``GET /project/note``.

The hook is ``project_note(user_id, project)`` (``shared/server_extension.py``). It is told the project's name, the
checked-out branch and the remote's address without the credentials an address can hold, and answers one line with at
most one link. The line is an extra on the project panel, so an extension that fails, or whose answer is no
``ProjectNote``, is logged and nothing is said.
"""

from __future__ import annotations

import logging
from typing import Annotated

from pydantic import BaseModel, HttpUrl, StringConstraints, ValidationError

from flowfile_core.project import git_ops
from flowfile_core.project.models import ActiveProject
from shared import server_extension

logger = logging.getLogger(__name__)

HOOK = "project_note"


class NoteLink(BaseModel):
    """``url`` is an http or https address: the panel makes it a link as it is."""

    label: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]
    url: HttpUrl


class ProjectNote(BaseModel):
    note: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
    link: NoteLink | None = None


def available() -> bool:
    """Whether this server has an extension that says anything about a project."""
    return server_extension.defines(HOOK)


def for_project(user_id: int, project: ActiveProject) -> ProjectNote | None:
    """The extension's note on ``project``, ``None`` when it says nothing, fails or answers something else."""
    if not available():
        return None
    remote = git_ops.remote_url(project.root)
    told = {
        "name": project.name,
        "branch": git_ops.current_branch(project.root),
        "remote": git_ops.without_credentials(remote) if remote else None,
    }
    try:
        answered = server_extension.call(HOOK, user_id, told)
    except Exception:
        logger.warning("The server extension's %s failed; it is left out", HOOK, exc_info=True)
        return None
    if answered is None:
        return None
    try:
        return ProjectNote.model_validate(answered)
    except ValidationError as exc:
        wrong = ", ".join(sorted({".".join(map(str, error["loc"])) or "the answer" for error in exc.errors()}))
        logger.warning("The server extension's %s answered no note (%s); it is left out", HOOK, wrong)
        return None
