"""What a server's extension says about the open project: ``GET /project/note``.

The hook is ``project_note(user_id, project)`` (``shared/server_extension.py``). It is told the project's name, the
checked-out branch and the remote's address without the credentials an address can hold, and answers one line with at
most one link. The line is an extra on the project panel, so an extension that fails, or whose answer is no
``ProjectNote``, is logged and nothing is said.
"""

from __future__ import annotations

from pydantic import BaseModel

from flowfile_core import extension_note
from flowfile_core.extension_note import NoteLink, NoteText
from flowfile_core.project import git_ops
from flowfile_core.project.models import ActiveProject
from shared import server_extension

HOOK = "project_note"


class ProjectNote(BaseModel):
    note: NoteText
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
    return extension_note.ask(HOOK, ProjectNote, user_id, told)
