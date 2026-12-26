"""How a flow's log is written to its file, and read back from it for the screen.

The file is plain text, so ``tail`` on it stays useful. A record starts with ``<time> - <level> - `` and, when it is
about one node, ``Node ID: <id> - ``. Every further line of the same record is indented by ``CONTINUATION``, so text
a record quotes (a traceback, a plan, what user code printed) can never read as a record of its own.

``read_log_line`` is the only parser: the log stream sends what it answers, and the renderer parses no text.
"""

import logging
import re
from typing import Literal, get_args

from pydantic import BaseModel

CONTINUATION = "    "
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
RunEvent = Literal["run_started", "run_finished", "run_failed", "run_cancelled"]

RUN_MESSAGES: dict[RunEvent, str] = {
    "run_started": "Run started",
    "run_finished": "Run finished",
    "run_failed": "Run failed",
    "run_cancelled": "Run cancelled",
}

# An older worker marks its node inside the message, as "Node Id: <id> - ".
_RECORD = re.compile(
    rf"(?P<time>\d{{4}}-\d\d-\d\d \d\d:\d\d:\d\d,\d{{3}}) - (?P<level>{'|'.join(get_args(LogLevel))}) - "
    r"(?:Node I[Dd]: (?P<node_id>-?\d+) - )?(?P<message>.*)",
    re.DOTALL,
)


class FlowLogLine(BaseModel):
    """One line of a flow's log, as ``GET /logs/{flow_id}`` sends it."""

    message: str
    time: str | None = None
    """The server's own clock, ``YYYY-MM-DD HH:MM:SS.mmm``."""
    level: LogLevel | None = None
    node_id: int | None = None
    """The node the record is about; None for one about the flow."""
    node_type: str | None = None
    continuation: bool = False
    """A further line of the record above it, which carries that record's time, level and node."""
    event: RunEvent | None = None
    """Set on the records that open and close a run."""


class FlowLogFormatter(logging.Formatter):
    """Writes a record as the module's docstring says."""

    def __init__(self) -> None:
        super().__init__("%(asctime)s - %(levelname)s - %(message)s")

    def format(self, record: logging.LogRecord) -> str:
        # A lone "\r" (a progress bar) ends a line for whoever reads the file, so it must be indented as one.
        text = super().format(record).replace("\r\n", "\n").replace("\r", "\n")
        return text.rstrip("\n").replace("\n", f"\n{CONTINUATION}")


def node_marker(node_id: int | str) -> str:
    """What a record about ``node_id`` starts with."""
    return f"Node ID: {node_id} - "


def read_log_line(line: str) -> FlowLogLine:
    """One line of the file, its line ending already dropped."""
    record = _RECORD.fullmatch(line)
    if record is None:
        return FlowLogLine(message=line.removeprefix(CONTINUATION), continuation=True)
    node_id = int(record["node_id"]) if record["node_id"] is not None else None
    if node_id is not None and node_id < 0:
        node_id = None
    message = record["message"]
    return FlowLogLine(
        message=message,
        time=record["time"].replace(",", "."),
        level=record["level"],
        node_id=node_id,
        event=None if node_id is not None else _run_event(message),
    )


def _run_event(message: str) -> RunEvent | None:
    return next((event for event, start in RUN_MESSAGES.items() if message.startswith(start)), None)


def format_elapsed(seconds: float) -> str:
    """``12 ms``, ``4.2 s`` or ``1 min 5 s``, as the Results tab writes a duration."""
    if round(seconds * 1000) < 1000:
        return f"{round(seconds * 1000)} ms"
    if round(seconds, 1) < 60:
        return f"{seconds:.1f}".removesuffix(".0") + " s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes} min {rest} s" if rest else f"{minutes} min"


def count(number: int, noun: str) -> str:
    """``1 node``, ``1,204 rows``."""
    return f"{number:,} {noun}{'' if number == 1 else 's'}"
