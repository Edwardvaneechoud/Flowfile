"""Run Python that may crash its process, never end or fill the memory, in a child held to a time and a memory limit.

macOS does not enforce ``RLIMIT_AS``, so the parent watches the child's resident size and kills it over the limit.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass

import psutil


@dataclass
class Ended:
    """How the child ended: ``ok``, ``crashed (signal 11)``, ``exit 1``, ``over 500 MB`` or ``over 60 s``."""

    how: str
    out: str
    err: str


def run_bounded(args: list[str], *, megabytes: int, seconds: float, env: dict | None = None) -> Ended:
    """``python *args`` with ``env`` over this process's own environment."""
    with tempfile.TemporaryFile("w+", encoding="utf-8") as out, tempfile.TemporaryFile("w+", encoding="utf-8") as err:
        child = subprocess.Popen(
            [sys.executable, *args], stdout=out, stderr=err, env={**os.environ, "PYTHONUTF8": "1", **(env or {})}
        )
        how, until = None, time.monotonic() + seconds
        try:
            while child.poll() is None and how is None:
                if _resident_mb(child.pid) > megabytes:
                    how = f"over {megabytes} MB"
                elif time.monotonic() > until:
                    how = f"over {seconds:g} s"
                else:
                    time.sleep(0.01)
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()
        if how is None:
            code = child.returncode
            how = "ok" if code == 0 else f"crashed (signal {-code})" if code < 0 else f"exit {code}"
        out.seek(0)
        err.seek(0)
        return Ended(how, out.read(), err.read())


def _resident_mb(pid: int) -> float:
    try:
        return psutil.Process(pid).memory_info().rss / 1e6
    except psutil.Error:
        return 0.0
