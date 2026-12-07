"""Lightweight path helpers shared across Flowfile services.

Dependency-free on purpose: imported by hot core/worker schema modules.
"""

from __future__ import annotations

import contextlib
import errno
import glob
import gzip
import io
import itertools
import os
import re
import shutil
import stat
import uuid
from collections.abc import Collection, Iterator
from pathlib import PureWindowsPath


class DirectoryScanUnsupportedError(ValueError):
    """Raised when directory/glob scanning is requested for a file type that cannot support it."""


class NoFilesMatchedError(FileNotFoundError):
    """Raised when a directory/glob pattern expands to zero files."""


class CloudPathNotSupportedError(ValueError):
    """Raised when a local file reader is handed an object-storage URI such as ``s3://bucket/key``."""


DIRECTORY_SCAN_FILE_TYPES = frozenset({"csv", "parquet", "ipc"})

_UTF8_ENCODINGS = frozenset({"UTF-8", "UTF8", "UTF8-LOSSY", "UTF-8-LOSSY"})

# Duplicated from flowfile_core.flowfile.parameter_resolver._PARAM_PATTERN; shared cannot import core.
_PARAM_PATTERN = re.compile(r"\$\{[a-zA-Z_][a-zA-Z0-9_]*\}")

_DEFAULT_SCAN_EXTENSIONS = {
    "csv": "csv",
    "parquet": "parquet",
    "ipc": "arrow",
    "excel": "xlsx",
    "json": "json",
    "ndjson": "ndjson",
    "avro": "avro",
    "ipc_stream": "arrows",
    "yxdb": "yxdb",
}


def contained_path(base: str | os.PathLike, candidate: str | os.PathLike) -> str | None:
    """``candidate`` resolved, when it is ``base`` or a path under it; ``None`` otherwise.

    Both sides are realpath'd, so a symlink escaping ``base`` is refused. The prefix ends in a separator, so
    ``/data/userX`` is not under ``/data/user``. A relative ``candidate`` resolves against the working directory, so
    join it onto ``base`` first. CodeQL's ``py/path-injection`` query treats this realpath-then-``startswith`` shape
    as a barrier, so callers return this value, not their input. ``base`` must be a trusted root, never built from a
    request.
    """
    base_real = os.path.realpath(base)
    candidate_real = os.path.realpath(candidate)
    if candidate_real == base_real:
        return base_real
    prefix = base_real if base_real.endswith(os.sep) else base_real + os.sep
    if candidate_real.startswith(prefix):
        return candidate_real
    return None


_DIR_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
_BY_DESCRIPTOR = hasattr(os, "O_NOFOLLOW") and {os.open, os.rename, os.stat, os.link, os.mkdir, os.unlink} <= set(
    os.supports_dir_fd
)


def below(base: str | os.PathLike, *names: str | os.PathLike) -> str:
    """*base* joined with *names* and normalised, never resolved; ValueError unless that lies strictly below *base*.

    How a path is built from a name a request gave (a kernel id, a flow id, a file name): normalised and then
    checked against its folder, the form a static analysis reads as checked too. A link on the way is another check.
    """
    root = os.path.normpath(os.fspath(base))
    path = os.path.normpath(os.path.join(root, *names))
    if not path.startswith(root.rstrip(os.sep) + os.sep):
        raise ValueError(f"{path} is not below {root}")
    return path


def _inner_parts(root: str | os.PathLike, path: str | os.PathLike) -> list[str]:
    """The names leading from *root* to *path*, refused (ValueError) unless *path* is spelled below it without a
    ``..``."""
    spelled = os.fspath(path).replace(os.altsep or os.sep, os.sep).split(os.sep)
    if ".." in spelled:
        raise ValueError(f"{os.fspath(path)} is not a path inside {os.fspath(root)}")
    base = os.path.normpath(os.fspath(root)).rstrip(os.sep)
    return below(base, os.fspath(path))[len(base) + 1 :].split(os.sep)


def _open_folder(name: str | os.PathLike, dir_fd: int | None = None) -> int:
    try:
        return os.open(name, _DIR_FLAGS, dir_fd=dir_fd)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise ValueError(f"{os.fspath(name)} is not a folder of its own") from exc


@contextlib.contextmanager
def _folder(root: str | os.PathLike, parts: list[str], *, create: bool = False) -> Iterator[int]:
    """A descriptor of the folder *parts* name below *root*, each opened by name in the one before it without
    following a link (and made first, with *create*)."""
    fd = _open_folder(root)
    try:
        for part in parts:
            if create:
                with contextlib.suppress(FileExistsError):
                    os.mkdir(part, dir_fd=fd)
            inner = _open_folder(part, dir_fd=fd)
            os.close(fd)
            fd = inner
        yield fd
    finally:
        os.close(fd)


def _copy_out(fd: int, name: str, dest: str | os.PathLike) -> None:
    try:
        source = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0), dir_fd=fd)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise ValueError(f"{name} is not a regular file") from exc
    with open(source, "rb") as src:
        if not stat.S_ISREG(os.fstat(src.fileno()).st_mode):
            raise ValueError(f"{name} is not a regular file")
        with open(dest, "wb") as out:
            shutil.copyfileobj(src, out)


def _plain_folder(root: str | os.PathLike, parts: list[str], *, create: bool = False) -> str:
    """Where ``dir_fd`` is missing (Windows): the folder *parts* name below *root*, refused when *root* or a folder
    on the way is a link (each made first, with *create*). Checked and then used by path, so best effort."""
    current = os.fspath(root)
    for part in ["", *parts]:
        current = os.path.join(current, part) if part else current
        if os.path.islink(current):
            raise ValueError(f"{current} is not a folder of its own")
        if create:
            os.makedirs(current, exist_ok=True)
    return current


def take_from_folder(
    root: str | os.PathLike, path: str | os.PathLike, dest: str | os.PathLike, *, link: bool = False
) -> bool:
    """Take the regular file at *path*, below a folder *root* someone else writes (a kernel), to *dest*.

    Moved, or with *link* hard-linked and left where it is (copied where a link is not allowed), so the path core
    then reads at *dest* can no longer be pointed at another file; a hard link still shares its bytes with the
    writer, who can rewrite its own file. Every folder from *root* to the file is opened by name without following
    a link, so a link the writer made, to a file or to a folder, never hands core another file. False when no file
    is there; ValueError when *path* is not spelled below *root*, passes through a link or is not a regular file.
    *dest*'s folder must exist.
    """
    parts = _inner_parts(root, path)
    try:
        if _BY_DESCRIPTOR:
            with _folder(root, parts[:-1]) as fd:
                try:
                    if link:
                        os.link(parts[-1], dest, src_dir_fd=fd, follow_symlinks=False)
                    else:
                        os.replace(parts[-1], dest, src_dir_fd=fd)
                except OSError as exc:
                    if exc.errno not in (errno.EPERM, errno.EACCES, errno.EXDEV):
                        raise
                    _copy_out(fd, parts[-1], dest)
                    if not link:
                        os.unlink(parts[-1], dir_fd=fd)
        else:
            found = os.path.join(_plain_folder(root, parts[:-1]), parts[-1])
            if os.path.islink(found) or (link and os.path.isdir(found)):
                raise ValueError(f"{os.fspath(path)} is not a regular file")
            if link:
                shutil.copyfile(found, dest)
            else:
                shutil.move(found, dest)
    except FileNotFoundError:
        return False
    taken = os.lstat(dest).st_mode
    if not stat.S_ISREG(taken):
        # What was moved is in core's folder now, a folder the writer made included.
        shutil.rmtree(dest, ignore_errors=True) if stat.S_ISDIR(taken) else os.unlink(dest)
        raise ValueError(f"{os.fspath(path)} is not a regular file")
    return True


def put_in_folder(
    root: str | os.PathLike,
    path: str | os.PathLike,
    source: str | os.PathLike,
    *,
    copy: bool = False,
    reuse: bool = False,
) -> None:
    """Put the file *source* at *path*, below a folder *root* someone else writes (a kernel).

    Moved, or with *copy* copied through a temporary file beside *path*; with *reuse* a regular file of
    *source*'s size already at *path* is kept. The folders on the way are made and opened by name without
    following a link, so a link the writer made never leads core to write anywhere else. ValueError when *path*
    is not spelled below *root* or passes through a link.
    """
    parts = _inner_parts(root, path)
    name = parts[-1]
    if not _BY_DESCRIPTOR:
        target = os.path.join(_plain_folder(root, parts[:-1], create=True), name)
        kept = reuse and os.path.isfile(target) and not os.path.islink(target)
        if kept and os.path.getsize(target) == os.path.getsize(source):
            return
        temporary = f"{target}.{uuid.uuid4().hex}"
        (shutil.copyfile if copy else shutil.move)(source, temporary)
        os.replace(temporary, target)
        return
    os.makedirs(root, exist_ok=True)
    with _folder(root, parts[:-1], create=True) as fd:
        if reuse:
            with contextlib.suppress(FileNotFoundError):
                held = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISREG(held.st_mode) and held.st_size == os.stat(source).st_size:
                    return
        if not copy:
            try:
                os.replace(source, name, dst_dir_fd=fd)
                return
            except OSError as exc:
                if exc.errno != errno.EXDEV:
                    raise
        temporary = f".{name}.{uuid.uuid4().hex}"
        out = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644, dir_fd=fd)
        try:
            with open(source, "rb") as src, open(out, "wb") as dst:
                shutil.copyfileobj(src, dst)
            os.replace(temporary, name, src_dir_fd=fd, dst_dir_fd=fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(temporary, dir_fd=fd)
            raise
    if not copy:
        os.unlink(source)


_MIRROR_TEMPORARY = ".ffmirror-"
_LINK_REFUSED = frozenset(
    {errno.EXDEV, errno.EPERM, errno.EACCES, errno.EMLINK, errno.EOPNOTSUPP, getattr(errno, "ENOTSUP", errno.EPERM)}
)
_LINK_KWARGS = {"follow_symlinks": False} if hasattr(os, "link") and os.link in os.supports_follow_symlinks else {}


def mirror_folder(
    source: str | os.PathLike,
    dest: str | os.PathLike,
    *,
    leave_out: Collection[str] = (),
    only: Collection[str] | None = None,
) -> None:
    """Make *dest*, a folder only core writes, hold the regular files of *source*, a file or a folder tree.

    Each file is a hard link to the source's or, where the link is refused (another filesystem, one without links,
    too many links, no ``os.link``), a copy keeping its mtime. A file already there with the source's inode, or a
    copy with its size and mtime, is kept; anything else is linked or copied to a temporary name beside it and moved
    into place, so a reader never sees half a file. Nothing in *source* is followed: a link, to a file or a folder,
    and anything that is neither a regular file nor a real folder is skipped. A mirrored entry is removed once its
    source holds nothing to mirror there, looked at again just before it goes, so a pass running beside this one
    keeps what it just mirrored; a source file gone during the walk (a vacuum) is skipped. Plain paths throughout,
    so it works where ``dir_fd`` is missing (Windows).

    *leave_out* names top-level entries of *source* that are not mirrored and stay in *dest* as they are. With
    *only*, exactly those regular files of the folder *source* (no subfolder) are mirrored and every other entry of
    *dest* is removed. A missing *source* removes *dest*. ValueError when *source* is a link, or neither a file nor
    a folder (a folder, with *only*).
    """
    source, dest = os.fspath(source), os.fspath(dest)
    held = _lstat_or_none(source)
    if held is None:
        _remove_entry(dest)
        return
    if stat.S_ISREG(held.st_mode) and only is None:
        os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)
        _mirror_file(source, dest)
        return
    if not stat.S_ISDIR(held.st_mode):
        raise ValueError(f"{source} is not a folder of its own")
    _mirror_entries(source, dest, frozenset(leave_out), None if only is None else frozenset(only))


def _lstat_or_none(path: str) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _remove_entry(path: str) -> None:
    """Remove the file, link or folder tree at *path*, if anything is there."""
    held = _lstat_or_none(path)
    if held is None:
        return
    if stat.S_ISDIR(held.st_mode):
        shutil.rmtree(path, ignore_errors=True)
        return
    with contextlib.suppress(FileNotFoundError):
        os.unlink(path)


def _scanned(folder: str) -> list[os.DirEntry]:
    try:
        with os.scandir(folder) as entries:
            return list(entries)
    except (FileNotFoundError, NotADirectoryError):
        return []


def _mirrorable(path: str) -> bool:
    held = _lstat_or_none(path)
    return held is not None and (stat.S_ISREG(held.st_mode) or stat.S_ISDIR(held.st_mode))


def _mirror_entries(source: str, dest: str, leave_out: frozenset[str], only: frozenset[str] | None) -> bool:
    """Mirror the real folder *source* into *dest* (``mirror_folder``); False when *source* was gone by then."""
    folder = _lstat_or_none(source)
    if folder is None or not stat.S_ISDIR(folder.st_mode):
        return False
    held = _lstat_or_none(dest)
    if held is not None and not stat.S_ISDIR(held.st_mode):
        os.unlink(dest)
    os.makedirs(dest, exist_ok=True)
    mirrored = set(leave_out)
    for entry in _scanned(source):
        if entry.name in leave_out or (only is not None and entry.name not in only):
            continue
        target = os.path.join(dest, entry.name)
        try:
            if entry.is_symlink():
                continue
            if only is None and entry.is_dir(follow_symlinks=False):
                if _mirror_entries(entry.path, target, frozenset(), None):
                    mirrored.add(entry.name)
            elif entry.is_file(follow_symlinks=False) and _mirror_file(entry.path, target):
                mirrored.add(entry.name)
        except (FileNotFoundError, NotADirectoryError):
            continue
    for name in os.listdir(dest):
        if name in mirrored or (only is None and _mirrorable(os.path.join(source, name))):
            continue
        _remove_entry(os.path.join(dest, name))
    return True


def _same_file(a: os.stat_result, b: os.stat_result) -> bool:
    return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)


def _link(source: str, temporary: str) -> bool:
    """Hard-link *source* to *temporary*; False when the filesystem refuses a link or the platform has none."""
    if not hasattr(os, "link"):
        return False
    try:
        os.link(source, temporary, **_LINK_KWARGS)
    except OSError as exc:
        if exc.errno in _LINK_REFUSED:
            return False
        raise
    return True


def _copy_regular(source: str, temporary: str) -> bool:
    """Copy the regular file *source* to the new file *temporary* with its mtime; False when it is no regular file."""
    binary = getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | binary)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            return False
        raise
    with open(fd, "rb") as src:
        held = os.fstat(src.fileno())
        if not stat.S_ISREG(held.st_mode):
            return False
        mode = stat.S_IMODE(held.st_mode) | stat.S_IWUSR
        with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | binary, mode), "wb") as out:
            shutil.copyfileobj(src, out)
    os.utime(temporary, ns=(held.st_atime_ns, held.st_mtime_ns))
    return True


def _mirror_file(source: str, target: str) -> bool:
    """Put the regular file *source* at *target* (``mirror_folder``); False when it is gone or no regular file."""
    held = _lstat_or_none(source)
    if held is None or not stat.S_ISREG(held.st_mode):
        return False
    present = _lstat_or_none(target)
    if present is not None and stat.S_ISREG(present.st_mode) and _same_file(present, held):
        return True
    temporary = os.path.join(os.path.dirname(target), f"{_MIRROR_TEMPORARY}{uuid.uuid4().hex}")
    try:
        if _link(source, temporary):
            if not _same_file(os.lstat(temporary), held):
                os.unlink(temporary)
                return False
        elif (
            present is not None
            and stat.S_ISREG(present.st_mode)
            and (present.st_size, present.st_mtime_ns) == (held.st_size, held.st_mtime_ns)
        ):
            return True
        elif not _copy_regular(source, temporary):
            return False
        if present is not None and stat.S_ISDIR(present.st_mode):
            shutil.rmtree(target, ignore_errors=True)
        os.replace(temporary, target)
    except FileNotFoundError:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        return False
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    return True


def file_name(path: str | os.PathLike) -> str:
    """The last component of ``path`` under either separator, so a Windows path named on Linux names its file."""
    return PureWindowsPath(path).name


def is_url(path: str | None) -> bool:
    """Return True if ``path`` is a remote HTTP(S) URL rather than a local filesystem path.

    Polars reads HTTP(S) sources natively (``scan_csv``/``read_csv``/``scan_parquet``),
    so callers use this to skip local-path resolution and ``os.path.getsize`` checks.
    """
    return isinstance(path, str) and path.startswith(("http://", "https://"))


# Two or more scheme characters, so a Windows drive such as ``C://`` is not taken for a URI.
_URI_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+://")
_COLLAPSED_URI_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:/(?!/)")

_CLOUD_READER_HINTS = {
    "parquet": "ff.scan_parquet_from_cloud_storage",
    "csv": "ff.scan_csv_from_cloud_storage",
    "ndjson": "ff.scan_json_from_cloud_storage",
    "json": "ff.scan_json_from_cloud_storage",
}


def is_cloud_path(path: str | os.PathLike | None) -> bool:
    """Return True if ``path`` is a URI a local file reader cannot read (any scheme but ``http(s)``).

    Matches every ``<scheme>://`` regardless of case (``s3://``, ``S3://``, ``gs://``, ``file://``, ...),
    and a ``pathlib`` path whose ``//`` was already collapsed (``Path("s3://b/k")`` is ``s3:/b/k``).
    """
    if isinstance(path, os.PathLike):
        text = os.fspath(path).replace("\\", "/")  # a WindowsPath renders s3:/b/k as s3:\\b\\k
        return bool(_COLLAPSED_URI_RE.match(text) or _URI_SCHEME_RE.match(text))
    return isinstance(path, str) and bool(_URI_SCHEME_RE.match(path)) and not is_url(path.lower())


def refuse_cloud_path(path: str | os.PathLike | None, file_type: str | None = None) -> None:
    """Raise ``CloudPathNotSupportedError`` when a local file reader is given a non-http(s) URI.

    Local path resolution would otherwise join ``s3://bucket/key`` onto the working directory and
    collapse the ``//``, so the read fails with a misleading "file not found" for a local path.
    """
    if not is_cloud_path(path):
        return
    reader = _CLOUD_READER_HINTS.get(file_type or "")
    if reader:
        hint = (
            f"Use {reader}(...) with a cloud storage connection in Python, "
            "or a Cloud Storage Reader node in the designer."
        )
    else:
        hint = f"No cloud storage reader supports {file_type or 'this'} files; copy the file to a local path first."
    raise CloudPathNotSupportedError(
        f"'{os.fspath(path)}' is not a local file path, so the local file reader cannot read it. {hint}"
    )


def is_glob_pattern(path: str) -> bool:
    """Return True if ``path`` contains glob metacharacters outside of ``${param}`` references.

    A parameter reference like ``${dir}`` carries a ``{``/``}`` pair but no glob meaning, and
    the substituted value decides globness later, so those spans are masked out first.
    """
    if not isinstance(path, str):
        return False
    masked = _PARAM_PATTERN.sub("\x00", path)
    return any(char in masked for char in ("*", "?", "["))


def is_utf8_encoding(encoding: str | None) -> bool:
    """True when ``encoding`` names the UTF-8 family (any casing), which polars scans natively.

    Everything else (UTF-16, latin-1, ...) routes to the worker's separate csv reader, so
    callers deciding local-vs-worker and directory-scan eligibility must agree on this test.
    """
    return encoding is not None and encoding.upper() in _UTF8_ENCODINGS


def is_gzip_path(path: str) -> bool:
    return isinstance(path, str) and path.lower().endswith(".gz")


def transcode_text_to_utf8(path: str, encoding: str, max_lines: int | None = None) -> io.BytesIO:
    """Read a text file in ``encoding`` (gunzipping a ``.gz`` first) and return it re-encoded as UTF-8.

    Polars decompresses gzip only on its native utf8 path; with any other ``encoding`` it decodes
    the raw compressed bytes and silently yields garbage, so a latin1 ``.csv.gz`` must be gunzipped
    and transcoded by hand before it reaches ``read_csv``. Whole-file, like polars' own non-utf8 path,
    unless ``max_lines`` asks for the file's first lines only.
    """
    opener = gzip.open if is_gzip_path(path) else open
    with opener(path, "rt", encoding=encoding, errors="replace", newline="") as fh:
        text = fh.read() if max_lines is None else "".join(itertools.islice(fh, max_lines))
        return io.BytesIO(text.encode("utf-8"))


def default_scan_extension(file_type: str) -> str:
    """Return the on-disk extension used when synthesising a glob for ``file_type``.

    Total over every supported file type (not just the directory-capable ones) so callers
    building a pattern before validation can never hit a KeyError.
    """
    return _DEFAULT_SCAN_EXTENSIONS.get(file_type, file_type)


def _case_insensitive_ext(ext: str) -> str:
    """Render ``ext`` as a glob matching any casing: fnmatch only folds case on Windows, and a
    scan must read the same files on every platform."""
    return "".join(f"[{char.lower()}{char.upper()}]" if char.isalpha() else glob.escape(char) for char in ext)


def ensure_glob_pattern(path: str, ext: str) -> str:
    """Turn a directory ``path`` into a recursive glob for ``ext``, leaving real patterns alone.

    What exists on disk is checked before the path is sniffed for glob metacharacters, so a real
    directory called ``[archive]`` is a directory rather than a character class. An explicit
    pattern is honoured verbatim, and a concrete existing file reads as itself (escaped, so a
    ``report[1].csv`` still expands to that one file) — a directory-mode node pointed at a
    single file works. Idempotent: every returned pattern round-trips through the glob branch.
    """
    if os.path.isfile(path):
        return glob.escape(path)
    if os.path.isdir(path):
        # glob.escape so metacharacters in the real directory name stay literal.
        return os.path.join(glob.escape(path), "**", f"*.{_case_insensitive_ext(ext)}")
    if is_glob_pattern(path):
        return path
    return os.path.join(path, "**", f"*.{_case_insensitive_ext(ext)}")


def expand_glob_pattern(pattern: str) -> list[str]:
    """Return the sorted list of existing files matching ``pattern`` (recursive, files only).

    This expansion is the single source of truth shared by the scan itself, the
    change-detection fingerprint, the zero-match check, and the schema probe — they must all
    agree on which files a node reads. Python's glob skips dotfiles by design, which keeps
    macOS AppleDouble junk (``._data.csv``) out of the result.
    """
    return sorted(p for p in glob.glob(pattern, recursive=True) if os.path.isfile(p))


def assert_directory_scan_supported(file_type: str, encoding: str | None = None, path: str | None = None) -> None:
    """Raise ``DirectoryScanUnsupportedError`` unless ``file_type`` can be scanned natively.

    Only formats polars can scan from a file list qualify. Non-UTF-8 CSV is excluded because it
    routes to the worker's separate reader, which directory mode must never reach. A remote URL
    is refused outright when ``path`` is supplied: there is no filesystem to expand a glob over.
    """
    if path is not None and is_url(path):
        raise DirectoryScanUnsupportedError("Directory scan mode is not supported for URLs.")
    if file_type not in DIRECTORY_SCAN_FILE_TYPES:
        supported = ", ".join(sorted(DIRECTORY_SCAN_FILE_TYPES))
        raise DirectoryScanUnsupportedError(
            f"Directory scanning is not supported for file type '{file_type}'. Supported types: {supported}."
        )
    if file_type == "csv" and encoding is not None and not is_utf8_encoding(encoding):
        raise DirectoryScanUnsupportedError(
            f"Directory scanning of csv files requires a UTF-8 encoding, got '{encoding}'."
        )
