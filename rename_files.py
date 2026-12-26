#!/usr/bin/env python3
"""
File Sanitizer v8 — race-hardened deterministic batch filename sanitizer.

Main guarantees:
- never intentionally overwrites an existing path;
- dry-run uses the same precomputed rename/backup plan as real execution;
- original filenames, rename targets, and backup paths are reserved together;
- broken symlinks count as occupied destinations;
- regular-file identity is captured during planning and checked again before rename;
- single-link POSIX source changes are checked even when mtime is restored;
- backups are copied from a verified open file descriptor and source mutation is detected;
- filename limits are enforced by characters, POSIX bytes, and Windows UTF-16 units;
- supports recursion, extension filters, backups, parallel execution, and Ctrl+C;
- Windows reserved names / trailing spaces and dots are handled portably;
- planning order is deterministic even if os.scandir() order is not;
- Linux and macOS use atomic no-replace renames when available;
- optional directory fsync can make completed renames more crash-durable.

Python: 3.9+
Optional: tqdm, colorama
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import logging
import os
import re
import signal
import stat
import sys
import threading
import time
import unicodedata
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator, Optional, Sequence

try:
    from tqdm import tqdm
except ImportError:  # pragma: no cover
    tqdm = None

try:
    from colorama import Fore, init as colorama_init

    colorama_init(autoreset=True)
except ImportError:  # pragma: no cover
    class _Dummy:
        RED = GREEN = YELLOW = CYAN = RESET = ""

    Fore = _Dummy()


LOGGER = logging.getLogger("file_sanitizer")
STOP_EVENT = threading.Event()

ILLEGAL_CHARS = frozenset('<>:"/\\|?*')

# Win32 device names are reserved even when followed by an extension.
WINDOWS_RESERVED = frozenset(
    {"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"}
    | {f"COM{i}" for i in range(1, 10)}
    | {f"LPT{i}" for i in range(1, 10)}
    | {"COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³"}
)


@dataclass(frozen=True)
class SanitizerConfig:
    replacement: str = "_"
    max_length: int = 255
    normalize_unicode: bool = True
    preserve_leading_dot: bool = False
    case_insensitive_collisions: bool = (os.name == "nt" or sys.platform == "darwin")


@dataclass(frozen=True)
class FileIdentity:
    device: int
    inode: int
    mode: int
    size: int
    mtime_ns: int
    ctime_ns: Optional[int] = None
    nlink: Optional[int] = None


@dataclass(frozen=True)
class RenamePlan:
    source: Path
    target: Path
    source_identity: FileIdentity
    backup_target: Optional[Path] = None
    parent_identity: Optional[tuple[int, int]] = None


@dataclass(frozen=True)
class RenameResult:
    source: Path
    target: Path
    renamed: bool
    backup_path: Optional[Path] = None
    error: Optional[str] = None


@dataclass
class Statistics:
    discovered: int = 0
    unchanged: int = 0
    planned: int = 0
    renamed: int = 0
    failed: int = 0
    cancelled: int = 0


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )


def validate_replacement(value: str) -> str:
    # Normalize the replacement itself. Otherwise a compatibility character
    # such as FULLWIDTH SOLIDUS could pass validation and later normalize into
    # an illegal character when names are processed elsewhere.
    normalized = unicodedata.normalize("NFKC", value)

    if len(normalized) > 32:
        raise argparse.ArgumentTypeError("replacement must be at most 32 characters")
    if any(ch in ILLEGAL_CHARS for ch in normalized):
        raise argparse.ArgumentTypeError(
            "replacement contains an illegal filename character"
        )
    if any(ord(ch) < 32 or ord(ch) == 127 or 0xD800 <= ord(ch) <= 0xDFFF
           for ch in normalized):
        raise argparse.ArgumentTypeError(
            "replacement must not contain control characters or surrogates"
        )
    if normalized in {".", ".."}:
        raise argparse.ArgumentTypeError("replacement cannot be '.' or '..'")
    return normalized


def normalize_extensions(values: Optional[Sequence[str]]) -> Optional[frozenset[str]]:
    if not values:
        return None

    result: set[str] = set()
    for value in values:
        for item in value.split(","):
            item = item.strip().casefold()
            if item.lstrip("."):
                result.add("." + item.lstrip("."))
    # An explicitly supplied but empty filter must not match every file.
    return frozenset(result)


def split_filename(name: str) -> tuple[str, str]:
    """Split a filename while treating '.env' as extensionless."""
    if name.startswith(".") and name.count(".") == 1:
        return name, ""
    return os.path.splitext(name)


def is_windows_reserved_stem(stem: str) -> bool:
    """Detect Win32 device names, even before multiple extensions.

    Windows treats names such as ``CON.txt.old`` and ``AUX .log`` as device
    names, not just the exact stem ``CON`` or ``AUX``.
    """
    normalized = unicodedata.normalize("NFKC", stem).upper()
    device_name = normalized.split(".", 1)[0].rstrip(" ")
    return device_name in WINDOWS_RESERVED


def path_lexists(path: Path) -> bool:
    """Check occupancy without hiding permission or other unexpected errors."""
    try:
        os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    return True


@lru_cache(maxsize=1024)
def directory_name_max_bytes(directory: str) -> Optional[int]:
    """
    Return the filesystem component-name byte limit on POSIX.

    On Windows, UTF-16 component limits are enforced in _fits_component(),
    so this POSIX-only byte limit does not apply.
    """
    if os.name == "nt":
        return None
    try:
        value = os.pathconf(directory, "PC_NAME_MAX")
        return int(value) if value > 0 else None
    except (OSError, ValueError):
        return 255


def filesystem_encoded_length(value: str) -> int:
    return len(os.fsencode(value))


def _fits_component(name: str, directory: Path, max_chars: int) -> bool:
    if len(name) > max_chars:
        return False
    # Enforce the Windows component limit on all platforms, since the
    # sanitizer produces portable names rather than merely local ones.
    if len(name.encode("utf-16-le", errors="surrogatepass")) // 2 > 255:
        return False
    if os.name == "nt":
        return True
    byte_limit = directory_name_max_bytes(os.fspath(directory))
    return byte_limit is None or filesystem_encoded_length(name) <= byte_limit


def fit_filename(
    stem: str,
    suffix: str,
    *,
    directory: Path,
    max_chars: int,
    extra: str = "",
    prefix: str = "",
) -> str:
    """
    Fit a filename component while preferentially preserving:
    prefix + stem + collision marker + suffix.

    On POSIX this also respects the filesystem's byte-based NAME_MAX limit,
    which matters for multibyte Unicode filenames.
    """
    if max_chars < 1:
        raise ValueError("maximum filename length must be positive")
    stem = stem or "x"

    def compose(part: str, extension: str) -> str:
        return f"{prefix}{part}{extra}{extension}"

    def fits(value: str) -> bool:
        return _fits_component(value, directory, max_chars)

    def longest_prefix(value: str, make) -> str:
        lo, hi = 1, len(value)
        best = ""
        while lo <= hi:
            mid = (lo + hi) // 2
            if fits(make(value[:mid])):
                best = value[:mid]
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    def fit(part: str) -> str:
        result = compose(part, suffix)
        if fits(result):
            return result
        shortened = longest_prefix(part, lambda value: compose(value, suffix))
        if shortened:
            return compose(shortened, suffix)

        # Keep the extension separator and rightmost extension characters,
        # and never silently truncate a collision or backup marker.
        first = part[:1]
        if not fits(compose(first, "")):
            first = "x"
        if not fits(compose(first, "")):
            raise ValueError("filename limit is too small for the required marker")
        if suffix:
            dot = "." if suffix.startswith(".") else ""
            tail = suffix[len(dot):]
            lo, hi = 1, len(tail)
            best = ""
            while lo <= hi:
                mid = (lo + hi) // 2
                candidate = dot + tail[-mid:]
                if fits(compose(first, candidate)):
                    best = candidate
                    lo = mid + 1
                else:
                    hi = mid - 1
            if best:
                return compose(first, best)
        return compose(first, "")

    result = fit(stem).rstrip(" .")
    # Truncation can turn a legal name into a device name, including when
    # adding a backup marker. Apply this check to ALL generated components.
    if is_windows_reserved_stem(result):
        result = fit("_" + stem).rstrip(" .")
    if not result or result in {".", ".."}:
        result = fit("x").rstrip(" .")
    if not result or not fits(result) or is_windows_reserved_stem(result):
        raise ValueError("cannot construct a portable filename within the limit")
    return result


def sanitize_filename(name: str, cfg: SanitizerConfig, directory: Path) -> str:
    leading_dot = cfg.preserve_leading_dot and name.startswith(".")
    working = name[1:] if leading_dot else name

    if cfg.normalize_unicode:
        working = unicodedata.normalize("NFKC", working)

    def translate(part: str) -> str:
        # Process whitespace and unsafe characters in one pass so characters
        # inserted by the replacement are never processed a second time.
        translated: list[str] = []
        in_whitespace = False
        for char in part:
            codepoint = ord(char)
            if (char in ILLEGAL_CHARS or codepoint < 32 or codepoint == 127
                    or 0xD800 <= codepoint <= 0xDFFF):
                translated.append(cfg.replacement)
                in_whitespace = False
            elif char.isspace():
                if not in_whitespace:
                    translated.append(cfg.replacement)
                in_whitespace = True
            else:
                translated.append(char)
                in_whitespace = False
        return "".join(translated)

    # Recognize existing literal replacement tokens before translating
    # their surroundings, including replacements containing whitespace.
    if cfg.replacement and any(ch.isspace() for ch in cfg.replacement):
        working = cfg.replacement.join(
            translate(part) for part in working.split(cfg.replacement)
        )
    else:
        working = translate(working)

    if cfg.replacement:
        working = re.sub(
            f"(?:{re.escape(cfg.replacement)})+",
            cfg.replacement,
            working,
        )
        # str.strip(value) treats value as a *set of characters*, not a
        # literal substring. That silently removed unrelated characters for
        # multi-character replacements such as "ab".
        while working.startswith(cfg.replacement):
            working = working[len(cfg.replacement):]
        while working.endswith(cfg.replacement):
            working = working[:-len(cfg.replacement)]

    # Portable Windows-compatible output.
    working = working.rstrip(" .")
    if not working:
        working = "unnamed"

    stem, suffix = split_filename(working)
    if is_windows_reserved_stem(stem):
        # Prefix the cleaned stem rather than the raw device spelling.
        stem = f"_{stem.rstrip(' .')}"

    return fit_filename(
        stem,
        suffix,
        directory=directory,
        max_chars=cfg.max_length,
        prefix="." if leading_dot else "",
    )


def collision_key(path: Path, case_insensitive: bool) -> str:
    value = os.path.abspath(os.fspath(path))
    # Case-insensitive macOS volumes also commonly fold canonically
    # equivalent Unicode spellings; reserve both spellings conservatively.
    return unicodedata.normalize("NFD", value).casefold() if case_insensitive else value


def identity_from_stat(st: os.stat_result) -> FileIdentity:
    return FileIdentity(
        device=st.st_dev,
        inode=st.st_ino,
        mode=st.st_mode,
        size=st.st_size,
        mtime_ns=st.st_mtime_ns,
        ctime_ns=st.st_ctime_ns,
        nlink=st.st_nlink,
    )


def capture_identity(path: Path) -> FileIdentity:
    return identity_from_stat(os.lstat(path))


def same_identity_value(actual: FileIdentity, expected: FileIdentity) -> bool:
    return (
        actual.device == expected.device
        and actual.inode == expected.inode
        and stat.S_IFMT(actual.mode) == stat.S_IFMT(expected.mode)
        # Windows pathname stat and descriptor fstat may report different
        # synthetic permission bits (e.g. executable extensions).
        and (os.name == "nt" or actual.mode == expected.mode)
        and actual.size == expected.size
        and actual.mtime_ns == expected.mtime_ns
    )


def same_source_identity_value(actual: FileIdentity, expected: FileIdentity) -> bool:
    """Compare a source before moving it, including POSIX change time.

    Do not use ctime after a rename or hard-link operation: those operations
    can legitimately change it. Other aliases of a multiply-linked inode
    may also be renamed by workers in the same batch.
    """
    return same_identity_value(actual, expected) and (
        os.name == "nt"
        or expected.nlink != 1
        or expected.ctime_ns is None
        or actual.ctime_ns == expected.ctime_ns
    )


def same_identity(
    path: Path, expected: FileIdentity, *, before_move: bool = False
) -> bool:
    try:
        actual = capture_identity(path)
    except OSError:
        return False
    compare = same_source_identity_value if before_move else same_identity_value
    return compare(actual, expected)


def directory_identity(path: Path) -> tuple[int, int]:
    st = path.stat()
    if not stat.S_ISDIR(st.st_mode):
        raise NotADirectoryError(os.fspath(path))
    return st.st_dev, st.st_ino


def verify_plan_parent(plan: RenamePlan) -> None:
    if (plan.parent_identity is not None
            and directory_identity(plan.source.parent) != plan.parent_identity):
        raise RuntimeError(f"source directory was replaced after planning: {plan.source.parent}")


def candidate_name(
    base_name: str,
    index: int,
    *,
    directory: Path,
    max_length: int,
) -> str:
    stem, suffix = split_filename(base_name)
    return fit_filename(
        stem,
        suffix,
        directory=directory,
        max_chars=max_length,
        extra=f"_{index}",
    )


def reserve_unique_path(
    source: Path,
    desired_name: str,
    *,
    reserved: set[str],
    cfg: SanitizerConfig,
    max_attempts: int,
) -> Path:
    directory = source.parent

    for index in range(max_attempts + 1):
        name = (
            desired_name
            if index == 0
            else candidate_name(
                desired_name,
                index,
                directory=directory,
                max_length=cfg.max_length,
            )
        )
        candidate = source.with_name(name)
        key = collision_key(candidate, cfg.case_insensitive_collisions)

        # An existing hard link to the source is still an occupied name.
        # Never exempt it from collision checking just because samefile() is
        # true: a no-overwrite rename would fail, or could be unsafe.
        if key in reserved:
            continue
        if path_lexists(candidate):
            reserved.add(key)
            continue

        reserved.add(key)
        return candidate

    raise FileExistsError(f"No free destination name for {source}")


def make_backup_basename(source: Path, cfg: SanitizerConfig) -> str:
    # Backups are newly-created names too, so sanitize them instead of carrying
    # unsafe POSIX-only characters (for example ':') into backup filenames.
    safe_name = sanitize_filename(source.name, cfg, source.parent)
    stem, suffix = split_filename(safe_name)
    # Keep the extension at the end: "report.bak.txt" remains recognizable by
    # extension-based tools.
    return fit_filename(
        stem,
        suffix,
        directory=source.parent,
        max_chars=cfg.max_length,
        extra=".bak",
    )


def iter_files(
    root: Path,
    *,
    recursive: bool,
    extensions: Optional[frozenset[str]],
    include_hidden: bool,
    follow_directory_symlinks: bool,
    stats: Optional[Statistics] = None,
) -> Iterator[Path]:
    stack = [root]
    visited_dirs: set[tuple[int, int] | str] = set()

    while stack and not STOP_EVENT.is_set():
        current = stack.pop()

        try:
            # Track directory identities even without following symlinks.
            # Windows junctions and some filesystem aliases can otherwise
            # produce cycles despite follow_symlinks=False.
            current_stat = current.stat() if follow_directory_symlinks else current.lstat()
            if not stat.S_ISDIR(current_stat.st_mode):
                raise NotADirectoryError(os.fspath(current))
            if (not follow_directory_symlinks and os.name == "nt"
                    and getattr(current_stat, "st_reparse_tag", None)
                    == getattr(stat, "IO_REPARSE_TAG_MOUNT_POINT", 0xA0000003)):
                continue
            # Some filesystems provide no useful inode number. In that case
            # track the resolved path rather than treating all directories
            # on the volume as the same object.
            directory_id = (
                (current_stat.st_dev, current_stat.st_ino)
                if current_stat.st_ino else os.path.normcase(os.fspath(current.resolve()))
            )
            if directory_id in visited_dirs:
                LOGGER.warning("%sSkipped directory cycle or alias: %s", Fore.YELLOW, current)
                continue
            visited_dirs.add(directory_id)

            with os.scandir(current) as scan:
                entries = sorted(scan, key=lambda entry: (entry.name.casefold(), entry.name))
                for entry in entries:
                    if STOP_EVENT.is_set():
                        return

                    if not include_hidden and entry.name.startswith("."):
                        continue

                    try:
                        if entry.is_dir(follow_symlinks=follow_directory_symlinks):
                            if recursive:
                                stack.append(Path(entry.path))
                            continue

                        st = entry.stat(follow_symlinks=False)
                    except OSError as exc:
                        if stats is not None:
                            stats.failed += 1
                        LOGGER.warning(
                            "%sSkipped: %s | %s",
                            Fore.YELLOW,
                            entry.path,
                            exc,
                        )
                        continue

                    # Explicitly skip symlinks and every non-regular object.
                    if not stat.S_ISREG(st.st_mode):
                        continue

                    if extensions is not None:
                        extension = Path(entry.name).suffix.casefold()
                        if extension not in extensions:
                            continue

                    yield Path(entry.path)

        except OSError as exc:
            if stats is not None:
                stats.failed += 1
            LOGGER.warning(
                "%sSkipped directory: %s | %s",
                Fore.YELLOW,
                current,
                exc,
            )


def build_plan(
    files: Iterable[Path],
    *,
    cfg: SanitizerConfig,
    max_attempts: int,
    backup: bool,
    stats: Statistics,
) -> list[RenamePlan]:
    file_list = list(files)
    # os.scandir() order is filesystem-dependent. Collision suffix assignment
    # must not depend on that order if dry-run and repeated executions are to be
    # deterministic.
    file_list.sort(
        key=lambda p: (
            collision_key(p, cfg.case_insensitive_collisions),
            os.fspath(p),
        )
    )
    stats.discovered = len(file_list)

    # Reserve every original source path, even unchanged files. This prevents
    # one rename from taking another file's current name.
    reserved = {
        collision_key(path, cfg.case_insensitive_collisions)
        for path in file_list
    }

    plans: list[RenamePlan] = []
    scanned_parents: set[Path] = set()
    unreadable_parents: set[Path] = set()
    parent_identities: dict[Path, tuple[int, int]] = {}

    for position, source in enumerate(file_list):
        if STOP_EVENT.is_set():
            stats.cancelled += len(file_list) - position
            break
        try:
            parent = source.parent
            parent_id = directory_identity(parent)
            if parent_identities.setdefault(parent, parent_id) != parent_id:
                raise RuntimeError(f"directory was replaced during planning: {parent}")
            identity = capture_identity(source)
        except (OSError, RuntimeError) as exc:
            stats.failed += 1
            LOGGER.error("%sCould not stat %s | %s", Fore.RED, source, exc)
            continue

        if not stat.S_ISREG(identity.mode):
            stats.failed += 1
            LOGGER.error("%sSource is no longer a regular file: %s", Fore.RED, source)
            continue

        try:
            desired_name = sanitize_filename(source.name, cfg, source.parent)
        except (OSError, ValueError) as exc:
            stats.failed += 1
            LOGGER.error("%sCould not sanitize %s | %s", Fore.RED, source, exc)
            continue
        if desired_name == source.name:
            stats.unchanged += 1
            continue

        # Reserve the rename target and optional backup as one transaction.
        # If allocating the backup fails, release the unused rename target
        # and continue with other files instead of aborting the whole batch.
        allocated: list[str] = []
        try:
            # Include directories, symlinks, hidden and filtered-out entries in
            # conservative case/Unicode-folded collision detection. lstat
            # alone cannot discover differently spelled paths on POSIX.
            parent = source.parent
            if cfg.case_insensitive_collisions and parent not in scanned_parents:
                scanned_parents.add(parent)
                try:
                    with os.scandir(parent) as entries:
                        reserved.update(
                            collision_key(parent / entry.name, True) for entry in entries
                        )
                except OSError:
                    unreadable_parents.add(parent)
                    raise
            if parent in unreadable_parents:
                raise OSError(f"cannot safely enumerate destination directory: {parent}")
            target = reserve_unique_path(
                source,
                desired_name,
                reserved=reserved,
                cfg=cfg,
                max_attempts=max_attempts,
            )
            allocated.append(collision_key(target, cfg.case_insensitive_collisions))

            backup_target: Optional[Path] = None
            if backup:
                backup_name = make_backup_basename(source, cfg)
                backup_target = reserve_unique_path(
                    source,
                    backup_name,
                    reserved=reserved,
                    cfg=cfg,
                    max_attempts=max_attempts,
                )
                allocated.append(collision_key(backup_target, cfg.case_insensitive_collisions))
        except (OSError, ValueError) as exc:
            reserved.difference_update(allocated)
            stats.failed += 1
            LOGGER.error("%sCould not plan %s | %s", Fore.RED, source, exc)
            continue

        plans.append(
            RenamePlan(
                source=source,
                target=target,
                source_identity=identity,
                backup_target=backup_target,
                parent_identity=parent_id,
            )
        )

    stats.planned = len(plans)
    return plans


def _verify_open_source(src: BinaryIO, expected: FileIdentity) -> None:
    actual = identity_from_stat(os.fstat(src.fileno()))
    if not stat.S_ISREG(actual.mode):
        raise RuntimeError("opened source is no longer a regular file")
    if not same_source_identity_value(actual, expected):
        raise RuntimeError("opened source does not match the file captured during planning")


def _same_file_object(path: Path, identity: FileIdentity) -> bool:
    """Check the inode, not mutable size/mtime, for safe cleanup."""
    try:
        current = capture_identity(path)
    except OSError:
        return False
    return (
        current.device == identity.device
        and current.inode == identity.inode
        and stat.S_IFMT(current.mode) == stat.S_IFMT(identity.mode)
    )


def _copy_backup_metadata(src: BinaryIO, dst: BinaryIO, source_stat: os.stat_result,
                          target: Path, created_identity: FileIdentity) -> None:
    """Best-effort metadata copy, using the already verified file descriptors."""
    src_fd, dst_fd = src.fileno(), dst.fileno()
    try:
        if os.utime in os.supports_fd:
            os.utime(dst_fd, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
        elif _same_file_object(target, created_identity):
            os.utime(target, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
    except (OSError, NotImplementedError):
        LOGGER.debug("Could not copy timestamps to %s", target, exc_info=True)

    # Linux extended attributes include ACLs. Copy before making the backup
    # read-only, matching the ordering used by shutil.copystat().
    if sys.platform.startswith("linux") and hasattr(os, "listxattr"):
        try:
            for name in os.listxattr(src_fd):
                # Linux file capabilities can grant privileges to an
                # executable independently of its permission bits.
                if name == "security.capability":
                    continue
                try:
                    os.setxattr(dst_fd, name, os.getxattr(src_fd, name))
                except OSError:
                    LOGGER.debug("Could not copy attribute %r to %s", name, target)
        except (OSError, NotImplementedError):
            LOGGER.debug("Could not list source attributes", exc_info=True)
    try:
        # A newly copied file can have different ownership. Never copy
        # set-user-ID/set-group-ID bits onto an executable backup.
        mode = stat.S_IMODE(source_stat.st_mode) & ~(stat.S_ISUID | stat.S_ISGID)
        if hasattr(os, "fchmod"):
            os.fchmod(dst_fd, mode)
        elif _same_file_object(target, created_identity):
            os.chmod(target, mode)
    except (OSError, NotImplementedError):
        LOGGER.debug("Could not copy permissions to %s", target, exc_info=True)


def copy_backup_exclusive(
    source: Path,
    target: Path,
    *,
    expected_identity: FileIdentity,
    fsync_backup: bool,
) -> Path:
    """Copy from a verified descriptor to a newly created, exclusive backup.

    Cleanup only removes a backup we actually created. In particular, an
    exclusive-open failure must NEVER unlink somebody else's existing file.
    """
    created_identity: Optional[FileIdentity] = None

    def open_source(path, flags):
        # O_NONBLOCK prevents hanging on a FIFO substituted for the source.
        return os.open(path, flags | getattr(os, "O_NOFOLLOW", 0)
                       | getattr(os, "O_NONBLOCK", 0))

    try:
        with open(source, "rb", opener=open_source) as src:
            source_stat = os.fstat(src.fileno())
            _verify_open_source(src, expected_identity)
            if not same_identity(source, expected_identity, before_move=True):
                raise RuntimeError("source path changed before backup copy")

            # Start private on POSIX, avoiding exposure of copied data before
            # source permissions have been applied. O_EXCL rejects symlinks.
            def open_backup(path, flags):
                return os.open(path, flags, 0o600)

            with open(target, "xb", opener=open_backup) as dst:
                created_identity = identity_from_stat(os.fstat(dst.fileno()))
                remaining = expected_identity.size
                while remaining:
                    chunk = src.read(min(1024 * 1024, remaining))
                    if not chunk:
                        raise RuntimeError("source was truncated during backup copy")
                    dst.write(chunk)
                    remaining -= len(chunk)
                if src.read(1):
                    raise RuntimeError("source grew during backup copy")
                dst.flush()
                _verify_open_source(src, expected_identity)
                if not same_identity(source, expected_identity, before_move=True):
                    raise RuntimeError("source path changed during backup copy")
                if not _same_file_object(target, created_identity):
                    raise RuntimeError("backup target was replaced during creation")
                _copy_backup_metadata(src, dst, source_stat, target, created_identity)
                # Sync content and metadata on the SAME descriptor, including
                # read-only backups, instead of reopening a mutable pathname.
                if fsync_backup:
                    os.fsync(dst.fileno())
                _verify_open_source(src, expected_identity)
                # ctime detects writes with restored mtime on POSIX. Changes
                # to other hard links can also alter ctime; only use it for
                # files with a single link at the start of the copy.
                if (os.name != "nt" and source_stat.st_nlink == 1
                        and os.fstat(src.fileno()).st_ctime_ns != source_stat.st_ctime_ns):
                    raise RuntimeError("source metadata changed during backup copy")
                if not same_identity(source, expected_identity, before_move=True):
                    raise RuntimeError("source path changed during backup copy")
                if not _same_file_object(target, created_identity):
                    raise RuntimeError("backup target was replaced during creation")
        if created_identity is None or not _same_file_object(target, created_identity):
            raise RuntimeError("backup target was replaced before completion")
        return target

    except BaseException:
        if created_identity is not None and _same_file_object(target, created_identity):
            try:
                target.unlink()
            except OSError:
                LOGGER.exception("Could not remove incomplete backup: %s", target)
        raise


def link_then_unlink(
    source: Path,
    target: Path,
    *,
    expected_identity: Optional[FileIdentity] = None,
) -> None:
    """POSIX no-overwrite hard-link fallback for regular files.

    Both names briefly coexist. Verify the newly linked object against the
    planned source before unlinking it; a source replacement between the
    caller's last stat and os.link() must not silently move the wrong file.
    This cannot eliminate a replacement between the final check and unlink.
    """
    # Record the expected inode before creating the link, even for direct
    # callers. A target swapped after os.link() must not be deleted on rollback.
    if expected_identity is None:
        expected_identity = capture_identity(source)
    if not stat.S_ISREG(expected_identity.mode):
        raise RuntimeError(f"hard-link rename requires a regular file: {source}")
    if not same_identity(source, expected_identity, before_move=True):
        raise RuntimeError(f"source changed before hard-link rename: {source}")
    os.link(source, target, follow_symlinks=False)
    try:
        linked_identity = capture_identity(target)
        if not same_identity_value(linked_identity, expected_identity):
            raise RuntimeError("source changed before hard-link rename fallback")
        if not same_identity(source, linked_identity) or not same_identity(target, linked_identity):
            raise RuntimeError("source changed during hard-link rename fallback")
        source.unlink()
    except BaseException:
        # Only unlink an inode known to belong to the original source. When
        # identity differs, a foreign process might have replaced the target;
        # leaving a possible extra hard link is safer than deleting its file.
        # Never remove the destination if the source name has disappeared or
        # been replaced: it could be the last surviving link to the original.
        if (_same_file_object(source, expected_identity)
                and _same_file_object(target, expected_identity)):
            try:
                target.unlink()
            except OSError:
                LOGGER.critical(
                    "Rollback failed; both names may exist: %s and %s",
                    source,
                    target,
                )
        else:
            LOGGER.critical("Rollback skipped to avoid data loss; inspect destination: %s", target)
        raise


_NATIVE_RENAME_UNAVAILABLE = {
    errno.ENOSYS,
    errno.EINVAL,
    errno.EOPNOTSUPP,
    getattr(errno, "ENOTSUP", errno.EOPNOTSUPP),
}
_RENAME_NOREPLACE = 1
_DARWIN_RENAME_EXCL = 0x00000004
_AT_FDCWD = -100


@lru_cache(maxsize=1)
def _linux_renameat2():
    """Cache the ctypes entry point instead of reopening libc per file."""
    try:
        func = ctypes.CDLL(None, use_errno=True).renameat2
    except (AttributeError, OSError):
        return None
    func.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    func.restype = ctypes.c_int
    return func


@lru_cache(maxsize=1)
def _darwin_renamex_np():
    try:
        func = ctypes.CDLL(None, use_errno=True).renamex_np
    except (AttributeError, OSError):
        return None
    func.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
    func.restype = ctypes.c_int
    return func


def linux_rename_noreplace(source: Path, target: Path) -> bool:
    """Use atomic renameat2(RENAME_NOREPLACE) when supported on Linux."""
    if not sys.platform.startswith("linux"):
        return False

    func = _linux_renameat2()
    if func is None:
        return False
    result = func(
        _AT_FDCWD,
        os.fsencode(source),
        _AT_FDCWD,
        os.fsencode(target),
        _RENAME_NOREPLACE,
    )
    if result == 0:
        return True

    error = ctypes.get_errno()
    if error in _NATIVE_RENAME_UNAVAILABLE:
        return False
    raise OSError(error, os.strerror(error), os.fspath(source), None, os.fspath(target))


def darwin_rename_noreplace(source: Path, target: Path) -> bool:
    """Use atomic renamex_np(RENAME_EXCL) when supported on macOS."""
    if sys.platform != "darwin":
        return False

    func = _darwin_renamex_np()
    if func is None:
        return False
    if func(os.fsencode(source), os.fsencode(target), _DARWIN_RENAME_EXCL) == 0:
        return True

    error = ctypes.get_errno()
    if error in _NATIVE_RENAME_UNAVAILABLE:
        return False
    raise OSError(error, os.strerror(error), os.fspath(source), None, os.fspath(target))


def rename_no_overwrite(
    source: Path, target: Path, *, expected_identity: Optional[FileIdentity] = None
) -> None:
    """Rename a regular file without intentionally replacing an existing path."""
    if expected_identity is None:
        expected_identity = capture_identity(source)
    if not stat.S_ISREG(expected_identity.mode):
        raise RuntimeError(f"rename requires a regular file: {source}")
    if not same_identity(source, expected_identity, before_move=True):
        raise RuntimeError(f"source changed immediately before rename: {source}")
    if os.name == "nt":
        # Win32 os.rename() fails when the destination already exists.
        os.rename(source, target)
        return

    if linux_rename_noreplace(source, target) or darwin_rename_noreplace(source, target):
        return

    try:
        link_then_unlink(source, target, expected_identity=expected_identity)
    except OSError as exc:
        if exc.errno in {
            errno.EXDEV,
            errno.EPERM,
            errno.EOPNOTSUPP,
            getattr(errno, "ENOTSUP", errno.EOPNOTSUPP),
        }:
            raise OSError(
                exc.errno,
                "filesystem does not support a safe no-overwrite rename fallback",
                os.fspath(source),
            ) from exc
        raise


def fsync_directory(directory: Path) -> None:
    """Best-effort directory fsync for rename/link durability on POSIX."""
    if os.name == "nt":
        return

    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY

    fd = os.open(directory, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def execute_plan(
    plan: RenamePlan,
    *,
    fsync_backup: bool,
    fsync_dir: bool,
) -> RenameResult:
    if STOP_EVENT.is_set():
        return RenameResult(
            plan.source,
            plan.target,
            renamed=False,
            error="cancelled",
        )

    backup_path: Optional[Path] = None
    renamed = False

    try:
        verify_plan_parent(plan)
        if not same_identity(plan.source, plan.source_identity, before_move=True):
            raise RuntimeError(
                f"source changed, disappeared, or was replaced after planning: {plan.source}"
            )

        if path_lexists(plan.target):
            raise FileExistsError(
                f"destination appeared after planning: {plan.target}"
            )

        if plan.backup_target is not None:
            if path_lexists(plan.backup_target):
                raise FileExistsError(
                    f"backup destination appeared after planning: {plan.backup_target}"
                )
            backup_path = copy_backup_exclusive(
                plan.source,
                plan.backup_target,
                expected_identity=plan.source_identity,
                fsync_backup=fsync_backup,
            )

            # Make the backup directory entry durable BEFORE moving the source
            # when both durability options were requested.
            if fsync_backup and fsync_dir:
                fsync_directory(plan.backup_target.parent)

        # Recheck the directory before moving the source.
        verify_plan_parent(plan)
        # rename_no_overwrite rechecks the source immediately before moving.
        rename_no_overwrite(
            plan.source, plan.target, expected_identity=plan.source_identity
        )
        renamed = True

        # Verify that the object which arrived at the target is still the
        # object captured during planning. This cannot eliminate every hostile
        # TOCTOU race, but it catches accidental external replacement.
        if not same_identity(plan.target, plan.source_identity):
            raise RuntimeError(
                f"renamed target identity mismatch: {plan.target}"
            )

        if fsync_dir:
            fsync_directory(plan.target.parent)

        return RenameResult(
            plan.source,
            plan.target,
            renamed=True,
            backup_path=backup_path,
        )

    except Exception as exc:
        return RenameResult(
            plan.source,
            plan.target,
            # An error after the rename (e.g. directory fsync failure) does
            # not undo the move. Report both the completed move and the error.
            renamed=renamed,
            backup_path=backup_path,
            error=str(exc),
        )


def process_directory(
    directory: Path,
    *,
    dry_run: bool,
    recursive: bool,
    file_types: Optional[Sequence[str]],
    cfg: SanitizerConfig,
    workers: int,
    backup: bool,
    fsync_backup: bool,
    fsync_dir: bool,
    include_hidden: bool,
    follow_directory_symlinks: bool,
    max_attempts: int,
) -> Statistics:
    if workers < 1:
        raise ValueError("workers must be at least 1")
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    if fsync_backup and not backup:
        raise ValueError("fsync_backup requires backup")
    directory_name_max_bytes.cache_clear()
    root = directory.expanduser().resolve()
    if not root.is_dir():
        raise ValueError(f"Invalid directory: {root}")

    extensions = normalize_extensions(file_types)
    stats = Statistics()
    started = time.perf_counter()

    files = iter_files(
        root,
        recursive=recursive,
        extensions=extensions,
        include_hidden=include_hidden,
        follow_directory_symlinks=follow_directory_symlinks,
        stats=stats,
    )

    plans = build_plan(
        files,
        cfg=cfg,
        max_attempts=max_attempts,
        backup=backup,
        stats=stats,
    )

    if STOP_EVENT.is_set():
        stats.cancelled += len(plans)
        LOGGER.warning("Planning interrupted; no filesystem changes made")
        return stats

    if dry_run:
        for position, plan in enumerate(plans):
            if STOP_EVENT.is_set():
                stats.cancelled += len(plans) - position
                LOGGER.warning("Dry-run interrupted; no filesystem changes made")
                return stats
            backup_info = (
                f" | backup: {plan.backup_target.name}"
                if plan.backup_target is not None
                else ""
            )
            LOGGER.info(
                "[Dry-run] %s → %s%s",
                plan.source,
                plan.target.name,
                backup_info,
            )

        elapsed = time.perf_counter() - started
        LOGGER.info(
            "%sDry-run complete — Found: %s | Unchanged: %s | "
            "Would rename: %s | Pre-plan failures: %s | Time: %.2fs",
            Fore.CYAN,
            f"{stats.discovered:,}",
            f"{stats.unchanged:,}",
            f"{stats.planned:,}",
            f"{stats.failed:,}",
            elapsed,
        )
        return stats

    progress = (
        tqdm(
            total=len(plans),
            unit="file",
            desc="Renaming",
            dynamic_ncols=True,
        )
        if tqdm is not None and plans and sys.stderr.isatty()
        else None
    )

    futures: dict[Future[RenameResult], RenamePlan] = {}
    submitted = 0
    plan_iter = iter(plans)

    try:
        with ThreadPoolExecutor(
            max_workers=workers,
            thread_name_prefix="sanitize",
        ) as executor:
            # Keep the executor queue bounded, even for very large batches.
            # This also prevents scheduling thousands of operations after a
            # cancellation signal has already been received.
            def fill_queue() -> None:
                nonlocal submitted
                while len(futures) < workers * 2 and not STOP_EVENT.is_set():
                    try:
                        plan = next(plan_iter)
                    except StopIteration:
                        return
                    future = executor.submit(
                        execute_plan,
                        plan,
                        fsync_backup=fsync_backup,
                        fsync_dir=fsync_dir,
                    )
                    futures[future] = plan
                    submitted += 1

            fill_queue()
            while futures:
                completed, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in completed:
                    plan = futures.pop(future)
                    try:
                        result = future.result()
                    except Exception as exc:
                        stats.failed += 1
                        LOGGER.error(
                            "%sWorker crashed: %s → %s | %s",
                            Fore.RED,
                            plan.source,
                            plan.target.name,
                            exc,
                            exc_info=True,
                        )
                        if progress is not None:
                            progress.update(1)
                        continue

                    if result.renamed:
                        stats.renamed += 1
                        LOGGER.info(
                            "%sRenamed: %s → %s%s",
                            Fore.GREEN,
                            result.source.name,
                            result.target.name,
                            (
                                f" | backup: {result.backup_path.name}"
                                if result.backup_path
                                else ""
                            ),
                        )
                        if result.error:
                            stats.failed += 1
                            LOGGER.error(
                                "%sPost-rename error: %s | %s",
                                Fore.RED,
                                result.target,
                                result.error,
                            )
                    elif result.error == "cancelled":
                        stats.cancelled += 1
                        LOGGER.warning("%sCancelled: %s", Fore.YELLOW, result.source)
                    else:
                        stats.failed += 1
                        LOGGER.error(
                            "%sFailed: %s → %s | %s%s",
                            Fore.RED,
                            result.source,
                            result.target.name,
                            result.error or "unknown error",
                            f" | retained backup: {result.backup_path}" if result.backup_path else "",
                        )

                    if progress is not None:
                        progress.update(1)
                fill_queue()

            if STOP_EVENT.is_set():
                not_submitted = len(plans) - submitted
                stats.cancelled += not_submitted
                if progress is not None:
                    progress.update(not_submitted)

    finally:
        if progress is not None:
            progress.close()

    elapsed = time.perf_counter() - started
    LOGGER.info(
        "%sDone — Found: %s | Unchanged: %s | Planned: %s | "
        "Renamed: %s | Failed: %s | Cancelled: %s | Time: %.2fs",
        Fore.CYAN,
        f"{stats.discovered:,}",
        f"{stats.unchanged:,}",
        f"{stats.planned:,}",
        f"{stats.renamed:,}",
        f"{stats.failed:,}",
        f"{stats.cancelled:,}",
        elapsed,
    )
    return stats


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def parse_arguments(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Batch-sanitize filenames without overwriting existing paths",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "directory",
        type=Path,
        help="directory to process",
    )
    parser.add_argument(
        "-r",
        "--recursive",
        action="store_true",
        help="process subdirectories",
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        help="show the exact precomputed rename/backup plan",
    )
    parser.add_argument(
        "--backup",
        action="store_true",
        help="create a backup before each rename",
    )
    parser.add_argument(
        "--fsync-backup",
        action="store_true",
        help="fsync backup contents before rename (slower, stronger durability)",
    )
    parser.add_argument(
        "--fsync-directory",
        action="store_true",
        help="fsync the containing directory after each successful rename on POSIX",
    )
    parser.add_argument(
        "--replacement",
        type=validate_replacement,
        default="_",
        help="replacement for unsafe characters and whitespace",
    )
    parser.add_argument(
        "--threads",
        type=positive_int,
        default=min(16, (os.cpu_count() or 4) * 2),
        help="parallel rename workers",
    )
    parser.add_argument(
        "--file-types",
        action="append",
        help="extensions, comma-separated; may be repeated",
    )
    parser.add_argument(
        "--max-length",
        type=positive_int,
        default=255,
        help="maximum filename length in characters",
    )
    parser.add_argument(
        "--include-hidden",
        action="store_true",
        help="include dotfiles and hidden dot-directories",
    )
    parser.add_argument(
        "--preserve-leading-dot",
        action="store_true",
        help="keep a leading dot when sanitizing dotfiles",
    )
    parser.add_argument(
        "--follow-directory-symlinks",
        action="store_true",
        help="follow symlinked directories with cycle detection",
    )
    parser.add_argument(
        "--case-sensitive-collisions",
        action="store_true",
        help=(
            "treat case-only paths as distinct during planning; "
            "unsafe on normal Windows and macOS default filesystems"
        ),
    )
    parser.add_argument(
        "--no-unicode-normalize",
        action="store_true",
        help="disable Unicode NFKC normalization",
    )
    parser.add_argument(
        "--max-attempts",
        type=positive_int,
        default=10_000,
        help="maximum collision suffix attempts",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )

    args = parser.parse_args(argv)

    if args.max_length < 16:
        parser.error("--max-length must be at least 16")
    if args.max_length > 32_767:
        parser.error("--max-length is unreasonably large (maximum: 32767)")

    if args.fsync_backup and not args.backup:
        parser.error("--fsync-backup requires --backup")
    if args.file_types is not None and not normalize_extensions(args.file_types):
        parser.error("--file-types must contain at least one extension")

    return args


def handle_signal(signum: int, *_: object) -> None:
    if STOP_EVENT.is_set():
        raise KeyboardInterrupt

    # Logging acquires locks and may reenter a partially completed logging
    # call when invoked from a Python signal handler.
    STOP_EVENT.set()


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_arguments(argv)
    setup_logging(args.log_level)
    STOP_EVENT.clear()

    previous_handlers = {}

    cfg = SanitizerConfig(
        replacement=args.replacement,
        max_length=args.max_length,
        normalize_unicode=not args.no_unicode_normalize,
        preserve_leading_dot=args.preserve_leading_dot,
        case_insensitive_collisions=(
            (os.name == "nt" or sys.platform == "darwin")
            and not args.case_sensitive_collisions
        ),
    )

    try:
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, getattr(signal, "SIGTERM", signal.SIGINT)):
                if signum not in previous_handlers:
                    previous_handlers[signum] = signal.signal(signum, handle_signal)
        stats = process_directory(
            args.directory,
            dry_run=args.dry_run,
            recursive=args.recursive,
            file_types=args.file_types,
            cfg=cfg,
            workers=args.threads,
            backup=args.backup,
            fsync_backup=args.fsync_backup,
            fsync_dir=args.fsync_directory,
            include_hidden=args.include_hidden,
            follow_directory_symlinks=args.follow_directory_symlinks,
            max_attempts=args.max_attempts,
        )

        if STOP_EVENT.is_set() or stats.cancelled:
            LOGGER.warning("Interrupted; already-running filesystem operations have finished")
            return 130
        return 2 if stats.failed else 0

    except KeyboardInterrupt:
        LOGGER.warning("Interrupted by user")
        return 130
    except Exception as exc:
        LOGGER.exception("Fatal error: %s", exc)
        return 1
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    sys.exit(main())
