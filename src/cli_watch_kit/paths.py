"""Filesystem locations of one app: the base dir its watchers write their files under, and the daemon state dir.

Each location can be overridden by an environment variable named after the app's prefix (`<PREFIX>BASE_DIR`,
`<PREFIX>STATE_DIR`), which also keeps tests inside temp dirs.
"""

from __future__ import annotations

import os
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cc_blackbox import ActiveSession

SCRATCHPAD_NAME = "scratchpad"
"""The last part of the path of a Claude Code session's scratchpad, in every layout seen so far."""


class ScratchpadMissing(FileNotFoundError):
    """A dir was to be created below a scratchpad that does not exist."""

    def __init__(self, scratchpad: Path) -> None:
        super().__init__(
            f"{scratchpad} does not exist, and only Claude Code may create a scratchpad; if this dir is your own,"
            " create it first"
        )
        self.scratchpad = scratchpad


def make_dirs(path: Path) -> None:
    """Create `path` and its missing parents, but never a dir named `scratchpad`: raise :class:`ScratchpadMissing`.

    Claude Code picks a session's scratchpad among several places by which one exists, so one that a tool creates (or
    creates again after it was deleted) can move the session there at its next resume, away from its files. The rule
    goes by the name alone, because the paths above it are not documented and have changed before.
    """
    if path.name == SCRATCHPAD_NAME and not path.is_dir():
        raise ScratchpadMissing(path)
    try:
        path.mkdir(exist_ok=True)
    except FileNotFoundError:
        if path.parent == path:
            raise
        make_dirs(path.parent)
        path.mkdir(exist_ok=True)


def scratchpad_missing(path: Path) -> bool:
    """Whether `path` is below a scratchpad that does not exist, so that :func:`make_dirs` would refuse to create it."""
    return any(p.name == SCRATCHPAD_NAME and not p.is_dir() for p in (path, *path.parents))


def sanitize_part(value: str) -> str:
    """Make one path component safe: no separators, no traversal, no characters Windows rejects."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "-", value).strip(".")
    cleaned = cleaned.replace("..", "-")
    return cleaned or "unknown"


def ensure_private_dir(path: Path) -> Path:
    """Create `path` and make it readable by the user only.

    A dir in a shared place such as `/tmp` may have been created by someone else first, or be a symlink to their dir;
    such a dir is refused, because the daemon's socket and log, and the watchers' files, would then be theirs to read
    or replace.
    """
    make_dirs(path)
    if os.name != "nt":
        # Ours, then made private: the mode a fresh dir gets from the umask is no reason to refuse it.
        check_owned(path, directory=True, modes=False)
        os.chmod(path, 0o700)
    return path


def check_owned(path: Path, *, directory: bool = False, private: bool = False, modes: bool = True) -> None:
    """Raise `PermissionError` unless `path` belongs to this user, is no symlink, and (with `modes`) nobody else may
    write it, or with `private` read it either. Does nothing on Windows, where the profile dir protects the files."""
    if os.name == "nt":
        return
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or (directory and not stat.S_ISDIR(info.st_mode)):
        raise PermissionError(f"{path} is a symlink or not a {'dir' if directory else 'file'}; refusing to use it")
    if info.st_uid != os.getuid():
        raise PermissionError(f"{path} belongs to another user; refusing to use it")
    if modes and info.st_mode & (0o077 if private else 0o022):
        raise PermissionError(
            f"{path} is open to other users (mode {stat.S_IMODE(info.st_mode):o}); refusing to use it"
        )


def uid_suffix() -> str:
    getuid = getattr(os, "getuid", None)
    return str(getuid()) if getuid is not None else (os.environ.get("USERNAME") or "user")


@dataclass(frozen=True)
class AppPaths:
    """Where an app named `name` keeps its files. `env_prefix` is the prefix of its override variables.
    `files_dir_name` names the dir of the watchers' files (default: `name`); the daemon's state dir keeps `name`."""

    name: str
    env_prefix: str
    files_dir_name: str = ""

    @property
    def files_name(self) -> str:
        return self.files_dir_name or self.name

    @property
    def base_dir_env(self) -> str:
        return f"{self.env_prefix}BASE_DIR"

    @property
    def state_dir_env(self) -> str:
        return f"{self.env_prefix}STATE_DIR"

    def base_dir(self, override: Path | None = None, scratchpad: Path | None = None) -> Path:
        """The dir the watchers write their resource dirs under.

        `override` wins, then `<PREFIX>BASE_DIR`. Under a Claude Code session with a scratchpad it is
        `<scratchpad>/<files_dir_name>`, which Claude Code removes after a while. Otherwise
        `<temp dir>/<files_dir_name>-<uid>`, private to the user, which the OS cleans.

        Prefer :meth:`session_base_dir` when there is a session: `scratchpad` must be one that exists.
        """
        if override is not None:
            return override
        env = os.environ.get(self.base_dir_env)
        if env:
            return Path(env)
        if scratchpad is not None:
            return scratchpad / self.files_name
        return self.temp_base_dir()

    def session_base_dir(self, session: ActiveSession | None, override: Path | None = None) -> Path:
        """:meth:`base_dir` for a watcher that runs under `session`, or under none.

        The dir is `<scratchpad>/<files_dir_name>` in the scratchpad the session uses. A session without a scratchpad
        gets a dir of its own below the one in the temp dir, so that watchers of two sessions never meet in it.
        """
        if session is None or override is not None or os.environ.get(self.base_dir_env):
            return self.base_dir(override)
        return session.tool_dir(self.files_name) or self.temp_base_dir(session)

    def temp_base_dir(self, session: ActiveSession | None = None) -> Path:
        """`<temp dir>/<files_dir_name>-<uid>`, private to the user, or the dir of `session` in it."""
        root = ensure_private_dir(Path(tempfile.gettempdir()) / f"{self.files_name}-{uid_suffix()}")
        if session is None:
            return root
        return root / sanitize_part(session.session_id or f"pid-{session.pid}")

    def state_dir(self) -> Path:
        """The per-user dir holding the daemon's lock, socket (or port file) and log."""
        override = os.environ.get(self.state_dir_env)
        if override:
            return Path(override)
        if sys.platform == "win32":
            base = Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
            return base / self.name / "run"
        if sys.platform == "darwin":
            tmpdir = os.environ.get("TMPDIR")
            if tmpdir:
                return Path(tmpdir) / self.name
        else:
            runtime = os.environ.get("XDG_RUNTIME_DIR")
            if runtime and Path(runtime).is_dir():
                return Path(runtime) / self.name
        return Path(tempfile.gettempdir()) / f"{self.name}-{uid_suffix()}"
