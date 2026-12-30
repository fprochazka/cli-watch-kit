"""click helpers: the common options of a watch command, the run of one watch, and the `daemon` command group.

A CLI declares its own watch commands (what to watch, its arguments) and hands the rest to :func:`run_watch`:

```python
@watch.command()
@click.argument("issue_id")
@watch_options
def issue(issue_id: str, options: WatchOptions) -> None:
    raise SystemExit(run_watch(APP, Target("issue", issue_id), options, params={"api_key": key()}))

watch.add_command(daemon_group(APP))
```

The core takes a plain :class:`WatchOptions`, so a CLI on another framework fills it from its own options.
"""

from __future__ import annotations

import functools
import json
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

import click

from cli_watch_kit.app import WatchApp
from cli_watch_kit.changelog import Changelog
from cli_watch_kit.claude import MESSAGE_PRIORITIES, STREAM_MODES, StreamError, find_session, open_stream
from cli_watch_kit.client import Backend, WatchedTarget, Watcher, WatchSettings, Writer, WriterContext, default_backend
from cli_watch_kit.daemon.lifecycle import daemon_running, stop_daemon
from cli_watch_kit.daemon.transport import DaemonFiles, DaemonTimeout, DaemonUnavailable, request
from cli_watch_kit.durations import format_duration, parse_duration
from cli_watch_kit.events import LIFECYCLE_KINDS, FilterError
from cli_watch_kit.locks import FileLock, LockTimeout
from cli_watch_kit.paths import ScratchpadMissing, make_dirs, sanitize_part
from cli_watch_kit.sinks import Sink, StatusOutput
from cli_watch_kit.source import Target
from cli_watch_kit.timers import ClientTimer

EXIT_USAGE = 2
DIR_LOCK = ".watcher.lock"
# How long a watcher waits for the resource dir: a stopped watcher unsubscribes and flushes its stream for a moment.
DIR_LOCK_WAIT = 5.0
"""The lock file in a resource dir that keeps a second watcher of the same resource out of it."""


@dataclass(frozen=True)
class WatchOptions:
    """The options every watch command shares."""

    events: tuple[str, ...] = ()
    exclude_events: tuple[str, ...] = ()
    until: str | None = None
    timeout: str | None = None
    idle_after: str | None = None
    events_stream: str = "auto"
    message_priority: str = "next"
    base_dir: Path | None = None
    no_daemon: bool = False


_OPTION_NAMES = [f.name for f in fields(WatchOptions)]

_OPTIONS: list[Callable[[Any], Any]] = [
    click.option(
        "--events",
        "events",
        multiple=True,
        help="Report only these event kinds or groups, comma-separated or repeated.",
    ),
    click.option(
        "--exclude-events",
        "exclude_events",
        multiple=True,
        help="Do not report these event kinds or groups, comma-separated or repeated.",
    ),
    click.option("--until", help="Stop after the first event of this kind."),
    click.option("--timeout", help="Stop after this long, for example 90s, 30m, 2h, 1h30m."),
    click.option(
        "--idle-after",
        help="Stop when nothing was reported for this long, for example 3h. Every reported event starts the count "
        "again; threshold events do not.",
    ),
    click.option(
        "--events-stream",
        type=click.Choice(STREAM_MODES),
        default="auto",
        show_default=True,
        help="auto picks claude-message inside a Claude Code session that accepts messages, else stdout.",
    ),
    click.option(
        "--message-priority",
        type=click.Choice(MESSAGE_PRIORITIES),
        default="next",
        show_default=True,
        help="claude-message only: now or next deliver into the running turn, later waits until the session is idle.",
    ),
    click.option(
        "--base-dir",
        type=click.Path(file_okay=False, path_type=Path),
        help="Where the resource dirs go (events.jsonl, baseline.json). Default: <session scratchpad>/<app> under "
        "Claude Code, <temp dir>/<app>-<uid>/<session id> when the session has no scratchpad, else "
        "<temp dir>/<app>-<uid>.",
    ),
    click.option(
        "--no-daemon", is_flag=True, help="Poll inside this process with a private budget, without the daemon."
    ),
]


def watch_options[F: Callable[..., Any]](func: F) -> F:
    """Add the common options to a click command; the command gets them as one `options: WatchOptions` argument."""

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        values = {name: kwargs.pop(name) for name in _OPTION_NAMES if name in kwargs}
        values["events"] = tuple(values.get("events") or ())
        values["exclude_events"] = tuple(values.get("exclude_events") or ())
        return func(*args, options=WatchOptions(**values), **kwargs)

    decorated: Any = wrapper
    for option in reversed(_OPTIONS):
        decorated = option(decorated)
    return decorated  # type: ignore[no-any-return]


class _Usage(Exception):
    def __init__(self, message: str, code: int = EXIT_USAGE) -> None:
        super().__init__(message)
        self.code = code


def _duration(option: str, value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = parse_duration(value)
    except ValueError as exc:
        raise _Usage(f"{option}: {exc}") from exc
    if seconds <= 0:
        raise _Usage(f"{option}: the duration must be longer than zero")
    return seconds


def default_resource_dir(base: Path, target: Target) -> Path:
    """`<base>/<kind>/<id>`, each part made safe for a path."""
    return base / sanitize_part(target.kind) / sanitize_part(target.id)


def run_watch(
    app: WatchApp,
    target: Target | Sequence[Target],
    options: WatchOptions,
    *,
    params: Mapping[str, Any] | None = None,
    source_options: Mapping[str, Any] | None = None,
    enabled_thresholds: Iterable[str] = (),
    also_subscribe: Iterable[str] = (),
    timers: Sequence[ClientTimer] | Callable[[Target], Sequence[ClientTimer]] = (),
    writer: Callable[[WriterContext], Writer] | None = None,
    resource_dir: Callable[[Path, Target], Path] = default_resource_dir,
    readme: str | None = None,
    sender_name: str | None = None,
    restart: str | None = None,
    header: Sequence[str] = (),
    status: StatusOutput | None = None,
) -> int:
    """Run one watch of `target` to its end and return the exit code: 0, 1 for an error, 2 for a usage error.

    - `target` may be several targets of one kind, watched by one process into one event stream: each event names its
      resource, each target has its own resource dir, and the watch ends when every target ended, or for all of them
      on `--until` (the first such event of any target), `--timeout` or `--idle-after` (nothing from any target for
      that long). It exits with 1 when any target ended with an error. A target given twice is watched once.
    - `params` go with the subscription to the daemon (an API key, for example), and so do `source_options`, which
      the source checks with `Source.check_options` and gets in `PollItem.options` (glab's `--logs` mode).
    - `enabled_thresholds` are the threshold kinds whose option was given; `timers` compute them. A watch of several
      targets needs timers per target: pass a function that makes them for a target. `also_subscribe` names kinds the
      daemon should track although the watcher does not report them, because a timer reads what they put into the
      snapshot (glab's `quiet` reads the head pipeline's status).
    - `writer` makes the app's writer of a resource dir from a :class:`WriterContext`, once per target.
    - Only one watcher at a time writes a resource dir. A second watcher of the same target into the same base dir
      exits with 1 and says so; give it its own `--base-dir` to run both.
    - The files go to the scratchpad of the Claude Code session, which is never created here. When it is deleted
      while the watch runs, the watch goes on in a new dir in the temp dir and says so in a `watch_degraded` event with
      the reason `dir_gone`; `writer` is then called again, for the new dir.
    - `sender_name` is what Claude Code shows as the sender, `restart` the command line that watches the same targets
      again (both default to `<command> <kind> <id> [<id> ...]`), `header` extra header lines.
    """
    status = status or StatusOutput(app.status_prefix)
    targets = list(dict.fromkeys([target] if isinstance(target, Target) else target))
    if not targets:
        raise ValueError("run_watch needs at least one target")
    first = targets[0]
    if not callable(timers) and timers and len(targets) > 1:
        raise ValueError("a watch of several targets needs timers per target: pass a function that makes them")

    def timers_of(t: Target) -> Sequence[ClientTimer]:
        return timers(t) if callable(timers) else timers

    source = app.make_source()
    catalog = source.catalog
    try:
        kinds = sorted({t.kind for t in targets})
        if len(kinds) > 1:
            raise _Usage(f"one watch watches targets of one kind, not of {', '.join(kinds)}")
        selected = catalog.resolve(first.kind, options.events, options.exclude_events, enabled_thresholds)
        if options.until is not None and options.until not in catalog.produced(first.kind):
            raise _Usage(f"--until: a {first.kind} watch never produces {options.until!r}")
        if options.until is not None and options.until not in selected:
            raise _Usage(f"--until={options.until} is filtered out by --events/--exclude-events")
        extra = frozenset(also_subscribe)
        if extra - set(catalog.produced(first.kind)):
            unknown = ", ".join(sorted(extra - set(catalog.produced(first.kind))))
            raise _Usage(f"a {first.kind} watch never produces {unknown}, so it cannot also subscribe to it")
        timeout = _duration("--timeout", options.timeout)
        idle_after = _duration("--idle-after", options.idle_after)
        # The files go to the session's scratchpad whatever the stream, so the agent finds them next to its others.
        session = find_session()
        base = app.paths.session_base_dir(session, options.base_dir)
        changelogs = [Changelog(resource_dir(base, t), t.key, readme) for t in targets]
        command_line = f"{app.command} {first.kind} {' '.join(t.id for t in targets)}"
        stream = open_stream(
            app,
            options.events_stream,
            session=session,
            resource=first.key,
            sender_name=sender_name or command_line,
            changelog=changelogs[0].events_path,
            priority=options.message_priority,
            status=status,
            more={t.key: c.events_path for t, c in zip(targets[1:], changelogs[1:], strict=True)},
        )
    except (FilterError, StreamError, _Usage) as exc:
        status.line(f"error: {exc}")
        return exc.code if isinstance(exc, _Usage) else EXIT_USAGE
    # One watcher per resource dir: two would interleave their seq numbers in one events.jsonl and overwrite each
    # other's baseline. The OS releases the lock when the watcher dies. A watcher that was just stopped, so that this
    # one can replace it, may still be finishing, so wait for it a moment before refusing.
    dir_locks: list[FileLock] = []
    try:
        for t, changelog in zip(targets, changelogs, strict=True):
            dir_lock = FileLock(changelog.dir / DIR_LOCK)
            try:
                make_dirs(changelog.dir)
                dir_lock.acquire(DIR_LOCK_WAIT)
            except ScratchpadMissing as exc:
                status.line(f"error: {exc}")
                return 1
            except LockTimeout:
                status.line(
                    f"error: another watcher already watches {t.key} into {changelog.dir}; stop that one first, or"
                    " give this one its own --base-dir"
                )
                return 1
            dir_locks.append(dir_lock)
        try:
            backend = default_backend(app, options.no_daemon)
        except (DaemonUnavailable, TimeoutError) as exc:
            status.line(f"error: cannot start the daemon: {exc}; retry with --no-daemon to poll without it")
            return 1
        thresholds = [d for t in timers_of(first) if (d := t.describe())]
        print_header(
            status,
            app,
            first,
            stream.sink,
            changelogs[0],
            selected,
            backend,
            until=options.until,
            timeout=options.timeout,
            idle_after=idle_after,
            fallback=stream.fallback,
            thresholds=thresholds,
            restart=restart or command_line,
            extra=header,
            more=list(zip(targets[1:], changelogs[1:], strict=True)),
        )
        settings = WatchSettings(
            first,
            selected,
            until=options.until,
            timeout=timeout,
            idle_after=idle_after,
            params=dict(params or {}),
            source_options=dict(source_options or {}),
            threshold_kinds=frozenset(catalog.thresholds),
            subscribed=catalog.daemon_kinds(selected) | catalog.daemon_kinds(extra),
        )

        def writer_of(t: Target, changelog: Changelog, base: Path = base) -> Writer | None:
            return writer(WriterContext(base, changelog.dir, t, backend, status)) if writer is not None else None

        new_bases: list[Path] = []

        def move(t: Target) -> tuple[Changelog, Writer | None]:
            # A dir no other watcher has: it needs no lock, and no older events.jsonl in it has numbers of its own.
            if not new_bases:
                parent = app.paths.temp_base_dir(session)
                make_dirs(parent)
                new_bases.append(Path(tempfile.mkdtemp(prefix="moved-", dir=parent)))
            changelog = Changelog(resource_dir(new_bases[0], t), t.key, readme)
            return changelog, writer_of(t, changelog, new_bases[0])

        watcher = Watcher(
            settings,
            backend,
            stream.sink,
            changelogs[0],
            status,
            writer=writer_of(first, changelogs[0]),
            timers=timers_of(first),
            more=[
                WatchedTarget(t, c, writer_of(t, c), timers_of(t))
                for t, c in zip(targets[1:], changelogs[1:], strict=True)
            ],
            move=move,
        )
        try:
            return watcher.run()
        finally:
            backend.close()
    finally:
        for dir_lock in dir_locks:
            dir_lock.release()


def print_header(
    status: StatusOutput,
    app: WatchApp,
    target: Target,
    sink: Sink,
    changelog: Changelog,
    events: frozenset[str],
    backend: Backend,
    *,
    until: str | None = None,
    timeout: str | None = None,
    idle_after: float | None = None,
    fallback: str | None = None,
    thresholds: Sequence[str] = (),
    restart: str | None = None,
    extra: Sequence[str] = (),
    more: Sequence[tuple[Target, Changelog]] = (),
) -> None:
    """The startup header: what is watched, how events are delivered, and how to restart with other options.

    `more` are the other targets of a watch of several, with their changelogs: then each target gets its `resource:`,
    `dir:` and `changelog:` lines, one after another, before the `stream:` line."""
    catalog = app.make_source().catalog
    # A threshold kind without its option is not tracked at all, rather than ignored.
    tracked = [k for k in catalog.produced(target.kind) if k not in catalog.thresholds or k in events]
    subscribed = [k for k in tracked if k in events]
    ignored = [k for k in tracked if k not in events]
    if more:
        for t, c in [(target, changelog), *more]:
            status.line(f"resource: {t.key}")
            status.line(f"dir: {c.dir}")
            status.line(f"changelog: {c.events_path}")
    else:
        status.line(f"resource: {target.key}")
    status.line(f"stream: {sink.describe()}")
    if fallback:
        status.line(f"stream fallback: not messaging the Claude Code session: {fallback}")
    if not more:
        status.line(f"dir: {changelog.dir}")
        status.line(f"changelog: {changelog.events_path}")
    for line in extra:
        status.line(line)
    status.line(f"events: {','.join(subscribed) or '(none)'} (always: {','.join(LIFECYCLE_KINDS)})")
    status.line(f"ignored: {','.join(ignored) or '(none)'}")
    if thresholds:
        status.line(f"thresholds: {'; '.join(thresholds)}")
    ends = ["when every resource ended"] if more else []
    ends += [f"on {until}"] if until else []
    ends += [f"after {timeout}"] if timeout else []
    ends += [f"after {format_duration(idle_after)} without an event"] if idle_after else []
    if ends:
        status.line(f"ends: {' or '.join(ends)}")
    status.line(f"daemon: {backend.describe()}")
    groups = ", ".join(catalog.groups_for(target.kind))
    if restart:
        options = "--events=<kinds|groups> --exclude-events=<kinds|groups>"
        status.line(f"restart with: {restart} {options} (groups: {groups or 'none'})")


def daemon_group(app: WatchApp, name: str = "daemon") -> click.Group:
    """`daemon status|stop|logs` for the app's daemon."""

    @click.group(name, help="Inspect or stop the shared polling daemon.")
    def group() -> None:
        pass

    @group.command("status")
    @click.option("--json", "as_json", is_flag=True, help="Print the raw status object.")
    def status(as_json: bool) -> None:
        """Show the daemon's subscriptions, resources, accounts and budgets."""
        files = DaemonFiles.for_app(app)
        try:
            response = request(files, {"op": "status"}, timeout=5)
        except (DaemonUnavailable, DaemonTimeout):
            if not daemon_running(files):
                click.echo("daemon: not running")
                sys.exit(0)
            pid = files.owner_pid()
            click.echo(
                f"daemon: running (pid {pid if pid is not None else 'unknown'}) but not answering; see"
                f" `{app.command} daemon logs`, and `{app.command} daemon stop` ends it"
            )
            sys.exit(1)
        if as_json:
            click.echo(json.dumps(response, indent=2))
            return
        for line in format_status(response, files):
            click.echo(line)

    @group.command("stop")
    def stop() -> None:
        """Stop the daemon. Running watchers start a new one on their next poll."""
        files = DaemonFiles.for_app(app)
        try:
            # A daemon that does not stop by itself (a hung one) is killed, once its pid is verified.
            stopped = stop_daemon(files, app.env_float("STOP_TIMEOUT", 10.0), kill=app)
        except DaemonUnavailable as exc:
            StatusOutput(app.status_prefix).line(f"error: {exc}")
            sys.exit(1)
        click.echo("daemon: stopped" if stopped else "daemon: not running")

    @group.command("logs")
    @click.option("--lines", "-n", default=50, show_default=True, help="How many lines from the end.")
    def logs(lines: int) -> None:
        """Print the end of the daemon's log file."""
        files = DaemonFiles.for_app(app)
        try:
            content = files.log.read_text(encoding="utf-8", errors="replace").splitlines()
        except FileNotFoundError:
            click.echo(f"no daemon log at {files.log}")
            return
        click.echo(f"==> {files.log}")
        for line in content[-lines:]:
            click.echo(line)

    return group


def format_status(status: Mapping[str, Any], files: DaemonFiles) -> list[str]:
    """The daemon status as text lines."""
    lines = [
        f"daemon: pid {status.get('pid')}, {status.get('app')} {status.get('app_version')}, cli-watch-kit"
        f" {status.get('lib_version')}, protocols {status.get('lib_protocol')}/{status.get('app_protocol')},"
        f" up {status.get('uptime_s')} s, endpoint {files.describe_endpoint()}"
    ]
    for sub in status.get("subscriptions", []):
        lines.append(
            f"subscription {sub['id'][:8]} client {sub['client_id'][:8]} {sub['resource']}"
            f" (account {sub['account'] or '-'}, lease idle {sub['idle_s']} s)"
        )
    for res in status.get("resources", []):
        state = "ended" if res["ended"] else (f"degraded: {res['degraded']}" if res["degraded"] else "active")
        lines.append(
            f"resource {res['resource']}: {state}, {res['polls']} polls, seq {res['seq']},"
            f" next poll in {res['next_poll_in_s']} s"
        )
    for name, account in status.get("accounts", {}).items():
        dims = ", ".join(
            f"{dim} {info['rate_per_minute']}/min (remaining {info['remaining']})"
            for dim, info in account["budget"]["dimensions"].items()
        )
        lines.append(
            f"account {name or '-'}: {account['calls']} calls for {account['items']} items,"
            f" stretch {account['stretch']}, {dims}"
        )
    if status.get("source"):
        lines.append(f"source: {json.dumps(status['source'], separators=(',', ':'))}")
    return lines
