"""The files of a watcher that runs under a Claude Code session: in the scratchpad the session uses, in both of Claude
Code's layouts, and elsewhere when there is none or when it is deleted during the watch. Nothing here may create a
scratchpad."""

from __future__ import annotations

import io
import json
import shutil
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cli_watch_kit import cli
from cli_watch_kit.app import WatchApp
from cli_watch_kit.atomic import atomic_write_text
from cli_watch_kit.changelog import Changelog
from cli_watch_kit.cli import WatchOptions, run_watch
from cli_watch_kit.client import WatchedTarget, Watcher, WatchSettings, WriterContext
from cli_watch_kit.events import Event
from cli_watch_kit.locks import FileLock
from cli_watch_kit.paths import ScratchpadMissing, make_dirs
from cli_watch_kit.sinks import StatusOutput, StdoutSink
from cli_watch_kit.source import Target
from fakeapp.source import FakeSource
from test_watcher import ALL, TARGET, ScriptedBackend, Ticks, daemon_event

SESSION = "11111111-2222-4333-8444-555555555555"
OTHER_SESSION = "66666666-7777-4888-9999-aaaaaaaaaaaa"
LAYOUTS = [f"claude-1000/-work-demo/{SESSION}/scratchpad", "claude-1000/s/000000000042/scratchpad"]
APP = WatchApp("demo-watch", FakeSource(), "unused.daemon", 1, "0", "demo: ", "demo-watcher", files_dir_name="demo")


class Session:
    """What a watcher uses of `cc_blackbox.ActiveSession`, with the contract of its `tool_dir`."""

    def __init__(self, scratchpad: Path | None, session_id: str | None = SESSION) -> None:
        self.scratchpad = scratchpad
        self.session_id = session_id
        self.pid = 4242

    def tool_dir(self, name: str) -> Path | None:
        if self.scratchpad is None or not self.scratchpad.is_dir():
            return None
        path = self.scratchpad / name
        path.mkdir(exist_ok=True)
        return path


@pytest.fixture
def temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The temp dir of this process, and no base dir from the environment."""
    directory = tmp_path / "tmp"
    directory.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(directory))
    monkeypatch.delenv(APP.paths.base_dir_env, raising=False)
    return directory


def run_under(
    session: Any, script: list[Any], monkeypatch: pytest.MonkeyPatch, **kw: Any
) -> tuple[int, list[dict[str, Any]], str]:
    """Run a watch under `session`. Return its exit code, the events of its stream and its status lines."""
    out, err = io.StringIO(), io.StringIO()
    options = WatchOptions(until="note_added", events_stream="stdout", base_dir=kw.pop("base_dir", None))
    backend = kw.pop("backend", None) or ScriptedBackend(script)
    with monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", out)
        patched.setattr(cli, "find_session", lambda: session)
        patched.setattr(cli, "default_backend", lambda app, no_daemon: backend)
        code = run_watch(APP, kw.pop("target", TARGET), options, status=StatusOutput("", err), **kw)
    return code, [json.loads(line) for line in out.getvalue().splitlines()], err.getvalue()


def events_in(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def scratchpads(root: Path) -> list[Path]:
    return sorted(root.rglob("scratchpad"))


STARTED = {
    "snapshot": {"hash": "h1", "data": {"notes": 0}},
    "events": [daemon_event("watch_started", 0, summary={}, snapshot_hash="h1")],
}
NOTE = {"snapshot": {"hash": "h2", "data": {"notes": 1}}, "events": [daemon_event("note_added", 1)]}


@pytest.mark.parametrize("layout", LAYOUTS)
def test_the_files_go_to_the_scratchpad_the_session_uses(
    layout: str, temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pad = temp / layout
    pad.mkdir(parents=True)
    code, events, _ = run_under(Session(pad), [STARTED, NOTE], monkeypatch)
    assert code == 0
    assert events_in(pad / "demo" / "item" / "a" / "events.jsonl") == events
    assert scratchpads(temp) == [pad]


@pytest.mark.parametrize("layout", LAYOUTS)
def test_a_session_without_a_scratchpad_gets_a_dir_of_its_own_and_no_scratchpad(
    layout: str, temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ours = APP.paths.session_base_dir(Session(temp / layout))  # type: ignore[arg-type]
    other = APP.paths.session_base_dir(Session(None, OTHER_SESSION))  # type: ignore[arg-type]
    unnamed = APP.paths.session_base_dir(Session(None, None))  # type: ignore[arg-type]
    assert ours.name == SESSION and other.name == OTHER_SESSION and unnamed.name == "pid-4242"
    assert ours.parent == other.parent == APP.paths.session_base_dir(None) == APP.paths.base_dir()
    # A watcher of the same target in another session holds its dir, and does not get in the way.
    held = FileLock(other / "item" / "a" / cli.DIR_LOCK)
    assert held.try_acquire()
    try:
        code, events, _ = run_under(Session(temp / layout), [STARTED, NOTE], monkeypatch)
    finally:
        held.release()
    assert code == 0
    assert events_in(ours / "item" / "a" / "events.jsonl") == events
    assert scratchpads(temp) == []


def test_an_explicit_base_dir_wins_and_leaves_the_scratchpad_alone(
    tmp_path: Path, temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pad = temp / LAYOUTS[1]
    pad.mkdir(parents=True)
    session: Any = Session(pad)
    assert APP.paths.session_base_dir(session, tmp_path / "own") == tmp_path / "own"
    monkeypatch.setenv(APP.paths.base_dir_env, str(tmp_path / "env"))
    assert APP.paths.session_base_dir(session) == tmp_path / "env"
    assert list(pad.iterdir()) == []


def test_nothing_that_writes_creates_a_scratchpad(tmp_path: Path) -> None:
    pad = tmp_path / "s" / "000000000042" / "scratchpad"
    writes: list[Callable[[], object]] = [
        lambda: make_dirs(pad),
        lambda: make_dirs(pad / "demo" / "item"),
        lambda: atomic_write_text(pad / "demo" / "state.json", "{}"),
        lambda: FileLock(pad / "demo" / ".lock").try_acquire(),
        lambda: Changelog(pad / "demo", "item a").save_baseline("h", {}),
        lambda: Changelog(pad / "demo", "item a").append([Event("note_added", "item a", 1, "", {})]),
    ]
    for write in writes:
        with pytest.raises(ScratchpadMissing, match="scratchpad"):
            write()
    assert list(tmp_path.iterdir()) == []
    pad.mkdir(parents=True)
    for write in writes:
        write()


def test_a_base_dir_below_a_missing_scratchpad_is_refused(temp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    code, events, err = run_under(None, [STARTED], monkeypatch, base_dir=temp / LAYOUTS[0] / "demo")
    assert code == 1 and events == [] and "does not exist" in err
    assert scratchpads(temp) == []


class DeletingBackend(ScriptedBackend):
    """Runs `delete` before it answers the poll number `at`."""

    def __init__(self, script: list[Any], at: int, delete: Callable[[], object]) -> None:
        super().__init__(script)
        self.at, self.delete = at, delete

    def poll(self, client_id: str, cursors: dict[str, int], acks: dict[str, int]) -> dict[str, Any]:
        self.at -= 1
        if self.at == 0:
            self.delete()
        return super().poll(client_id, cursors, acks)


class StateWriter:
    """An app's writer with a file of its own."""

    def __init__(self, context: WriterContext) -> None:
        self.context = context
        self.closed = 0

    def snapshot(self, data: Any) -> None:
        atomic_write_text(self.context.resource_dir / "state.json", json.dumps(data))

    def attach(self, events: list[Event]) -> list[Event]:
        return events

    def close(self) -> None:
        self.closed += 1


@pytest.mark.parametrize("layout", LAYOUTS)
def test_a_scratchpad_deleted_during_the_watch_loses_no_later_event(
    layout: str, temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pad = temp / layout
    pad.mkdir(parents=True)
    writers: list[StateWriter] = []

    def writer(context: WriterContext) -> StateWriter:
        writers.append(StateWriter(context))
        return writers[-1]

    changed = {"events": [daemon_event("status_changed", 1)], "snapshot": {"hash": "h2", "data": {"notes": 0}}}
    backend = DeletingBackend([STARTED, changed, "restart", NOTE], 2, lambda: shutil.rmtree(pad.parent))
    code, events, err = run_under(Session(pad), [], monkeypatch, backend=backend, writer=writer)
    assert code == 0
    kinds = ["watch_started", "watch_degraded", "status_changed", "note_added", "watch_ended"]
    assert [e["kind"] for e in events] == kinds
    assert [e["seq"] for e in events] == [1, 2, 3, 4, 5]
    moved = events[1]["data"]
    assert moved["reason"] == "dir_gone" and moved["message"] in err
    new = Path(moved["dir"])
    assert new.is_relative_to(APP.paths.temp_base_dir(Session(None)))  # type: ignore[arg-type]
    assert events_in(Path(moved["changelog"])) == events[1:]
    # The restarted daemon gets the baseline from the new dir, so it reports what changed meanwhile.
    assert [baseline for baseline, _ in backend.subscriptions] == [None, {"notes": 0}]
    assert json.loads((new / "state.json").read_text()) == {"notes": 1}
    assert [w.closed for w in writers] == [1, 1]
    assert writers[1].context.resource_dir == new and new.is_relative_to(writers[1].context.base_dir)
    assert not pad.exists() and scratchpads(temp) == []


def test_a_scratchpad_deleted_before_the_last_event_keeps_that_event(
    temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pad = temp / LAYOUTS[1]
    pad.mkdir(parents=True)

    class Writer(StateWriter):
        def attach(self, events: list[Event]) -> list[Event]:
            if any(e.kind == "note_added" for e in events) and pad.exists():
                shutil.rmtree(pad)  # after the check at the start of the poll, before the append
            return events

    code, events, _ = run_under(Session(pad), [STARTED, NOTE], monkeypatch, writer=Writer)
    assert code == 0 and [e["kind"] for e in events] == ["watch_started", "note_added", "watch_ended"]
    (changelog,) = temp.rglob("events.jsonl")
    assert events_in(changelog) == events[1:]
    assert json.loads((changelog.parent / "baseline.json").read_text())["snapshot"] == {"notes": 1}
    assert not pad.exists()


def test_a_watch_that_ends_right_after_the_scratchpad_is_deleted_records_its_end(
    temp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pad = temp / LAYOUTS[0]
    pad.mkdir(parents=True)

    class Out(io.StringIO):
        def write(self, text: str) -> int:
            if '"note_added"' in text and pad.exists():
                shutil.rmtree(pad)  # after this event was recorded, before `--until` ends the watch
            return super().write(text)

    out = Out()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(cli, "find_session", lambda: Session(pad))
    monkeypatch.setattr(cli, "default_backend", lambda app, no_daemon: ScriptedBackend([STARTED, NOTE]))
    assert run_watch(APP, TARGET, WatchOptions(until="note_added", events_stream="stdout")) == 0
    (changelog,) = temp.rglob("events.jsonl")
    assert [e["kind"] for e in events_in(changelog)] == ["watch_ended"]
    assert [json.loads(line)["kind"] for line in out.getvalue().splitlines()][-1] == "watch_ended"
    assert not pad.exists()


def test_the_targets_of_one_watch_move_together(temp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pad = temp / LAYOUTS[1]
    pad.mkdir(parents=True)
    changelogs = [Changelog(pad / "demo" / name, f"item {name}") for name in ("a", "b")]
    for changelog in changelogs:
        changelog.save_baseline("h1", {"of": changelog.resource})
    shutil.rmtree(pad)
    new = temp / "new"
    shared = StateWriter(SimpleNamespace(resource_dir=new))  # type: ignore[arg-type]
    watcher = Watcher(
        WatchSettings(TARGET, ALL),
        ScriptedBackend([]),
        StdoutSink(io.StringIO()),
        changelogs[0],
        StatusOutput("", io.StringIO()),
        writer=shared,
        more=[WatchedTarget(Target("item", "b"), changelogs[1], shared)],
        move=lambda t: (Changelog(new / t.id, t.key), None),
    )
    watcher._move_from_deleted_scratchpad()
    for name in ("a", "b"):
        stored = Changelog(new / name, f"item {name}").load_baseline()
        assert stored is not None and stored.snapshot == {"of": f"item {name}"}
    assert shared.closed == 1
    assert watcher.changelog.dir == new / "a"


def test_a_watcher_without_a_place_to_move_to_ends_with_an_error(temp: Path) -> None:
    pad = temp / LAYOUTS[0]
    err = io.StringIO()
    watcher = Watcher(
        WatchSettings(TARGET, ALL),
        ScriptedBackend([STARTED]),
        StdoutSink(io.StringIO()),
        Changelog(pad / "demo", TARGET.key),
        StatusOutput("", err),
        clock=Ticks(),
    )
    assert watcher.run() == 1
    assert "does not exist" in err.getvalue()
    assert scratchpads(temp) == []


def test_the_real_session_of_cc_blackbox_has_the_same_contract(temp: Path) -> None:
    cc_blackbox = pytest.importorskip("cc_blackbox")
    pad = temp / LAYOUTS[1]
    fields: dict[str, Any] = {"scratchpad_dir": pad, "scratchpad_dirs": (pad,), "session_id": SESSION, "pid": 4242}
    session = SimpleNamespace(**fields)
    session.tool_dir = lambda name: cc_blackbox.ActiveSession.tool_dir(session, name)
    assert APP.paths.session_base_dir(session).name == SESSION  # type: ignore[arg-type]
    assert not pad.exists()
    pad.mkdir(parents=True)
    assert APP.paths.session_base_dir(session) == pad / "demo"  # type: ignore[arg-type]
