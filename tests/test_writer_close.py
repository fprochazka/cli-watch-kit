"""The watcher closes the app's writers exactly once on every end of a watch, whatever ended it."""

from __future__ import annotations

import io
import os
import signal
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cli_watch_kit.changelog import Changelog
from cli_watch_kit.client import BackendError, WatchedTarget, Watcher, WatchSettings
from cli_watch_kit.events import Event
from cli_watch_kit.sinks import StatusOutput, StdoutSink
from cli_watch_kit.source import Params, Target
from test_watcher import ALL, TARGET, ScriptedBackend, Ticks, daemon_event, lines_of

OTHER = Target("item", "b")
STARTED = [daemon_event("watch_started", 0, summary={}, snapshot_hash="h1")]


class ClosingWriter:
    """Records its calls; `fail_on` names the call that raises."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.fail_on = fail_on
        self.snapshots = 0
        self.closed = 0

    def snapshot(self, data: Any) -> None:
        self.snapshots += 1

    def attach(self, events: list[Event]) -> list[Event]:
        if self.fail_on == "attach" and events:
            raise RuntimeError("attach broke")
        return events

    def close(self) -> None:
        self.closed += 1
        if self.fail_on == "close":
            raise RuntimeError("close broke")


class Abort(BaseException):
    """Not an `Exception`, as `SystemExit` is not."""


class AbortingWriter(ClosingWriter):
    def close(self) -> None:
        self.closed += 1
        raise Abort


class PlainWriter:
    """A writer as the glab, slack and linear CLIs have them: no `close()`."""

    def __init__(self) -> None:
        self.attached = 0

    def snapshot(self, data: Any) -> None:
        pass

    def attach(self, events: list[Event]) -> list[Event]:
        self.attached += len(events)
        return events


class RecordingSink(StdoutSink):
    def __init__(self, stream: io.StringIO, alive: bool = True) -> None:
        super().__init__(stream)
        self._alive = alive
        self.closed = 0

    def alive(self) -> bool:
        return self._alive

    def close(self) -> None:
        self.closed += 1


class TwoTargetBackend:
    """Answers polls of several subscriptions: each step maps a target key to the daemon's events for it."""

    def __init__(self, script: list[dict[str, list[dict[str, Any]]]]) -> None:
        self.script = iter(script)
        self.sids: dict[str, str] = {}

    def describe(self) -> str:
        return "two targets"

    def subscribe(
        self,
        client_id: str,
        target: Target,
        events: frozenset[str],
        baseline: Any,
        params: Params,
        source_options: Mapping[str, Any],
    ) -> tuple[str, int]:
        self.sids[target.key] = f"sub-{target.key}"
        return self.sids[target.key], 0

    def poll(self, client_id: str, cursors: dict[str, int], acks: dict[str, int]) -> dict[str, Any]:
        step = next(self.script, {})
        return {"events": {self.sids[key]: events for key, events in step.items()}, "next_poll_ms": 0}

    def unsubscribe(self, client_id: str, subscription_id: str) -> None:
        pass

    def call(self, op: str, payload: Mapping[str, Any], params: Params | None = None) -> dict[str, Any]:
        raise AssertionError("no op expected")

    def begin_shutdown(self) -> None:
        pass

    def close(self) -> None:
        pass


def watcher(
    tmp_path: Path,
    backend: Any,
    writer: Any,
    settings: WatchSettings | None = None,
    sink: RecordingSink | None = None,
    status: io.StringIO | None = None,
    more: list[WatchedTarget] | None = None,
) -> Watcher:
    return Watcher(
        settings or WatchSettings(TARGET, ALL, timeout=40),
        backend,
        sink or RecordingSink(io.StringIO()),
        Changelog(tmp_path / "a", TARGET.key),
        StatusOutput("test: ", status or io.StringIO()),
        writer=writer,
        clock=Ticks(),
        more=more or [],
    )


def test_a_watch_ended_by_the_daemon_closes_the_writer_once(tmp_path: Path) -> None:
    writer = ClosingWriter()
    backend = ScriptedBackend([STARTED, [daemon_event("watch_ended", 1, reason="not_found", message="gone")]])
    assert watcher(tmp_path, backend, writer).run() == 1
    assert writer.closed == 1


def test_until_closes_the_writer_once(tmp_path: Path) -> None:
    writer = ClosingWriter()
    backend = ScriptedBackend([STARTED, [daemon_event("status_changed", 1, to="done")]])
    settings = WatchSettings(TARGET, ALL, until="status_changed")
    assert watcher(tmp_path, backend, writer, settings).run() == 0
    assert writer.closed == 1


def test_the_timeout_closes_the_writer_once(tmp_path: Path) -> None:
    writer = ClosingWriter()
    out = io.StringIO()
    settings = WatchSettings(TARGET, ALL, timeout=3)
    assert watcher(tmp_path, ScriptedBackend([STARTED]), writer, settings, RecordingSink(out)).run() == 0
    assert lines_of(out)[-1]["data"] == {"reason": "timeout"}
    assert writer.closed == 1


def test_idle_after_closes_the_writer_once(tmp_path: Path) -> None:
    writer = ClosingWriter()
    out = io.StringIO()
    snapshot = {"hash": "h1", "data": {"status": "open", "notes": 0}}
    backend = ScriptedBackend([{"events": STARTED, "snapshot": snapshot}])
    settings = WatchSettings(TARGET, ALL, idle_after=5)
    assert watcher(tmp_path, backend, writer, settings, RecordingSink(out)).run() == 0
    assert lines_of(out)[-1]["data"]["reason"] == "idle"
    assert writer.snapshots == 1 and writer.closed == 1


def test_a_gone_session_closes_the_writer_once(tmp_path: Path) -> None:
    writer = ClosingWriter()
    out = io.StringIO()
    assert watcher(tmp_path, ScriptedBackend([STARTED]), writer, sink=RecordingSink(out, alive=False)).run() == 0
    assert lines_of(out)[-1]["data"] == {"reason": "session_gone"}
    assert writer.closed == 1


def test_a_signal_closes_the_writer_once(tmp_path: Path) -> None:
    class SignalledBackend(ScriptedBackend):
        def poll(self, client_id: str, cursors: dict[str, int], acks: dict[str, int]) -> dict[str, Any]:
            if len(self.cursors) == 1:
                os.kill(os.getpid(), signal.SIGTERM)
            return super().poll(client_id, cursors, acks)

    writer = ClosingWriter()
    out = io.StringIO()
    assert watcher(tmp_path, SignalledBackend([STARTED]), writer, sink=RecordingSink(out)).run() == 0
    assert lines_of(out)[-1]["data"] == {"reason": "signal SIGTERM"}
    assert writer.closed == 1


def test_a_backend_error_closes_the_writer_once(tmp_path: Path) -> None:
    class BrokenBackend(ScriptedBackend):
        def poll(self, client_id: str, cursors: dict[str, int], acks: dict[str, int]) -> dict[str, Any]:
            raise BackendError("the token was refused", "auth")

    writer = ClosingWriter()
    assert watcher(tmp_path, BrokenBackend([]), writer).run() == 1
    assert writer.closed == 1


def test_an_exception_from_attach_closes_the_writer_and_the_sink_once(tmp_path: Path) -> None:
    writer = ClosingWriter(fail_on="attach")
    sink = RecordingSink(io.StringIO())
    with pytest.raises(RuntimeError, match="attach broke"):
        watcher(tmp_path, ScriptedBackend([STARTED]), writer, sink=sink).run()
    assert writer.closed == 1 and sink.closed == 1


def test_an_exception_before_the_first_poll_closes_the_writer_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unreadable(self: Changelog) -> None:
        raise OSError("baseline unreadable")

    monkeypatch.setattr(Changelog, "load_baseline", unreadable)
    writer = ClosingWriter()
    with pytest.raises(OSError, match="baseline unreadable"):
        watcher(tmp_path, ScriptedBackend([STARTED]), writer).run()
    assert writer.closed == 1


def test_a_writer_without_close_still_works(tmp_path: Path) -> None:
    writer = PlainWriter()
    out = io.StringIO()
    settings = WatchSettings(TARGET, ALL, timeout=3)
    assert watcher(tmp_path, ScriptedBackend([STARTED]), writer, settings, RecordingSink(out)).run() == 0
    assert [e["kind"] for e in lines_of(out)] == ["watch_started", "watch_ended"]
    assert writer.attached == 1


def test_a_failing_close_is_reported_and_the_other_writers_and_the_sink_are_still_closed(tmp_path: Path) -> None:
    failing, other, third_writer = ClosingWriter(fail_on="close"), ClosingWriter(), ClosingWriter()
    third = Target("item", "c")
    sink = RecordingSink(io.StringIO())
    status = io.StringIO()
    backend = TwoTargetBackend([{TARGET.key: STARTED, OTHER.key: STARTED, third.key: STARTED}])
    more = [
        WatchedTarget(OTHER, Changelog(tmp_path / "b", OTHER.key), other),
        WatchedTarget(third, Changelog(tmp_path / "c", third.key), third_writer),
    ]
    settings = WatchSettings(TARGET, ALL, timeout=3)
    assert watcher(tmp_path, backend, failing, settings, sink, status, more).run() == 0
    assert (failing.closed, other.closed, third_writer.closed, sink.closed) == (1, 1, 1, 1)
    assert "closing the writer of item a failed: RuntimeError('close broke')" in status.getvalue()


def test_a_writer_shared_by_two_targets_is_closed_once(tmp_path: Path) -> None:
    shared = ClosingWriter()
    backend = TwoTargetBackend([{TARGET.key: STARTED, OTHER.key: STARTED}])
    more = [WatchedTarget(OTHER, Changelog(tmp_path / "b", OTHER.key), shared)]
    assert watcher(tmp_path, backend, shared, WatchSettings(TARGET, ALL, timeout=3), more=more).run() == 0
    assert shared.closed == 1


def test_a_target_that_ends_first_has_its_writer_closed_once_with_the_others_at_the_end(tmp_path: Path) -> None:
    first, second = ClosingWriter(), ClosingWriter()
    backend = TwoTargetBackend(
        [
            {TARGET.key: STARTED, OTHER.key: STARTED},
            {TARGET.key: [daemon_event("watch_ended", 1, reason="closed")]},
        ]
    )
    more = [WatchedTarget(OTHER, Changelog(tmp_path / "b", OTHER.key), second)]
    assert watcher(tmp_path, backend, first, WatchSettings(TARGET, ALL, timeout=6), more=more).run() == 0
    assert (first.closed, second.closed) == (1, 1)


def test_a_base_exception_from_close_still_closes_the_others_and_the_sink_and_restores_the_handlers(
    tmp_path: Path,
) -> None:
    aborting, other = AbortingWriter(), ClosingWriter()
    sink = RecordingSink(io.StringIO())
    status = io.StringIO()
    backend = TwoTargetBackend([{TARGET.key: STARTED, OTHER.key: STARTED}])
    more = [WatchedTarget(OTHER, Changelog(tmp_path / "b", OTHER.key), other)]
    before = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    with pytest.raises(Abort):
        watcher(tmp_path, backend, aborting, WatchSettings(TARGET, ALL, timeout=3), sink, status, more).run()
    assert (aborting.closed, other.closed, sink.closed) == (1, 1, 1)
    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before
    assert "closing the writer of item a failed: Abort()" in status.getvalue()
