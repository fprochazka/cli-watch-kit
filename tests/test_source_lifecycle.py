"""The engine tells the source when it lets a target go (`Source.release`) and when it stops (`Source.aclose`),
also when a subscribe fails after the engine acquired its resource."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Coroutine, Mapping, Sequence
from typing import Any

import pytest

from cli_watch_kit.app import WatchApp
from cli_watch_kit.client import InProcessBackend
from cli_watch_kit.daemon.engine import Engine
from cli_watch_kit.events import LIFECYCLE_KINDS
from cli_watch_kit.source import PollContext, PollItem, PollOutcome, Target
from conftest import Clock
from fakeapp.source import FakeSource, Snapshot, World

ITEM = Target("item", "a")
BOX = Target("box", "x")
ALL_ITEM = frozenset({"status_changed", "note_added"})


def run[T](coro: Coroutine[Any, Any, T]) -> T:
    return asyncio.run(coro)


def released_keys(source: FakeSource) -> list[str]:
    return [key for key, _ in source.released]


def test_the_last_unsubscribe_releases_the_target_once_with_its_state(clock: Clock) -> None:
    source = FakeSource(World(items={"a": {}}))
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        first = await engine.subscribe("client-a", ITEM, ALL_ITEM)
        second = await engine.subscribe("client-b", ITEM, ALL_ITEM)
        await engine.poll_due_once()
        state = engine.resources[ITEM.key].state
        engine.unsubscribe("client-a", first["subscription_id"])
        assert source.released == []
        engine.unsubscribe("client-b", second["subscription_id"])
        assert source.released == [(ITEM.key, {"polls": 1})]
        assert source.released[0][1] is state
        # An unknown or repeated unsubscribe releases nothing more.
        engine.unsubscribe("client-b", second["subscription_id"])
        assert released_keys(source) == [ITEM.key]

    run(scenario())


def test_an_expired_lease_releases_the_target_once(clock: Clock) -> None:
    source = FakeSource(World(items={"a": {}}))
    engine = Engine(source, clock=clock)
    run(engine.subscribe("client-a", ITEM, ALL_ITEM))
    clock.advance(21)
    engine.reap(clock())
    engine.reap(clock())
    assert released_keys(source) == [ITEM.key]


def test_a_child_is_released_when_its_parent_drops_it_and_when_the_parent_goes(clock: Clock) -> None:
    world = World(items={"a": {"status": "open"}, "b": {"status": "open"}}, boxes={"x": ["a"]})
    source = FakeSource(world)
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        sub = await engine.subscribe("client-a", BOX, frozenset({"box_changed", "status_changed"}))
        await engine.poll_due_once()
        await engine.poll_due_once()
        world.boxes["x"] = ["b"]
        clock.advance(10)
        await engine.poll_due_once()
        assert released_keys(source) == ["item a"]
        engine.unsubscribe("client-a", sub["subscription_id"])
        assert released_keys(source) == ["item a", "box x", "item b"]
        assert not engine.resources

    run(scenario())


def test_a_child_still_held_by_a_subscriber_is_not_released_with_its_parent(clock: Clock) -> None:
    source = FakeSource(World(items={"a": {"status": "open"}}, boxes={"x": ["a"]}))
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        box = await engine.subscribe("client-a", BOX, frozenset({"status_changed"}))
        item = await engine.subscribe("client-b", ITEM, ALL_ITEM)
        await engine.poll_due_once()
        engine.unsubscribe("client-a", box["subscription_id"])
        assert released_keys(source) == ["box x"]
        engine.unsubscribe("client-b", item["subscription_id"])
        assert released_keys(source) == ["box x", "item a"]

    run(scenario())


class RaisingSource(FakeSource):
    def release(self, target: Target, state: dict[str, Any]) -> None:
        super().release(target, state)
        raise RuntimeError("a bug in release")

    async def aclose(self) -> None:
        await super().aclose()
        raise RuntimeError("a bug in aclose")


def test_a_raising_release_is_logged_and_the_target_is_still_let_go(
    clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    source = RaisingSource(World(items={"a": {}, "b": {}}))
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        sub = await engine.subscribe("client-a", ITEM, ALL_ITEM)
        other = await engine.subscribe("client-a", Target("item", "b"), ALL_ITEM)
        with caplog.at_level(logging.ERROR):
            assert engine.unsubscribe("client-a", sub["subscription_id"])
        assert ITEM.key not in engine.resources and "item b" in engine.resources
        assert "releasing item a in the source failed" in caplog.text
        clock.advance(10)
        await engine.poll_due_once()
        assert engine.poll("client-a", {other["subscription_id"]: 0})["events"]

    run(scenario())


def test_a_raising_aclose_is_logged_and_the_engine_still_stops(caplog: pytest.LogCaptureFixture) -> None:
    source = RaisingSource(World(items={"a": {}}))
    engine = Engine(source)

    async def scenario() -> None:
        stop = asyncio.Event()
        task = asyncio.create_task(engine.run(stop))
        await asyncio.sleep(0)
        stop.set()
        engine._kick()
        with caplog.at_level(logging.ERROR):
            await task

    run(scenario())
    assert source.closed == 1
    assert "closing the source failed" in caplog.text


class GatedSource(FakeSource):
    """A source whose poll waits for a gate, then starts a "process" in the resource's state unless the target was
    released meanwhile, as the README tells a source with processes to do."""

    def __init__(self, world: World) -> None:
        super().__init__(world)
        self.gate = asyncio.Event()
        self.polling = asyncio.Event()
        self.cancelled = False
        self.cancelled_before_aclose = False

    async def poll(self, batch: Sequence[PollItem[Snapshot]], ctx: PollContext) -> Mapping[str, PollOutcome[Snapshot]]:
        self.polling.set()
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        for item in batch:
            if not item.state.get("released"):
                item.state["process"] = "started"
        return await super().poll(batch, ctx)

    def release(self, target: Target, state: dict[str, Any]) -> None:
        super().release(target, state)
        state["released"] = True

    async def aclose(self) -> None:
        self.cancelled_before_aclose = self.cancelled
        await super().aclose()


def test_a_poll_in_flight_finishes_after_the_release_into_the_released_state(clock: Clock) -> None:
    source = GatedSource(World(items={"a": {}}))
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        sub = await engine.subscribe("client-a", ITEM, ALL_ITEM)
        polling = asyncio.create_task(engine.poll_due_once())
        await source.polling.wait()
        released_state = engine.resources[ITEM.key].state
        engine.unsubscribe("client-a", sub["subscription_id"])
        assert released_keys(source) == [ITEM.key]
        source.gate.set()
        await polling
        # The poll finished after the release: its state is the released one, and the mark kept the process off.
        assert released_state == {"released": True, "polls": 1}
        assert not engine.resources
        # A new subscription gets a new resource with a new state.
        await engine.subscribe("client-a", ITEM, ALL_ITEM)
        assert engine.resources[ITEM.key].state == {}
        assert released_keys(source) == [ITEM.key]

    run(scenario())


def test_the_engine_closes_the_source_once_after_cancelling_the_polls_in_flight() -> None:
    source = GatedSource(World(items={"a": {}}))
    engine = Engine(source)

    async def scenario() -> None:
        stop = asyncio.Event()
        task = asyncio.create_task(engine.run(stop))
        await engine.subscribe("client-a", ITEM, ALL_ITEM)
        engine._kick()
        await asyncio.wait_for(source.polling.wait(), 5)
        stop.set()
        engine._kick()
        await task

    run(scenario())
    assert source.closed == 1 and source.cancelled_before_aclose
    # Stopping the engine does not release each resource; aclose is the source's cue to stop everything.
    assert source.released == []


def test_the_in_process_backend_releases_on_unsubscribe_and_closes_the_source_on_close() -> None:
    source = FakeSource(World(items={"a": {"status": "open"}}))
    backend = InProcessBackend(WatchApp("inproc", source, "unused.daemon", 1, "0", "inproc: ", "inproc-watcher"))
    try:
        sid, _ = backend.subscribe("c", ITEM, ALL_ITEM, None, {}, {})
        backend.unsubscribe("c", sid)
        assert released_keys(source) == [ITEM.key]
        assert source.closed == 0
    finally:
        backend.close()
    assert source.closed == 1


class BrokenSnapshotSource(FakeSource):
    """A source whose encode() or summary() can be made to raise."""

    def __init__(self, world: World) -> None:
        super().__init__(world)
        self.broken: str | None = None

    def encode(self, snapshot: Snapshot) -> Any:
        if self.broken == "encode":
            raise RuntimeError("a bug in encode()")
        return super().encode(snapshot)

    def summary(self, target: Target, snapshot: Snapshot | None) -> dict[str, Any]:
        if self.broken == "summary":
            raise RuntimeError("a bug in summary()")
        return super().summary(target, snapshot)


def test_a_subscribe_whose_encode_fails_releases_the_new_resource_and_polls_nothing(clock: Clock) -> None:
    source = BrokenSnapshotSource(World(items={"a": {"status": "open"}}))
    source.broken = "encode"
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        idle_since = engine.idle_for(clock())
        with pytest.raises(RuntimeError, match="a bug in encode"):
            await engine.subscribe("client-a", ITEM, ALL_ITEM, baseline={"status": "open", "notes": 0})
        assert released_keys(source) == [ITEM.key]
        assert not engine.resources and not engine.subscriptions
        assert engine.idle_for(clock()) == idle_since
        clock.advance(100)
        await engine.poll_due_once()
        assert source.calls == []

    run(scenario())


def test_a_subscribe_whose_summary_fails_is_taken_back_and_the_resource_stays_with_its_holder(clock: Clock) -> None:
    source = BrokenSnapshotSource(World(items={"a": {"status": "open"}}))
    engine = Engine(source, clock=clock)

    async def scenario() -> None:
        first = await engine.subscribe("client-a", ITEM, frozenset({"status_changed"}))
        await engine.poll_due_once()
        source.broken = "summary"
        with pytest.raises(RuntimeError, match="a bug in summary"):
            await engine.subscribe("client-b", ITEM, ALL_ITEM)
        res = engine.resources[ITEM.key]
        assert res.subscriptions == {first["subscription_id"]}
        assert res.events == frozenset({"status_changed", *LIFECYCLE_KINDS})
        assert source.released == []
        engine.unsubscribe("client-a", first["subscription_id"])
        assert released_keys(source) == [ITEM.key]
        calls = len(source.calls)
        clock.advance(100)
        await engine.poll_due_once()
        assert len(source.calls) == calls

    run(scenario())
