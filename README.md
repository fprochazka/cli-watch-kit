# cli-watch-kit

A library for building a `watch` command into a CLI. The CLI says how to poll its API and how to diff two snapshots into events; the library does the rest:

- one JSON event per line on stdout (or a message into the Claude Code session that started the watch), with a status header on stderr;
- `--events` / `--exclude-events` filters with groups, `--until`, `--timeout`, `--idle-after`, and the app's own threshold events computed from time;
- a changelog (`events.jsonl`) and a baseline per watched resource, so a watcher resumes its numbering and never reports a change twice;
- one shared daemon per user and app that polls each resource once for all its watchers, batches resources of one account into one API call, paces every account on a rate budget with several dimensions (requests and complexity points, for example), and survives the watcher that started it;
- a `daemon status|stop|logs` command group.

It was extracted from the `glab-watch` command of [glab-cli-extras](https://github.com/fprochazka/glab-cli-extras).

## Installation

Requires Python 3.12+. The core depends only on click.

```bash
uv add cli-watch-kit                  # stdout only
uv add 'cli-watch-kit[claude-code]'   # also messages into a Claude Code session, through cc-blackbox
```

## Concepts

- A **source** (`cli_watch_kit.source.Source`) polls **targets** (`Target(kind, id, data)`), such as `issue ABC-123`. Its `poll()` gets a batch of `PollItem`s (target, previous snapshot, the event kinds anyone wants) and returns a `PollOutcome` per target: the new snapshot, the events, an optional end, or a per-target error (`NotFound`, `Unauthorized`, `RateLimited`, `Transient`). The diff should be a pure function the CLI tests on its own. A poll without a previous snapshot is the baseline and reports nothing.
- **Keep the snapshot stable.** The engine hashes `encode(snapshot)` after every poll, and a new hash is what sends the snapshot to the watchers again (and rewrites their `baseline.json`); after a restart, an equal hash is what drops a repeated `watch_started`. So the snapshot holds only what the diff compares, and stays the same while nothing changed. Volatile values (fetch times, ETags, rate-limit readings, cursors, request counts) belong in `PollItem.state`.
- `PollItem.state` is a dict private to one resource that lives as long as the resource: the place for an ETag, work held back for a later poll, or a stateful poller object. It starts empty after a daemon restart; only the snapshot survives one.
- **Releasing a target and closing the source.** When the engine lets a resource go (its last subscriber unsubscribed or its lease expired, or a parent dropped it as a child), it removes the resource and then calls `Source.release(target, state)` once, with that resource's `PollItem.state`. That is the place to stop what the source keeps in `state`, such as a process or a connection. A later subscription to the same target gets a new resource with an empty `state`.
  - `release` is synchronous and runs on the engine's event loop, so it must not block: it schedules async cleanup as a task.
  - A poll of the target may still be in flight when it is released, and may put objects into `state` afterwards. Every `await` in `poll()`, such as `create_subprocess_exec`, is a point where `release` can run. So a source that starts processes in `poll()` sets a released mark in `state` in `release`, checks the mark after it started a process, and stops that process at once if the target was released meanwhile. A poll cancelled at shutdown while it awaits `create_subprocess_exec` can leave a child process without a `Process` object to stop.
  - When the engine stops (a daemon `stop`, a `drain`, the idle exit, or the end of a `--no-daemon` watcher), it cancels the polls in flight and then awaits `Source.aclose()` once. It does not call `release` for each resource first, so a source that starts processes keeps its own registry of them for `aclose`.
  - Cleanup that `release` scheduled can be lost at shutdown: the daemon's `asyncio.run` cancels the tasks still pending when it ends, and a task cancelled before it first ran never runs (a terminate, wait, kill task can lose its kill). With `--no-daemon`, the tasks still pending when the engine's loop ends never run. So a source keeps a released process, or its cleanup task, in its registry until the cleanup has finished, and `aclose` awaits the cleanup tasks still pending as well as stopping the live processes.
  - What either hook raises is logged and does not break the engine.
- **Source options** are what a watcher asks of the source besides event kinds (glab's `--logs=failed|all|none`, for example). `run_watch(source_options=...)` sends them with the subscription, `Source.check_options` validates them, and `PollItem.options` holds those of every subscriber and parent, each once, for the source to merge. A parent asks its children for kinds and options with `Wants(events, options)`.
- An **account** (`Source.account(target, params)`) is whose rate limit a poll spends. Targets of different accounts never share a call or a budget.
- Targets of one account with the same **batch key** (`Source.batch_key`) that are due within `coalesce_window` seconds go into one `poll()` call; the first poll of a new target waits up to that window (`baseline_wait`), so watchers that start a few seconds apart share it, split so that no call costs more than `batch_cost_cap`. `cost(batch)` estimates a call's cost per budget dimension; the source reports what the API said through `ctx.budget.observe(...)` and, when it knows what each response really cost (an ETag 304, a complexity header), charges that with `ctx.spend(...)`; the engine then gives back its estimate for those dimensions. An API client shared by the polls of an account finds the poll it serves with `PollContext.current()`. A poll that handles a 429 itself, for a side request it tries again later, reports it with `ctx.rate_limited(retry_after)`, so the engine still blocks the account and does not count the poll as a success.
- **Rate limits per endpoint.** An API that limits each endpoint on its own (Slack limits every method separately) declares a budget dimension per endpoint, lets `cost()` spend on the dimension of the endpoint a poll calls, and names it with the 429: `RateLimited(message, retry_after, dimension="replies")` or `ctx.rate_limited(retry_after, dimension="replies")`. Only that dimension is then blocked for the `Retry-After` and backs off on repeated 429s; polls whose cost does not use it go on. Without `dimension` a 429 blocks the whole account, as before. A dimension that is neither declared in `Source.dimensions` nor used by a cost so far is a bug: `ctx.rate_limited` raises `ValueError`, and a `RateLimited` with it blocks the whole account and says so in `watch_degraded` and the daemon log.
- **Params** are what a watcher sends along with its subscription, such as an API key. They travel over the daemon's private socket (`0600` in a `0700` dir), reach the source per account, and never appear in the status or the log. Before it sends any, the watcher checks that the state dir and the socket (or the TCP endpoint file) belong to the user and that nobody else can write them, and over TCP that a daemon still holds the lock, so a stale port gets no token. The daemon log is `0600` too. The latest params of an account win, so `Source.account()` must check the key it gets (and raise `Unauthorized` for a bad one): otherwise one watcher with a wrong key would break the account's other watchers.
- The **catalog** (`KindCatalog`) names the event kinds per resource kind, the groups of the filter options, and the threshold kinds the watcher computes itself. `watch_started`, `watch_degraded` and `watch_ended` are always reported.
- A **writer** (`cli_watch_kit.client.Writer`) is the app's part of the watcher: `snapshot(data)` writes its files from each new snapshot, such as a state file, and `attach(events)` adds paths to `Event.artifacts`. The watcher calls both on its main thread inside the poll loop, so neither may block. A writer may also have a `close()` method. The watcher calls it exactly once per writer when the watch ends, whatever ended it: `watch_ended` from the daemon, `--until`, `--timeout`, `--idle-after`, a signal, `session_gone`, a backend error or an exception. It runs after the watcher unsubscribed and before the sink is closed. `close()` must be quick and idempotent. What it raises goes to the status output and does not keep the other writers or the sink from being closed. A writer that starts processes or threads starts them on its first `snapshot()`, not in its constructor, because a writer whose watcher never ran is never closed.

## A minimal source and CLI

```python
# my_cli/watch.py
from collections.abc import Mapping, Sequence
from typing import Any

import click

from cli_watch_kit.app import WatchApp
from cli_watch_kit.budget import DimensionSpec
from cli_watch_kit.cli import WatchOptions, daemon_group, run_watch, watch_options
from cli_watch_kit.events import KindCatalog, RawEvent
from cli_watch_kit.source import NotFound, Params, PollContext, PollItem, PollOutcome, Source, Target

type Snapshot = dict[str, Any]


class IssueSource(Source[Snapshot]):
    catalog = KindCatalog({"issue": ("state_changed",)}, groups={"status": ("state_changed",)})
    dimensions = {
        "requests": DimensionSpec(per_minute=40),
        "complexity": DimensionSpec(per_minute=50_000, burst=10_000),
    }
    batch_cost_cap = {"complexity": 5_000}

    async def account(self, target: Target, params: Params) -> str:
        return await whoami(params["api_key"])  # the user the key belongs to

    def batch_key(self, target: Target) -> str:
        return "issues"  # every issue of an account in one request

    def interval(self, target: Target, snapshot: Snapshot | None) -> float:
        return 30.0

    def cost(self, batch: Sequence[PollItem[Snapshot]]) -> Mapping[str, float]:
        return {"requests": 1, "complexity": 20 * len(batch)}

    async def poll(self, batch: Sequence[PollItem[Snapshot]], ctx: PollContext) -> Mapping[str, PollOutcome[Snapshot]]:
        found = await fetch_issues(ctx.params["api_key"], [item.target.id for item in batch])  # raise RateLimited etc.
        outcomes = {}
        for item in batch:
            issue = found.get(item.target.id)
            if issue is None:
                outcomes[item.key] = PollOutcome(error=NotFound(f"no issue {item.target.id}"))
                continue
            events = diff(item.snapshot, issue) if item.snapshot is not None else []  # list[RawEvent]
            ended = "completed" if issue["state"] == "Done" else None
            outcomes[item.key] = PollOutcome(issue, events, ended=ended)
        return outcomes


APP = WatchApp(
    name="my-cli-watch",
    source=IssueSource,  # or an instance; a callable is called once, when needed
    daemon_module="my_cli.watch_daemon",
    app_protocol=1,
    version="1.0.0",
    status_prefix="my-cli watch: ",
    envelope_tag="my-cli-watcher",
    command="my-cli watch",
    files_dir_name="my-cli",  # <scratchpad>/my-cli/issue/ABC-123/events.jsonl; default: the name
)


@click.group()
def watch() -> None:
    """Watch issues."""


@watch.command()
@click.argument("issue_id")
@watch_options
def issue(issue_id: str, options: WatchOptions) -> None:
    raise SystemExit(run_watch(APP, Target("issue", issue_id), options, params={"api_key": api_key()}))


watch.add_command(daemon_group(APP))
```

```python
# my_cli/watch_daemon.py: what `python -m my_cli.watch_daemon` runs
from cli_watch_kit.daemon import main
from my_cli.watch import APP

if __name__ == "__main__":
    main(APP)
```

**Several targets in one watch.** `run_watch` takes a list of targets of one kind instead of one target (`my-cli watch issue ABC-1 ABC-2`), and watches them in one process with one event stream: each event names its target in `resource` (in a Claude Code message, the envelope does, one message per resource under one rate limit). Each target keeps its own resource dir, changelog, baseline and `seq` numbering, and the header prints `resource:`, `dir:` and `changelog:` for each. A target that ends drops out; the watch ends when all of them ended, or for all at once on `--until` (the first such event of any target), `--timeout`, `--idle-after` (nothing from any target for that long) or a stop. It exits with 1 when any target ended with an error, such as `not_found`. A target given twice is watched once. Timers are per target, so with several targets `timers` must be a function that makes them for a target. A CLI that uses `Watcher` directly passes the other targets as `more=[WatchedTarget(target, changelog, writer, timers), ...]`.

```python
@watch.command()
@click.argument("issue_ids", nargs=-1, required=True)
@watch_options
def issue(issue_ids: tuple[str, ...], options: WatchOptions) -> None:
    targets = [Target("issue", issue_id) for issue_id in issue_ids]
    raise SystemExit(run_watch(APP, targets, options, params={"api_key": api_key()}))
```

`run_watch` also takes `enabled_thresholds` and `timers` (the app's `ClientTimer`s for threshold kinds), `also_subscribe` (kinds the daemon should track for a timer without the watcher reporting them), a `writer` factory for the app's own files in the resource dir (called once per target, it gets a `WriterContext` with the base and resource dirs, the target, the backend for extra ops and the status output), `resource_dir`, `readme`, `sender_name`, `restart` and extra `header` lines. Only one watcher at a time writes a resource dir: a second watcher of the same target into the same base dir waits up to 5 s for the first one to finish, then exits with 1 and says so, and runs with its own `--base-dir`. Watchers of one target in different base dirs, such as two Claude Code sessions with their own scratchpads, always work: they share one resource of the daemon, and each gets every event into its own files and stream, also across a daemon restart or drain, one of them ending first, or one starting later. A CLI on another framework fills a `WatchOptions` itself, or uses `cli_watch_kit.client.Watcher` directly; that one takes no lock, so the CLI must keep two watchers of one resource out of the same dir itself.

An app with requests the daemon should serve within the budget (fetching a log for a watcher, for example) puts them in `Source.ops`; a watcher calls them with `backend.call(op, payload, params)`. A source whose targets relay other targets (an MR and its head pipeline) returns them from `Source.children`.

## The daemon

- The first watcher starts the daemon with `python -m <daemon_module>` under a spawn lock. The daemon forks once more, so a tool that kills the watcher's whole process tree does not kill it, and holds a lock for its lifetime; a second one exits at once.
- IPC is one NDJSON request and response per connection over a Unix socket under `$XDG_RUNTIME_DIR/<name>/` (or `$TMPDIR`, or the temp dir). Windows, or `<PREFIX>TRANSPORT=tcp`, uses loopback TCP with a token in a private file. The socket name carries the library's and the app's protocol versions (`daemon-l1-a1.sock`), so incompatible daemons never meet.
- Each watcher polls the daemon every 5 s, which renews its lease; a subscription not renewed for 20 s is dropped. Watchers of one target in one account share one resource, which keeps its last 500 events. The daemon exits 30 s after its last subscription.
- Each account has a token bucket per budget dimension, refilled at half of `remaining / (reset - now)` once the source reports readings. A 429 (`RateLimited`) blocks the account (or only the dimension it names) for its `Retry-After` and backs off exponentially. When the watched resources would exceed any dimension, all their intervals stretch by the same factor. Errors are reported once per kind as `watch_degraded`, with exponential backoff per resource.
- After a daemon crash, the watcher starts a new daemon and resubscribes with its baseline, so the new daemon reports only what changed meanwhile, and the watcher drops a repeated `watch_started`. When another watcher already brought the resource back, the engine diffs the baseline against the current snapshot with `Source.diff`, so every resubscriber gets the gap; the same holds for a watcher whose lease expired. A resubscribe that fails for a reason that may pass (the API unreachable after a suspend) is retried with a backoff. Leases run on a monotonic clock.
- **Upgrades:** `hello` returns the library and app versions and a stamp of the installed code (a fingerprint and the newest file time of both packages). A watcher with newer code asks an older daemon to `drain` (stop) and starts a current one; the old daemon's watchers resubscribe from their baselines. A watcher with older code uses a newer daemon as it is. This also covers editable installs, where the code changes without a version.
- `--no-daemon` runs the same engine and request handler in a thread of the watcher, with a private budget.
- `--no-daemon` and the daemon build their engine the same way (`Engine.for_app`), from `WatchApp.client_poll_ms` and `lease_timeout` and the environment. For tests, `APP.with_overrides(source=..., client_poll_ms=..., lease_timeout=...)` returns a copy of the app with another source and settings, to run with `WatchOptions(no_daemon=True)`.
- **A hung daemon** (it holds its lock but answers nothing) is replaced: a watcher whose polls time out 3 times in a row, or that gets no answer to two hellos when it starts, kills it and starts a new one, and `daemon stop` kills one that does not stop within `STOP_TIMEOUT`. It is killed only when its pid is verified: the daemon writes it into its lock file, the lock is held, and the process runs the app's daemon module. Otherwise the watcher exits with an error that says how to stop it. `daemon status` reports such a daemon as running but not answering. On Windows a hung daemon is reported but never killed.
- Environment variables, with the app's prefix (default: the name in upper case, `-` as `_`, plus `_`): `STATE_DIR`, `BASE_DIR`, `TRANSPORT`, `IDLE_TIMEOUT`, `LEASE_TIMEOUT`, `CLIENT_POLL_MS`, `REQUEST_TIMEOUT` (10 s), `STOP_TIMEOUT` (10 s), `DEBUG`.

## Claude Code

With the `claude-code` extra, `--events-stream=auto` (the default) sends the events into the Claude Code session that started the watcher, when that session accepts messages, as `<envelope_tag resource="issue ABC-123" seq="1-2">` blocks. cc-blackbox does the delivery: session lookup, the protocol check, burst batching, the 64 KB cap, the receiver's rate limit, and the end of the watch when the session is gone. Without the extra, `auto` uses stdout, and under Claude Code the header says which extra to install; `claude-message` fails with the same hint. Nothing imports cc-blackbox until a stream needs it.

Only the message with `watch_started` names the resource dir and the changelog; its `watch_started` drops the summary's `dir`, and `WatchApp.announced` can rewrite it further (glab-watch makes its threads dir relative there). A message's sender id is `<WatchApp.sender>:<pid>` (default: the app's name), and its sender name is what `run_watch(sender_name=...)` says (default: `<command> <kind> <id>`, with every id of a watch of several targets).

### Where the files go

Under a Claude Code session, whatever the stream, the resource dirs go below `<scratchpad>/<files_dir_name>`, in the scratchpad the session uses. A session without a scratchpad gets `<temp dir>/<files_dir_name>-<uid>/<session id>`, so watchers of two sessions never meet in one dir. `--base-dir` and `<PREFIX>BASE_DIR` win over both.

- **The library never creates a scratchpad.** Claude Code picks a session's scratchpad by which dir exists, so a tool that creates one can move the session there at its next resume, away from its files. `cli_watch_kit.paths.make_dirs` creates missing parents but refuses a missing dir named `scratchpad`, and the changelog, `atomic_write_*` and `FileLock` use it. An app that creates dirs in its writer uses it too, instead of `mkdir(parents=True)`. The rule goes by the name, so create a `--base-dir` below your own dir named `scratchpad` yourself.
- **A scratchpad deleted during the watch.** The watch goes on in a new `moved-*` dir in the session's temp dir, with the same `seq` numbering and baseline. A `watch_degraded` event with the reason `dir_gone` names the new `dir` and `changelog`. The writer is closed, and the `writer` factory makes a new one for the new dirs. The events written before are gone with the old dir.
- **An app that needs the same dir elsewhere**, in its other commands for example, gets it from `APP.paths.session_base_dir(find_session())`.

### Supported cc-blackbox versions

The `claude-code` extra accepts `cc-blackbox>=0.18.0,<1`. cc-blackbox is 0.x and may break its API in a minor release, so the range is not a promise that a future release works. It is wide because an upper bound at the next minor version would block every CLI that uses this library until a new release of it, also when nothing it uses changed. CI tests the newest cc-blackbox every day. When a release breaks something here, exclude it from the range in a patch release.

An installed CLI (`uv tool install`) resolves the newest cc-blackbox, not the one this repository has locked. If a name this library imports is gone, `auto` falls back to stdout and the header says which version is needed. A change in behavior is not detected. If a new cc-blackbox breaks your installed CLI, pin the version, for example `uv tool install my-cli --with 'cc-blackbox==0.18.0'`.

### bypassPermissions sessions

Claude Code holds a message for its user's approval when the receiving session runs in `bypassPermissions` mode and cannot verify the sender. The watcher's events then show up as "Held peer message … The sender did not attest its permission mode" instead of reaching the model. Sessions in other modes, auto included, deliver them.

Start the watcher from the receiving session's own Bash tool. Claude Code delivers messages from its own child processes even in bypass mode: on Linux it checks the process tree, and on macOS and in containers where `claude` runs as PID 1 the watcher also proves it with the session's `CLAUDE_CODE_MESSAGING_TOKEN`, which cc-blackbox 0.14.1 and later sends. A watcher started from another terminal or another session stays held.

If the events are still held, avoid setting `"crossSessionInbound": "accept"` in your user settings. It lets every bypass session take messages from any local sender, other Claude Code sessions included, so a session that read untrusted input could drive one that runs commands without asking. Limit it to one run with `claude --settings '{"crossSessionInbound":"accept"}'`, or run the watching session in auto mode. See [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) and [`crossSessionInbound`](https://code.claude.com/docs/en/settings-reference#crosssessioninbound).

## Developing

```bash
uv sync
uv run ruff check . && uv run ruff format --check . && uv run mypy --strict src tests && uv run pytest
```

The tests run the engine on a fake clock against a fake source (`tests/fakeapp`), and start real daemon processes in short temp dirs over both transports. CI runs the same checks on Python 3.12 to 3.15.

To develop a CLI against a local checkout, add it as an editable path dependency of the CLI:

```toml
[tool.uv.sources]
cli-watch-kit = { path = "../cli-watch-kit", editable = true }
```

### Private identifiers in commits

Fixtures and captured output can carry private identifiers such as workspace, account or issue names, API keys or paths. [forbidden-patterns-git-hook](https://github.com/fprochazka/forbidden-patterns-git-hook) can refuse commits that contain them.

## Releasing

The version comes from the git tag through hatch-vcs. Pushing a `vX.Y.Z` tag runs `.github/workflows/publish.yml`, which builds the package and publishes it to PyPI through trusted publishing (the `pypi` environment of the GitHub repository must be registered as a trusted publisher on PyPI first).

## License

MIT
