"""Submission boundaries use real durable storage and the real Slurm command path."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scripthut.backends.slurm import SlurmBackend
from scripthut.runs.manager import RunManager
from scripthut.runs.models import Run, RunItem, TaskDefinition
from scripthut.runs.models import RunItemStatus as Status
from scripthut.runs.storage import RunStorageManager
from scripthut.runs.submission import SubmissionManager
from scripthut.ssh.transport import TransportError
from scripthut.submission import SubmissionConflict


@pytest.fixture
def setup(tmp_path):
    ssh = SimpleNamespace(host="cluster", port=22, user="alice", is_connected=True)
    ssh.run_command = AsyncMock()
    backend = SlurmBackend(ssh)
    config = SimpleNamespace(
        get_backend=lambda name: SimpleNamespace(max_concurrent=4),
        get_source=lambda name: None,
        get_project=lambda name: None,
        env=[],
    )
    manager = RunManager(config, {"b": ssh}, RunStorageManager(tmp_path), {"b": backend})
    manager._resolve_environment = lambda run, task: ({}, "")
    # Tests below assert exact "one sbatch call" / immediate-verdict
    # behavior — the retry-with-backoff on an empty scheduler match
    # (added to absorb real accounting lag) is exercised on its own in
    # test_find_attempt_backoff_recovers_late_match, with real delays.
    manager.submissions._FIND_ATTEMPT_RETRY_DELAYS = ()
    run = Run(
        "run",
        "workflow",
        "b",
        datetime.now(UTC),
        [
            RunItem(TaskDefinition(id="one", name="one", command="true")),
            RunItem(TaskDefinition(id="two", name="two", command="true", dependencies=["one"])),
        ],
        4,
        log_dir="/logs",
    )
    manager.runs[run.id] = run
    return manager, run, ssh, backend


def disk_item(manager):
    return manager.storage.load_all_runs()["run"].items[0]


def responses(manager, run, *, lose=False, matches=("42",), query_error=False):
    async def command(cmd, **kwargs):
        item = run.items[0]
        if cmd.startswith("sbatch"):
            stored = disk_item(manager)
            assert stored.status == Status.SUBMITTING
            assert stored.submission_attempts[-1].id == item.submission_attempts[-1].id
            assert item.submission_attempts[-1].scheduler_name in cmd
            if lose:
                raise TransportError("response lost after acceptance")
            return "Submitted batch job 42\n", "", 0
        if cmd.startswith(("squeue --local", "TZ=UTC sacct --local")):
            if not lose:
                assert disk_item(manager).job_id == "42"
            if query_error:
                return "", "accounting unavailable", 1
            attempt = item.submission_attempts[-1]
            return "".join(f"{jid}|{attempt.scheduler_name}|alice\n" for jid in matches), "", 0
        return "", "", 0

    return command


@pytest.mark.asyncio
async def test_durable_intent_and_id_before_verification(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run)
    assert await manager.submit_task(run, run.items[0]) is True
    stored = disk_item(manager)
    assert stored.status == Status.SUBMITTED
    assert stored.submission_attempts[-1].resolution == "accepted"
    assert stored.job_id == "42"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "matches,query_error", [((), False), (("42", "43"), False), (("42",), True)]
)
async def test_unknown_never_replays_and_keeps_dependencies_pending(setup, matches, query_error):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(
        manager, run, lose=True, matches=matches, query_error=query_error
    )
    await manager.process_run(run)
    for _ in range(2):
        await manager.update_all_runs({"b": []})
    assert run.items[0].status == Status.SUBMISSION_UNKNOWN
    assert run.items[1].status == Status.PENDING
    assert run.running_count == 1
    assert sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list) == 1
    with pytest.raises(SubmissionConflict):
        await manager.cancel_run(run.id)
    with pytest.raises(SubmissionConflict):
        await manager.rerun_in_place(run.id)
    assert not manager.delete_run(run.id)


@pytest.mark.asyncio
async def test_returned_id_survives_failed_verification_and_restart(setup):
    manager, run, ssh, backend = setup
    ssh.run_command.side_effect = responses(manager, run, query_error=True)
    await manager.process_run(run)
    assert disk_item(manager).job_id == "42"
    # Simulate a crash immediately after the ID write: disk says submitting.
    run.items[0].status = Status.SUBMITTING
    manager.storage.save_run(run, durable=True)
    ssh.run_command.side_effect = responses(manager, run)
    restored = RunManager(manager.config, manager.backends, manager.storage, {"b": backend})
    await restored.restore_from_storage()
    item = restored.runs[run.id].items[0]
    assert item.status == Status.SUBMITTED
    assert item.job_id == "42"
    assert sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list) == 1


@pytest.mark.asyncio
async def test_lost_response_is_adopted_without_resubmission(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True)
    await manager.process_run(run)
    await manager.submissions.reconcile(run)
    assert run.items[0].status == Status.SUBMITTED
    assert disk_item(manager).job_id == "42"


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_on", [1, 2, 3])
async def test_disk_failure_boundaries(setup, monkeypatch, fail_on):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run)
    save = manager.storage.save_run
    count = 0

    def failing_save(run, *, durable=False):
        nonlocal count
        count += 1
        if count >= fail_on:
            raise OSError("disk full")
        save(run, durable=durable)

    monkeypatch.setattr(manager.storage, "save_run", failing_save)
    await manager.process_run(run)
    assert run.items[0].status == Status.SUBMISSION_UNKNOWN
    assert run.items[1].status == Status.PENDING
    submitted = sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list)
    assert submitted == (0 if fail_on == 1 else 1)
    if fail_on > 1:
        assert disk_item(manager).status == Status.SUBMITTING
    await manager.process_run(run)
    assert submitted == sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list)


@pytest.mark.asyncio
async def test_retry_requires_confirmation_and_fresh_attempt_id(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    item = run.items[0]
    first = item.submission_attempts[-1].id
    for kwargs in ({"attempt_id": first}, {"attempt_id": "stale", "confirm_not_submitted": True}):
        with pytest.raises(SubmissionConflict):
            await manager.submissions.resolve(run, item, action="retry", **kwargs)
    await manager.submissions.resolve(
        run, item, attempt_id=first, action="retry", confirm_not_submitted=True
    )
    ssh.run_command.side_effect = responses(manager, run)
    await manager.process_run(run)
    assert item.submission_attempts[0].resolution == "not_submitted"
    assert item.submission_attempts[1].id != first
    assert disk_item(manager).status == Status.SUBMITTED


@pytest.mark.asyncio
async def test_concurrent_submissions_send_once(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run)
    await asyncio.gather(*(manager.process_run(run) for _ in range(4)))
    assert sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list) == 1


@pytest.mark.asyncio
async def test_unavailable_and_failed_poll_do_not_advance(setup):
    manager, run, ssh, _ = setup
    ssh.is_connected = False
    await manager.process_run(run)
    ssh.run_command.assert_not_called()
    ssh.is_connected = True
    await manager.update_all_runs({})
    ssh.run_command.assert_not_called()
    ssh.run_command.side_effect = TransportError("connection lost preparing logs")
    await manager.process_run(run)
    assert all(i.status == Status.PENDING for i in run.items)
    assert not run.items[0].submission_attempts


@pytest.mark.asyncio
async def test_bind_rejects_wrong_id_or_destination(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True)
    await manager.process_run(run)
    item = run.items[0]
    kwargs = dict(attempt_id=item.submission_attempts[-1].id, action="bind")
    with pytest.raises(SubmissionConflict):
        await manager.submissions.resolve(run, item, job_id="43", **kwargs)
    ssh.host = "other-cluster"
    with pytest.raises(SubmissionConflict):
        await manager.submissions.resolve(run, item, job_id="42", **kwargs)
    ssh.host = "cluster"
    await manager.submissions.resolve(run, item, job_id="42", **kwargs)
    assert item.status == Status.SUBMITTED


def test_unresolved_since_and_is_stuck():
    """Run.unresolved_since/is_stuck are what the CLI's `run list`/`run
    view` and the web dashboard both key off to flag a run distinctly
    from ordinary "running" — get this wrong and either surface can
    silently disagree or never flag anything at all."""
    from datetime import timedelta

    from scripthut.runs.models import STUCK_SUBMISSION_THRESHOLD_SECONDS
    from scripthut.submission import SubmissionAttempt

    item = RunItem(TaskDefinition(id="t", name="t", command="true"))
    run = Run("r", "wf", "b", datetime.now(UTC), [item], 4)
    assert run.unresolved_since is None
    assert run.is_stuck is False

    old = datetime.now(UTC) - timedelta(seconds=STUCK_SUBMISSION_THRESHOLD_SECONDS + 60)
    item.status = Status.SUBMISSION_UNKNOWN
    item.submission_attempts.append(
        SubmissionAttempt(id="a1", created_at=old, scheduler_name="x", destination="d", user="u")
    )
    assert run.unresolved_since == old
    assert run.is_stuck is True

    # A submission that's only just gone unresolved isn't "stuck" yet —
    # that's the whole point of the threshold (don't cry wolf on a
    # normal in-flight blip the reconciler is about to clear).
    item.submission_attempts[0].created_at = datetime.now(UTC) - timedelta(seconds=30)
    assert run.unresolved_since is not None
    assert run.is_stuck is False

    # Once resolved, neither property sees the (now historical) attempt.
    item.status = Status.PENDING
    assert run.unresolved_since is None
    assert run.is_stuck is False


def test_legacy_item_loads_without_attempt_history():
    item = RunItem(TaskDefinition(id="old", name="old", command="true"))
    data = item.to_dict()
    data.pop("submission_attempts")
    assert RunItem.from_dict(data).submission_attempts == []


@pytest.mark.asyncio
async def test_api_and_remote_cli_require_current_attempt(setup):
    import httpx
    from fastapi import FastAPI

    from scripthut.api import make_api_router
    from scripthut.cli import RemoteClient, build_parser

    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True)
    await manager.process_run(run)
    app = FastAPI()
    app.include_router(
        make_api_router(
            SimpleNamespace(
                run_manager=manager,
                notify_poll=lambda: None,
            )
        )
    )
    async with RemoteClient("http://test") as client:
        await client._client.aclose()
        client._client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://test/api/v1",
        )
        with pytest.raises(RuntimeError, match="409"):
            await client.resolve_submission("run", "one", attempt_id="stale")
        with pytest.raises(RuntimeError, match="409"):
            await client.cancel_run("run")
        with pytest.raises(RuntimeError, match="409"):
            await client.rerun("run")
        path = "/runs/run/tasks/one/submission"
        body = {"attempt_id": run.items[0].submission_attempts[-1].id}
        denied = await client._client.post(path, json=body, headers={"Origin": "http://elsewhere"})
        assert denied.status_code == 403
        result = await client.resolve_submission("run", "one", **body)
        assert result["status"] == "submitted"
        assert result["job_id"] == "42"
    args = build_parser().parse_args(
        [
            "run",
            "resolve",
            "run",
            "one",
            "--attempt",
            body["attempt_id"],
            "--action",
            "retry",
            "--confirm-not-submitted",
        ]
    )
    assert args.confirm_not_submitted
    assert args.action == "retry"


@pytest.mark.asyncio
async def test_debug_submission_is_durable_and_reused_after_loss(setup):
    manager, run, ssh, _ = setup

    async def command(cmd, **kwargs):
        if cmd.startswith("sbatch"):
            saved = [r for r in manager.storage.load_all_runs().values() if r.debug_source]
            assert len(saved) == 1
            assert saved[0].interactive_wait
            assert saved[0].items[0].status == Status.SUBMITTING
            assert "Waiting for continue signal" in kwargs["input"]
            raise TransportError("debug response lost")
        return "", "", 0

    ssh.run_command.side_effect = command
    debug = await manager.create_debug_run(run, run.items[0])
    again = await manager.create_debug_run(run, run.items[0])
    assert debug.id == again.id
    assert debug.items[0].status == Status.SUBMISSION_UNKNOWN
    assert run.items[0].status == Status.PENDING
    assert sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list) == 1


@pytest.mark.asyncio
async def test_failed_accounting_poll_preserves_cached_jobs_and_task(setup, monkeypatch):
    from scripthut import main
    from scripthut.models import ConnectionStatus
    from scripthut.runtime import BackendState

    manager, run, ssh, backend = setup
    item = run.items[0]
    item.status = Status.SUBMITTED
    item.job_id = "42"
    item.submitted_at = datetime(2000, 1, 1, tzinfo=UTC)
    backend.get_jobs = AsyncMock(return_value=[])
    backend.get_cluster_info = AsyncMock(return_value=None)
    backend.get_disk_info = AsyncMock(return_value=None)
    backend.get_job_stats = AsyncMock(side_effect=TransportError("accounting lost"))
    monkeypatch.setattr(main.state, "run_manager", manager)
    monkeypatch.setattr(main.state, "run_storage", None)
    bs = BackendState(
        "b",
        "slurm",
        ssh_client=ssh,
        backend=backend,
        status=ConnectionStatus(connected=True, host="cluster"),
    )
    await main.poll_backend(bs)
    assert not bs.poll_fresh
    assert not bs.status.connected
    assert item.status == Status.SUBMITTED
    assert run.items[1].status == Status.PENDING


def test_strict_storage_failure_propagates(setup, monkeypatch):
    import os

    manager, run, _, _ = setup

    def fail(fd):
        raise OSError("fsync failed")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(OSError, match="fsync"):
        manager.storage.save_run(run, durable=True)


@pytest.mark.asyncio
async def test_unknown_submission_ui_shows_history_and_deliberate_actions(setup):
    from scripthut.main import templates

    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True)
    await manager.process_run(run)
    html = templates.get_template("run_items.html").render(run=run, job_nodes={})
    assert "Check scheduler" in html
    assert "Verify and bind ID" in html
    assert "I verified that this attempt submitted no job" in html
    assert run.items[0].submission_attempts[-1].id in html
    assert "resolution required" in html


@pytest.mark.asyncio
async def test_unknown_uses_slot_but_healthy_run_can_progress(setup):
    from dataclasses import replace

    manager, run, ssh, backend = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    healthy = replace(run, id="healthy", items=[RunItem(run.items[0].task)])
    manager.runs[healthy.id] = healthy

    async def accepted(script, attempt, callback):
        callback("99", "Submitted batch job 99")

    backend.submit_attempt = accepted
    backend.find_attempt = AsyncMock(return_value={"99"})
    await manager.process_run(healthy)
    assert healthy.items[0].status == Status.SUBMITTED
    assert run.items[0].status == Status.SUBMISSION_UNKNOWN
    assert manager._backend_running_count("b") == 2
    manager.config.get_backend = lambda name: SimpleNamespace(max_concurrent=2)
    blocked = replace(run, id="blocked", items=[RunItem(run.items[0].task)])
    manager.runs[blocked.id] = blocked
    await manager.process_run(blocked)
    assert blocked.items[0].status == Status.PENDING


@pytest.mark.asyncio
async def test_restart_loads_all_runs_before_scheduling(setup):
    from dataclasses import replace

    manager, run, _, _ = setup
    manager.storage.save_run(run)
    other = replace(run, id="other")
    manager.storage.save_run(other)
    manager.runs.clear()

    async def process(run):
        assert set(manager.runs) == {"run", "other"}

    manager.process_run = AsyncMock(side_effect=process)
    await manager.restore_from_storage()
    assert manager.process_run.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [255, -1])
async def test_asyncssh_transport_exit_is_unknown_not_rejected(setup, code):
    manager, run, ssh, _ = setup

    async def command(cmd, **kwargs):
        return ("", "lost", code) if cmd.startswith("sbatch") else ("", "", 0)

    ssh.run_command.side_effect = command
    await manager.process_run(run)
    assert run.items[0].status == Status.SUBMISSION_UNKNOWN
    assert run.items[1].status == Status.PENDING


@pytest.mark.asyncio
async def test_explicit_retry_retains_returned_id_in_history(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, query_error=True)
    await manager.process_run(run)
    item = run.items[0]
    first = item.submission_attempts[-1].id
    assert item.job_id == "42"
    # An operator has independently checked the original scheduler. The
    # accounting outage itself is never authority for an automatic retry.
    await manager.submissions.resolve(
        run,
        item,
        attempt_id=first,
        action="retry",
        confirm_not_submitted=True,
    )
    assert item.job_id is None
    assert disk_item(manager).submission_attempts[0].job_id == "42"
    assert disk_item(manager).submission_attempts[0].resolution == "not_submitted"


@pytest.mark.asyncio
async def test_retry_rejects_positive_scheduler_evidence(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True)
    await manager.process_run(run)
    item = run.items[0]
    with pytest.raises(SubmissionConflict, match="matching jobs"):
        await manager.submissions.resolve(
            run,
            item,
            attempt_id=item.submission_attempts[-1].id,
            action="retry",
            confirm_not_submitted=True,
        )
    assert item.status == Status.SUBMISSION_UNKNOWN


@pytest.mark.asyncio
async def test_find_attempt_backoff_recovers_late_match(setup, monkeypatch):
    """A job that finishes faster than squeue/sacct catch up must not be
    declared unknown on the first empty query — that race is the actual
    root cause behind most SUBMISSION_UNKNOWN runs in practice."""
    manager, run, ssh, _ = setup
    manager.submissions._FIND_ATTEMPT_RETRY_DELAYS = (0, 0)
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr("scripthut.runs.submission.asyncio.sleep", fake_sleep)

    queries = 0

    async def command(cmd, **kwargs):
        nonlocal queries
        if cmd.startswith("sbatch"):
            return "Submitted batch job 42\n", "", 0
        if cmd.startswith(("squeue --local", "TZ=UTC sacct --local")):
            queries += 1
            # Rounds 1-2 (4 queries: squeue+sacct twice) come back empty;
            # round 3 is the first to see the job.
            if queries <= 4:
                return "", "", 0
            attempt = run.items[0].submission_attempts[-1]
            return f"42|{attempt.scheduler_name}|alice\n", "", 0
        return "", "", 0

    ssh.run_command.side_effect = command
    await manager.process_run(run)
    assert run.items[0].status == Status.SUBMITTED
    assert run.items[0].job_id == "42"
    assert sleeps == [0, 0]


@pytest.mark.asyncio
async def test_resubmission_gives_up_after_max_attempts(setup):
    """A persistently broken submission (bad partition, dead login node)
    must not resubmit forever just because each unknown got resolved —
    that loop is exactly what made these runs hard to clean up by hand."""
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    item = run.items[0]
    for _ in range(SubmissionManager.MAX_SUBMISSION_ATTEMPTS):
        await manager.process_run(run)
        assert item.status == Status.SUBMISSION_UNKNOWN
        await manager.submissions.resolve(run, item, action="retry", confirm_not_submitted=True)
        assert item.status == Status.PENDING
    await manager.process_run(run)
    assert item.status == Status.FAILED
    assert len(item.submission_attempts) == SubmissionManager.MAX_SUBMISSION_ATTEMPTS
    assert "Giving up after" in (item.error or "")


@pytest.mark.asyncio
async def test_resolve_without_attempt_id_uses_latest(setup):
    """attempt_id is an internal identity check, not something a caller
    should have to fetch first — a bare resolve acts on the current
    attempt."""
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    item = run.items[0]
    assert item.status == Status.SUBMISSION_UNKNOWN
    result = await manager.submissions.resolve(run, item, action="retry", confirm_not_submitted=True)
    assert result["status"] == Status.PENDING.value
    assert item.status == Status.PENDING


@pytest.mark.asyncio
async def test_dirty_save_preserves_durability_and_retries_disk_errors(setup, monkeypatch):
    import os

    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run)
    await manager.process_run(run)
    calls = []
    original = os.fsync

    def sync(fd):
        calls.append(fd)
        return original(fd)

    monkeypatch.setattr(os, "fsync", sync)
    manager.storage.mark_dirty(run.id)
    manager.save_dirty()
    assert calls  # Normal dirty saves must still fsync version-3 records.

    def fail(fd):
        raise OSError("disk unavailable")

    monkeypatch.setattr(os, "fsync", fail)
    manager.storage.mark_dirty(run.id)
    manager.save_dirty()
    assert run.id in manager.storage._dirty_runs
    assert disk_item(manager).job_id == "42"
    monkeypatch.setattr(os, "fsync", original)
    manager.save_dirty()
    assert run.id not in manager.storage._dirty_runs


@pytest.mark.asyncio
async def test_pre_execution_failure_is_terminal_and_cascades(setup):
    from scripthut.ssh.transport import ExecutionNotStartedError
    manager, run, ssh, _ = setup
    async def command(cmd, **kwargs):
        if cmd.startswith('sbatch'):
            raise ExecutionNotStartedError('Argument list too long')
        return '', '', 0
    ssh.run_command.side_effect = command
    await manager.process_run(run)
    await manager.process_run(run)
    assert run.items[0].status == Status.FAILED
    assert run.items[1].status == Status.FAILED
    attempt = disk_item(manager).submission_attempts[-1]
    assert attempt.resolution == 'not_submitted'
    assert attempt.submission_error == 'Argument list too long'


@pytest.mark.asyncio
async def test_original_error_survives_reconciliation_and_reload(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    await manager.submissions.reconcile(run)
    attempt = disk_item(manager).submission_attempts[-1]
    assert 'response lost' in attempt.submission_error
    assert 'Found 0' in attempt.detail
    from scripthut.submission import SubmissionAttempt
    historical = attempt.to_dict()
    historical.pop('submission_error')
    assert SubmissionAttempt.from_dict(historical).submission_error is None


@pytest.mark.asyncio
async def test_abandon_closes_task_without_retry_or_cancel(setup):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    item = run.items[0]
    original = item.submission_attempts[-1].submission_error
    ssh.run_command.reset_mock()
    await manager.submissions.resolve(run, item, action='abandon',
        attempt_id=item.submission_attempts[-1].id, confirm_not_submitted=True)
    assert item.status == Status.FAILED
    assert run.items[1].status == Status.DEP_FAILED
    assert run.status.value == 'failed'
    assert disk_item(manager).submission_attempts[-1].submission_error == original
    assert all('sbatch' not in c.args[0] and 'scancel' not in c.args[0]
               for c in ssh.run_command.call_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize('guard', ['confirmation', 'identity', 'stale', 'destination',
                                   'user', 'unavailable', 'query_error', 'match', 'recorded_id'])
async def test_abandon_guards_leave_unknown_untouched(setup, guard):
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    item = run.items[0]
    attempt = item.submission_attempts[-1]
    kwargs = dict(action='abandon', attempt_id=attempt.id, confirm_not_submitted=True)
    if guard == 'confirmation': kwargs['confirm_not_submitted'] = False
    if guard == 'identity': kwargs['attempt_id'] = None
    if guard == 'stale': kwargs['attempt_id'] = 'stale'
    if guard == 'destination': attempt.destination = 'elsewhere'
    if guard == 'user': attempt.user = 'bob'
    if guard == 'unavailable': manager.available = lambda name: False
    if guard == 'query_error':
        ssh.run_command.side_effect = responses(manager, run, lose=True, query_error=True)
    if guard == 'match':
        ssh.run_command.side_effect = responses(manager, run, lose=True, matches=('42',))
    if guard == 'recorded_id': attempt.job_id = '42'
    with pytest.raises((SubmissionConflict, TransportError)):
        await manager.submissions.resolve(run, item, **kwargs)
    assert item.status == Status.SUBMISSION_UNKNOWN
    assert disk_item(manager).status == Status.SUBMISSION_UNKNOWN


@pytest.mark.asyncio
async def test_abandon_api_cli_and_ui(setup):
    import httpx
    from fastapi import FastAPI
    from scripthut.api import make_api_router
    from scripthut.cli import build_parser
    from pathlib import Path
    manager, run, ssh, _ = setup
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    app = FastAPI()
    app.include_router(make_api_router(SimpleNamespace(run_manager=manager, notify_poll=lambda: None)))
    body = dict(action='abandon', attempt_id=run.items[0].submission_attempts[-1].id,
                confirm_not_submitted=True)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
        path = '/api/v1/runs/run/tasks/one/submission'
        denied = await client.post(path, json=body, headers={'Origin': 'http://elsewhere'})
        assert denied.status_code == 403
        missing = await client.post(path, json={**body, 'confirm_not_submitted': False})
        assert missing.status_code == 409
        result = await client.post(path, json=body)
        assert result.status_code == 200
        assert result.json()['status'] == 'failed'
    args = build_parser().parse_args(['run', 'resolve', 'run', 'one', '--action', 'abandon',
                                    '--attempt', body['attempt_id'], '--confirm-not-submitted'])
    assert args.action == 'abandon' and args.confirm_not_submitted
    templates = Path(__file__).resolve().parents[1] / 'templates'
    assert 'value="abandon"' in (templates / 'run_items.html').read_text()
    assert "action === 'abandon'" in (templates / 'run_detail.html').read_text()


@pytest.mark.asyncio
async def test_abandon_does_not_deadlock_independent_pending_task(setup):
    manager, run, ssh, _ = setup
    run.items[1].task.dependencies = []
    ssh.run_command.side_effect = responses(manager, run, lose=True, matches=())
    await manager.process_run(run)
    item = run.items[0]
    # Subsequent independent work may proceed normally once the unknown clears.
    ssh.run_command.side_effect = AsyncMock(return_value=('', '', 0))
    await asyncio.wait_for(manager.submissions.resolve(run, item, action='abandon',
        attempt_id=item.submission_attempts[-1].id, confirm_not_submitted=True), 2)
    assert item.status == Status.FAILED


@pytest.mark.asyncio
async def test_verification_spawn_failure_does_not_discard_accepted_job(setup):
    from scripthut.ssh.transport import ExecutionNotStartedError
    manager, run, ssh, _ = setup
    normal = responses(manager, run)
    async def command(cmd, **kwargs):
        if cmd.startswith('squeue'):
            raise ExecutionNotStartedError('ssh executable missing')
        return await normal(cmd, **kwargs)
    ssh.run_command.side_effect = command
    await manager.process_run(run)
    item = disk_item(manager)
    assert item.status == Status.SUBMISSION_UNKNOWN
    assert item.job_id == '42'
    assert item.submission_attempts[-1].job_id == '42'


@pytest.mark.asyncio
async def test_deployment_cancellation_persists_reason_and_verifies_scheduler(setup):
    from scripthut.backends.base import JobStats
    manager, run, _, backend = setup
    run.items[0].status = Status.RUNNING
    run.items[0].job_id = "42"
    failure = {"code": "deployment_interrupted", "deployment_id": "deploy1",
               "message": "Stopped for deployment", "retry_status_url": "/api/v1/deployments/deploy1"}
    async def cancel(job_id):
        assert manager.storage.load_all_runs()[run.id].failure == failure
    backend.cancel_job = AsyncMock(side_effect=cancel)
    backend.get_jobs = AsyncMock(return_value=[])
    backend.get_job_stats = AsyncMock(return_value={"42": JobStats(cpu_efficiency=0, max_rss="0", total_cpu="0", state="CANCELLED")})
    assert await manager.cancel_run(run.id, failure=failure)
    backend.cancel_job.assert_awaited_once_with("42")
    stored = manager.storage.load_all_runs()[run.id]
    assert stored.failure == failure
    assert stored.items[0].error == failure["message"]
    assert stored.items[1].status == Status.FAILED


@pytest.mark.asyncio
async def test_controller_accepts_before_scheduler_and_recovers_pending_cancellation(setup):
    manager, run, ssh, backend = setup
    manager.queued_backends.add("b")
    await manager.start_submission(run)
    assert disk_item(manager).status == Status.PENDING
    assert ssh.run_command.await_count == 0
    # Simulate stopping after intent persisted and before workers ran.
    assert manager.request_cancellation(run) == "requested"
    assert manager.storage.load_all_runs()[run.id].cancellation_state == "requested"
    await manager.stop_action_workers()

    restored = RunManager(manager.config, manager.backends, manager.storage, {"b": backend})
    restored.queued_backends.add("b")
    await restored.restore_from_storage()
    await asyncio.gather(*restored._action_workers.values())
    assert restored.runs[run.id].cancellation_state == "confirmed"
    assert disk_item(restored).status == Status.FAILED
    assert ssh.run_command.await_count == 0


@pytest.mark.asyncio
async def test_cancellation_receipt_distinguishes_scheduler_confirmation(setup):
    manager, run, ssh, backend = setup
    item = run.items[0]
    item.status, item.job_id = Status.RUNNING, "42"
    ssh.run_command.return_value = ("", "", 0)
    assert manager.request_cancellation(run) == "requested"
    assert ssh.run_command.await_count == 0
    await asyncio.gather(*manager._action_workers.values())
    assert run.cancellation_state == "sent"
    assert manager.request_cancellation(run) == "sent"
    assert ssh.run_command.await_count == 1
    item.scheduler_state = "CANCELLED"
    manager.update_cancellation(run)
    assert manager.storage.load_all_runs()[run.id].cancellation_state == "confirmed"


@pytest.mark.asyncio
async def test_unkeyed_run_durable_before_dispatch(setup, monkeypatch):
    manager, existing, ssh, _ = setup
    task = existing.items[0].task
    task.project_id = "test"
    ssh.run_command.return_value = ("/repo", "", 0)

    async def verify_on_disk(run):
        assert manager.storage.load_all_runs()[run.id].items[0].status == Status.PENDING

    monkeypatch.setattr(manager, "start_submission", verify_on_disk)
    run = await manager.create_adhoc_run(task, "b", run_name="unkeyed")
    assert run.id in manager.runs

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(manager.storage, "save_run", fail_write)
    with pytest.raises(OSError, match="disk full"):
        await manager._build_run([task], "unkeyed", "b", 1, None, reserved_run_id="lost")
    assert "lost" not in manager.runs


@pytest.mark.asyncio
async def test_blocked_peer_does_not_stop_gpu_dispatch(setup, monkeypatch):
    from scripthut import main
    from scripthut.runtime import BackendState

    manager, run, ssh, backend = setup
    run.items.pop()  # A single GPU task for this scenario.
    manager.runs.clear()
    ssh.run_command.side_effect = responses(manager, run)
    release = asyncio.Event()
    quest_started = asyncio.Event()

    async def quest_queue(**kwargs):
        quest_started.set()
        await release.wait()
        return []

    quest_driver = SimpleNamespace(
        get_jobs=AsyncMock(side_effect=quest_queue),
        get_cluster_info=AsyncMock(return_value=None),
        get_disk_info=AsyncMock(return_value=None),
    )
    for method, value in (("get_jobs", []), ("get_cluster_info", None),
                          ("get_disk_info", None), ("get_job_stats", {})):
        monkeypatch.setattr(backend, method, AsyncMock(return_value=value))
    quest = BackendState("quest", "slurm", backend=quest_driver)
    gpu = BackendState("b", "slurm", backend=backend)
    state = main.AppState(config=SimpleNamespace(settings=SimpleNamespace(poll_interval=0.02),
                                                  get_backend=lambda name: None),
                          backends={"quest": quest, "b": gpu}, run_manager=manager)
    monkeypatch.setattr(main, "state", state)
    pending = Run("quest-run", "queued", "quest", datetime.now(UTC),
                  [RunItem(TaskDefinition(id="wait", name="wait", command="true"))], 1)
    manager.runs[pending.id] = pending
    worker = asyncio.create_task(main.poll_jobs())
    try:
        async with asyncio.timeout(5):
            await quest_started.wait()
            while "quest" not in state.dispatch_alerts:
                await asyncio.sleep(0.01)
            assert "reading scheduler queue" in state.dispatch_alerts["quest"]
            manager.runs[run.id] = run
            while run.items[0].job_id is None:
                await asyncio.sleep(0.01)
            assert run.items[0].job_id == "42"
            assert backend.get_jobs.await_count >= 3
            assert quest_driver.get_jobs.await_count == 1
            assert sum(c.args[0].startswith("sbatch") for c in ssh.run_command.call_args_list) == 1
            release.set()
            while "quest" in state.dispatch_alerts:
                await asyncio.sleep(0.01)
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


@pytest.mark.asyncio
async def test_restart_dispatches_once_while_other_backend_recovers(setup, monkeypatch):
    from scripthut import main
    from scripthut.runtime import BackendState
    from scripthut.submission import SubmissionAttempt

    manager, gpu_run, gpu_ssh, gpu = setup
    gpu_run.items.pop()
    manager.storage.save_run(gpu_run, durable=True)
    kellogg_ssh = SimpleNamespace(host="login", port=22, user="alice", is_connected=True)
    kellogg = SlurmBackend(kellogg_ssh)
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def lookup(cmd, **kwargs):
        calls.append(cmd)
        assert "--name=held" in cmd
        if cmd.startswith("squeue"):
            entered.set()
            await release.wait()
        return "", "", 0

    kellogg_ssh.run_command = lookup
    held = Run("uncertain", "old", "kellogg", datetime.now(UTC), [
        RunItem(TaskDefinition(id="fit", name="fit", command="true"),
                status=Status.SUBMITTING,
                submission_attempts=[SubmissionAttempt("attempt", datetime.now(UTC),
                                     "held", "kellogg:login:22", "alice")])
    ], 1)
    manager.storage.save_run(held, durable=True)
    manager.runs.clear()
    manager.backends["kellogg"] = kellogg_ssh
    manager.job_backends["kellogg"] = kellogg
    for backend in [gpu, kellogg]:
        for method, value in (("get_jobs", []), ("get_cluster_info", None),
                              ("get_disk_info", None), ("get_job_stats", {})):
            monkeypatch.setattr(backend, method, AsyncMock(return_value=value))
    state = main.AppState(run_manager=manager, backends={
        "kellogg": BackendState("kellogg", "slurm", backend=kellogg),
        "b": BackendState("b", "slurm", backend=gpu),
    })
    monkeypatch.setattr(main, "state", state)

    assert await manager.restore_from_storage(defer_to_poll=True) == 2
    gpu_ssh.run_command.side_effect = responses(manager, manager.runs[gpu_run.id])
    assert calls == [] and gpu_ssh.run_command.await_count == 0
    assert manager.runs["uncertain"].running_count == 1
    blocked = asyncio.create_task(main._poll_one(state.backends["kellogg"]))
    try:
        async with asyncio.timeout(3):
            await entered.wait()
            await main._poll_one(state.backends["b"])
            await main._poll_one(state.backends["b"])
            assert manager.runs[gpu_run.id].items[0].job_id == "42"
            assert sum(c.args[0].startswith("sbatch") for c in gpu_ssh.run_command.call_args_list) == 1
            assert not blocked.done()
    finally:
        release.set()
        await blocked
    assert len(calls) == 2
    assert manager.runs[held.id].items[0].status == Status.SUBMISSION_UNKNOWN


@pytest.mark.asyncio
async def test_batched_evidence_keeps_uncertain_attempts_held(setup):
    from scripthut.submission import SubmissionAttempt

    manager, run, ssh, _ = setup
    now = datetime.now(UTC)
    run.items = [
        RunItem(TaskDefinition(id=name, name=name, command="true"), status=Status.SUBMISSION_UNKNOWN,
                submission_attempts=[SubmissionAttempt(name, now, name, "b:cluster:22", "alice")])
        for name in ("unique", "ambiguous", "missing", "contradiction")
    ]
    run.items[-1].submission_attempts[-1].job_id = "50"
    ssh.run_command.side_effect = [
        ("10|unique|alice\n20|ambiguous|alice\n33|missing|other\n", "", 0),
        ("10|unique|alice\n21|ambiguous|alice\n99|contradiction|alice\n", "", 0),
    ]
    await manager.submissions.reconcile_backend("b", [run])
    commands = [c.args[0] for c in ssh.run_command.call_args_list]
    assert len(commands) == 2
    assert commands[0].startswith("squeue") and commands[1].startswith("TZ=UTC sacct")
    assert all("--name=unique,ambiguous,missing,contradiction" in c for c in commands)
    assert [i.status for i in run.items] == [Status.SUBMITTED] + [Status.SUBMISSION_UNKNOWN] * 3
    assert disk_item(manager).job_id == "10"


async def test_budgeted_backend_submits_while_poll_is_in_progress(setup):
    manager, run, ssh, backend = setup
    backend._command_gate.min_interval = 60
    polling = asyncio.Event()
    finish = asyncio.Event()
    respond = responses(manager, run)

    async def command(cmd, **kwargs):
        if cmd.startswith("TZ=UTC squeue"):
            polling.set()
            await finish.wait()
            return "", "", 0
        return await respond(cmd, **kwargs)

    ssh.run_command.side_effect = command
    poll = asyncio.create_task(backend.get_jobs("alice"))
    try:
        await asyncio.wait_for(polling.wait(), 2)
        assert await asyncio.wait_for(manager.submit_task(run, run.items[0]), 2)
        assert disk_item(manager).status == Status.SUBMITTED
        assert disk_item(manager).job_id == "42"
        assert not any("--local" in call.args[0] for call in ssh.run_command.await_args_list)
    finally:
        finish.set()
        await poll
