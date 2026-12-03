"""Runtime initialization shared between the web server and the CLI.

The web server's ``lifespan`` and the CLI both need the same chain of
backend connections, run storage, and a configured ``RunManager``.  This
module isolates that chain so it can be invoked from either entrypoint
without dragging in FastAPI/uvicorn machinery.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

import asyncssh

from scripthut.backends.base import JobBackend
from scripthut.backends.batch import BatchBackend
from scripthut.backends.ec2 import EC2Backend
from scripthut.backends.vast import VastBackend
from scripthut.backends.local import (
    LocalBackend,
    LocalExecClient,
    local_backend_supported,
)
from scripthut.backends.pbs import PBSBackend
from scripthut.backends.slurm import SlurmBackend
from scripthut.backends.slurm_polling import SlurmCommandGate
from scripthut.config_schema import (
    BatchBackendConfig,
    EC2BackendConfig,
    VastBackendConfig,
    LocalBackendConfig,
    PBSBackendConfig,
    ScriptHutConfig,
    SlurmBackendConfig,
)
from scripthut.identity import backend_user
from scripthut.models import ConnectionStatus, HPCJob
from scripthut.runs.manager import RunManager
from scripthut.runs.storage import RunStorageManager
from scripthut.runs.usage import UsageLog
from scripthut.ssh.command_log import CommandLog
from scripthut.ssh.factory import create_ssh_client
from scripthut.ssh.openssh import OpenSSHClient
from scripthut.ssh.transport import ExecutionClient

logger = logging.getLogger(__name__)


@dataclass
class BackendState:
    """State for a single backend.

    Holds the backend driver (Slurm/PBS/Batch/EC2), the optional SSH
    client used for SSH-based backends, polling state, and the most
    recently observed jobs.  Used by both the web server (for live
    polling) and the CLI (for one-shot submission).
    """

    name: str
    backend_type: str
    current_user: str | None = None
    ssh_client: ExecutionClient | None = None
    backend: JobBackend | None = None
    jobs: list[HPCJob] = field(default_factory=list)
    status: ConnectionStatus = field(
        default_factory=lambda: ConnectionStatus(connected=False, host="")
    )
    last_dispatch_poll: datetime | None = None
    poll_operation: str | None = None
    poll_fresh: bool = False
    next_job_poll: float = 0.0
    enabled: bool = True
    browser_login: bool = False
    command_log: CommandLog = field(default_factory=CommandLog)
    clone_dir: str = "~/scripthut-repos"
    _reconnect_after: float = 0.0
    _reconnect_delay: float = 0.0

    @property
    def socket_connection(self) -> dict[str, object] | None:
        if isinstance(self.ssh_client, OpenSSHClient):
            return self.ssh_client.connection_details()
        return None


async def check_backend_connection(bs: BackendState, *, force: bool = False) -> bool:
    """Refresh transport health without losing cached scheduler and disk details."""
    client = bs.ssh_client
    if isinstance(client, OpenSSHClient):
        health = await client.check_connection(force=force)
        bs.status = replace(
            bs.status, connected=health.state == "connected", error=health.error,
        )
    elif client is not None:
        try:
            await client.connect()
            _, stderr, code = await client.run_command("true", timeout=15)
            bs.status = replace(bs.status, connected=code == 0, error=stderr if code else None)
        except Exception as exc:
            bs.status = replace(bs.status, connected=False, error=str(exc))
    return bs.status.connected


@dataclass
class Runtime:
    """Bundle of objects produced by ``init_runtime``.

    Both the web app's ``state`` and the CLI consume these.  The web app
    additionally tracks SSE / polling state on top of this; the CLI uses
    ``run_manager`` directly and then calls ``shutdown_runtime``.
    """

    config: ScriptHutConfig
    backends: dict[str, BackendState]
    run_storage: RunStorageManager
    run_manager: RunManager
    usage_log: UsageLog


async def init_ec2_backend(
    backend_config: EC2BackendConfig, archive_root: Path,
) -> BackendState:
    """Initialize an AWS EC2-direct backend (no scripthut-side SSH connection)."""
    backend = EC2Backend(backend_config, archive_root=archive_root)
    backend_state = BackendState(
        name=backend_config.name,
        backend_type="ec2",
        ssh_client=None,
        backend=backend,
        status=ConnectionStatus(
            connected=False, host=f"aws:{backend_config.aws.region}"
        ),
        clone_dir="",
    )
    try:
        available = await backend.is_available()
    except Exception as e:
        logger.error(f"Failed to probe EC2 backend '{backend_config.name}': {e}")
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_state.status.host,
            error=str(e),
        )
        return backend_state
    if available:
        backend_state.status = ConnectionStatus(
            connected=True, host=backend_state.status.host
        )
        logger.info(
            f"EC2 backend '{backend_config.name}' ready "
            f"(region={backend_config.aws.region}, ami={backend_config.ami})"
        )
    else:
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_state.status.host,
            error=f"Subnet '{backend_config.subnet_id}' not reachable",
        )
    return backend_state


async def init_vast_backend(config: VastBackendConfig, state_root: Path) -> BackendState:
    backend = VastBackend(config, state_root)
    try:
        connected = await backend.is_available()
        status = ConnectionStatus(connected=connected, host="vast.ai")
    except Exception as exc:
        status = ConnectionStatus(connected=False, host="vast.ai", error=str(exc))
    backend.start_launch_worker()
    return BackendState(
        name=config.name, backend_type="vast", ssh_client=None, backend=backend,
        status=status, clone_dir="",
    )


async def init_batch_backend(backend_config: BatchBackendConfig) -> BackendState:
    """Initialize an AWS Batch backend (no SSH connection)."""
    backend = BatchBackend(backend_config)
    backend_state = BackendState(
        name=backend_config.name,
        backend_type="batch",
        ssh_client=None,
        backend=backend,
        status=ConnectionStatus(connected=False, host=f"aws:{backend_config.aws.region}"),
        clone_dir="",
    )
    try:
        available = await backend.is_available()
    except Exception as e:
        logger.error(f"Failed to probe Batch backend '{backend_config.name}': {e}")
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_state.status.host,
            error=str(e),
        )
        return backend_state
    if available:
        backend_state.status = ConnectionStatus(
            connected=True, host=backend_state.status.host
        )
        logger.info(
            f"Connected to Batch backend '{backend_config.name}' "
            f"(queue={backend_config.aws.job_queue}, region={backend_config.aws.region})"
        )
    else:
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_state.status.host,
            error=f"Job queue '{backend_config.aws.job_queue}' not reachable",
        )
    return backend_state


def init_local_backend(
    backend_config: LocalBackendConfig, data_dir: Path,
) -> BackendState:
    """Initialize a local-machine backend (subprocess execution, no SSH).

    The ``ssh_client`` slot gets a :class:`LocalExecClient` so every
    shell-driven code path (cache hashing, generates_source, task-output
    collection) works against the local filesystem unchanged. Job state
    is spooled under ``<data_dir>/local-jobs/<name>`` so running jobs
    survive a scripthut restart.
    """
    exec_client = LocalExecClient()
    backend = LocalBackend(
        backend_config.name,
        spool_dir=data_dir / "local-jobs" / backend_config.name,
    )
    backend_state = BackendState(
        name=backend_config.name,
        backend_type="local",
        current_user=backend.current_user,
        ssh_client=exec_client,
        backend=backend,
        status=ConnectionStatus(connected=True, host="localhost"),
        clone_dir=backend_config.clone_dir,
    )
    exec_client.on_command = backend_state.command_log.append
    logger.info(f"Local backend '{backend_config.name}' ready (localhost)")
    return backend_state


async def init_backend(
    backend_config: SlurmBackendConfig | PBSBackendConfig,
    command_gate: SlurmCommandGate | None = None,
) -> BackendState:
    """Initialize an SSH-based backend connection (Slurm or PBS)."""
    ssh_client = create_ssh_client(backend_config.ssh)

    backend: JobBackend
    if isinstance(backend_config, PBSBackendConfig):
        backend = PBSBackend(ssh_client, default_queue=backend_config.queue)
        backend_type = "pbs"
    else:
        backend = SlurmBackend(
            ssh_client,
            account=backend_config.account,
            qos=backend_config.qos,
            command_gate=command_gate or SlurmCommandGate(
                backend_config.scheduler_min_interval,
                backend_config.scheduler_query_cache_seconds,
            ),
            poll_cluster_info=backend_config.poll_cluster_info,
            partition_map=backend_config.partition_map,
            default_partition=backend_config.default_partition,
        )
        backend_type = "slurm"

    backend_state = BackendState(
        name=backend_config.name,
        backend_type=backend_type,
        current_user=backend_user(backend_config),
        ssh_client=ssh_client,
        backend=backend,
        status=ConnectionStatus(connected=False, host=backend_config.ssh.host),
        clone_dir=backend_config.clone_dir,
    )
    ssh_client.on_command = backend_state.command_log.append

    try:
        await ssh_client.connect()
        backend_state.status = ConnectionStatus(
            connected=True,
            host=backend_config.ssh.host,
        )
        logger.info(
            f"Connected to {backend_type} backend '{backend_config.name}' "
            f"({backend_config.ssh.host})"
        )
    except asyncssh.PermissionDenied as e:
        # Auth failure — record long backoff so the polling task doesn't hammer the server
        backend_state._reconnect_delay = 60.0
        backend_state._reconnect_after = time.monotonic() + 60.0
        logger.error(f"Auth failed for backend '{backend_config.name}': {e}")
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_config.ssh.host,
            error=str(e),
        )
    except Exception as e:
        logger.error(f"Failed to connect to backend '{backend_config.name}': {e}")
        backend_state.status = ConnectionStatus(
            connected=False,
            host=backend_config.ssh.host,
            error=str(e),
        )

    return backend_state


async def init_runtime(
    config: ScriptHutConfig, *, restore_runs: bool = True, controller: bool = True,
    on_phase: Callable[[str], None] | None = None,
    defer_restore_to_poll: bool = False,
) -> Runtime:
    """Initialize backends, storage, and run manager from a loaded config.

    Mirrors the web server's startup chain (minus polling and SSE state)
    so the CLI can produce a fully functional ``RunManager`` against the
    same on-disk store. ``on_phase`` (optional) receives coarse progress
    labels so a caller can surface startup state while this runs.
    """
    if on_phase:
        on_phase("connecting backends")
    backends: dict[str, BackendState] = {}

    # Escape hatch: a config with no backends at all still gets a working
    # executor — the built-in local backend, running tasks as subprocesses
    # on this machine. Explicitly-declared backends (including explicit
    # ``type: local`` ones) always take precedence; this only fires when
    # the backends list is empty, so existing configs are unaffected.
    # POSIX-only: on Windows the local backend's shell machinery can't
    # run, so it is skipped with a warning instead of registering an
    # executor whose every job would hang.
    if not config.backends:
        if local_backend_supported():
            logger.info(
                "No backends configured — registering the built-in local "
                "backend 'local' so runs can execute on this machine"
            )
            config.backends.append(LocalBackendConfig(name="local"))
        else:
            logger.warning(
                "No backends configured, and the local backend is not "
                "supported on this platform (needs a POSIX shell) — runs "
                "cannot execute until a backend is added"
            )

    for local_config in config.local_backends:
        if not local_backend_supported():
            logger.warning(
                f"Skipping local backend '{local_config.name}': the local "
                "backend needs a POSIX shell (Linux/macOS) and is not "
                "supported on this platform"
            )
            continue
        backends[local_config.name] = init_local_backend(
            local_config, config.settings.data_dir_resolved,
        )

    # SSH backends connect concurrently — one slow or unreachable cluster
    # shouldn't stack its handshake/timeout on top of the others'.
    ssh_configs = [*config.slurm_backends, *config.pbs_backends]
    gates: dict[tuple[str, int, str], SlurmCommandGate] = {}
    for c in config.slurm_backends:
        key = (c.ssh.host.lower(), c.ssh.port, c.ssh.user)
        gate = gates.setdefault(key, SlurmCommandGate())
        # Aliases cannot weaken an endpoint's configured budget.
        if not controller:
            continue
        gate.min_interval = max(gate.min_interval, c.scheduler_min_interval)
        gate.query_cache_seconds = max(
            gate.query_cache_seconds, c.scheduler_query_cache_seconds,
        )
    ssh_states = await asyncio.gather(*(
        init_backend(c, command_gate=gates[(c.ssh.host.lower(), c.ssh.port, c.ssh.user)])
        if isinstance(c, SlurmBackendConfig) else init_backend(c)
        for c in ssh_configs
    ))
    for backend_state in ssh_states:
        backends[backend_state.name] = backend_state

    for ecs_config in config.ecs_backends:
        logger.warning(
            f"ECS backend '{ecs_config.name}' configured but ECS backend not yet implemented"
        )

    for batch_config in config.batch_backends:
        backends[batch_config.name] = await init_batch_backend(batch_config)

    ec2_archive_root = config.settings.data_dir_resolved / "ec2-logs"
    for ec2_config in config.ec2_backends:
        backends[ec2_config.name] = await init_ec2_backend(ec2_config, ec2_archive_root)

    for vast_config in config.vast_backends:
        state_root = config.settings.data_dir_resolved / "vast-jobs"
        backends[vast_config.name] = await init_vast_backend(vast_config, state_root)

    run_storage = RunStorageManager(config.settings.data_dir_resolved / "workflows")
    usage_log = UsageLog(config.settings.data_dir_resolved / "usage.jsonl")

    ssh_clients: dict[str, ExecutionClient] = {
        name: bs.ssh_client for name, bs in backends.items() if bs.ssh_client is not None
    }
    job_backends: dict[str, JobBackend] = {
        name: bs.backend for name, bs in backends.items() if bs.backend is not None
    }
    run_manager = RunManager(
        config, ssh_clients, storage=run_storage, job_backends=job_backends,
        backend_users={name: bs.current_user for name, bs in backends.items()},
    )
    for name, bs in backends.items():
        bs.browser_login = config.browser_login.enabled and name in config.browser_login.profiles
    def available(name: str) -> bool:
        bs = backends.get(name)
        return bool(bs and bs.enabled and bs.status.connected
                    and (bs.ssh_client is None or bs.ssh_client.is_connected))

    if controller:
        run_manager.queued_backends = {
            c.name for c in config.slurm_backends
            if gates[(c.ssh.host.lower(), c.ssh.port, c.ssh.user)].min_interval
        }
    run_manager.available = available
    logger.info(
        f"Initialized run manager with {len(config.sources)} sources"
    )

    if restore_runs:
        if on_phase:
            on_phase("restoring runs")
        restored = await run_manager.restore_from_storage(defer_to_poll=defer_restore_to_poll)
        if restored:
            logger.info(f"Restored {restored} runs from storage")

    return Runtime(
        config=config,
        backends=backends,
        run_storage=run_storage,
        run_manager=run_manager,
        usage_log=usage_log,
    )


async def shutdown_runtime(runtime: Runtime) -> None:
    """Persist any dirty runs and disconnect all SSH-based backends."""
    await runtime.run_manager.stop_action_workers()
    runtime.run_manager.save_dirty()
    for backend_state in runtime.backends.values():
        if isinstance(backend_state.backend, VastBackend):
            await backend_state.backend.stop_launch_worker()
        if backend_state.ssh_client:
            await backend_state.ssh_client.disconnect()
