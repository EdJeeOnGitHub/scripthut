"""Versioned JSON API exposed under ``/api/v1`` for CLI and external clients.

These endpoints are the contract the CLI depends on.  Unlike the HTML
routes in ``main.py``, they always return JSON with a stable shape and
should not be reshaped to suit template rendering.

The router is built via ``make_api_router(state)`` so it can capture the
running ``AppState`` without forcing ``main.py`` and ``api.py`` into a
mutual import cycle.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from scripthut.config_schema import (
    BatchBackendConfig,
    EC2BackendConfig,
    ECSBackendConfig,
    LocalBackendConfig,
    PBSBackendConfig,
    SlurmBackendConfig,
    VastBackendConfig,
)
from scripthut.runs.models import Run, RunItemStatus
from scripthut.runs.request_journal import RequestBusy, RequestConflict, RequestJournal
from scripthut.submission import SubmissionConflict

if TYPE_CHECKING:
    from scripthut.main import AppState
    from scripthut.runs.manager import RunManager

logger = logging.getLogger(__name__)


def _backend_kind(cfg: Any) -> str:
    """Map a BackendConfig instance to its short type name."""
    if isinstance(cfg, SlurmBackendConfig):
        return "slurm"
    if isinstance(cfg, PBSBackendConfig):
        return "pbs"
    if isinstance(cfg, LocalBackendConfig):
        return "local"
    if isinstance(cfg, BatchBackendConfig):
        return "batch"
    if isinstance(cfg, EC2BackendConfig):
        return "ec2"
    if isinstance(cfg, VastBackendConfig):
        return "vast"
    if isinstance(cfg, ECSBackendConfig):
        return "ecs"
    return "unknown"


def _run_summary(run: Run) -> dict[str, Any]:
    """Compact run representation used by list / submit responses."""
    completed, total = run.progress
    counts: dict[str, int] = {}
    for item in run.items:
        counts[item.status.value] = counts.get(item.status.value, 0) + 1
    submitted_count = sum(
        1 for item in run.items
        if item.status not in (RunItemStatus.PENDING,)
    )
    return {
        "id": run.id,
        "workflow_name": run.workflow_name,
        "source_name": run.source_name,
        "commit_hash": run.commit_hash,
        "backend_name": run.backend_name,
        "created_at": run.created_at.isoformat(),
        "status": run.status.value,
        "failure": run.failure,
        "cancellation_state": run.cancellation_state,
        "task_count": total,
        "completed_count": completed,
        "submitted_count": submitted_count,
        "status_counts": counts,
        "unresolved_since": (
            run.unresolved_since.isoformat() if run.unresolved_since else None
        ),
    }


class AdhocSubmissionRequest(BaseModel):
    """Validate top-level options without changing the hashed wire payload."""

    model_config = ConfigDict(extra="forbid", strict=True)
    task: dict[str, Any]
    backend: str = Field(min_length=1)
    run_name: str | None = None
    request_key: str | None = None
    retain_until_archived: bool = False
    artifact_refs: dict[str, Any] | None = None


class SubmissionResolutionRequest(BaseModel):
    # Optional: omit to act on the task's current (latest) attempt.
    # Pass it only to guard against acting on an attempt that changed
    # underneath a caller holding a stale run view.
    attempt_id: str | None = None
    action: str = Field(
        default="check",
        description=("check, bind, retry, or abandon; abandon requires attempt_id "
                     "and confirm_not_submitted"),
    )
    job_id: str | None = None
    confirm_not_submitted: bool = False


class DiskCleanRequest(BaseModel):
    """Body of ``POST /api/v1/disk/clean``.

    A JSON body (not query params) because ``paths`` is a variable-
    length list of absolute remote paths — spaces, unicode, possibly
    hundreds of entries — which query strings encode fragilely and
    proxies cap in length.
    """

    backend: str
    paths: list[str] | None = Field(
        default=None,
        description="Explicit scanned paths to delete; null = all orphaned",
    )
    allow_referenced: list[str] = Field(
        default_factory=list,
        description="Paths that may be deleted even while referenced by a terminal run",
    )
    dry_run: bool = False


def make_api_router(state: AppState) -> APIRouter:
    """Build the ``/api/v1`` router bound to the given app state.

    Closure-based DI keeps ``api.py`` independent of ``main.py``'s import
    graph (no circular import) while still letting routes reach the live
    ``RunManager`` and storage held by the running server.
    """
    router = APIRouter(prefix="/api/v1")

    def _require_manager() -> RunManager:
        if state.run_manager is None:
            raise HTTPException(
                status_code=503, detail="Run manager not initialized"
            )
        return state.run_manager

    async def efficiency_query(kind, **params):
        import asyncio
        from scripthut.reports.query import query
        try:
            return await asyncio.to_thread(query, state, kind, **params)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        except Exception as exc:
            logger.exception("Efficiency history unavailable")
            raise HTTPException(503, "Efficiency history is temporarily unavailable") from exc

    @router.get("/efficiency/summary")
    async def efficiency_summary(days: int = 30, project: str = '', backend: str = '', workflow: str = ''):
        return await efficiency_query('summary', days=days, project=project, backend=backend, workflow=workflow)

    @router.get("/efficiency/jobs")
    async def efficiency_jobs(days: int = 30, project: str = '', backend: str = '', workflow: str = '', limit: int = 100, offset: int = 0):
        return await efficiency_query('jobs', days=days, project=project, backend=backend, workflow=workflow, limit=limit, offset=offset)

    @router.get("/efficiency/runs/{run_id}")
    async def efficiency_run(run_id: str, limit: int = 100, offset: int = 0):
        return await efficiency_query('run', run_id=run_id, limit=limit, offset=offset)

    @router.get("/capabilities")
    async def capabilities() -> dict[str, Any]:
        journal = _require_manager().request_journal
        return {
            "schema_version": 1,
            "capabilities": {
                "efficiency_reports": 1,
                "deployment_interruption": 1,
                "backend_storage": 1,
                "keyed_submission": 1 if journal is not None else 0,
                "archive_acknowledgement": 1 if journal is not None else 0,
                "artifact_references": 1 if journal is not None else 0,
            },
            "journal_id": journal.journal_id if journal is not None else None,
        }

    def require_journal(expected: str | None = None) -> RequestJournal:
        journal = _require_manager().request_journal
        if journal is None:
            raise HTTPException(503, "Persistent submission journal unavailable")
        if expected is not None and expected != journal.journal_id:
            raise HTTPException(409, detail={"code": "journal_mismatch"})
        return journal

    @router.post("/submission-requests")
    async def submit_request(payload: dict[str, Any], request: Request) -> dict[str, Any]:
        expected = request.headers.get("X-ScriptHut-Journal-ID")
        if not expected:
            raise HTTPException(428, "X-ScriptHut-Journal-ID is required")
        require_journal(expected)
        if not isinstance(payload.get("request_key"), str):
            raise HTTPException(422, "request_key is required")
        result = await run_adhoc_task(payload)
        return {**result, "journal_id": expected, "request_key": payload["request_key"]}

    @router.get("/health")
    async def health() -> dict[str, Any]:
        # isinstance (not a bare getattr) so MagicMock states in tests and
        # states without the field read as "not starting".
        phase = getattr(state, "startup_phase", None)
        return {
            "status": "ok",
            "config_loaded": state.config is not None,
            "config_error": state.config_error,
            "starting": phase if isinstance(phase, str) else None,
            "dispatch_alerts": dict(getattr(state, "dispatch_alerts", {})),
            "backends": [
                {"name": name, "type": bs.backend_type, "connected": bs.status.connected}
                for name, bs in state.backends.items()
            ],
        }

    @router.get("/backends")
    async def list_backends() -> dict[str, Any]:
        """List configured backends and their current connection status."""
        if state.config is None:
            return {"backends": []}
        result = []
        for cfg in state.config.backends:
            bs = state.backends.get(cfg.name)
            connected = bs.status.connected if bs else False
            backend_type = bs.backend_type if bs else _backend_kind(cfg)
            storage = (
                cfg.storage if isinstance(cfg, (SlurmBackendConfig, PBSBackendConfig)) else None
            )
            result.append({
                "name": cfg.name,
                "type": backend_type,
                "connected": connected,
                "max_concurrent": getattr(cfg, "max_concurrent", None),
                "storage": storage.model_dump() if storage is not None else None,
            })
        return {"backends": result}

    def connection_summary(name: str) -> dict[str, Any]:
        bs = state.backends.get(name)
        if bs is None:
            raise HTTPException(status_code=404, detail="Backend not found")
        if bs.socket_connection is not None:
            return {"backend": name, **bs.socket_connection}
        return {
            "backend": name, "state": "connected" if bs.status.connected else "disconnected",
            "last_successful_check": bs.status.last_poll, "error": bs.status.error,
        }

    @router.get("/backends/{name}/connection")
    async def backend_connection(name: str) -> dict[str, Any]:
        return connection_summary(name)

    @router.post("/backends/{name}/connection/check")
    async def check_connection(name: str, request: Request) -> dict[str, Any]:
        from scripthut.runtime import check_backend_connection

        origin = request.headers.get("origin")
        if (origin is not None and origin != str(request.base_url).rstrip("/")) or (
            request.headers.get("sec-fetch-site") == "cross-site"
        ):
            raise HTTPException(status_code=403, detail="Cross-origin connection check rejected")
        bs = state.backends.get(name)
        if bs is None:
            raise HTTPException(status_code=404, detail="Backend not found")
        if bs.ssh_client is None:
            raise HTTPException(status_code=400, detail="Backend has no SSH connection")
        await check_backend_connection(bs, force=True)
        state.notify_poll()
        return connection_summary(name)

    def _source_summary(src: Any) -> dict[str, Any]:
        """Compact dict for a GitSourceConfig or PathSourceConfig.

        Hides type-specific fields under a discriminator so callers can
        format both variants without sniffing the class.
        """
        from scripthut.config_schema import GitSourceConfig, PathSourceConfig
        common: dict[str, Any] = {
            "name": src.name,
            "type": src.type,
            "description": getattr(src, "description", ""),
            "max_concurrent": getattr(src, "max_concurrent", None),
        }
        if isinstance(src, GitSourceConfig):
            common.update({"url": src.url, "branch": src.branch})
        elif isinstance(src, PathSourceConfig):
            common.update({"path": src.path, "backend": src.backend})
        return common

    @router.get("/sources")
    async def list_sources() -> dict[str, Any]:
        if state.config is None:
            return {"sources": []}
        return {"sources": [_source_summary(s) for s in state.config.sources]}

    @router.get("/sources/{name}")
    async def view_source(name: str) -> dict[str, Any]:
        """Source metadata plus the workflow files discovered for it.

        Git sources need to have been synced (cloned) for workflows to
        appear; if discovery fails, metadata is still returned and
        ``discover_error`` carries the reason.
        """
        if state.config is None:
            raise HTTPException(status_code=503, detail="Config not loaded")
        source = state.config.get_source(name)
        if source is None:
            raise HTTPException(status_code=404, detail=f"Source '{name}' not found")
        workflows: list[str] = []
        discover_error: str | None = None
        try:
            cached = state.source_workflows.get(name, [])
            workflows = [wf.filename for wf in cached]
        except Exception as e:
            logger.warning(f"workflow discovery failed for source '{name}': {e}")
            discover_error = str(e)
        return {
            **_source_summary(source),
            "workflows": workflows,
            "discover_error": discover_error,
        }

    @router.post("/tasks/run")
    async def run_adhoc_task(payload: dict[str, Any]) -> dict[str, Any]:
        """Submit a single ad-hoc task as a one-item run.

        ``payload`` must contain a ``task`` object matching the
        TaskDefinition JSON shape (id, name, command, plus any optional
        fields) and a ``backend`` name. Optional ``run_name`` overrides
        the synthetic ``_adhoc/<id>`` label used otherwise.
        """
        from scripthut.runs.models import TaskDefinition

        rm = _require_manager()
        try:
            AdhocSubmissionRequest.model_validate(payload)
            if payload.get("request_key") is None and (
                "retain_until_archived" in payload or "artifact_refs" in payload
            ):
                raise ValueError("Retention and artifact options require a request_key")
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        task_dict = payload.get("task")
        backend = payload.get("backend")
        run_name = payload.get("run_name")
        if not isinstance(task_dict, dict) or not backend:
            raise HTTPException(
                status_code=422,
                detail="payload must contain 'task' (dict) and 'backend' (str)",
            )
        try:
            task = TaskDefinition.from_dict(task_dict)
        except (KeyError, ValueError) as e:
            raise HTTPException(status_code=422, detail=f"invalid task: {e}")
        try:
            key = payload.get("request_key")
            if key is not None:
                require_journal()
                if set(payload) - {
                    "task",
                    "backend",
                    "run_name",
                    "request_key",
                    "retain_until_archived",
                    "artifact_refs",
                }:
                    raise ValueError("Unsupported keyed submission fields")
                from scripthut.artifact_refs import snapshot

                references = snapshot(payload.get("artifact_refs"))
                if references and references["outputs"]:
                    raise ValueError(
                        "Outputs are attached after execution, not at submission"
                    )
                if type(payload.get("retain_until_archived", False)) is not bool:
                    raise ValueError("retain_until_archived must be boolean")
                semantic = {k: v for k, v in payload.items() if k != "request_key"}
                run = await rm.create_keyed_adhoc_run(key, semantic)
                if run is None:
                    record = require_journal().lookup(key)
                    assert record is not None
                    return {
                        "id": record["run_id"],
                        "status": "history_expired",
                        "request_key": key,
                    }
            else:
                from scripthut.projects import require_project

                require_project(task_dict.get("project_id"))
                if payload.get("artifact_refs"):
                    raise ValueError(
                        "Artifact references require a durable keyed submission"
                    )
                run = await rm.create_adhoc_run(task, backend, run_name=run_name)
        except HTTPException:
            raise
        except RequestConflict as e:
            raise HTTPException(status_code=409, detail=str(e))
        except RequestBusy as e:
            raise HTTPException(
                status_code=503, detail=str(e), headers={"Retry-After": "1"}
            )
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        except Exception as e:
            logger.error(f"Failed to create adhoc run: {e}")
            raise HTTPException(status_code=500, detail=str(e))
        state.notify_poll()
        return _run_summary(run)

    @router.get("/submission-requests/{key:path}")
    async def lookup_submission_request(key: str, request: Request) -> dict[str, Any]:
        journal = require_journal(request.headers.get("X-ScriptHut-Journal-ID"))
        try:
            record = journal.lookup(key)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))
        if record is None:
            raise HTTPException(
                status_code=404,
                detail={"code": "request_key_not_found", "journal_id": journal.journal_id},
            )
        return {
            **{
                name: record[name]
                for name in ("key", "digest", "run_id", "phase", "archive_receipt")
            },
            "journal_id": journal.journal_id,
        }

    @router.post("/submission-requests/{key:path}/archive")
    async def acknowledge_submission_archive(
        key: str, payload: dict[str, Any], request: Request
    ) -> dict[str, Any]:
        rm = _require_manager()
        journal = require_journal(request.headers.get("X-ScriptHut-Journal-ID"))
        try:
            record = journal.lookup(key)
            if record is None:
                raise HTTPException(
                    status_code=404,
                    detail={
                        "code": "request_key_not_found",
                        "journal_id": journal.journal_id,
                    },
                )
            run = rm.get_run(record["run_id"])
            if run is not None and run.status.value not in {
                "completed",
                "failed",
                "cancelled",
            }:
                raise ValueError("Cannot acknowledge archival of nonterminal work")
            if run is None and record["archive_receipt"] is None:
                raise ValueError(
                    "Terminal execution record missing; cannot verify archival eligibility"
                )
            journal.acknowledge(key, payload.get("archive_receipt_sha256"))
        except RequestConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))
        return {
            "acknowledged": True,
            "run_id": record["run_id"],
            "journal_id": journal.journal_id,
        }

    @router.post("/tasks/probe")
    async def probe_tasks_v1(payload: dict) -> dict[str, Any]:
        """Dry-run cache probe: hit/miss per task, executing nothing.

        Takes the same task JSON a run submission would — either a single
        ``task`` object (the ``/tasks/run`` shape) or a workflow document
        under ``tasks`` (wrapped ``{"tasks": [...], "env": [...]}`` or a
        bare list) — plus a ``backend`` name. Computes each task's cache
        key exactly as a submission would and answers hit/miss, returning
        the cached outputs' content hashes on a hit. Guaranteed
        side-effect-free: no run records, no cache mutations, no restores.

        Optional ``commit_hash`` feeds ``cache_scope="commit"`` tasks'
        keys (defaults to null, matching ad-hoc submissions); optional
        ``workflow_name`` matches the env-resolution context of a
        specific workflow's submission.
        """
        from scripthut.runs.models import TaskDefinition

        rm = _require_manager()
        backend = payload.get("backend")
        if not backend or not isinstance(backend, str):
            raise HTTPException(
                status_code=422, detail="payload must contain 'backend' (str)",
            )
        task_dict = payload.get("task")
        tasks_doc = payload.get("tasks")
        if (task_dict is None) == (tasks_doc is None):
            raise HTTPException(
                status_code=422,
                detail="payload must contain exactly one of 'task' (dict) "
                       "or 'tasks' (workflow document)",
            )
        try:
            if task_dict is not None:
                if not isinstance(task_dict, dict):
                    raise ValueError("'task' must be a dict")
                tasks = [TaskDefinition.from_dict(task_dict)]
                doc_env: list = []
                doc_env_groups: dict = {}
            else:
                if not isinstance(tasks_doc, (dict, list)):
                    raise ValueError("'tasks' must be a list or dict")
                tasks, doc_env, doc_env_groups = TaskDefinition.parse_document(
                    tasks_doc
                )
        except (KeyError, ValueError) as e:
            raise HTTPException(status_code=422, detail=f"invalid task(s): {e}")
        try:
            results = await rm.probe_tasks(
                tasks, backend,
                workflow_name=payload.get("workflow_name") or "_probe",
                commit_hash=payload.get("commit_hash"),
                doc_env=doc_env,
                doc_env_groups=doc_env_groups,
            )
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        from scripthut.runs.manager import probe_summary

        return {
            "backend": backend,
            "cache_enabled": rm.cache_manager.enabled,
            "results": results,
            "summary": probe_summary(results),
        }

    @router.post("/sources/{name}/run")
    async def run_source_workflow_v1(
        name: str, workflow: str, backend: str | None = None,
        branch: str | None = None, commit: str | None = None,
    ) -> dict[str, Any]:
        """Submit a source workflow as a new run.

        ``workflow`` is the filename within the source (e.g. ``train.json``).
        ``backend`` falls back to the source's own ``backend`` field when
        omitted — required because ``create_run_from_source`` needs one.
        Git sources resolve a branch once or fetch an exact commit. Workflow
        discovery, project configuration and backend preparation use that same
        full SHA. Exact clients use the distinct run-commit route below so an
        older server cannot ignore the requested revision.
        """
        from scripthut.config_schema import GitSourceConfig
        from scripthut.sources.git import is_commit_sha, is_safe_branch_name

        if state.config is None:
            raise HTTPException(status_code=503, detail="Config not loaded")
        source = state.config.get_source(name)
        if source is None:
            raise HTTPException(status_code=404, detail=f"Source '{name}' not found")
        effective_backend = backend or getattr(source, "backend", None)
        if not effective_backend:
            raise HTTPException(
                status_code=422,
                detail=(
                    "No backend specified and source has no default backend. "
                    "Pass ?backend=<name>."
                ),
            )

        if branch is not None and commit is not None:
            raise HTTPException(status_code=422, detail="Choose either branch or commit, not both")
        if (branch is not None or commit is not None) and not isinstance(source, GitSourceConfig):
            raise HTTPException(status_code=422, detail="branch/commit only apply to a git source")
        resolved_commit = None
        if isinstance(source, GitSourceConfig):
            if commit is not None and not is_commit_sha(commit):
                raise HTTPException(status_code=422, detail="commit must be a full lowercase 40-character SHA")
            selected_branch = branch or source.branch
            if commit is None and not is_safe_branch_name(selected_branch):
                raise HTTPException(status_code=422, detail=f"Invalid branch name: {selected_branch!r}")
            sm = state.source_manager
            if sm is None or name not in getattr(sm, "_sources", {}):
                raise HTTPException(status_code=503, detail=f"Source manager not available for '{name}'")
            try:
                resolved_commit = (await sm.fetch_commit(name, commit) if commit is not None
                                   else await sm.fetch_branch(name, selected_branch))
                workflows = await sm.discover_workflows_at(name, resolved_commit)
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc))
            wf = next((w for w in workflows if w.filename == workflow), None)
            if wf is None:
                location = f"commit '{resolved_commit}'" if commit is not None else f"branch '{selected_branch}'"
                raise HTTPException(status_code=404, detail=f"Workflow '{workflow}' not found on {location}")
        else:
            wf = next((w for w in state.source_workflows.get(name, []) if w.filename == workflow), None)
            if wf is None:
                raise HTTPException(status_code=404, detail=f"Workflow '{workflow}' not found in source '{name}'")
        rm = _require_manager()
        try:
            run = await rm.create_run_from_source(
                name, workflow, wf.tasks_json, backend=effective_backend,
                branch=(branch or source.branch) if isinstance(source, GitSourceConfig) and commit is None else branch,
                **({"commit_hash": resolved_commit} if resolved_commit is not None else {}),
            )
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        except Exception as e:
            logger.error(f"Failed to create run for source '{name}': {e}")
            raise HTTPException(status_code=500, detail=str(e))
        state.notify_poll()
        return _run_summary(run)

    @router.post("/sources/{name}/run-commit")
    async def run_source_commit_v1(
        name: str, workflow: str, commit: str, backend: str | None = None,
        branch: str | None = None,
    ) -> dict[str, Any]:
        # A distinct route makes old servers reject exact-commit requests rather
        # than silently ignoring an unfamiliar query parameter and running HEAD.
        return await run_source_workflow_v1(name, workflow, backend, branch=branch, commit=commit)

    @router.get("/sources/{name}/workflows")
    async def list_source_workflows_v1(name: str) -> dict[str, Any]:
        if state.config is None or state.config.get_source(name) is None:
            raise HTTPException(status_code=404, detail=f"Source '{name}' not found")
        cached = state.source_workflows.get(name, [])
        return {
            "source": name,
            "workflows": [wf.filename for wf in cached],
        }

    @router.get("/sources/{name}/config")
    async def view_source_project_config(name: str) -> dict[str, Any]:
        """Return the source repo's ``scripthut.yaml`` as JSON.

        Carries ``env`` / ``env_groups`` / ``stacks`` — the sections a
        project-local YAML is allowed to define. The same file is
        merged server-side into runs of this source's workflows
        (precedence: server → backend → repo-project → workflow-doc →
        task); this endpoint exists so the CLI can also surface its
        ``stacks`` to operators via ``scripthut stack ... --source <name>``.

        ``config_present=False`` means the file is absent at the source
        root or unreadable — both are non-error cases. 422 is reserved
        for an actively-broken project YAML (forbidden sections, bad
        YAML, schema mismatch) so the operator sees the diagnostic.
        """
        from scripthut.config_schema import PathSourceConfig

        if state.config is None:
            raise HTTPException(status_code=503, detail="Config not loaded")
        source = state.config.get_source(name)
        if source is None:
            raise HTTPException(status_code=404, detail=f"Source '{name}' not found")
        rm = _require_manager()

        # Path sources require the backend's SSH client to read the file;
        # without it, treat as "no overlay readable" rather than 5xx, so
        # the operator's `stack list --source` still works against the
        # rest of the data. Soft fail is consistent with the helper.
        ssh_client = None
        if isinstance(source, PathSourceConfig):
            ssh_client = rm.get_ssh_client(source.backend)

        try:
            project_cfg = await rm._load_source_project_config(
                source, ssh_client=ssh_client,
            )
        except ValueError as e:
            # Forbidden section / malformed YAML / schema error — actively
            # broken config, surface to the caller.
            raise HTTPException(status_code=422, detail=str(e)) from e

        if project_cfg is None:
            return {
                "source": name,
                "config_present": False,
                "env": [],
                "env_groups": {},
                "stacks": [],
            }

        return {
            "source": name,
            "config_present": True,
            "env": [
                r.model_dump(mode="json", by_alias=True, exclude_defaults=True)
                for r in project_cfg.env
            ],
            "env_groups": {
                name_: [
                    r.model_dump(mode="json", by_alias=True, exclude_defaults=True)
                    for r in rules
                ]
                for name_, rules in project_cfg.env_groups.items()
            },
            "stacks": [
                s.model_dump(mode="json", exclude_defaults=True)
                for s in project_cfg.stacks
            ],
        }

    async def _sync_one_source(name: str) -> dict[str, Any]:
        """Re-sync a single source and refresh its workflow cache.

        Git sources re-clone via ``source_manager``; path sources re-glob
        over SSH using ``main._discover_path_source_workflows`` (lazy
        imported to avoid a circular dep at module load).
        """
        from scripthut.config_schema import GitSourceConfig, PathSourceConfig
        if state.config is None:
            raise HTTPException(status_code=503, detail="Config not loaded")
        source = state.config.get_source(name)
        if source is None:
            raise HTTPException(
                status_code=404, detail=f"Source '{name}' not found",
            )

        result: dict[str, Any] = {
            "name": name, "type": source.type, "error": None,
        }
        if isinstance(source, GitSourceConfig):
            if state.source_manager is None:
                raise HTTPException(
                    status_code=503, detail="Source manager not initialized",
                )
            try:
                status = await state.source_manager.sync_source(name)
                state.source_statuses[name] = status
                result["cloned"] = status.cloned
                result["last_commit"] = status.last_commit
                if status.error:
                    result["error"] = status.error
                workflows = state.source_manager.discover_workflows(name)
                state.source_workflows[name] = workflows
                result["workflows"] = [wf.filename for wf in workflows]
            except Exception as e:
                logger.exception(f"Sync failed for git source '{name}'")
                result["error"] = str(e)
                result["workflows"] = [
                    wf.filename for wf in state.source_workflows.get(name, [])
                ]
        elif isinstance(source, PathSourceConfig):
            try:
                from scripthut.main import _discover_path_source_workflows
                workflows = await _discover_path_source_workflows(source)
                state.source_workflows[name] = workflows
                result["workflows"] = [wf.filename for wf in workflows]
            except Exception as e:
                logger.exception(f"Discovery failed for path source '{name}'")
                result["error"] = str(e)
                result["workflows"] = [
                    wf.filename for wf in state.source_workflows.get(name, [])
                ]
        return result

    @router.post("/sources/{name}/sync")
    async def sync_one_source_v1(name: str) -> dict[str, Any]:
        """Re-sync a single source and refresh its workflow cache.

        Returns the refreshed metadata (cloned status, commit, workflow
        filenames) plus an ``error`` field that is ``null`` on success.
        4xx is reserved for "source/config not found"; an individual
        sync failure surfaces as a 200 with ``error`` populated so
        callers can distinguish "doesn't exist" from "exists but broken".
        """
        return await _sync_one_source(name)

    @router.post("/sources/sync")
    async def sync_all_sources_v1() -> dict[str, Any]:
        """Re-sync every configured source. Errors are per-entry, not fatal."""
        if state.config is None:
            return {"sources": []}
        names = [s.name for s in state.config.sources]
        results = [await _sync_one_source(n) for n in names]
        return {"sources": results}

    @router.get("/runs")
    async def list_runs(limit: int | None = None, workflow: str | None = None) -> dict[str, Any]:
        rm = _require_manager()
        runs = rm.get_all_runs()
        if workflow:
            runs = [r for r in runs if r.workflow_name == workflow]
        runs = sorted(runs, key=lambda r: r.created_at, reverse=True)
        if limit is not None and limit > 0:
            runs = runs[:limit]
        return {"runs": [_run_summary(r) for r in runs]}

    @router.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, Any]:
        rm = _require_manager()
        run = rm.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        summary = _run_summary(run)
        backend = state.backends.get(run.backend_name)
        if backend and backend.status.last_poll:
            summary["scheduler_observed_at"] = backend.status.last_poll.isoformat()
        items = []
        for item in run.items:
            d = item.to_dict()
            # Terminal items carry their assembled task manifest so a
            # consumer of run results doesn't need a second request per
            # task; the dedicated manifest endpoint below returns the
            # same document standalone.
            if item.status in (RunItemStatus.COMPLETED, RunItemStatus.FAILED):
                d["manifest"] = rm.get_task_manifest(run, item)
            items.append(d)
        summary["items"] = items
        summary["log_dir"] = run.log_dir
        summary["account"] = run.account
        summary["commit_hash"] = run.commit_hash
        summary['artifact_refs'] = run.artifact_refs
        summary["git_repo"] = run.git_repo
        summary["git_branch"] = run.git_branch
        return summary

    @router.post("/runs/{run_id}/artifacts")
    async def attach_artifact_outputs(
        run_id: str, payload: dict[str, Any], request: Request
    ) -> dict[str, Any]:
        require_journal(request.headers.get("X-ScriptHut-Journal-ID"))
        try:
            references = await _require_manager().attach_artifact_outputs(run_id, payload)
            return {"run_id": run_id, "artifact_refs": references}
        except KeyError:
            raise HTTPException(404, "Run not found")
        except ValueError as exc:
            raise HTTPException(409, str(exc))

    @router.get("/runs/{run_id}/tasks/{task_id}/manifest")
    async def get_task_manifest_v1(run_id: str, task_id: str) -> dict[str, Any]:
        """The versioned per-task manifest (see scripthut.runs.manifest).

        Available once the task is terminal; a 409 before that keeps
        consumers from adopting hashes that aren't final yet.
        """
        rm = _require_manager()
        run = rm.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        item = run.get_item_by_task_id(task_id)
        if item is None:
            raise HTTPException(
                status_code=404,
                detail=f"Task '{task_id}' not found in run '{run_id}'",
            )
        if item.status not in (
            RunItemStatus.COMPLETED,
            RunItemStatus.FAILED,
            RunItemStatus.DEP_FAILED,
        ):
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Task '{task_id}' is {item.status.value} — the manifest "
                    "is only final once the task is terminal"
                ),
            )
        return rm.get_task_manifest(run, item)

    @router.post("/runs/{run_id}/tasks/{task_id}/submission")
    async def resolve_submission(
        run_id: str, task_id: str, body: SubmissionResolutionRequest, request: Request,
    ) -> dict[str, Any]:
        origin = request.headers.get("origin")
        if origin is not None and origin.rstrip("/") != str(request.base_url).rstrip("/"):
            raise HTTPException(status_code=403, detail="Cross-origin resolution is not allowed")
        rm = _require_manager()
        run = rm.get_run(run_id)
        item = run.get_item_by_task_id(task_id) if run else None
        if run is None or item is None:
            raise HTTPException(status_code=404, detail="Run or task not found")
        try:
            result = await rm.submissions.resolve(run, item, **body.model_dump())
        except SubmissionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        state.notify_poll()
        return result

    @router.post("/runs/{run_id}/cancel")
    async def cancel_run(run_id: str, body: dict[str, Any] | None = None, accept_queued: bool = False) -> dict[str, Any]:
        rm = _require_manager()
        try:
            failure = None
            if body:
                if set(body) != {"deployment_id"} or not isinstance(body["deployment_id"], str):
                    raise HTTPException(400, "Expected a deployment_id")
                from scripthut.maintenance import cancellation_failure
                failure = cancellation_failure(body["deployment_id"])
            run = rm.get_run(run_id)
            if accept_queued and not failure and run and run.backend_name in rm.queued_backends:
                phase = rm.request_cancellation(run)
                return {"run_id": run_id, "cancellation_state": phase, "cancelled": phase == "confirmed"}
            cancelled = await rm.cancel_run(run_id, failure=failure)
        except SubmissionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not cancelled:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
        return {"run_id": run_id, "cancelled": True}

    @router.post("/runs/{run_id}/rerun")
    async def rerun_run(run_id: str, mode: str = "in_place") -> dict[str, Any]:
        rm = _require_manager()
        try:
            run = await rm.rerun_in_place(run_id)
        except SubmissionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except Exception as e:
            logger.error(f"Failed to rerun run '{run_id}': {e}")
            raise HTTPException(status_code=422, detail=str(e))
        state.notify_poll()
        return _run_summary(run)

    @router.get("/runs/{run_id}/tasks/{task_id}/logs")
    async def get_task_logs(
        run_id: str,
        task_id: str,
        type: str = "output",
        tail: int | None = None,
    ) -> dict[str, Any]:
        rm = _require_manager()
        if type not in ("output", "error"):
            raise HTTPException(
                status_code=422, detail="type must be 'output' or 'error'"
            )
        content, error = await rm.fetch_log_file(
            run_id, task_id, log_type=type, tail_lines=tail,
        )
        if error and content is None:
            # Distinguish "not found" from "task not yet submitted" by message
            status = 404 if "not found" in error else 422
            raise HTTPException(status_code=status, detail=error)
        return {
            "run_id": run_id,
            "task_id": task_id,
            "type": type,
            "content": content or "",
        }

    # ----- stacks -----------------------------------------------------------
    #
    # Server-mediated stack install/check/delete. The CLI's local-SSH path
    # remains the default when no server is configured; when a remote
    # server IS configured, these endpoints let a thin client manage
    # stacks without holding SSH keys to the cluster. Symmetric with
    # workflow run (also server-mediated when --source is set).

    async def _resolve_stack(
        name: str, source: str | None,
    ) -> Any:
        """Find a Stack by name, optionally overlaying a source repo's project YAML.

        Resolution: server-global stacks are the base; ``source`` (when
        set) is re-synced and its project ``scripthut.yaml`` stacks are
        merged on top (source wins on collision, matching the CLI's
        ``_overlay_source_stacks``). 404 if the name resolves to nothing
        in either layer.
        """
        if state.config is None:
            raise HTTPException(status_code=503, detail="Config not loaded")
        rm = _require_manager()

        merged: dict[str, Any] = {s.name: s for s in state.config.stacks}

        if source is not None:
            source_cfg = state.config.get_source(source)
            if source_cfg is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"Source '{source}' not found",
                )
            # Re-sync git sources so the stack definition reflects the
            # latest HEAD on the source's configured branch — same
            # guarantee `workflow run` gives.
            if state.source_manager and source in getattr(
                state.source_manager, "_sources", {},
            ):
                try:
                    await state.source_manager.sync_source(source)
                except Exception as e:
                    logger.warning(
                        f"Failed to sync source '{source}' before stack op: {e}"
                    )
            from scripthut.config_schema import PathSourceConfig
            ssh_for_cfg = None
            if isinstance(source_cfg, PathSourceConfig):
                ssh_for_cfg = rm.get_ssh_client(source_cfg.backend)
            try:
                project_cfg = await rm._load_source_project_config(
                    source_cfg, ssh_client=ssh_for_cfg,
                )
            except ValueError as e:
                # Forbidden section / malformed YAML — explicit error so
                # the operator sees the diagnostic.
                raise HTTPException(status_code=422, detail=str(e)) from e
            if project_cfg is not None:
                for s in project_cfg.stacks:
                    merged[s.name] = s

        stack = merged.get(name)
        if stack is None:
            where = f" in source '{source}' or server config" if source else " in the server config"
            raise HTTPException(
                status_code=404,
                detail=f"Stack '{name}' not found{where}",
            )
        return stack

    def _scheduler_for_backend(backend_name: str) -> str | None:
        """Scheduler tag StackManager.install uses to decide how to run prep.

        Slurm wraps prep with ``srun`` so the build lands on a worker;
        PBS / API-only backends run prep inline over SSH (PBS-side
        builds are not wired yet). Inlined here rather than imported
        from cli.py to keep api.py from depending on the CLI surface.
        """
        from scripthut.config_schema import (
            PBSBackendConfig,
            SlurmBackendConfig,
    VastBackendConfig,
        )
        if state.config is None:
            return None
        cfg = state.config.get_backend(backend_name)
        if isinstance(cfg, SlurmBackendConfig):
            return "slurm"
        if isinstance(cfg, PBSBackendConfig):
            return "pbs"
        return None

    def _stack_status_dict(status: Any) -> dict[str, Any]:
        """Shape a StackStatus for JSON return."""
        return {
            "name": status.name,
            "backend": status.backend,
            "state": status.state.value,
            "hash": status.hash,
            "path": status.path,
            "last_built": status.last_built.isoformat() if status.last_built else None,
            "size_bytes": status.size_bytes,
            "error": status.error,
        }

    @router.get("/stacks/{name}/check")
    async def check_stack_v1(
        name: str, backend: str, source: str | None = None,
    ) -> dict[str, Any]:
        """Report the installed state of a stack on one backend (server-side).

        Source overlay (when ``source`` is set) means the same name can
        resolve to different prep/inputs than the server-global default,
        so the hash this returns may differ from a hashless ``stack list``
        view — that's the whole point of letting a repo redefine a
        stack.
        """
        from scripthut.stacks import StackManager

        stack = await _resolve_stack(name, source)
        rm = _require_manager()
        ssh = rm.get_ssh_client(backend)
        if ssh is None:
            raise HTTPException(
                status_code=503,
                detail=f"Backend '{backend}' has no SSH connection on the server",
            )
        mgr = StackManager()
        try:
            status = await mgr.check(stack, backend, ssh)
        except Exception as e:
            logger.exception(f"stack check '{name}' on '{backend}' failed")
            raise HTTPException(status_code=500, detail=str(e)) from e
        return _stack_status_dict(status)

    @router.post("/stacks/{name}/install")
    async def install_stack_v1(
        name: str, backend: str, source: str | None = None,
        rebuild: bool = False,
    ) -> dict[str, Any]:
        """Submit a stack install as a workflow run; return the run summary.

        The endpoint no longer blocks: install is synthesized as a
        single-task workflow, submitted through the same scheduler path
        as every other run, and the run summary returned immediately.
        Caller monitors via the existing ``/runs/{id}`` endpoints —
        ``run view`` for status, ``run logs -f`` for live output, ``run
        watch --exit-status`` for "wait until done".

        Idempotency lives in the task command: if the stack's content
        hash already has a ``.ready`` sentinel and ``rebuild`` is False,
        the task exits 0 immediately. A "nothing to do" install is still
        a visible run — operators see "I tried to install julia, it was
        already there" rather than guessing whether the request landed.
        """
        stack = await _resolve_stack(name, source)
        rm = _require_manager()
        try:
            run = await rm.create_run_from_stack(
                stack, backend, rebuild=rebuild, source_name=source,
            )
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e)) from e
        except Exception as e:
            logger.exception(
                f"stack install submission for '{name}' on '{backend}' failed"
            )
            raise HTTPException(status_code=500, detail=str(e)) from e
        state.notify_poll()
        return _run_summary(run)

    @router.delete("/stacks/{name}")
    async def delete_stack_v1(
        name: str, backend: str, source: str | None = None,
    ) -> dict[str, Any]:
        """Remove every cached build of this stack on one backend.

        Source overlay matters when the repo's project YAML defines a
        stack with a different ``cache_dir`` than the server-global —
        the delete operates on the resolved stack's cache path, not on
        every directory that happens to share the stack name.
        """
        from scripthut.stacks import StackManager

        stack = await _resolve_stack(name, source)
        rm = _require_manager()
        ssh = rm.get_ssh_client(backend)
        if ssh is None:
            raise HTTPException(
                status_code=503,
                detail=f"Backend '{backend}' has no SSH connection on the server",
            )
        mgr = StackManager()
        try:
            await mgr.delete(stack, backend, ssh)
        except Exception as e:
            logger.exception(f"stack delete '{name}' on '{backend}' failed")
            raise HTTPException(status_code=500, detail=str(e)) from e
        return {"name": name, "backend": backend, "deleted": True}

    def _disk_backend_names() -> list[str]:
        """SSH-based backends — the only ones with a scannable filesystem."""
        return [
            name
            for name, bs in state.backends.items()
            if bs.backend_type in ("slurm", "pbs")
        ]

    def _disk_status(name: str) -> dict[str, Any]:
        result = state.disk_service.get_cached(name)
        report = state.disk_service.get_last_cleanup(name)
        return {
            "scanning": state.disk_service.is_scanning(name),
            "cleaning": state.disk_service.is_cleaning(name),
            "result": result.to_dict() if result else None,
            "last_cleanup": report.to_dict() if report else None,
        }

    @router.get("/disk")
    async def get_disk_v1(backend: str | None = None) -> dict[str, Any]:
        """Cached disk-scan results per backend. Never triggers a scan."""
        if backend is not None:
            if backend not in state.backends:
                raise HTTPException(
                    status_code=404, detail=f"Unknown backend '{backend}'"
                )
            names = [backend]
        else:
            names = _disk_backend_names()

        # The object-store cache is shared, not per-backend, so it rides
        # alongside the map rather than inside it. None until first scanned.
        cache_status = state.disk_service.get_cache_status()
        cache: dict[str, Any] | None = None
        if cache_status is not None:
            cache = {
                "store": cache_status.store,
                "tool": cache_status.tool,
                "scanned_at": (
                    cache_status.scanned_at.isoformat()
                    if cache_status.scanned_at else None
                ),
                "via_backend": cache_status.backend,
                "reachable": cache_status.reachable,
                "actions": cache_status.actions,
                "blobs": cache_status.blobs,
                "blob_bytes": cache_status.blob_bytes,
                "total_bytes": cache_status.total_bytes,
                "error": cache_status.error,
            }
        return {"backends": {n: _disk_status(n) for n in names}, "cache": cache}

    @router.post("/disk/scan")
    async def scan_disk_v1(backend: str) -> dict[str, Any]:
        """Kick off a background disk scan; poll GET /disk for the result.

        Non-blocking on purpose: a ``du`` over a large shared filesystem
        can exceed the request limits of proxies like Cloudflare Access,
        so the only shape that works everywhere is start-then-poll.
        """
        from scripthut.disk.service import start_scan_for_backend

        if state.config is None:
            raise HTTPException(status_code=503, detail="No configuration loaded")
        backend_state = state.backends.get(backend)
        if backend_state is None:
            raise HTTPException(
                status_code=404, detail=f"Unknown backend '{backend}'"
            )
        rm = _require_manager()
        ssh = rm.get_ssh_client(backend)
        if ssh is None:
            raise HTTPException(
                status_code=503,
                detail=f"Backend '{backend}' has no SSH connection on the server",
            )
        started = await start_scan_for_backend(
            state.disk_service,
            config=state.config,
            backend_name=backend,
            clone_dir=backend_state.clone_dir,
            ssh=ssh,
            run_manager=state.run_manager,
            run_storage=state.run_storage,
        )
        return {
            "backend": backend,
            "status": "started" if started else "already_running",
        }

    @router.post("/disk/clean")
    async def clean_disk_v1(req: DiskCleanRequest) -> dict[str, Any]:
        """Delete scanned artifacts (guardrailed); poll GET /disk for the result.

        Bulk mode (``paths=null``) deletes every currently-orphaned
        entry from the last scan. Explicit paths must all be present in
        that scan — the server never deletes a path it didn't scan —
        and referenced entries additionally need per-path opt-in via
        ``allow_referenced``. ``dry_run`` returns the plan without
        touching the backend (synchronous, no SSH).
        """
        from scripthut.disk.service import (
            plan_cleanup_for_backend,
            start_clean_for_backend,
        )

        if state.config is None:
            raise HTTPException(status_code=503, detail="No configuration loaded")
        backend_state = state.backends.get(req.backend)
        if backend_state is None:
            raise HTTPException(
                status_code=404, detail=f"Unknown backend '{req.backend}'"
            )
        rm = _require_manager()
        # Fetched before the dry-run branch so dry-run and exec classify
        # path-source project stacks identically; dry-run tolerates None
        # (path-source overlays are then skipped, git ones still read).
        ssh = rm.get_ssh_client(req.backend)

        if req.dry_run:
            plan = await plan_cleanup_for_backend(
                state.disk_service,
                config=state.config,
                backend_name=req.backend,
                clone_dir=backend_state.clone_dir,
                run_manager=state.run_manager,
                run_storage=state.run_storage,
                paths=req.paths,
                allow_referenced=frozenset(req.allow_referenced),
                ssh=ssh,
            )
            if plan is None:
                raise HTTPException(
                    status_code=409,
                    detail=f"No disk scan cached for '{req.backend}' — "
                    "POST /api/v1/disk/scan first",
                )
            if plan.errors:
                raise HTTPException(status_code=400, detail="; ".join(plan.errors))
            return {"backend": req.backend, "dry_run": True, "plan": plan.to_dict()}

        if ssh is None:
            raise HTTPException(
                status_code=503,
                detail=f"Backend '{req.backend}' has no SSH connection on the server",
            )
        status, plan = await start_clean_for_backend(
            state.disk_service,
            config=state.config,
            backend_name=req.backend,
            clone_dir=backend_state.clone_dir,
            ssh=ssh,
            run_manager=state.run_manager,
            run_storage=state.run_storage,
            paths=req.paths,
            allow_referenced=frozenset(req.allow_referenced),
        )
        if status == "no_scan":
            raise HTTPException(
                status_code=409,
                detail=f"No disk scan cached for '{req.backend}' — "
                "POST /api/v1/disk/scan first",
            )
        if status == "invalid":
            raise HTTPException(
                status_code=400,
                detail="; ".join(plan.errors if plan else ["invalid request"]),
            )
        body: dict[str, Any] = {"backend": req.backend, "status": status}
        if plan is not None:
            counts = plan.counts
            body["planned"] = {
                "delete": counts["delete"],
                "check": counts["check"],
                "skip": counts["skip"],
                "bytes": plan.delete_bytes,
            }
        return body

    return router


__all__ = ["make_api_router"]
