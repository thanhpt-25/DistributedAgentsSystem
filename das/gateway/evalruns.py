"""Eval_Run endpoints (Console v2 Phase F2, das-quality Req 3 and 4, F-D1). Operators only.

- ``POST   /v1/admin/eval-runs``: ``{report, labels}``; 201 ``{id, recorded_at}``, or 200 with the stored run when the
  same report and labels were recorded before; 413 ``report_too_large``; 422 ``invalid_document`` with ``path``
- ``GET    /v1/admin/eval-runs``: Eval_Run_Summaries, newest first; ``?limit=`` 1-200 (default 50), ``?task_set=``,
  ``?mode=``
- ``GET    /v1/admin/eval-runs/{run_id}``: the summary with the whole ``report``, or 404
- ``DELETE /v1/admin/eval-runs/{run_id}``: 204, or 404

Eval_Runs belong to no tenant. A report holds the Judge's reasons, which are model text: no log line carries any of
it, only the run id and its size (Req 11.4).
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from typing import Any, Final

from fastapi import APIRouter, Request, Response, status
from fastapi.responses import JSONResponse

from das.observability import get_logger
from das.ops.evalruns import (
    KEEP,
    MAX_BODY_BYTES,
    MODES,
    InvalidRun,
    ReportTooLarge,
    is_run_id,
    iso_ms,
    new_run_id,
    prepare,
    summary_view,
)
from das.state.store import StateStore

log = get_logger(__name__)

Bounded = Callable[..., Awaitable[Any]]

DEFAULT_LIST: Final = 50
_LIMIT_RE: Final = re.compile(r"[1-9][0-9]{0,2}")
_NOT_FOUND: Final = {"error": "not_found"}
_TOO_LARGE: Final = {"error": "report_too_large"}


def _bad_query(parameter: str) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST,
                        content={"error": "invalid_query", "parameter": parameter})


def _invalid(path: str) -> JSONResponse:
    return JSONResponse(status_code=422,
                        content={"error": "invalid_document", "path": path})


def parse_list_query(params: Any) -> tuple[int, str | None, str | None] | JSONResponse:
    """``(limit, task_set, mode)`` of the list route, or the 400 answer (pure)."""
    raw_limit = params.get("limit")
    if raw_limit is not None and (_LIMIT_RE.fullmatch(raw_limit) is None or int(raw_limit) > KEEP):
        return _bad_query("limit")
    mode = params.get("mode")
    if mode is not None and mode not in MODES:
        return _bad_query("mode")
    task_set = params.get("task_set")
    if task_set is not None and not 1 <= len(task_set) <= 64:
        return _bad_query("task_set")
    return (int(raw_limit) if raw_limit is not None else DEFAULT_LIST), task_set, mode


def register_eval_run_routes(router: APIRouter, *, store: StateStore, bounded: Bounded) -> None:
    """The Eval_Run routes on the ``/v1/admin`` router."""

    @router.post("/eval-runs")
    async def record(request: Request) -> Any:
        raw = await request.body()
        if len(raw) > MAX_BODY_BYTES:
            return JSONResponse(status_code=413, content=dict(_TOO_LARGE))
        try:
            body = json.loads(raw) if raw.strip() else None
        except ValueError:
            return _invalid("body")
        run_id = new_run_id()
        try:
            prepared = prepare(body, run_id)
        except InvalidRun as exc:
            return _invalid(exc.path)
        except ReportTooLarge:
            return JSONResponse(status_code=413, content=dict(_TOO_LARGE))
        stored, stored_id, at = await bounded(
            store.put_eval_run(run_id, prepared.digest, prepared.meta, prepared.report, KEEP))
        log.info("eval_run_recorded" if stored else "eval_run_known", run_id=stored_id,
                 bytes=prepared.meta["bytes"])
        return JSONResponse(status_code=status.HTTP_201_CREATED if stored else status.HTTP_200_OK,
                            content={"id": stored_id, "recorded_at": iso_ms(at)})

    @router.get("/eval-runs")
    async def runs(request: Request) -> Any:
        parsed = parse_list_query(request.query_params)
        if isinstance(parsed, JSONResponse):
            return parsed
        limit, task_set, mode = parsed
        rows = await bounded(store.eval_runs(KEEP))
        views = [summary_view(meta, at) for meta, at in rows]
        views = [v for v in views
                 if (task_set is None or v["labels"].get("task_set") == task_set)
                 and (mode is None or v["labels"].get("mode") == mode)]
        return {"runs": views[:limit]}

    @router.get("/eval-runs/{run_id}")
    async def run(run_id: str) -> Any:
        found = await bounded(store.eval_run(run_id)) if is_run_id(run_id) else None
        if found is None:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=dict(_NOT_FOUND))
        meta, report, at = found
        return {**summary_view(meta, at), "report": json.loads(report)}

    @router.delete("/eval-runs/{run_id}")
    async def delete(run_id: str) -> Any:
        removed = await bounded(store.delete_eval_run(run_id)) if is_run_id(run_id) else False
        if not removed:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=dict(_NOT_FOUND))
        log.info("eval_run_deleted", run_id=run_id)
        return Response(status_code=status.HTTP_204_NO_CONTENT)


__all__ = ["parse_list_query", "register_eval_run_routes"]
