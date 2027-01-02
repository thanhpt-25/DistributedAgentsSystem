"""Agents and fleet endpoints for Console v2 Phase B (docs/plans/admin-console-v2.md, stories AG-1, AG-2, AG-4, AG-6).

- ``GET /v1/agents/{agent_id}``              200 agent detail | 404 (read; hidden like the list for a tenant other
  than the default one, Phase 5 Req 2.6)
- ``GET /v1/admin/agents/{agent_id}/jobs``   200 ``{agent_id, jobs, stats}`` (operator); ``?limit=`` 1-200
- ``GET /v1/admin/capabilities``             200 ``{capabilities: [...]}`` (operator)
- ``GET /v1/admin/metrics?name=[&range=]``   200 ``{name, series}``, with ``range`` (``7d``/``30d``) ``{name, range,
  series}`` of daily points (das-quality Req 2) | 400 | 503 ``metrics_unavailable`` (operator)

The Job index of an agent (``das:agentjobs:{id}``) is written by ``apply_transition`` when a Job_Result is stored;
the statistics here are computed from it, so they cover at most the newest 500 results of the agent. Prometheus is
only asked the named queries of :data:`NAMED_QUERIES`: the browser never sends PromQL.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Final

import httpx
from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from das.models.agent import AgentRecord
from das.clock import Clock, SystemClock
from das.observability import get_logger
from das.registry import AgentRegistry
from das.state.store import StateStore
from das.tenancy.scopes import DEFAULT_TENANT, Principal

log = get_logger(__name__)

Bounded = Callable[..., Awaitable[Any]]
AgentView = Callable[..., dict[str, Any]]

DEFAULT_JOBS: Final = 50
MAX_JOBS: Final = 200
#: Entries read to compute the statistics; equal to the index's cap (``AGENT_JOBS_MAX_LEN`` in ``_common.lua``).
STATS_SCAN: Final = 500
WINDOWS: Final = {"1h": 3_600_000, "24h": 86_400_000}
#: Queue name prefix of a capability's Job queue (``das.jobs.<cap>``), as ``das_queue_depth`` labels it.
QUEUE_PREFIX: Final = "das.jobs."
PROMETHEUS_TIMEOUT: Final = 3.0
#: The ``range`` values of ``GET /v1/admin/metrics``, in seconds; a range query has one point per day (das-quality
#: Req 2.1, 2.3).
RANGES: Final[Mapping[str, int]] = {"7d": 7 * 86_400, "30d": 30 * 86_400}
RANGE_STEP: Final = 86_400

#: The only Prometheus queries the console may run, by name (plan section 5.3: no free PromQL from the browser).
NAMED_QUERIES: Final[Mapping[str, str]] = {
    "queue_depth": "max by (queue) (das_queue_depth)",
    "capability_jobs_per_minute": "sum by (capability) (rate(das_job_execution_seconds_count[5m])) * 60",
    "capability_p95_seconds": (
        "histogram_quantile(0.95, sum by (le, capability) (rate(das_job_execution_seconds_bucket[1h])))"
    ),
    "capability_error_ratio": (
        'sum by (capability) (rate(das_job_execution_seconds_count{status!="Succeeded"}[1h]))'
        " / sum by (capability) (rate(das_job_execution_seconds_count[1h]))"
    ),
    # Console v2 Phase F, Reviewer stats (das-quality Req 2.4): each value counts the day before it.
    "review_verdicts": "sum by (capability, verdict) (increase(das_review_verdicts_total[1d]))",
    "review_rework_ratio": (
        'sum by (capability) (increase(das_review_verdicts_total{verdict="rework"}[1d]))'
        " / sum by (capability) (increase(das_review_verdicts_total[1d]))"
    ),
    "review_fail_ratio": (
        'sum by (capability) (increase(das_review_verdicts_total{verdict="fail"}[1d]))'
        " / sum by (capability) (increase(das_review_verdicts_total[1d]))"
    ),
    "job_truncations": "sum by (capability) (increase(das_job_truncated_total[1d]))",
    "llm_fallbacks": "sum by (model) (increase(das_llm_fallbacks_total[1d]))",
    "llm_retries": "sum by (model) (increase(das_llm_retries_total[1d]))",
}

_LIMIT_RE: Final = re.compile(r"[1-9][0-9]{0,2}")
_NOT_FOUND: Final = {"error": "not_found"}
_UNAVAILABLE: Final = {"error": "metrics_unavailable"}


# --------------------------------------------------------------------------- pure helpers


def parse_jobs(raw: Iterable[str]) -> list[dict[str, Any]]:
    """Decode index entries, skipping any that are not JSON objects (one bad entry must not hide the rest)."""
    jobs = []
    for text in raw:
        try:
            entry = json.loads(text)
        except ValueError:
            continue
        if isinstance(entry, dict):
            jobs.append(entry)
    return jobs


def _p95(values: Sequence[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]


def job_stats(jobs: Sequence[Mapping[str, Any]], now_ms: int) -> dict[str, dict[str, Any]]:
    """Per window (``1h``, ``24h``): Job results, failures (any status but ``Succeeded``), error rate, p95 duration."""
    stats = {}
    for name, span in WINDOWS.items():
        recent = [j for j in jobs if isinstance(j.get("at"), int | float) and now_ms - j["at"] <= span]
        failed = sum(1 for j in recent if j.get("status") != "Succeeded")
        durations = [float(j["duration_ms"]) for j in recent if isinstance(j.get("duration_ms"), int | float)]
        stats[name] = {
            "jobs": len(recent),
            "failed": failed,
            "error_rate": failed / len(recent) if recent else None,
            "p95_ms": _p95(durations),
        }
    return stats


def job_view(entry: Mapping[str, Any]) -> dict[str, Any]:
    """One index entry as the API shows it: ``at`` as epoch ms becomes ISO 8601; unknown fields are dropped."""
    keep = ("request_id", "tenant", "job_id", "attempt", "status", "duration_ms", "total_tokens", "capabilities",
            "error")
    view = {k: entry.get(k) for k in keep}
    at = entry.get("at")
    view["at"] = iso_ms(int(at)) if isinstance(at, int | float) else None
    return view


def iso_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def capability_catalog(
    agents: Sequence[AgentRecord],
    depths: Mapping[str, float] | None,
    paused: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """One entry per Capability a Worker advertises (AG-4): its card, workers by status, load, queue depth.

    ``depths`` maps a capability to its queue depth (from Prometheus); ``None`` means unknown, and every entry then
    has ``queue_depth: null``. ``in_flight`` and ``concurrency`` add up the Available workers advertising the
    capability, so a worker with several capabilities counts in each. ``paused`` holds the mark of each paused
    Capability (das-fleet-control Req 3.7); one that no Worker advertises is listed too, so it can be resumed.
    """
    paused = paused or {}
    by_cap: dict[str, dict[str, Any]] = {}

    def entry_of(cap: str) -> dict[str, Any]:
        return by_cap.setdefault(cap, {
            "capability": cap, "description": None, "workers": {"Available": 0, "Draining": 0, "Unavailable": 0},
            "in_flight": 0, "concurrency": 0, "paused": paused.get(cap),
        })

    for cap in paused:
        entry_of(cap)
    for agent in agents:
        if agent.role != "worker":
            continue
        for cap in agent.capabilities:
            entry = entry_of(cap)
            entry["workers"][agent.status] = entry["workers"].get(agent.status, 0) + 1
            if entry["description"] is None and agent.capability_descriptions.get(cap):
                entry["description"] = agent.capability_descriptions[cap]
            if agent.status == "Available":
                entry["in_flight"] += agent.in_flight
                entry["concurrency"] += agent.concurrency_limit or 0
    for cap, entry in by_cap.items():
        entry["queue_depth"] = None if depths is None else depths.get(cap, 0)
    return [by_cap[c] for c in sorted(by_cap)]


def series_view(payload: Any) -> list[dict[str, Any]]:
    """An instant-vector reply of the Prometheus HTTP API as ``[{labels, value}]``; anything else is ``[]``."""
    if not isinstance(payload, dict) or payload.get("status") != "success":
        return []
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("resultType") != "vector":
        return []
    series = []
    for item in data.get("result") or []:
        try:
            value = float(item["value"][1])
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        labels = item.get("metric") if isinstance(item.get("metric"), dict) else {}
        series.append({"labels": {str(k): str(v) for k, v in labels.items() if k != "__name__"},
                       "value": None if math.isnan(value) or math.isinf(value) else value})
    return series


def _number(raw: Any) -> float | None:
    """A sample value of the Prometheus HTTP API; ``NaN`` and infinities are ``None`` (das-quality Req 2.6)."""
    value = float(raw)
    return None if math.isnan(value) or math.isinf(value) else value


def matrix_view(payload: Any) -> list[dict[str, Any]]:
    """A range-query reply (``matrix``) as ``[{labels, values: [[iso, value]...]}]``; anything else is ``[]``.

    A point whose value cannot be read is left out, not the series (das-quality Req 2.1, 2.6).
    """
    if not isinstance(payload, dict) or payload.get("status") != "success":
        return []
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("resultType") != "matrix":
        return []
    series = []
    for item in data.get("result") or []:
        if not isinstance(item, dict) or not isinstance(item.get("values"), list):
            continue
        values = []
        for point in item["values"]:
            try:
                values.append([iso_ms(int(float(point[0]) * 1000)), _number(point[1])])
            except (IndexError, TypeError, ValueError, OverflowError):
                continue
        metric = item.get("metric")
        labels: dict[str, Any] = metric if isinstance(metric, dict) else {}
        series.append({"labels": {str(k): str(v) for k, v in labels.items() if k != "__name__"}, "values": values})
    return series


def queue_depths(series: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """``queue_depth`` series keyed by capability (``das.jobs.<cap>``); other queues are left out."""
    depths = {}
    for s in series:
        queue = s["labels"].get("queue", "")
        if queue.startswith(QUEUE_PREFIX) and s["value"] is not None:
            depths[queue[len(QUEUE_PREFIX):]] = s["value"]
    return depths


# --------------------------------------------------------------------------- Prometheus


class Prometheus:
    """Runs a named query against ``url`` (the Prometheus HTTP API); ``None`` url: every query is unavailable."""

    def __init__(
        self, url: str | None, *, transport: httpx.AsyncBaseTransport | None = None, clock: Clock | None = None
    ) -> None:
        self.url = url.rstrip("/") if url else None
        self._transport = transport
        self._clock = clock or SystemClock()

    async def query(self, name: str) -> list[dict[str, Any]] | None:
        """The series of the named query, or ``None`` when Prometheus is not configured or did not answer."""
        reply = await self._get(name, "query", {"query": NAMED_QUERIES[name]})
        return None if reply is None else series_view(reply)

    async def query_range(self, name: str, seconds: int) -> list[dict[str, Any]] | None:
        """The named query over the last ``seconds``, one point per day (das-quality Req 2.1); ``None`` as above."""
        end = int(self._clock.now())
        params = {"query": NAMED_QUERIES[name], "start": str(end - seconds), "end": str(end), "step": str(RANGE_STEP)}
        reply = await self._get(name, "query_range", params)
        return None if reply is None else matrix_view(reply)

    async def _get(self, name: str, endpoint: str, params: Mapping[str, str]) -> Any:
        if self.url is None:
            return None
        try:
            async with httpx.AsyncClient(timeout=PROMETHEUS_TIMEOUT, transport=self._transport) as client:
                reply = await client.get(f"{self.url}/api/v1/{endpoint}", params=dict(params))
            if reply.status_code != 200:
                log.warning("prometheus query failed", query=name, status=reply.status_code)
                return None
            return reply.json()
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("prometheus query failed", query=name, error=type(exc).__name__)
            return None


# --------------------------------------------------------------------------- routes


def register_agent_detail_route(
    router: APIRouter, *, registry: AgentRegistry, bounded: Bounded, view: AgentView
) -> None:
    """``GET /v1/agents/{agent_id}`` on the ``/v1`` router (AG-2, AG-6)."""

    @router.get("/agents/{agent_id}")
    async def agent_detail(request: Request, agent_id: str) -> Any:
        principal: Principal = request.state.principal
        # A tenant that cannot see agent ids cannot address one either: same answer as a missing agent (Req 2.6).
        if not principal.operator and principal.tenant != DEFAULT_TENANT:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=dict(_NOT_FOUND))
        snap = await bounded(registry.snapshot())
        record = snap.get(agent_id)
        if record is None:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=dict(_NOT_FOUND))
        body = view(record)
        body["capability_descriptions"] = dict(sorted(record.capability_descriptions.items()))
        return body


def register_fleet_admin_routes(
    router: APIRouter,
    *,
    store: StateStore,
    registry: AgentRegistry,
    bounded: Bounded,
    prometheus: Prometheus,
) -> None:
    """The operator routes of Phase B on the ``/v1/admin`` router."""

    @router.get("/agents/{agent_id}/jobs")
    async def agent_jobs(request: Request, agent_id: str) -> Any:
        raw_limit = request.query_params.get("limit")
        if raw_limit is not None and (_LIMIT_RE.fullmatch(raw_limit) is None or int(raw_limit) > MAX_JOBS):
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST,
                                content={"error": "invalid_query", "parameter": "limit"})
        limit = int(raw_limit) if raw_limit is not None else DEFAULT_JOBS
        entries = parse_jobs(await bounded(store.agent_jobs(agent_id, STATS_SCAN)))
        now_ms = await bounded(store.server_time_ms())
        return {
            "agent_id": agent_id,
            "jobs": [job_view(e) for e in entries[:limit]],
            "stats": job_stats(entries, now_ms),
            "indexed": len(entries),
        }

    @router.get("/capabilities")
    async def capabilities() -> Any:
        snap = await bounded(registry.snapshot())
        series = await prometheus.query("queue_depth")
        paused = await bounded(store.fleet_paused())
        depths = None if series is None else queue_depths(series)
        return {"capabilities": capability_catalog(snap.agents, depths, paused)}

    @router.get("/metrics")
    async def metrics(request: Request) -> Any:
        name = request.query_params.get("name", "")
        if name not in NAMED_QUERIES:
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST,
                                content={"error": "invalid_query", "parameter": "name"})
        span = request.query_params.get("range")
        if span is not None and span not in RANGES:
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST,
                                content={"error": "invalid_query", "parameter": "range"})
        if span is None:
            series = await prometheus.query(name)
        else:
            series = await prometheus.query_range(name, RANGES[span])
        if series is None:
            return JSONResponse(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content=dict(_UNAVAILABLE))
        return {"name": name, "series": series} if span is None else {"name": name, "range": span, "series": series}


__all__ = [
    "NAMED_QUERIES",
    "RANGES",
    "Prometheus",
    "capability_catalog",
    "iso_ms",
    "job_stats",
    "job_view",
    "matrix_view",
    "parse_jobs",
    "queue_depths",
    "register_agent_detail_route",
    "register_fleet_admin_routes",
    "series_view",
]
