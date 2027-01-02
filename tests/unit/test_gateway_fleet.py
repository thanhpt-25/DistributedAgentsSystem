"""Console v2 Phase B: agents and fleet endpoints, the Global_Event_Stream and the Live feed
(docs/plans/admin-console-v2.md, stories AG-1, AG-2, AG-4, AG-6, CM-5).

The Live feed never ends on its own and httpx's ASGI transport waits for a whole body, so its loop is driven through
``live_frames`` with a scripted source; the HTTP tests replace the loop with one that stops after the backlog."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

import httpx
import pytest

from das.clock import FakeClock
from das.config.schema import EventsConfig, GatewayConfig, TenantConfig
from das.gateway import live
from das.gateway.app import create_app
from das.gateway.events import KEEPALIVE_FRAME
from das.gateway.fleet import (
    NAMED_QUERIES,
    Prometheus,
    RANGES,
    capability_catalog,
    job_stats,
    matrix_view,
    parse_jobs,
    queue_depths,
    series_view,
)
from das.gateway.live import InvalidQuery, live_frame, live_frames, parse_live_query
from das.models import JobState
from das.models.agent import AgentRecord
from das.models.results import JobResultPayload
from das.models.usage import TokenUsage
from das.ops.keys import key_fingerprint
from das.registry import AgentRegistry
from das.registry.registry import AgentInfo
from das.state import StateStore, keys
from das.state.store import TransitionBatch
from das.tenancy.scopes import Principal, Scope
from tests.unit.test_state_phase4_events import running

OP, DEFAULT = "root-key-0000000001", "default-key-00000001"
A_ADMIN, A_READ = "team-a-admin-000001", "team-a-read-0000001"


def fp(key: str) -> str:
    return key_fingerprint(key.encode())


def h(key: str) -> dict[str, str]:
    return {"X-API-Key": key}


TENANTS = [
    TenantConfig.model_validate({
        "id": "team-a",
        "keys": [{"fingerprint": fp(A_ADMIN), "scopes": ["submit", "read", "admin"]},
                 {"fingerprint": fp(A_READ), "scopes": ["read"]}],
    }),
]


def prometheus_answering(series_by_query: Mapping[str, list[dict[str, Any]]]) -> Prometheus:
    def handler(request: httpx.Request) -> httpx.Response:
        query = request.url.params["query"]
        result = series_by_query.get(query)
        if result is None:
            return httpx.Response(500)
        return httpx.Response(200, json={"status": "success", "data": {"resultType": "vector", "result": result}})

    return Prometheus("http://prom:9090", transport=httpx.MockTransport(handler))


async def build(store: StateStore, redis: Any, prometheus: Prometheus | None = None) -> httpx.AsyncClient:
    app = create_app(
        store, AgentRegistry(redis), None, [DEFAULT, A_ADMIN, A_READ], 1000,
        admin_api_keys=[OP], tenants=TENANTS, events=EventsConfig(keepalive=0.05), prometheus=prometheus,
    )
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def register_fleet(redis: Any) -> AgentRegistry:
    registry = AgentRegistry(redis)
    await registry.register(AgentInfo(
        agent_id="w1", role="worker", host="node-1", capabilities=frozenset({"research", "writing"}),
        concurrency_limit=4, capability_descriptions={"research": "Find sources", "writing": "Write prose"},
    ))
    await registry.register(AgentInfo(agent_id="w2", role="worker", host="node-2",
                                      capabilities=frozenset({"research"}), concurrency_limit=2))
    await registry.register(AgentInfo(agent_id="m1", role="manager", host="node-3"))
    return registry


async def stream_entries(store: StateStore, key: str) -> list[dict[str, str]]:
    return [f for _, f in await store.client.xrange(key)]


# --------------------------------------------------------------------------- Global_Event_Stream (Lua)


async def test_every_event_is_also_on_the_global_stream_and_its_tenant_twin(state_store, fake_redis_time):
    rid, lease = await running(state_store)
    snap = await state_store.load_snapshot(rid)
    jobs = {"a": snap.jobs["a"].model_copy(update={"state": JobState.DISPATCHED, "attempt": 1})}
    assert (await state_store.apply_transition(lease, TransitionBatch(jobs=jobs))).ok

    own = await stream_entries(state_store, keys.events(rid))
    glob = await stream_entries(state_store, keys.events_global())
    twin = await stream_entries(state_store, keys.tenant_events("default"))
    assert [(e["type"], e["data"]) for e in glob] == [(e["type"], e["data"]) for e in own]
    assert twin == glob
    assert {e["request_id"] for e in glob} == {rid} and {e["tenant"] for e in glob} == {"default"}
    # The Request's own stream keeps its Phase 4 shape: type and data only.
    assert all(set(e) == {"type", "data"} for e in own)
    transition = [e for e in glob if e["type"] == "job.transition" and json.loads(e["data"])["job_id"] == "a"][-1]
    assert transition["capabilities"] == "research"
    assert "capabilities" not in glob[0]  # request.created has none


async def test_another_tenants_events_stay_off_this_tenants_twin(state_store, fake_redis, fake_redis_time):
    async with await build(state_store, fake_redis) as c:
        r = await c.post("/v1/requests", json={"prompt": "hello"}, headers=h(A_ADMIN))
        assert r.status_code == 202, r.text
    assert [e["tenant"] for e in await stream_entries(state_store, keys.tenant_events("team-a"))] == ["team-a"]
    assert await stream_entries(state_store, keys.tenant_events("default")) == []
    assert len(await stream_entries(state_store, keys.events_global())) == 1


# --------------------------------------------------------------------------- agent Job index (Lua)


def result(rid: str, job_id: str, attempt: int, worker: str, status: str = "Succeeded",
           ms: int = 1200) -> JobResultPayload:
    return JobResultPayload(
        request_id=rid, job_id=job_id, attempt=attempt, worker_id=worker, status=status, content="BODY-SECRET",
        error=None if status == "Succeeded" else "boom", usage=TokenUsage(input_tokens=3, output_tokens=4,
                                                                          total_tokens=7), duration_ms=ms,
    )


async def test_a_stored_result_is_indexed_under_its_worker_once(state_store, fake_redis_time):
    rid, lease = await running(state_store)
    batch = TransitionBatch(results=[result(rid, "a", 1, "w1"), result(rid, "b", 1, "w1", "Failed", 50)])
    assert (await state_store.apply_transition(lease, batch)).ok
    assert (await state_store.apply_transition(lease, batch)).ok  # a duplicate result is not indexed again
    entries = parse_jobs(await state_store.agent_jobs("w1", 10))
    assert len(entries) == 2
    by_job = {e["job_id"]: e for e in entries}
    assert by_job["a"]["capabilities"] == ["research"] and by_job["a"]["status"] == "Succeeded"
    assert by_job["a"]["request_id"] == rid and by_job["a"]["tenant"] == "default"
    assert by_job["a"]["total_tokens"] == 7 and by_job["a"]["duration_ms"] == 1200
    assert by_job["b"]["error"] == "boom"
    assert "BODY-SECRET" not in json.dumps(entries)
    assert await state_store.client.ttl(keys.agent_jobs("w1")) > 0


# --------------------------------------------------------------------------- pure helpers


def test_job_stats_count_failures_and_p95_per_window():
    now = 100 * 3_600_000
    jobs = [{"at": now - 1000 * i, "status": "Succeeded", "duration_ms": i} for i in range(1, 21)]
    jobs.append({"at": now - 2 * 3_600_000, "status": "Failed", "duration_ms": 999})
    stats = job_stats(jobs, now)
    assert stats["1h"] == {"jobs": 20, "failed": 0, "error_rate": 0.0, "p95_ms": 19.0}
    assert stats["24h"]["jobs"] == 21 and stats["24h"]["failed"] == 1 and stats["24h"]["p95_ms"] == 20.0
    assert job_stats([], now)["1h"] == {"jobs": 0, "failed": 0, "error_rate": None, "p95_ms": None}


def test_parse_jobs_skips_bad_entries():
    assert parse_jobs(['{"job_id":"a"}', "not json", "[1]"]) == [{"job_id": "a"}]


def agent(aid: str, caps: set[str], status: str = "Available", in_flight: int = 0, limit: int | None = 2,
          role: str = "worker") -> AgentRecord:
    return AgentRecord(agent_id=aid, role=role, host="h", capabilities=frozenset(caps), status=status,
                       last_heartbeat=0.0, in_flight=in_flight, concurrency_limit=limit)


def test_capability_catalog_counts_workers_by_status_and_load_of_available_ones():
    agents = [agent("w1", {"a", "b"}, in_flight=1), agent("w2", {"a"}, "Draining", 2),
              agent("m1", {"a"}, role="manager")]
    cat = capability_catalog(agents, {"a": 5})
    assert [c["capability"] for c in cat] == ["a", "b"]
    a = cat[0]
    assert a["workers"] == {"Available": 1, "Draining": 1, "Unavailable": 0}
    assert (a["in_flight"], a["concurrency"], a["queue_depth"]) == (1, 2, 5)
    assert cat[1]["queue_depth"] == 0
    assert all(c["queue_depth"] is None for c in capability_catalog(agents, None))


def test_series_view_and_queue_depths():
    payload = {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"__name__": "x", "queue": "das.jobs.research"}, "value": [0, "3"]},
        {"metric": {"queue": "das.other"}, "value": [0, "9"]},
        {"metric": {"queue": "das.jobs.nan"}, "value": [0, "NaN"]},
        {"metric": {}, "value": "bad"},
    ]}}
    series = series_view(payload)
    assert series[0] == {"labels": {"queue": "das.jobs.research"}, "value": 3.0}
    assert queue_depths(series) == {"research": 3.0}
    assert series_view({"status": "error"}) == [] and series_view(None) == []


def test_prometheus_url_must_be_http():
    assert GatewayConfig(prometheus_url="http://prometheus:9090").prometheus_url == "http://prometheus:9090"
    with pytest.raises(ValueError):
        GatewayConfig(prometheus_url="ftp://x")


# --------------------------------------------------------------------------- agents and fleet routes


async def test_agents_list_carries_the_concurrency_limit(state_store, fake_redis, fake_redis_time):
    await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        rows = {a["agent_id"]: a for a in (await c.get("/v1/agents", headers=h(OP))).json()}
    assert rows["w1"]["concurrency_limit"] == 4 and rows["m1"]["concurrency_limit"] is None


async def test_agent_detail_for_the_default_tenant_and_operator_but_not_other_tenants(
    state_store, fake_redis, fake_redis_time
):
    await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        for key in (OP, DEFAULT):
            r = await c.get("/v1/agents/w1", headers=h(key))
            assert r.status_code == 200
            body = r.json()
            assert body["agent_id"] == "w1" and body["host"] == "node-1" and body["concurrency_limit"] == 4
            assert body["capability_descriptions"] == {"research": "Find sources", "writing": "Write prose"}
        assert (await c.get("/v1/agents/w1", headers=h(A_READ))).json() == {"error": "not_found"}
        assert (await c.get("/v1/agents/nope", headers=h(OP))).status_code == 404
        assert (await c.get("/v1/agents/w1")).status_code == 401


async def test_agent_jobs_with_stats_for_operators_only(state_store, fake_redis, fake_redis_time):
    rid, lease = await running(state_store)
    batch = TransitionBatch(results=[result(rid, "a", 1, "w1"), result(rid, "b", 1, "w1", "Failed")])
    assert (await state_store.apply_transition(lease, batch)).ok
    async with await build(state_store, fake_redis) as c:
        r = await c.get("/v1/admin/agents/w1/jobs", headers=h(OP))
        assert r.status_code == 200
        body = r.json()
        assert body["agent_id"] == "w1" and body["indexed"] == 2
        assert {j["job_id"] for j in body["jobs"]} == {"a", "b"}
        assert body["jobs"][0]["at"].endswith("Z")
        assert body["stats"]["1h"]["jobs"] == 2 and body["stats"]["1h"]["failed"] == 1
        assert len((await c.get("/v1/admin/agents/w1/jobs?limit=1", headers=h(OP))).json()["jobs"]) == 1
        for bad in ("0", "201", "x"):
            r = await c.get(f"/v1/admin/agents/w1/jobs?limit={bad}", headers=h(OP))
            assert r.json() == {"error": "invalid_query", "parameter": "limit"}
        assert (await c.get("/v1/admin/agents/none/jobs", headers=h(OP))).json()["jobs"] == []
        assert (await c.get("/v1/admin/agents/w1/jobs", headers=h(A_ADMIN))).status_code == 403


async def test_capabilities_with_and_without_prometheus(state_store, fake_redis, fake_redis_time):
    await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        caps = (await c.get("/v1/admin/capabilities", headers=h(OP))).json()["capabilities"]
        assert [x["capability"] for x in caps] == ["research", "writing"]
        assert caps[0]["workers"]["Available"] == 2 and caps[0]["concurrency"] == 6
        assert caps[0]["description"] == "Find sources" and caps[0]["queue_depth"] is None
        assert (await c.get("/v1/admin/capabilities", headers=h(A_ADMIN))).status_code == 403
    prom = prometheus_answering({NAMED_QUERIES["queue_depth"]: [
        {"metric": {"queue": "das.jobs.research"}, "value": [0, "7"]}]})
    async with await build(state_store, fake_redis, prom) as c:
        caps = (await c.get("/v1/admin/capabilities", headers=h(OP))).json()["capabilities"]
        assert [x["queue_depth"] for x in caps] == [7.0, 0]


async def test_metrics_runs_only_named_queries(state_store, fake_redis, fake_redis_time):
    async with await build(state_store, fake_redis) as c:
        assert (await c.get("/v1/admin/metrics?name=queue_depth", headers=h(OP))).json() == {
            "error": "metrics_unavailable"}
    prom = prometheus_answering({NAMED_QUERIES["capability_p95_seconds"]: [
        {"metric": {"capability": "research"}, "value": [0, "1.5"]}]})
    async with await build(state_store, fake_redis, prom) as c:
        r = await c.get("/v1/admin/metrics?name=capability_p95_seconds", headers=h(OP))
        assert r.json() == {"name": "capability_p95_seconds",
                            "series": [{"labels": {"capability": "research"}, "value": 1.5}]}
        for bad in ("up", "", "sum(up)"):
            r = await c.get("/v1/admin/metrics", params={"name": bad}, headers=h(OP))
            assert r.status_code == 400 and r.json()["parameter"] == "name"
        # Prometheus failing is a 503, not a 500.
        assert (await c.get("/v1/admin/metrics?name=queue_depth", headers=h(OP))).status_code == 503


# --------------------------------------------------------------------------- range queries (das-quality Req 2)


def test_matrix_view_reads_daily_points_and_nulls_bad_values():
    payload = {"status": "success", "data": {"resultType": "matrix", "result": [
        {"metric": {"__name__": "x", "capability": "research"},
         "values": [[1_767_225_600, "0.25"], [1_767_312_000, "NaN"], [1_767_398_400, "+Inf"], ["bad"]]},
        {"metric": {"capability": "writing"}, "values": "bad"},
    ]}}
    assert matrix_view(payload) == [{"labels": {"capability": "research"}, "values": [
        ["2026-01-01T00:00:00.000Z", 0.25], ["2026-01-02T00:00:00.000Z", None], ["2026-01-03T00:00:00.000Z", None],
    ]}]
    vector = {"status": "success", "data": {"resultType": "vector", "result": []}}
    assert matrix_view(vector) == [] and matrix_view({"status": "error"}) == [] and matrix_view(None) == []


def test_the_new_named_queries_exist_and_count_per_day():
    new = {"review_verdicts", "review_rework_ratio", "review_fail_ratio", "job_truncations", "llm_fallbacks",
           "llm_retries"}
    assert new <= set(NAMED_QUERIES)
    assert all("[1d]" in NAMED_QUERIES[n] for n in new)
    assert "capability" in NAMED_QUERIES["review_verdicts"] and "verdict" in NAMED_QUERIES["review_verdicts"]
    assert set(RANGES) == {"7d", "30d"}


def prometheus_recording(seen: list[httpx.Request], clock: FakeClock) -> Prometheus:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path.endswith("/query_range"):
            data = {"resultType": "matrix", "result": [{"metric": {"model": "m"}, "values": [[1_767_225_600, "2"]]}]}
        else:
            data = {"resultType": "vector", "result": [{"metric": {"model": "m"}, "value": [0, "2"]}]}
        return httpx.Response(200, json={"status": "success", "data": data})

    return Prometheus("http://prom:9090", transport=httpx.MockTransport(handler), clock=clock)


async def test_query_range_asks_for_one_point_per_day_up_to_now():
    seen: list[httpx.Request] = []
    clock = FakeClock(start=1_767_398_400.5)
    series = await prometheus_recording(seen, clock).query_range("llm_retries", RANGES["7d"])
    assert series == [{"labels": {"model": "m"}, "values": [["2026-01-01T00:00:00.000Z", 2.0]]}]
    (req,) = seen
    assert req.url.path == "/api/v1/query_range"
    assert dict(req.url.params) == {"query": NAMED_QUERIES["llm_retries"], "start": str(1_767_398_400 - 7 * 86_400),
                                    "end": "1767398400", "step": "86400"}


async def test_metrics_with_a_range(state_store, fake_redis, fake_redis_time):
    seen: list[httpx.Request] = []
    prom = prometheus_recording(seen, FakeClock(start=1_767_398_400))
    async with await build(state_store, fake_redis, prom) as c:
        for name in sorted(NAMED_QUERIES):  # Req 2.4: every named query works with and without a range
            for span in ("7d", "30d"):
                r = await c.get("/v1/admin/metrics", params={"name": name, "range": span}, headers=h(OP))
                assert r.status_code == 200 and r.json()["range"] == span and r.json()["name"] == name
            r = await c.get("/v1/admin/metrics", params={"name": name}, headers=h(OP))
            assert r.status_code == 200 and "range" not in r.json()  # Req 2.2: unchanged without a range
        for bad in ("1d", "7D", "", "30d "):
            r = await c.get("/v1/admin/metrics", params={"name": "llm_retries", "range": bad}, headers=h(OP))
            assert r.status_code == 400 and r.json() == {"error": "invalid_query", "parameter": "range"}
        # Operator-only, as before (Req 2.8).
        r = await c.get("/v1/admin/metrics", params={"name": "llm_retries", "range": "7d"}, headers=h(A_ADMIN))
        assert r.status_code == 403
    async with await build(state_store, fake_redis) as c:  # Req 2.7: no Prometheus configured
        r = await c.get("/v1/admin/metrics", params={"name": "review_verdicts", "range": "30d"}, headers=h(OP))
        assert r.status_code == 503 and r.json() == {"error": "metrics_unavailable"}


# --------------------------------------------------------------------------- Live feed: pure parts


def principal(tenant: str = "default", operator: bool = False) -> Principal:
    return Principal(tenant=tenant, scopes=frozenset({Scope.ADMIN, Scope.READ}), operator=operator, fingerprint="f")


def test_parse_live_query_picks_the_stream_by_role():
    assert parse_live_query({}, principal(operator=True)) == (keys.events_global(), live.DEFAULT_BACKLOG)
    assert parse_live_query({"tenant": "team-a"}, principal(operator=True))[0] == keys.tenant_events("team-a")
    assert parse_live_query({"backlog": "0"}, principal("team-a")) == (keys.tenant_events("team-a"), 0)
    for params, p in (({"tenant": "team-b"}, principal("team-a")), ({"tenant": "Bad Id"}, principal(operator=True)),
                      ({"backlog": "501"}, principal()), ({"backlog": "-1"}, principal()),
                      ({"backlog": "01"}, principal())):
        with pytest.raises(InvalidQuery):
            parse_live_query(params, p)


def test_live_frame_carries_request_tenant_and_capabilities():
    frame = live_frame("5-1", {"type": "job.transition", "data": '{"job_id":"a"}', "request_id": "r",
                               "tenant": "t", "capabilities": "x,y"})
    assert frame is not None
    lines = frame.strip().split("\n")
    assert lines[:2] == ["event: job.transition", "id: 5-1"]
    assert json.loads(lines[2][len("data: "):]) == {
        "event_id": "5-1", "request_id": "r", "tenant": "t", "type": "job.transition", "capabilities": ["x", "y"],
        "data": {"job_id": "a"}}
    assert live_frame("1-0", {"type": "Bad Type", "data": "{}"}) is None
    assert live_frame("1-0", {"type": "x", "data": "[1]"}) is None


class ScriptedSource:
    def __init__(self, clock: FakeClock, batches: Sequence[Sequence[tuple[str, Mapping[str, str]]]]) -> None:
        self.clock = clock
        self.batches = list(batches)
        self.reads: list[str] = []
        self.renewals = 0

    async def read(self, after: str, block_ms: int) -> Sequence[tuple[str, Mapping[str, str]]]:
        self.reads.append(after)
        if self.batches:
            return self.batches.pop(0)
        await self.clock.sleep(block_ms / 1000)
        return []

    async def renew(self) -> None:
        self.renewals += 1


async def take(gen: AsyncIterator[str], n: int) -> list[str]:
    out = []
    async for frame in gen:
        out.append(frame)
        if len(out) == n:
            break
    return out


def entry(i: int) -> tuple[str, dict[str, str]]:
    return f"{i}-0", {"type": "request.created", "data": "{}", "request_id": f"r{i}", "tenant": "default"}


async def never() -> bool:
    return False


async def test_live_frames_send_the_backlog_then_follow_with_keepalives():
    clock = FakeClock()
    source = ScriptedSource(clock, [[entry(3)], []])
    frames = await take(live_frames(backlog=[entry(1), entry(2)], cursor="2-0", source=source, clock=clock,
                                    keepalive=15.0, renew_every=10.0, is_disconnected=never), 4)
    assert [f.split("\n")[1] for f in frames[:3]] == ["id: 1-0", "id: 2-0", "id: 3-0"]
    assert frames[3] == KEEPALIVE_FRAME
    assert source.reads[:2] == ["2-0", "3-0"] and source.renewals >= 1


async def test_live_frames_end_when_the_client_leaves():
    clock = FakeClock()

    async def gone() -> bool:
        return True

    frames = [f async for f in live_frames(backlog=[entry(1)], cursor="1-0", source=ScriptedSource(clock, []),
                                           clock=clock, keepalive=1.0, renew_every=1.0, is_disconnected=gone)]
    assert len(frames) == 1


# --------------------------------------------------------------------------- Live feed: HTTP


@pytest.fixture
def finite_feed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The Live feed loop, cut off after the backlog (a real feed never ends)."""

    async def backlog_only(*, backlog: Any, **_: Any) -> AsyncIterator[str]:
        for event_id, fields in backlog:
            frame = live_frame(event_id, fields)
            if frame is not None:
                yield frame

    monkeypatch.setattr(live, "live_frames", backlog_only)


def sse_data(text: str) -> list[dict[str, Any]]:
    return [json.loads(line[len("data: "):]) for line in text.split("\n") if line.startswith("data: ")]


async def test_live_feed_backlog_by_role(state_store, fake_redis, fake_redis_time, finite_feed):
    async with await build(state_store, fake_redis) as c:
        await c.post("/v1/requests", json={"prompt": "a"}, headers=h(A_ADMIN))
        await c.post("/v1/requests", json={"prompt": "d"}, headers=h(DEFAULT))
        r = await c.get("/v1/admin/events", headers=h(OP))
        assert r.status_code == 200 and r.headers["content-type"].startswith("text/event-stream")
        assert [d["tenant"] for d in sse_data(r.text)] == ["team-a", "default"]
        r = await c.get("/v1/admin/events?tenant=default", headers=h(OP))
        assert [d["tenant"] for d in sse_data(r.text)] == ["default"]
        r = await c.get("/v1/admin/events", headers=h(A_ADMIN))
        assert [d["tenant"] for d in sse_data(r.text)] == ["team-a"]
        assert (await c.get("/v1/admin/events?backlog=1", headers=h(OP))).text.count("data: ") == 1
        assert sse_data((await c.get("/v1/admin/events?backlog=0", headers=h(OP))).text) == []
        r = await c.get("/v1/admin/events?tenant=default", headers=h(A_ADMIN))
        assert r.status_code == 400 and r.json() == {"error": "invalid_query", "parameter": "tenant"}
        assert (await c.get("/v1/admin/events", headers=h(A_READ))).status_code == 403
        assert (await c.get("/v1/admin/events")).status_code == 401


async def test_live_feed_resumes_after_a_retained_last_event_id(state_store, fake_redis, fake_redis_time,
                                                                 finite_feed):
    async with await build(state_store, fake_redis) as c:
        await c.post("/v1/requests", json={"prompt": "d"}, headers=h(DEFAULT))
        [first] = [i for i, _ in await state_store.client.xrange(keys.events_global())]
        r = await c.get("/v1/admin/events", headers={**h(OP), "Last-Event-ID": first})
        assert sse_data(r.text) == []  # resumes after it: no backlog
        r = await c.get("/v1/admin/events", headers={**h(OP), "Last-Event-ID": "garbage"})
        assert len(sse_data(r.text)) == 1  # not a position: the backlog again


async def test_the_audit_middleware_passes_an_event_stream_through(state_store, fake_redis, fake_redis_time,
                                                                     finite_feed, capsys):
    async with await build(state_store, fake_redis) as c:
        await c.post("/v1/requests", json={"prompt": "d"}, headers=h(DEFAULT))
        r = await c.get("/v1/admin/events", headers=h(OP))
    assert r.status_code == 200 and len(sse_data(r.text)) == 1
