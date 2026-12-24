"""Console v2 Phase E1: concurrency, soft restart and paused Capabilities (.kiro/specs/das-fleet-control)."""

from __future__ import annotations

import asyncio
import json

import pytest

from das.clock import FakeClock
from das.gateway.fleet_control import InvalidRequest, parse_concurrency, parse_pause, parse_restart
from das.manager.machine import (
    REASON_NO_CAPABLE_WORKER,
    TIMER_CAPABILITY_WAIT,
    PlanCommitted,
    PublishDispatch,
    PublishFailed,
    StepContext,
    Tick,
    TimerFired,
)
from das.models import JobState
from das.registry import AgentRegistry
from das.registry.registry import PAUSED_KEY
from das.state import TimerKey, keys
from das.state.fleet_watch import FleetWatcher
from tests.fakes.llm_adapter import FakeAdapter
from tests.unit.test_gateway_fleet import A_ADMIN, OP, build, fp, h, register_fleet
from tests.unit.test_manager_machine import CFG, WORKERS, dispatches, make_plan, run, snap
from tests.unit.test_worker import Harness

# --------------------------------------------------------------------------- pause: the reducer (Req 3)


def ctx(now: float, *paused: str, agents=WORKERS) -> StepContext:
    return StepContext(now=now, config=CFG, agents=agents, paused=frozenset(paused))


def test_a_paused_job_waits_past_the_capability_wait_and_runs_after_resume() -> None:
    s, d = run(snap(make_plan(a=[])), PlanCommitted(), ctx(0.0, "research"))
    assert s.jobs["a"].state is JobState.READY and dispatches(d) == []
    writes = 0
    for t in range(1, 200):  # more than three capability waits
        s, d = run(s, Tick(), ctx(float(t), "research"))
        writes += not d.is_empty
        assert s.jobs["a"].state is JobState.READY and dispatches(d) == []
    assert writes == 3  # one write per capability_wait, not one per tick
    s, d = run(s, Tick(), ctx(200.0))
    assert [p.job_id for p in dispatches(d)] == ["a"] and s.timers == ()


def test_a_pause_elsewhere_changes_nothing_and_a_resume_without_a_worker_still_fails() -> None:
    _, d = run(snap(make_plan(a=[])), PlanCommitted(), ctx(0.0, "writing"))
    assert [p.job_id for p in dispatches(d)] == ["a"]
    s, _ = run(snap(make_plan(a=[])), PlanCommitted(), ctx(0.0, "research", agents=()))
    s, _ = run(s, Tick(), ctx(60.0, "research", agents=()))
    s, _ = run(s, Tick(), ctx(119.0, agents=()))
    assert s.jobs["a"].state is JobState.READY
    s, _ = run(s, Tick(), ctx(120.0, agents=()))
    assert s.jobs["a"].reason == REASON_NO_CAPABLE_WORKER


def test_a_publish_retry_of_a_paused_job_waits_too() -> None:
    s, d = run(snap(make_plan(a=[])), PlanCommitted(), ctx(0.0))
    s, _ = run(s, PublishFailed("a", 1), ctx(1.0))
    (timer,) = s.timers
    s, d = run(s, TimerFired(timer.kind, "a", 1), ctx(timer.due, "research"))
    assert not [e for e in d.effects if isinstance(e, PublishDispatch)]
    assert TimerKey(TIMER_CAPABILITY_WAIT, "a", 1) in s.timer_keys()


async def test_the_registry_snapshot_carries_the_paused_capabilities(state_store, fake_redis, fake_redis_time):
    assert PAUSED_KEY == keys.FLEET_PAUSED
    registry = await register_fleet(fake_redis)
    assert (await registry.snapshot()).paused == frozenset()
    await state_store.fleet_pause("research", {"at": "t", "fingerprint": "f", "note": None})
    snapshot = await registry.snapshot()
    assert snapshot.paused == {"research"} and len(snapshot.agents) == 3


# --------------------------------------------------------------------------- the watcher (Req 1, 2)


class Agent:
    def __init__(self, in_flight: int = 0) -> None:
        self.in_flight = in_flight
        self.draining = False
        self.limits: list[int | None] = []

    async def drain(self) -> None:
        self.draining = True

    async def set_concurrency(self, limit: int | None) -> None:
        self.limits.append(limit)


class ScriptedClock(FakeClock):
    """Runs ``on_sleep`` before each sleep, to change the agent while the watcher waits."""

    on_sleep = staticmethod(lambda: None)

    async def sleep(self, seconds: float) -> None:
        self.on_sleep()
        await super().sleep(seconds)


def watcher(store, agent, clock=None, **kw) -> FleetWatcher:
    return FleetWatcher(store, "w1", agent, drain=agent.drain, set_concurrency=agent.set_concurrency, interval=5,
                        clock=clock or ScriptedClock(), **kw)


REQUEST = {"state": "requested", "requested_at": "t", "timeout_seconds": 10, "fingerprint": "f"}


async def test_restart_drains_waits_for_the_jobs_then_stops(state_store):
    agent, clock, stop = Agent(in_flight=2), ScriptedClock(), asyncio.Event()
    seen = []

    def finish_one() -> None:
        assert agent.draining and not stop.is_set()
        agent.in_flight -= 1
        seen.append(agent.in_flight)

    clock.on_sleep = finish_one
    await state_store.fleet_request_restart("w1", REQUEST)
    await watcher(state_store, agent, clock).check(stop)
    assert stop.is_set() and seen == [1, 0]
    assert (await state_store.fleet_restart("w1"))["state"] == "draining"  # shown until the next process starts


async def test_restart_stops_at_the_timeout_with_jobs_in_flight(state_store):
    agent, clock, stop = Agent(in_flight=1), ScriptedClock(), asyncio.Event()
    await state_store.fleet_request_restart("w1", REQUEST)
    before = clock.monotonic()
    await watcher(state_store, agent, clock).check(stop)
    assert stop.is_set() and agent.in_flight == 1 and clock.monotonic() - before == 10


async def test_an_undrain_cancels_the_restart(state_store):
    agent, clock, stop = Agent(in_flight=1), ScriptedClock(), asyncio.Event()
    clock.on_sleep = lambda: setattr(agent, "draining", False)
    await state_store.fleet_request_restart("w1", REQUEST)
    w = watcher(state_store, agent, clock)
    await w.check(stop)
    assert not stop.is_set() and await state_store.fleet_restart("w1") is None
    await w.check(stop)
    assert not agent.draining


async def test_a_new_process_forgets_the_restart_and_keeps_the_override(state_store):
    agent, stop = Agent(), asyncio.Event()
    await state_store.fleet_request_restart("w1", REQUEST)
    await state_store.fleet_set_concurrency("w1", 7)
    w = watcher(state_store, agent)
    await w.prepare()
    await w.check(stop)
    assert agent.limits == [7, 7] and not agent.draining and not stop.is_set()
    await state_store.fleet_set_concurrency("w1", None)
    await w.check(stop)
    assert agent.limits[-1] is None


async def test_no_restart_before_the_agent_started(state_store):
    agent, stop = Agent(), asyncio.Event()
    await state_store.fleet_request_restart("w1", REQUEST)
    await watcher(state_store, agent, started=lambda: False).check(stop)
    assert not agent.draining and not stop.is_set()


async def test_a_store_failure_neither_stops_the_agent_nor_the_watcher():
    class Broken:
        calls = 0

        async def fleet_clear_restart(self, _):
            raise ConnectionError

        async def fleet_concurrency(self, _, *, touch):
            self.calls += 1
            if self.calls == 3:
                stop.set()
            raise ConnectionError

    stop, store = asyncio.Event(), Broken()
    w = watcher(store, Agent())
    await w.prepare()
    await asyncio.wait_for(w.run(stop), 2)
    assert store.calls == 3


async def test_a_worker_runs_with_the_override_from_its_registration_on(fake_redis):
    harness = Harness(fake_redis, FakeAdapter(default="ok"))
    await harness.connect()
    configured = harness.worker.settings.concurrency_limit

    async def recorded() -> int | None:
        (record,) = (await AgentRegistry(fake_redis).snapshot()).agents
        return record.concurrency_limit

    await harness.worker.set_concurrency(configured + 3)
    await harness.worker.start()
    try:
        assert await recorded() == configured + 3 == harness.worker.limiter.capacity
        await harness.worker.set_concurrency(1)
        assert await recorded() == 1 == harness.worker.limiter.capacity
        await harness.worker.set_concurrency(None)
        assert await recorded() == configured
    finally:
        await harness.worker.stop()


# --------------------------------------------------------------------------- routes


def test_bodies() -> None:
    assert parse_concurrency(b'{"concurrency_limit": 8}') == 8
    assert parse_concurrency(b'{"concurrency_limit": null}') is None
    assert parse_restart(b"") == 300 and parse_restart(b'{"timeout_seconds": 5}') == 5
    assert parse_pause(b"") is None and parse_pause(b'{"note": "why"}') == "why"
    for parse, raw, parameter in [
        (parse_concurrency, b"", "concurrency_limit"),
        (parse_concurrency, b'{"concurrency_limit": 0}', "concurrency_limit"),
        (parse_concurrency, b'{"concurrency_limit": 101}', "concurrency_limit"),
        (parse_concurrency, b'{"concurrency_limit": true}', "concurrency_limit"),
        (parse_concurrency, b"{", "body"),
        (parse_restart, b"[]", "body"),
        (parse_restart, b'{"timeout_seconds": 3601}', "timeout_seconds"),
        (parse_restart, b'{"timeout_seconds": null}', "timeout_seconds"),
        (parse_pause, json.dumps({"note": "x" * 501}).encode(), "note"),
        (parse_pause, b'{"note": 1}', "note"),
    ]:
        with pytest.raises(InvalidRequest) as err:
            parse(raw)
        assert err.value.parameter == parameter


async def test_concurrency_and_controls(state_store, fake_redis, fake_redis_time):
    await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        r = await c.put("/v1/admin/agents/w1/concurrency", headers=h(OP), json={"concurrency_limit": 9})
        assert r.status_code == 200
        assert r.json() == {"agent_id": "w1", "concurrency_limit": 4, "concurrency_override": 9, "restart": None}
        assert await state_store.fleet_concurrency("w1") == 9
        assert await state_store.client.ttl(keys.fleet_concurrency("w1")) > 86_400
        await c.put("/v1/admin/agents/w1/concurrency", headers=h(OP), json={"concurrency_limit": None})
        assert (await c.get("/v1/admin/agents/w1/controls", headers=h(OP))).json()["concurrency_override"] is None
        r = await c.put("/v1/admin/agents/m1/concurrency", headers=h(OP), json={"concurrency_limit": 2})
        assert r.status_code == 409 and r.json() == {"error": "agent_state", "status": "manager"}
        assert (await c.put("/v1/admin/agents/nope/concurrency", headers=h(OP),
                            json={"concurrency_limit": 2})).status_code == 404
        r = await c.put("/v1/admin/agents/w1/concurrency", headers=h(OP), json={"concurrency_limit": 0})
        assert r.status_code == 400 and r.json()["parameter"] == "concurrency_limit"


async def test_restart_is_requested_once(state_store, fake_redis, fake_redis_time):
    registry = await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        first = await c.post("/v1/admin/agents/w1/restart", headers=h(OP), json={"timeout_seconds": 20})
        again = await c.post("/v1/admin/agents/w1/restart", headers=h(OP))
        assert first.status_code == again.status_code == 202 and first.json() == again.json()
        restart = first.json()["restart"]
        assert restart["state"] == "requested" and restart["timeout_seconds"] == 20
        assert restart["fingerprint"] == fp(OP) and restart["requested_at"].endswith("Z")
        assert (await c.get("/v1/admin/agents/w1/controls", headers=h(OP))).json()["restart"] == restart
        assert (await c.post("/v1/admin/agents/nope/restart", headers=h(OP))).status_code == 404
        await registry.sweep(now=1e12)
        r = await c.post("/v1/admin/agents/w2/restart", headers=h(OP))
        assert r.status_code == 409 and r.json()["status"] == "Unavailable"


async def test_pause_and_resume_show_in_the_catalog(state_store, fake_redis, fake_redis_time):
    registry = await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        r = await c.post("/v1/admin/capabilities/research/pause", headers=h(OP), json={"note": "quota"})
        mark = r.json()["paused"]
        assert mark["note"] == "quota" and mark["fingerprint"] == fp(OP)
        again = await c.post("/v1/admin/capabilities/research/pause", headers=h(OP))
        assert again.json()["paused"] == mark  # the first mark stays
        assert (await c.post("/v1/admin/capabilities/nope/pause", headers=h(OP))).status_code == 404
        for agent_id in ("w1", "w2"):
            await registry.deregister(agent_id)
        (entry,) = (await c.get("/v1/admin/capabilities", headers=h(OP))).json()["capabilities"]
        assert entry["capability"] == "research" and entry["paused"] == mark
        assert entry["workers"]["Available"] == 0
        for _ in range(2):
            r = await c.post("/v1/admin/capabilities/research/resume", headers=h(OP))
            assert r.json() == {"capability": "research", "paused": None}
        assert (await c.get("/v1/admin/capabilities", headers=h(OP))).json() == {"capabilities": []}


async def test_controls_are_for_operators_and_audited(state_store, fake_redis, fake_redis_time):
    await register_fleet(fake_redis)
    async with await build(state_store, fake_redis) as c:
        for method, path in [("GET", "agents/w1/controls"), ("PUT", "agents/w1/concurrency"),
                             ("POST", "agents/w1/restart"), ("POST", "capabilities/research/pause"),
                             ("POST", "capabilities/research/resume")]:
            assert (await c.request(method, f"/v1/admin/{path}", headers=h(A_ADMIN))).status_code == 403
        await c.post("/v1/admin/capabilities/research/pause", headers=h(OP))
        audit = (await c.get("/v1/admin/audit?status=200", headers=h(OP))).json()["items"]
    assert audit[0]["action"] == "POST /v1/admin/capabilities/{capability}/pause"
    assert audit[0]["target"] == "research" and audit[0]["operator"] is True
