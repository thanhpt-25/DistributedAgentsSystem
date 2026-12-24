"""Console v2 Phase E2: the Fleet_Controller and the worker pool routes (.kiro/specs/das-fleet-control Req 6 to 11)."""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path
from typing import Any

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from das.clock import FakeClock
from das.controller.agent import FleetController
from das.controller.config import ControllerConfig, PoolSpec, load_controller_config
from das.controller.kube import Kube, KubeError
from das.controller.plan import Member, Workload, member_pattern, plan
from das.errors import ConfigError
from das.registry import AgentRegistry
from das.registry.registry import AgentInfo
from das.state import keys
from das.state.fleet_watch import FleetWatcher
from tests.unit.test_fleet_control import Agent, ScriptedClock
from tests.unit.test_gateway_fleet import A_ADMIN, OP, build, h

POOL = PoolSpec(name="research", deployment="das-worker-research", capabilities=["research"], replicas=2)
KEDA = PoolSpec(name="k", deployment="das-worker-k", capabilities=["code"], mode="keda", min_replicas=1, max_replicas=5)


def m(n: int, in_flight: int = 0, status: str = "Available", **kw: Any) -> Member:
    return Member(f"das-worker-research-7d9f8c6b5-aaaa{n}", status, in_flight, **kw)


def run(desired, workload, members, last=None, now=1_000_000, pool=POOL, timeout=60):
    return plan(pool, desired, workload, members, last, now_ms=now, drain_timeout=timeout)


# --------------------------------------------------------------------------- the plan


def test_members_are_told_by_pod_name() -> None:
    pattern = member_pattern("das-worker-research")
    assert pattern.fullmatch("das-worker-research-7d9f8c6b5-x2x4z")
    for other in ("das-worker-research-big-7d9f8c6b5-x2x4z", "das-worker-research",
                  "x-das-worker-research-7d9f8c6b5-x2x4z"):
        assert pattern.fullmatch(other) is None


def test_without_a_desired_pool_the_helm_values_apply_and_a_pool_grows_at_once() -> None:
    p = run(None, Workload(2, 2), [m(1), m(2)])
    assert p.observed["phase"] == "stable" and p.scale_to is None and not p.retire
    p = run(None, Workload(1, 1), [m(1)])
    assert p.scale_to == 2 and p.observed["phase"] == "growing"


def test_a_shrink_drains_the_least_busy_before_it_scales() -> None:
    members = [m(1, 3), m(2, 0), m(3, 1), m(4, 2)]
    p = run({"replicas": 2}, Workload(4, 4), members)
    assert p.scale_to is None and p.retire == {members[1].agent_id, members[2].agent_id}
    drained = [m(1, 3), m(2, 0, "Draining", retiring=True), m(3, 0, "Draining", retiring=True), m(4, 2)]
    # drained, but Kubernetes still counts one of them ready: scaling now could remove a busy pod
    p2 = run({"replicas": 2}, Workload(4, 3), drained, p.observed, now=1_005_000)
    assert p2.scale_to is None and p2.observed["shrink_since"] == 1_000_000
    p3 = run({"replicas": 2}, Workload(4, 2), drained, p2.observed, now=1_010_000)
    assert p3.scale_to == 2 and p3.retire == p.retire
    # the pods are leaving: they must not take Jobs again
    p4 = run({"replicas": 2}, Workload(2, 2), drained, p3.observed, now=1_015_000)
    assert p4.retire == p.retire and not p4.release and p4.observed["phase"] == "draining"
    p5 = run({"replicas": 2}, Workload(2, 2), [m(1), m(4)], p4.observed, now=1_020_000)
    assert p5.observed["phase"] == "stable" and not p5.retire
    # one that Kubernetes never removed takes Jobs again
    late = run({"replicas": 2}, Workload(2, 2), drained, p4.observed, now=1_200_000)
    assert late.release == p.retire and not late.retire


def test_a_shrink_gives_up_on_a_drain_after_the_timeout() -> None:
    members = [m(1, 1, "Draining", retiring=True), m(2, 5)]
    first = run({"replicas": 1}, Workload(2, 1), members)
    assert first.scale_to is None
    p = run({"replicas": 1}, Workload(2, 1), members, first.observed, now=1_060_000)
    assert p.scale_to == 1 and "timed out" in p.observed["note"]


def test_a_changed_mind_releases_the_workers() -> None:
    members = [m(1), m(2, 0, "Draining", retiring=True)]
    p = run({"replicas": 2}, Workload(2, 1), members, {"phase": "draining", "shrink_to": 1, "shrink_since": 1})
    assert p.release == {members[1].agent_id} and p.scale_to is None and not p.retire


def test_a_rolling_update_is_not_mistaken_for_a_shrink() -> None:
    p = run({"replicas": 2}, Workload(2, 2), [m(1), m(2), m(3)])  # maxSurge: one pod more than the size
    assert not p.retire and p.scale_to is None


def test_a_pod_that_never_registered_counts_as_the_one_to_go() -> None:
    p = run({"replicas": 1}, Workload(2, 1), [m(1, 4)])
    assert not p.retire and p.scale_to == 1


def test_a_shrink_waits_for_a_worker_that_is_taking_jobs_again() -> None:
    gone, back = m(1, 0, "Draining", retiring=True), m(2, 0, "Draining", retiring=True)
    p = run({"replicas": 2}, Workload(3, 1), [gone, back, m(3)])  # was going to 1, now to 2: one is released
    assert len(p.retire) == len(p.release) == 1 and p.scale_to is None
    p = run({"replicas": 2}, Workload(3, 2), [gone, m(2), m(3)], p.observed)
    assert p.retire == {gone.agent_id} and p.scale_to == 2


def test_keda_pools_change_bounds_only() -> None:
    assert run(None, Workload(3, 3, 1, 5), [], pool=KEDA).bounds is None
    p = run({"min_replicas": 2, "max_replicas": 4}, Workload(5, 5, 1, 5), [], pool=KEDA)
    assert p.bounds == (2, 4) and p.scale_to is None and not p.retire


def test_pool_concurrency_reaches_every_member_that_differs() -> None:
    p = run({"concurrency_limit": 6}, Workload(2, 2), [m(1), m(2, pool_limit=6)])
    assert p.limits == {m(1).agent_id: 6}
    assert run({}, Workload(1, 1), [m(1, pool_limit=6)]).limits == {m(1).agent_id: None}


def test_a_rolling_restart_goes_one_by_one() -> None:
    want = {"restart_at": 500}
    a, b = m(1), m(2, 3)
    p = run(want, Workload(2, 2), [a, b], now=1000)
    assert p.restart == a.agent_id and p.observed["phase"] == "restarting"
    waiting = run(want, Workload(2, 1), [m(1, 0, "Draining", restarting=True), b], p.observed, now=2000)
    assert waiting.restart is None and waiting.observed["restart"]["current"] == a.agent_id
    gone = run(want, Workload(2, 1), [b], waiting.observed, now=3000)  # not registered while it starts
    assert gone.restart is None and gone.observed["restart"]["current"] == a.agent_id
    back = run(want, Workload(2, 2), [m(1, started_ms=2500), b], gone.observed, now=4000)
    assert back.restart == b.agent_id and back.observed["restart"]["done"] == 1
    done = run(want, Workload(2, 2), [m(1, started_ms=2500), m(2, started_ms=5000)], back.observed, now=6000)
    assert done.restart is None and done.observed["phase"] == "stable" and done.observed["restart"]["done"] == 2


def test_a_restart_stops_at_a_member_that_does_not_return_or_was_undrained() -> None:
    want = {"restart_at": 500}
    first = run(want, Workload(2, 2), [m(1), m(2)], now=1000)
    late = run(want, Workload(2, 1), [m(2)], first.observed, now=1000 + 181_000)
    assert late.observed["phase"] == "failed" and m(1).agent_id in late.observed["error"] and late.restart is None
    after = run(want, Workload(2, 2), [m(1), m(2)], late.observed, now=400_000)
    assert after.observed["phase"] == "failed" and after.restart is None
    assert run({"restart_at": 300_000}, Workload(2, 2), [m(1), m(2)], after.observed, now=400_000).restart
    undrained = run(want, Workload(2, 2), [m(1), m(2)], first.observed, now=9000)
    assert "cancelled" in undrained.observed["error"] and undrained.restart is None


def test_a_new_controller_adopts_a_restart_it_did_not_store() -> None:
    p = run({"restart_at": 500}, Workload(2, 2), [m(1), m(2, restarting=True)], now=1000)
    assert p.restart is None and p.observed["restart"]["current"] == m(2).agent_id


class Sim:
    """A Deployment whose pods drain, stop and start in random order; Kubernetes removes not-ready pods first."""

    def __init__(self, rng: random.Random, replicas: int) -> None:
        self.rng, self.replicas, self.n, self.now = rng, replicas, 0, 1_000_000
        self.pods: dict[str, dict[str, Any]] = {}
        self.lost = 0
        self.fill()

    def fill(self) -> None:
        while len(self.pods) < self.replicas:
            self.n += 1
            self.pods[f"das-worker-research-abc-{self.n:05d}"] = {
                "jobs": self.rng.randint(0, 3), "drain": False, "retire": False, "restart": 0, "started": self.now}

    def scale(self, replicas: int) -> None:
        self.replicas = replicas
        for name in sorted(self.pods, key=lambda p: not self.pods[p]["drain"])[: max(0, len(self.pods) - replicas)]:
            self.lost += self.pods.pop(name)["jobs"]
        self.fill()

    def members(self) -> list[Member]:
        return [Member(n, "Draining" if p["drain"] else "Available", p["jobs"], p["retire"], bool(p["restart"]),
                       p["started"]) for n, p in self.pods.items()]

    def workload(self) -> Workload:
        return Workload(self.replicas, sum(not p["drain"] for p in self.pods.values()))

    def step(self) -> None:
        self.now += 5000
        for p in self.pods.values():
            if p["restart"] and not p["jobs"] and p["drain"]:  # the process exited and a new one started
                p.update(drain=False, restart=0, started=self.now)
            p["drain"] = p["retire"] or bool(p["restart"])
            if p["jobs"] and self.rng.random() < 0.5:
                p["jobs"] -= 1
            elif not p["drain"] and self.rng.random() < 0.3:
                p["jobs"] += 1


@settings(max_examples=150, deadline=None)
@given(seed=st.integers(0, 10**9), targets=st.lists(st.integers(1, 6), min_size=1, max_size=4), restart=st.booleans())
def test_a_pool_reaches_its_size_without_losing_a_job(seed: int, targets: list[int], restart: bool) -> None:
    sim, last, floor = Sim(random.Random(seed), 3), None, 1
    desired: dict[str, Any] = {}
    for i, target in enumerate(targets):
        floor = min(target, sim.replicas)
        desired["replicas"] = target
        if restart:
            desired["restart_at"] = sim.now
        for _ in range(sim.rng.randint(1, 8) if i < len(targets) - 1 else 400):
            p = run(desired, sim.workload(), sim.members(), last, now=sim.now, timeout=3600)
            last = json.loads(json.dumps(p.observed))  # what a controller that takes over reads
            for name in p.release:
                sim.pods[name]["retire"] = False
            for name in p.retire:
                sim.pods[name]["retire"] = True
            if p.restart:
                assert not any(q["restart"] for q in sim.pods.values())  # one at a time
                sim.pods[p.restart]["restart"] = 1
            if p.scale_to is not None:
                sim.scale(p.scale_to)
            assert sim.replicas >= floor and sum(not q["retire"] for q in sim.pods.values()) >= floor
            sim.step()
    assert sim.replicas == targets[-1] and sim.lost == 0 and last["phase"] == "stable"
    assert not any(q["retire"] for q in sim.pods.values())
    if restart:
        assert all(q["started"] >= desired["restart_at"] for q in sim.pods.values())


# --------------------------------------------------------------------------- the loop


class FakeKube:
    def __init__(self, replicas: int = 2) -> None:
        self.at = Workload(replicas, replicas)
        self.calls: list[Any] = []
        self.fail = False

    async def workload(self, pool):
        if self.fail:
            raise KubeError("GET das/deployments/x: HTTP 403")
        return self.at

    async def scale(self, pool, replicas):
        self.calls.append(replicas)
        self.at = Workload(replicas, replicas)

    async def set_bounds(self, pool, low, high):
        self.calls.append((low, high))


def config(**kw: Any) -> ControllerConfig:
    return ControllerConfig.model_validate(
        {"agent_id": "c1", "redis": {"url": "redis://x"}, "namespace": "das", "pools": [POOL.model_dump()], **kw})


def controller(store, redis, kube, clock=None, **kw) -> FleetController:
    return FleetController(config(**kw), store, AgentRegistry(redis), kube, clock=clock or FakeClock())


async def register(redis, *members: str) -> AgentRegistry:
    registry = AgentRegistry(redis)
    for agent_id in members:
        await registry.register(AgentInfo(agent_id=agent_id, role="worker", host="h", concurrency_limit=2,
                                          capabilities=frozenset({"research"})))
    return registry


W1, W2 = m(1).agent_id, m(2).agent_id


async def test_only_the_lease_holder_acts_and_a_new_one_takes_over(state_store, fake_redis, fake_redis_time):
    await register(fake_redis, W1, W2)
    await state_store.fleet_pool_put("research", 0, {"replicas": 3})
    kube = FakeKube()
    first, second = controller(state_store, fake_redis, kube), controller(state_store, fake_redis, kube, agent_id="c2")
    assert await state_store.fleet_lease("someone", 15_000)
    await first.check()
    assert kube.calls == [] and not first.leading
    await state_store.fleet_release_lease("not-the-holder")
    await second.check()
    assert not second.leading
    await state_store.fleet_release_lease("someone")
    await second.check()
    assert second.leading and kube.calls == [3]
    assert (await state_store.fleet_pools())["controller"] == "c2"


async def test_a_lease_that_ran_out_stops_the_pass(state_store, fake_redis, fake_redis_time):
    clock = FakeClock()

    class Slow(FakeKube):
        async def workload(self, pool):
            await clock.sleep(20)  # longer than the lease
            return self.at

    await register(fake_redis, W1, W2)
    await state_store.fleet_pool_put("research", 0, {"replicas": 3})
    kube = Slow()
    await controller(state_store, fake_redis, kube, clock).check()
    assert kube.calls == [] and await state_store.fleet_pool_observed("research") is None


async def test_a_kubernetes_failure_is_shown_and_changes_nothing(state_store, fake_redis, fake_redis_time):
    await register(fake_redis, W1, W2)
    kube = FakeKube()
    c = controller(state_store, fake_redis, kube)
    await state_store.fleet_pool_put("research", 0, {"replicas": 1})
    await c.check()
    kube.fail = True
    await c.check()
    observed = await state_store.fleet_pool_observed("research")
    assert "403" in observed["error"] and observed["shrink_to"] == 1 and kube.calls == []
    kube.fail = False
    await c.check()
    assert (await state_store.fleet_pool_observed("research"))["error"] is None


async def test_the_worker_side_of_a_shrink(state_store, fake_redis, fake_redis_time):
    """The controller retires one Worker; its Fleet_Watcher drains it, and takes Jobs again after a change of mind."""
    await register(fake_redis, W1, W2)
    kube = FakeKube()
    c = controller(state_store, fake_redis, kube)
    await state_store.fleet_pool_put("research", 0, {"replicas": 1, "concurrency_limit": 7})
    await c.check()
    retired = [a for a in (W1, W2) if await state_store.fleet_retiring(a)]
    assert len(retired) == 1 and kube.calls == []
    assert 0 < await state_store.client.ttl(keys.fleet_retire(retired[0])) <= 60

    agent, stop = Agent(), asyncio.Event()

    async def undrain() -> None:
        agent.draining = False

    watcher = FleetWatcher(state_store, retired[0], agent, drain=agent.drain, undrain=undrain, interval=5,
                           set_concurrency=agent.set_concurrency, clock=ScriptedClock())
    await watcher.check(stop)
    assert agent.draining and agent.limits[-1] == 7 and not stop.is_set()
    await state_store.fleet_set_concurrency(retired[0], 3)  # the agent's own override wins
    await state_store.fleet_pool_put("research", 1, {"replicas": 2})
    await c.check()
    await watcher.check(stop)
    assert not agent.draining and agent.limits[-1] == 3
    await agent.drain()  # an Operator's drain is not undone
    await watcher.check(stop)
    assert agent.draining


async def test_a_restart_is_requested_from_the_member_and_noted_by_its_new_process(
    state_store, fake_redis, fake_redis_time
):
    await register(fake_redis, W1)
    kube = FakeKube(1)
    c = controller(state_store, fake_redis, kube)
    await state_store.fleet_pool_put("research", 0, {"replicas": 1, "restart_at": await state_store.server_time_ms()})
    await c.check()
    assert (await state_store.fleet_restart(W1))["timeout_seconds"] == 600
    agent = Agent()
    await FleetWatcher(state_store, W1, agent, drain=agent.drain, interval=5).prepare()
    retiring, restart, started, limit = await state_store.fleet_member_state(W1)
    assert not retiring and restart is None and started > 0 and limit is None


async def test_run_releases_the_lease_when_it_stops(state_store, fake_redis, fake_redis_time):
    kube, stop = FakeKube(), asyncio.Event()
    c = controller(state_store, fake_redis, kube, interval=0.1)
    task = asyncio.create_task(c.run(stop))
    while not c.leading:
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert await state_store.fleet_lease("next", 1000)


# --------------------------------------------------------------------------- Kubernetes calls, configuration


async def test_kube_calls(tmp_path: Path) -> None:
    (tmp_path / "token").write_text("t1\n")
    seen: list[tuple[str, str, Any, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        seen.append((request.method, request.url.path, body, request.headers["authorization"]))
        if "scaledobjects" in request.url.path:
            return httpx.Response(200, json={"spec": {"minReplicaCount": 1, "maxReplicaCount": 4}})
        if request.method == "PATCH" and body == {"spec": {"replicas": 9}}:
            return httpx.Response(403, json={"message": "secret detail"})
        return httpx.Response(200, json={"spec": {"replicas": 3}, "status": {"readyReplicas": 2}})

    kube = Kube("https://k", "ns", account=tmp_path, transport=httpx.MockTransport(handler))
    base = "/apis/apps/v1/namespaces/ns/deployments/das-worker-research"
    assert await kube.workload(POOL) == Workload(3, 2)
    (tmp_path / "token").write_text("t2")  # Kubernetes rotates it
    await kube.scale(POOL, 5)
    assert seen == [("GET", base, None, "Bearer t1"),
                    ("PATCH", f"{base}/scale", {"spec": {"replicas": 5}}, "Bearer t2")]
    with pytest.raises(KubeError, match="HTTP 403") as err:
        await kube.scale(POOL, 9)
    assert "secret detail" not in str(err.value) and "t2" not in str(err.value)
    assert await kube.workload(KEDA) == Workload(3, 2, 1, 4)
    await kube.set_bounds(KEDA, 2, 6)
    assert seen[-1][2] == {"spec": {"minReplicaCount": 2, "maxReplicaCount": 6}}
    await kube.aclose()


def test_configuration(tmp_path: Path) -> None:
    path = tmp_path / "c.yaml"
    path.write_text(json.dumps({"namespace": "das", "pools": [POOL.model_dump()]}))
    loaded = load_controller_config(path, {"DAS__REDIS__URL": "redis://r:6379/0", "DAS__AGENT_ID": "pod-1"})
    assert loaded.agent_id == "pod-1" and loaded.drain_timeout == 600
    with pytest.raises(ConfigError) as err:
        load_controller_config(path, {"DAS__REDIS__URL": "http://user:hunter2@r"})
    assert "hunter2" not in str(err.value) and "redis.url" in err.value.fields
    for bad in ({"interval": 10, "lease_duration": 15}, {"pools": [POOL.model_dump()] * 2}, {"redis": {}},
                {"pools": [{**POOL.model_dump(), "deployment": "d" * 48}]}, {"pools": []}):
        with pytest.raises(ValueError):
            config(**bad)


# --------------------------------------------------------------------------- routes


async def report(store, *pools: PoolSpec) -> None:
    c = FleetController(config(pools=[p.model_dump() for p in pools]), store, None, None)  # type: ignore[arg-type]
    await c._report()


async def test_pools_without_a_controller(state_store, fake_redis, fake_redis_time):
    async with await build(state_store, fake_redis) as c:
        assert (await c.get("/v1/admin/pools", headers=h(OP))).json() == {
            "controller": None, "max_replicas": None, "pools": []}
        r = await c.put("/v1/admin/pools/research", headers=h(OP) | {"If-Match": '"0"'}, json={"replicas": 3})
        assert r.status_code == 409 and r.json() == {"error": "controller_unavailable"}
        assert await state_store.fleet_pool("research") is None


async def test_a_pool_is_read_changed_and_restarted(state_store, fake_redis, fake_redis_time):
    await register(fake_redis, W1)
    await report(state_store, POOL, KEDA)
    path = "/v1/admin/pools/research"

    def match(version: int) -> dict[str, str]:
        return h(OP) | {"If-Match": f'"{version}"'}

    async with await build(state_store, fake_redis) as c:
        r = await c.get(path, headers=h(OP))
        body = r.json()
        assert r.headers["etag"] == '"0"' and body["observed"] is None and body["default"] == {"replicas": 2}
        assert body["desired"] == {"replicas": None, "concurrency_limit": None}
        assert [x["agent_id"] for x in body["members"]] == [W1]
        assert (await c.put(path, headers=h(OP), json={"replicas": 3})).status_code == 428
        r = await c.put(path, headers=match(0), json={"replicas": 3})
        assert r.status_code == 200 and r.json()["version"] == 1 and r.headers["etag"] == '"1"'
        r = await c.put(path, headers=match(0), json={"replicas": 4})
        assert r.status_code == 409 and r.json() == {"error": "version_conflict", "current": 1}
        r = await c.put(path, headers=match(1), json={"concurrency_limit": 8})
        assert r.json()["desired"] == {"replicas": 3, "concurrency_limit": 8}  # what is left out stays
        r = await c.put(path, headers=match(2), json={"replicas": None})
        assert r.json()["desired"]["replicas"] is None
        for bad, name in [({"replicas": 0}, "replicas"), ({"replicas": 21}, "replicas"), ({}, "body"),
                          ({"x": 1}, "x"), ({"concurrency_limit": 101}, "concurrency_limit")]:
            r = await c.put(path, headers=match(3), json=bad)
            assert r.status_code == 400 and r.json()["parameter"] == name
        r = await c.put(path, headers=match(3), json={"min_replicas": 1})
        assert r.status_code == 409 and r.json() == {"error": "pool_mode", "mode": "replicas"}
        assert (await c.put("/v1/admin/pools/nope", headers=match(0), json={"replicas": 1})).status_code == 404

        r = await c.post(f"{path}/restart", headers=h(OP))
        assert r.status_code == 202 and r.json()["version"] == 4
        asked = (await state_store.fleet_pool("research"))["restart_at"]
        await state_store.fleet_set_pool_observed("research", {
            "phase": "restarting", "at_ms": 0, "restart": {"asked_at": asked, "current": W1, "error": None}})
        assert (await c.post(f"{path}/restart", headers=h(OP))).json()["version"] == 4  # one is running
        await state_store.fleet_set_pool_observed("research", {
            "phase": "failed", "error": "e", "restart": {"asked_at": asked, "current": W1, "error": "e"}})
        r = await c.put(path, headers=match(4), json={"replicas": 2})
        assert r.json()["observed"]["phase"] == "failed"
        assert "restart_at" not in await state_store.fleet_pool("research")

        r = await c.put("/v1/admin/pools/k", headers=match(0), json={"min_replicas": 6})
        assert r.status_code == 400  # above the default maximum of the Helm values
        r = await c.put("/v1/admin/pools/k", headers=match(0), json={"min_replicas": 2, "max_replicas": 8})
        assert r.json()["desired"] == {"min_replicas": 2, "max_replicas": 8, "concurrency_limit": None}
        everything = (await c.get("/v1/admin/pools", headers=h(OP))).json()
        assert everything["controller"] == "c1" and [p["name"] for p in everything["pools"]] == ["research", "k"]


async def test_pools_are_for_operators(state_store, fake_redis, fake_redis_time):
    await report(state_store, POOL)
    async with await build(state_store, fake_redis) as c:
        for method, path in [("GET", "pools"), ("GET", "pools/research"), ("PUT", "pools/research"),
                             ("POST", "pools/research/restart")]:
            assert (await c.request(method, f"/v1/admin/{path}", headers=h(A_ADMIN))).status_code == 403
