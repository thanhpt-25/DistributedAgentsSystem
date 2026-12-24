"""``das controller`` on a real kind cluster (Console v2 Phase E2, das-fleet-control Req 6 to 9, 11, 13).

The chart is installed without the controller (tests of ``test_chart_on_kind.py``); this module turns it on with
``helm upgrade``, as an existing release would, then changes the size of the ``research`` pool while Requests run."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tests.integration.k8s.cluster import CHART, IMAGE_TAG, K8S, MANAGERS, RELEASE, Cluster, ClusterError
from tests.integration.k8s.test_chart_on_kind import assert_completed, submit, view, wait_for_status, wait_job_running

pytestmark = pytest.mark.integration

RESEARCH = "das-worker-research"
CONTROLLER = "das-controller"


def upgrade(cluster: Cluster, *sets: str, options: tuple[str, ...] = ()) -> None:
    flags = [f for s in (f"image.tag={IMAGE_TAG}", *sets) for f in ("--set", s)]
    cluster.helm("upgrade", RELEASE, str(CHART), "-f", str(K8S / "values-kind.yaml"), *flags, "--wait",
                 "--timeout", "4m", *options)


def replicas(cluster: Cluster, deployment: str = RESEARCH) -> int:
    return int(cluster.kubectl("get", "deploy", deployment, "-o", "jsonpath={.spec.replicas}"))


def pool(cluster: Cluster, name: str = "research") -> dict[str, Any]:
    with cluster.client(cluster.credentials.admin_key) as c:
        reply = c.get(f"/v1/admin/pools/{name}")
        reply.raise_for_status()
        return dict(reply.json())


def change(cluster: Cluster, **fields: Any) -> dict[str, Any]:
    with cluster.client(cluster.credentials.admin_key) as c:
        reply = c.put("/v1/admin/pools/research", json=fields,
                      headers={"If-Match": f'"{pool(cluster)["version"]}"'})
        assert reply.status_code == 200, reply.text
        return dict(reply.json())


def wait_stable(cluster: Cluster, size: int, timeout: float = 150) -> dict[str, Any]:
    def done() -> bool:
        p = pool(cluster)
        seen = p["observed"] or {}
        return (seen.get("phase"), seen.get("replicas"), seen.get("ready")) == ("stable", size, size) and (
            sum(m["status"] == "Available" for m in p["members"]) == size
        )

    cluster.wait_for(done, timeout, f"a stable pool of {size}")
    return pool(cluster)


def dead_letters(cluster: Cluster) -> list[Any]:
    with cluster.client(cluster.credentials.admin_key) as c:
        return list(c.get("/v1/admin/dlq").json()["items"])


def assert_first_attempts(cluster: Cluster, rids: list[str]) -> None:
    for rid in rids:
        assert_completed(wait_for_status(cluster, rid))
        with cluster.client() as c:
            jobs = c.get(f"/v1/requests/{rid}", params={"detail": "true"}).json()["jobs"]
        assert [j["attempt"] for j in jobs] == [1] * len(jobs), jobs
    assert dead_letters(cluster) == []


@pytest.fixture(scope="module")
def fleet(cluster: Cluster) -> Iterator[Cluster]:
    """The release with the controller on. While Helm drops ``replicas``, no Worker may be lost (design, open risks)."""
    before = replicas(cluster)
    lowest = [before]
    with ThreadPoolExecutor(1) as executor:
        running = executor.submit(upgrade, cluster, "controller.enabled=true", "controller.drainTimeout=90")
        while not running.done():
            lowest.append(replicas(cluster))
            time.sleep(0.3)
        running.result()
    assert min(lowest) == before, f"turning the controller on took the pool to {min(lowest)} replicas"
    cluster.forward()
    cluster.wait_for(lambda: pool(cluster)["observed"] is not None, 60, "the controller's first pass")
    yield cluster


def test_the_controller_takes_the_sizes_of_the_values(fleet: Cluster) -> None:
    p = wait_stable(fleet, 2)
    assert p["mode"] == "replicas" and p["default"] == {"replicas": 2} and p["version"] == 0
    assert wait_pods(fleet, 2)


def wait_pods(cluster: Cluster, count: int) -> bool:
    cluster.wait_for(lambda: len(cluster.pods("worker-research")) == count, 60, f"{count} research pods")
    return True


def test_a_pool_grows_and_shrinks_with_requests_in_flight(fleet: Cluster) -> None:
    change(fleet, replicas=4)
    wait_stable(fleet, 4)
    rids = [submit(fleet, f"[[delay=15]] shrink {n}") for n in range(4)]
    wait_job_running(fleet, rids[0])
    change(fleet, replicas=1)
    fleet.wait_for(lambda: pool(fleet)["observed"]["phase"] == "draining", 30, "a shrink that drains", interval=0.5)
    assert_first_attempts(fleet, rids)
    wait_stable(fleet, 1)
    assert replicas(fleet) == 1 and wait_pods(fleet, 1)


def test_helm_upgrade_keeps_the_size_an_operator_chose(fleet: Cluster) -> None:
    change(fleet, replicas=3)
    wait_stable(fleet, 3)
    upgrade(fleet, "controller.enabled=true", "controller.drainTimeout=80")  # another value, so there is a change
    assert replicas(fleet) == 3
    fleet.forward()
    wait_stable(fleet, 3)


def test_a_rolling_restart_with_requests_in_flight(fleet: Cluster) -> None:
    def restarts() -> dict[str, int]:
        items = json.loads(fleet.kubectl(
            "get", "pods", "-l", "app.kubernetes.io/component=worker-research", "-o", "json"))["items"]
        return {p["metadata"]["name"]: p["status"]["containerStatuses"][0]["restartCount"] for p in items}

    before = restarts()
    rids = [submit(fleet, f"[[delay=5]] restart {n}") for n in range(3)]
    wait_job_running(fleet, rids[0])
    with fleet.client(fleet.credentials.admin_key) as c:
        assert c.post("/v1/admin/pools/research/restart").status_code == 202
    fleet.wait_for(
        lambda: ((pool(fleet)["observed"] or {}).get("restart") or {}).get("done") == 3, 240, "three restarts")
    p = wait_stable(fleet, 3)
    assert p["observed"]["error"] is None
    assert restarts() == {name: count + 1 for name, count in before.items()}  # the same pods, each restarted once
    assert_first_attempts(fleet, rids)


def test_another_controller_finishes_a_shrink(fleet: Cluster) -> None:
    fleet.kubectl("scale", f"deploy/{CONTROLLER}", "--replicas=2")
    fleet.kubectl("rollout", "status", f"deploy/{CONTROLLER}", "--timeout=90s")
    rids = [submit(fleet, f"[[delay=20]] takeover {n}") for n in range(3)]
    wait_job_running(fleet, rids[0])
    change(fleet, replicas=1)
    fleet.wait_for(lambda: pool(fleet)["observed"]["phase"] == "draining", 30, "a shrink that drains", interval=0.5)
    with fleet.client(fleet.credentials.admin_key) as c:
        leader = c.get("/v1/admin/pools").json()["controller"]
    fleet.kubectl("delete", "pod", leader, "--grace-period=0", "--force")
    assert_first_attempts(fleet, rids)
    wait_stable(fleet, 1)
    with fleet.client(fleet.credentials.admin_key) as c:
        assert c.get("/v1/admin/pools").json()["controller"] != leader


def test_the_controller_may_do_nothing_else(fleet: Cluster) -> None:
    account = f"system:serviceaccount:das:{CONTROLLER}"

    def can(verb: str, resource: str) -> bool:
        return fleet.kubectl("auth", "can-i", verb, resource, f"--as={account}", check=False) == "yes"

    assert can("get", f"deployments/{RESEARCH}")
    for verb, resource in [
        ("get", "secrets"), ("get", "secrets/das-secrets"), ("list", "pods"), ("list", "deployments"),
        ("patch", f"deployments/{RESEARCH}"), ("get", "deployments/das-gateway"), ("create", "deployments"),
        ("delete", f"deployments/{RESEARCH}"), ("create", "pods"),
    ]:
        assert not can(verb, resource), f"{verb} {resource}"
    refused = fleet.run(
        ["kubectl", "-n", "das", "scale", "deploy/das-manager", "--replicas=1", f"--as={account}"], check=False)
    assert refused == "" and replicas(fleet, "das-manager") == MANAGERS


def test_requests_complete_without_a_controller(fleet: Cluster) -> None:
    fleet.kubectl("scale", f"deploy/{CONTROLLER}", "--replicas=0")
    assert_completed(wait_for_status(fleet, submit(fleet, "no controller")))
    with fleet.client(fleet.credentials.admin_key) as c:
        fleet.wait_for(lambda: c.get("/v1/admin/pools").json()["controller"] is None, 90, "the report to expire")
        reply = c.put("/v1/admin/pools/research", json={"replicas": 2}, headers={"If-Match": '"9"'})
    assert reply.status_code == 409 and reply.json()["error"] == "controller_unavailable"
    assert view(fleet, submit(fleet, "still accepted"))["status"]


def test_the_controller_can_be_turned_off_again(fleet: Cluster) -> None:
    # The controller wrote the size last, so server-side apply needs to be told that Helm takes it back (chart README).
    with pytest.raises(ClusterError, match=r"conflict.*\.spec\.replicas"):
        upgrade(fleet, "controller.enabled=false")
    upgrade(fleet, "controller.enabled=false", options=("--force-conflicts",))
    assert replicas(fleet) == 2  # the size of the values again
    assert fleet.kubectl("get", "deploy,role,rolebinding", "-o", "name").count("controller") == 0
    fleet.forward()
    assert_completed(wait_for_status(fleet, submit(fleet, "controller off")))
