"""Fleet controls on the real stack (Console v2 Phase E1, das-fleet-control Req 1 to 3).

Brings up ``deploy/docker-compose.yml`` with the stub LLM under the project ``das-e2e-fleet`` and drives the Operator's
controls while Requests run: a new concurrency reaches a running Worker, a paused Capability holds its Jobs until it is
resumed, and a restart lets the Job in flight finish, exits with code 0 and is started again by Compose. No Job may be
lost or dead-lettered. The stack is always removed; the module is skipped without Docker."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from tests.integration.e2e.stackkit import ComposeStack, docker_available, running_stack

pytestmark = pytest.mark.integration

ADMIN = "e2e-fleet-root-0123456789"
#: Heartbeat interval (5 s) plus time to see the change through the API.
APPLIED_WITHIN = 8.0


@pytest.fixture(scope="module")
def stack(tmp_path_factory: pytest.TempPathFactory) -> Iterator[ComposeStack]:
    if not docker_available():
        pytest.skip("Docker / docker compose not available; the fleet control end-to-end test needs the Compose stack")
    with running_stack(
        "das-e2e-fleet", [], (), tmp_path_factory.mktemp("fleet"), extra_env={"DAS__ADMIN_API_KEYS": ADMIN}
    ) as running:
        yield running


def admin(stack: ComposeStack, method: str, path: str, body: Any = None, expect: int = 200) -> Any:
    r = httpx.request(method, f"{stack.gateway_url}/v1/admin/{path}", headers={"X-API-Key": ADMIN}, json=body,
                      timeout=10)
    assert r.status_code == expect, r.text
    return r.json()


def eventually(check: Callable[[], Any], timeout: float, what: str) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.25)
    raise AssertionError(f"not within {timeout:g} s: {what}")


def agent_with(stack: ComposeStack, role: str, capability: str | None = None) -> dict[str, Any]:
    return next(a for a in stack.available(role) if capability is None or capability in a["capabilities"])


def container_of(stack: ComposeStack, service: str, agent: dict[str, Any]) -> str:
    return next(c for c in stack.containers(service) if c.startswith(agent["host"]))


def restarts(container: str) -> int:
    out = subprocess.run(["docker", "inspect", container], capture_output=True, text=True, check=True).stdout
    return int(json.loads(out)[0]["RestartCount"])


def exited_cleanly(container: str) -> bool:
    until = str(int(time.time()) + 1)
    events = subprocess.run(
        ["docker", "events", "--since", "10m", "--until", until, "--filter", f"container={container}",
         "--filter", "event=die", "--format", "{{.Actor.Attributes.exitCode}}"],
        capture_output=True, text=True, check=True,
    ).stdout.split()
    return events == ["0"]


def test_a_running_worker_takes_a_new_concurrency_and_gives_it_back(stack: ComposeStack) -> None:
    worker = agent_with(stack, "worker", "research")

    def limit() -> int:
        return stack.http.get(f"/v1/agents/{worker['agent_id']}").json()["concurrency_limit"]

    before = limit()
    for wanted, expected in ((before + 5, before + 5), (None, before)):
        admin(stack, "PUT", f"agents/{worker['agent_id']}/concurrency", {"concurrency_limit": wanted})
        eventually(lambda e=expected: limit() == e, APPLIED_WITHIN, f"concurrency_limit {expected}")


def test_a_paused_capability_holds_its_jobs_until_it_is_resumed(stack: ComposeStack) -> None:
    admin(stack, "POST", "capabilities/research/pause", {"note": "e2e"})
    try:
        rid = stack.submit("Explain the CAP theorem and review a short snippet.")
        stack.wait_for(rid, lambda b: any(j["state"] == "Ready" for j in b.get("jobs", [])), timeout=30)
        time.sleep(3)  # a dozen Manager ticks
        jobs = stack.http.get(f"/v1/requests/{rid}?detail=true").json()["jobs"]
        research = [j for j in jobs if "research" in j["capabilities"]]
        assert research and {j["state"] for j in research} <= {"Ready", "Waiting"}, jobs
    finally:
        admin(stack, "POST", "capabilities/research/resume")
    body = stack.wait_terminal(rid)
    assert body["status"] == "Completed" and {j["state"] for j in body["jobs"]} == {"Succeeded"}


def test_a_restarted_worker_finishes_its_job_and_comes_back(stack: ComposeStack) -> None:
    worker = agent_with(stack, "worker", "research")
    container = container_of(stack, "worker-research", worker)
    rid = stack.submit("Slow research [[delay=12]]")
    eventually(lambda: agent_with(stack, "worker", "research")["in_flight"] > 0, 30, "a Job in flight")
    admin(stack, "POST", f"agents/{worker['agent_id']}/restart", {"timeout_seconds": 60}, expect=202)
    eventually(lambda: restarts(container) == 1, 60, "the container restarted")
    assert exited_cleanly(container)
    eventually(lambda: any("research" in a["capabilities"] for a in stack.available("worker")), 60, "a worker again")
    body = stack.wait_terminal(rid, timeout=120)
    assert body["status"] == "Completed"
    jobs = stack.http.get(f"/v1/requests/{rid}?detail=true").json()["jobs"]
    assert {(j["state"], j["attempt"]) for j in jobs} == {("Succeeded", 1)}, jobs


def test_a_restarted_manager_hands_its_request_over(stack: ComposeStack) -> None:
    rid = stack.submit("Hand over [[delay=12]]")
    owner = eventually(lambda: next((a for a in stack.available("manager") if a["in_flight"]), None), 30, "an owner")
    container = container_of(stack, "manager", owner)
    admin(stack, "POST", f"agents/{owner['agent_id']}/restart", expect=202)
    eventually(lambda: restarts(container) == 1, 60, "the container restarted")
    assert exited_cleanly(container)
    assert stack.wait_terminal(rid, timeout=120)["status"] == "Completed"


def test_nothing_was_dead_lettered_and_every_control_was_audited(stack: ComposeStack) -> None:
    assert admin(stack, "GET", "dlq")["items"] == []
    actions = {e["action"].rsplit("/", 1)[1] for e in admin(stack, "GET", "audit?limit=200")["items"]}
    assert {"concurrency", "pause", "resume", "restart"} <= actions
