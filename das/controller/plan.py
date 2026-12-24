"""What the Fleet_Controller does with one Pool, decided without any I/O (das-fleet-control design, "Reconcile loop").

:func:`plan` gets what an Operator asked for, what Kubernetes and the Agent_Registry report, and the progress the last
pass stored. It returns the actions of this pass and the Observed_Pool to store. Every action may be repeated safely, so
a controller that takes over in the middle simply plans again.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Final

from das.controller.config import PoolSpec

STABLE: Final = "stable"
GROWING: Final = "growing"
DRAINING: Final = "draining"
RESTARTING: Final = "restarting"
FAILED: Final = "failed"

#: After the size went down, how long the retired Workers stay drained while Kubernetes removes their pods. One that is
#: still there afterwards was not removed (another pod was not ready and went instead), so it takes Jobs again.
SETTLE_MS: Final = 120_000
#: What a restarted Worker may need, past its drain, to be back and Available.
RETURN_MS: Final = 120_000
#: A member that left the registry this long after its restart was asked, with every pod ready, was replaced or removed.
GONE_MS: Final = 30_000


@dataclass(frozen=True, slots=True)
class Workload:
    """The Deployment, and the bounds of its ScaledObject when KEDA scales it."""

    replicas: int
    ready: int
    min_replicas: int | None = None
    max_replicas: int | None = None


@dataclass(frozen=True, slots=True)
class Member:
    agent_id: str
    status: str  # Available, Draining or Unavailable
    in_flight: int = 0
    retiring: bool = False
    restarting: bool = False  # a Restart_Request is pending
    started_ms: int = 0
    pool_limit: int | None = None  # the Pool concurrency stored for it

    @property
    def alive(self) -> bool:
        return self.status != "Unavailable"

    @property
    def drained(self) -> bool:
        return self.status == "Draining" and self.in_flight == 0


@dataclass(frozen=True, slots=True)
class Plan:
    observed: dict[str, Any]
    scale_to: int | None = None
    bounds: tuple[int, int] | None = None  # KEDA min and max to set
    retire: frozenset[str] = frozenset()  # Retire_Requests to send or renew
    release: frozenset[str] = frozenset()  # Retire_Requests to withdraw
    restart: str | None = None
    limits: Mapping[str, int | None] = field(default_factory=dict)  # Pool concurrency to store per member


def member_pattern(deployment: str) -> re.Pattern[str]:
    """Agent ids of the pods of ``deployment``: ``{deployment}-{ReplicaSet hash}-{5 characters}``. A Deployment whose
    name merely starts the same has one more part, so it does not match."""
    return re.compile(rf"{re.escape(deployment)}-[a-z0-9]{{1,10}}-[a-z0-9]{{5}}")


def _victims(members: Sequence[Member], count: int) -> frozenset[str]:
    """Who leaves first: whoever already is, then drained ones, then the fewest Jobs in flight, then the newest."""
    order = sorted(
        (m for m in members if m.alive),
        key=lambda m: (not m.retiring, m.status != "Draining", m.in_flight, -m.started_ms, m.agent_id),
    )
    return frozenset(m.agent_id for m in order[: max(0, count)])


def _shrink(
    workload: Workload, target: int, members: Sequence[Member], last: Mapping[str, Any], now_ms: int, timeout_ms: int
) -> Plan:
    alive = sum(m.alive for m in members)
    retire = _victims(members, min(alive - target, workload.replicas - target))
    since = int(last["shrink_since"]) if last.get("shrink_to") == target and last.get("shrink_since") else now_ms
    gone = [m for m in members if m.agent_id in retire]
    timed_out = now_ms - since >= timeout_ms
    # ``ready`` proves that Kubernetes sees the drained pods as not ready, so those are the ones it removes.
    # Below ``target``, one that stays is still coming back (a smaller size asked before took it): it could go instead.
    returning = workload.ready < target <= alive - len(gone)
    done = all(m.drained for m in gone) and workload.ready <= target and not returning
    observed: dict[str, Any] = {"phase": DRAINING, "shrink_to": target, "shrink_since": since}
    if not (done or timed_out):
        return Plan(observed, retire=retire)
    observed |= {"scaled_at": now_ms}
    if timed_out and not done:
        observed["note"] = "drain timed out; the remaining Jobs are requeued"
    return Plan(observed, retire=retire, scale_to=target)


def _rolling_restart(
    asked_at: int, members: Sequence[Member], last: Mapping[str, Any], now_ms: int, timeout_ms: int,
    ready: bool,
) -> tuple[dict[str, Any], str | None]:
    """``(progress, member to restart now)``. One member at a time; the next only when the last is Available again."""
    previous = last.get("restart") or {}
    if previous.get("asked_at") != asked_at:
        previous = {}
    alive = [m for m in members if m.alive]
    pending = [m for m in alive if m.started_ms <= asked_at]
    progress: dict[str, Any] = {
        "asked_at": asked_at, "done": len(alive) - len(pending), "total": len(alive), "current": None, "since": None,
        "error": previous.get("error"),
    }
    if progress["error"]:
        return progress | {"current": previous.get("current")}, None
    current, since = previous.get("current"), previous.get("since")
    if current is None:  # a controller that stopped right after sending the request did not store it
        adopted = next((m.agent_id for m in pending if m.restarting), None)
        if adopted is not None:
            return progress | {"current": adopted, "since": now_ms}, None
    if current is not None:
        member = next((m for m in members if m.agent_id == current), None)
        back = member is not None and member.started_ms > asked_at and member.status == "Available"
        waited = now_ms - int(since or now_ms)
        # Not registered is the restart itself while its pod is not ready; with every pod ready, that pod is gone.
        replaced = member is None and ready and waited >= GONE_MS
        if not back and not replaced:
            progress |= {"current": current, "since": since, "total": max(len(alive), int(previous.get("total") or 0))}
            if member is not None and member.status == "Available" and not member.restarting:
                progress["error"] = f"{current}: the restart was cancelled"
            elif waited >= timeout_ms + RETURN_MS:
                progress["error"] = f"{current} did not come back"
            return progress, None
    if not pending or not ready:
        return progress, None
    chosen = min(pending, key=lambda m: (m.in_flight, m.agent_id)).agent_id
    return progress | {"current": chosen, "since": now_ms}, chosen


def _keda(spec: PoolSpec, desired: Mapping[str, Any], workload: Workload) -> tuple[int, int] | None:
    assert spec.min_replicas is not None and spec.max_replicas is not None  # checked by the configuration
    want = (int(desired.get("min_replicas") or spec.min_replicas),
            int(desired.get("max_replicas") or spec.max_replicas))
    return None if want == (workload.min_replicas, workload.max_replicas) else want


def _size(
    spec: PoolSpec, desired: Mapping[str, Any], workload: Workload, members: Sequence[Member], last: Mapping[str, Any],
    now_ms: int, timeout_ms: int,
) -> Plan:
    """The part of the plan about the number of replicas."""
    if spec.mode == "keda":
        return Plan({"phase": STABLE}, bounds=_keda(spec, desired, workload))
    target = int(desired.get("replicas") or spec.replicas)
    if target < workload.replicas:
        return _shrink(workload, target, members, last, now_ms, timeout_ms)
    if target > workload.replicas:
        return Plan({"phase": GROWING}, scale_to=target)
    observed: dict[str, Any] = {"phase": STABLE if workload.ready >= target else GROWING}
    scaled_at = last.get("scaled_at")
    if scaled_at is None or now_ms - int(scaled_at) >= SETTLE_MS:
        return Plan(observed)
    # The pods are being removed: a Worker that took Jobs again now would only lose them. Never pick new ones here, or
    # the extra pod of a rolling update would be drained and the update would never end.
    leaving = [m for m in members if m.retiring]
    keep = _victims(leaving, sum(m.alive for m in members) - target)
    if keep:
        observed = {"phase": DRAINING}
    return Plan(observed | {"scaled_at": scaled_at}, retire=keep)


def plan(
    spec: PoolSpec,
    desired: Mapping[str, Any] | None,
    workload: Workload,
    members: Sequence[Member],
    last: Mapping[str, Any] | None,
    *,
    now_ms: int,
    drain_timeout: float,
) -> Plan:
    desired, last = desired or {}, last or {}
    timeout_ms = int(drain_timeout * 1000)
    result = _size(spec, desired, workload, members, last, now_ms, timeout_ms)
    observed = {
        **result.observed, "replicas": workload.replicas, "ready": workload.ready, "at_ms": now_ms, "error": None,
        "min_replicas": workload.min_replicas, "max_replicas": workload.max_replicas,
    }
    restart = None
    asked_at = desired.get("restart_at")
    if asked_at is not None:
        if observed["phase"] == STABLE or (last.get("restart") or {}).get("current"):
            progress, restart = _rolling_restart(
                int(asked_at), members, last, now_ms, timeout_ms, observed["phase"] == STABLE
            )
        else:  # resizing: a restart waits, so that never two reasons take Workers away
            progress = last.get("restart") or {"asked_at": int(asked_at), "error": None, "current": None}
        observed["restart"] = progress
        if progress.get("error"):
            observed["phase"], observed["error"] = FAILED, progress["error"]
        elif progress.get("current") and observed["phase"] in (STABLE, GROWING):
            observed["phase"] = RESTARTING
    limit = desired.get("concurrency_limit")
    return replace(
        result,
        observed=observed,
        restart=restart,
        release=frozenset(m.agent_id for m in members if m.retiring) - result.retire,
        limits={m.agent_id: limit for m in members if m.alive and m.pool_limit != limit},
    )


__all__ = ["DRAINING", "FAILED", "GROWING", "RESTARTING", "STABLE", "Member", "Plan", "Workload", "member_pattern",
           "plan"]
