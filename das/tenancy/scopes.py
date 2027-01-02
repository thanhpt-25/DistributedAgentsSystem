"""Scopes, Principal and the route table (Phase 5 Req 2.2, 2.5). Pure: no I/O, no logging.

A call is authenticated once into a :class:`Principal`; :func:`authorize` then decides, from one table
(:data:`ROUTE_SCOPES`), whether that Principal may use the route. The table lists every route explicitly, so it is
the one place to read what each route requires, and a test walks the application's routes against it.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Final, Literal

__all__ = [
    "DEFAULT_TENANT",
    "OPERATOR",
    "PUBLIC",
    "ROUTE_SCOPES",
    "Principal",
    "Requirement",
    "Scope",
    "authorize",
    "can_see",
]


class Scope(StrEnum):
    """What a key may do inside its tenant."""

    SUBMIT = "submit"
    READ = "read"
    ADMIN = "admin"


#: The platform role: not bound to one tenant, holds every Scope. Not a Scope a tenant key can be given.
OPERATOR: Final = "operator"
#: A route that needs no authentication (health checks).
PUBLIC: Final = "public"
#: The implicit tenant of every Request without a ``tenant`` field and of every key no tenant claims (Req 1.2, 3.1).
DEFAULT_TENANT: Final = "default"

Requirement = Scope | Literal["operator", "public"]


@dataclass(frozen=True, slots=True)
class Principal:
    """The result of authenticating a call (Req 2.1)."""

    tenant: str
    scopes: frozenset[Scope]
    operator: bool
    fingerprint: str


def authorize(principal: Principal, requirement: Requirement) -> bool:
    """Whether ``principal`` meets ``requirement``. An Operator holds every Scope and the operator role (Req 2.5)."""
    if requirement == PUBLIC:
        return True
    if requirement == OPERATOR:
        return principal.operator
    return principal.operator or requirement in principal.scopes


def can_see(principal: Principal, tenant: str) -> bool:
    """Whether ``principal`` may see what belongs to ``tenant``: an Operator sees every tenant, anyone else only their
    own (Req 3.2, 5.3). The tenant of a Request never changes after creation, so the answer cannot go stale."""
    return principal.operator or principal.tenant == tenant


_TABLE: dict[tuple[str, str], Requirement] = {
    # submit
    ("POST", "/v1/requests"): Scope.SUBMIT,
    ("POST", "/v1/requests/{request_id}/cancel"): Scope.SUBMIT,
    # read
    ("GET", "/v1/requests"): Scope.READ,
    ("GET", "/v1/requests/{request_id}"): Scope.READ,
    ("GET", "/v1/requests/{request_id}/events"): Scope.READ,
    ("GET", "/v1/agents"): Scope.READ,
    ("GET", "/v1/agents/{agent_id}"): Scope.READ,  # Console v2 Phase B; hidden like the list (Req 2.6)
    ("GET", "/v1/usage"): Scope.READ,
    ("GET", "/v1/openapi.json"): Scope.READ,
    # admin: the caller's own tenant (records of no tenant and of other tenants are not visible, Req 5)
    ("GET", "/v1/admin/dlq"): Scope.ADMIN,
    ("GET", "/v1/admin/dlq/{dead_letter_id}"): Scope.ADMIN,
    ("POST", "/v1/admin/dlq/{dead_letter_id}/replay"): Scope.ADMIN,
    ("POST", "/v1/admin/dlq/{dead_letter_id}/discard"): Scope.ADMIN,
    ("GET", "/v1/admin/events"): Scope.ADMIN,  # Console v2 Phase B Live feed: own tenant; an Operator any or all
    ("GET", "/v1/admin/audit"): Scope.ADMIN,  # Console v2 Phase D1 Audit log: own tenant; an Operator any or all
    # Console v2 Phase D2 Config_Store (das-config-store Req 6): Operators only.
    ("GET", "/v1/admin/config/schema"): OPERATOR,
    ("GET", "/v1/admin/config/agents"): OPERATOR,  # Console v2 Phase D4: every agent's report
    ("GET", "/v1/admin/config/{scope}"): OPERATOR,
    ("PUT", "/v1/admin/config/{scope}"): OPERATOR,
    ("GET", "/v1/admin/config/{scope}/history"): OPERATOR,
    ("POST", "/v1/admin/config/{scope}/rollback"): OPERATOR,
    ("GET", "/v1/admin/agents/{agent_id}/config"): OPERATOR,
    # Console v2 Phase D3 tenants and keys (das-config-store Req 7.2, 8.4): a tenant admin reads its own tenant and
    # manages its own keys within its Scopes; creating tenants and changing their settings is for Operators.
    ("GET", "/v1/admin/tenants"): Scope.ADMIN,
    ("POST", "/v1/admin/tenants"): OPERATOR,
    ("GET", "/v1/admin/tenants/{tenant}/settings"): Scope.ADMIN,
    ("PUT", "/v1/admin/tenants/{tenant}/settings"): OPERATOR,
    ("GET", "/v1/admin/keys"): Scope.ADMIN,
    ("POST", "/v1/admin/keys"): Scope.ADMIN,
    ("POST", "/v1/admin/keys/{fingerprint}/revoke"): Scope.ADMIN,
    ("POST", "/v1/admin/keys/{fingerprint}/rotate"): Scope.ADMIN,
    # operator: the platform
    ("POST", "/v1/admin/agents/{agent_id}/drain"): OPERATOR,
    ("POST", "/v1/admin/agents/{agent_id}/undrain"): OPERATOR,
    ("GET", "/v1/admin/usage"): OPERATOR,
    # operator: Console v2 Phase B (agents and fleet)
    ("GET", "/v1/admin/agents/{agent_id}/jobs"): OPERATOR,
    ("GET", "/v1/admin/capabilities"): OPERATOR,
    ("GET", "/v1/admin/metrics"): OPERATOR,
    # operator: Console v2 Phase E1 (das-fleet-control Req 4.1)
    ("GET", "/v1/admin/agents/{agent_id}/controls"): OPERATOR,
    ("PUT", "/v1/admin/agents/{agent_id}/concurrency"): OPERATOR,
    ("POST", "/v1/admin/agents/{agent_id}/restart"): OPERATOR,
    ("POST", "/v1/admin/capabilities/{capability}/pause"): OPERATOR,
    ("POST", "/v1/admin/capabilities/{capability}/resume"): OPERATOR,
    # operator: Console v2 Phase E2, worker pools (das-fleet-control Req 10.4)
    ("GET", "/v1/admin/pools"): OPERATOR,
    ("GET", "/v1/admin/pools/{name}"): OPERATOR,
    ("PUT", "/v1/admin/pools/{name}"): OPERATOR,
    ("POST", "/v1/admin/pools/{name}/restart"): OPERATOR,
    # operator: Console v2 Phase F2, eval runs (das-quality Req 3, 4, F-D1); platform data of no tenant
    ("POST", "/v1/admin/eval-runs"): OPERATOR,
    ("GET", "/v1/admin/eval-runs"): OPERATOR,
    ("GET", "/v1/admin/eval-runs/{run_id}"): OPERATOR,
    ("DELETE", "/v1/admin/eval-runs/{run_id}"): OPERATOR,
    # public
    ("GET", "/healthz"): PUBLIC,
}

#: ``(METHOD, route template) -> Requirement``, read-only. Templates are the application's ``path_format``.
ROUTE_SCOPES: Final = MappingProxyType(_TABLE)
