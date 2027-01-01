"""What a Config_Version may hold, and how it layers onto an agent's configuration (Console v2 Phase D2,
das-config-store Req 4, 5).

A Config_Version is a partial Agent_Config: a nested mapping whose leaves are only the paths of :data:`STORABLE`. Each
storable path has a Field_Mode: ``hot`` fields are meant to be applied by a running agent (Phase D2b), ``restart``
fields at its next start. Everything else (the role, every network address, transport, port, key and secret, tenants,
metrics and tracing) stays in env and file: the bootstrap a Redis outage must never take away, and anything a write
through the Gateway must never reach (Req 4.5, 5.2).

Precedence (Q10): env > ``role:{role}`` > ``global`` > file > default. A section that only some roles use
(:data:`ROLE_SECTIONS`: a Gateway has no LLM, only a Worker has tools) is dropped from a layer for the other roles.

Everything here is pure.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Iterator, Mapping, Sequence
from typing import Any, Final, Literal

from das.config.schema import AgentConfig, validate_config
from das.errors import ConfigError, FieldError

FieldMode = Literal["hot", "restart"]

#: Storable paths and their Field_Mode. A path names a field or a whole section (every leaf below it).
STORABLE: Final[Mapping[str, FieldMode]] = {
    "limits.max_prompt_length": "restart",
    "limits.max_jobs": "hot",
    "limits.planning_retries": "hot",
    "limits.lease_duration": "restart",
    "limits.max_attempts": "hot",
    "limits.base_backoff": "hot",
    "limits.max_backoff": "hot",
    "limits.capability_wait": "hot",
    "limits.job_timeout": "hot",
    "limits.max_replans": "hot",
    "limits.max_message_bytes": "restart",
    "limits.heartbeat_interval": "restart",
    "limits.shutdown_timeout": "restart",
    "limits.request_reply_timeout": "restart",
    "planner": "hot",
    "review": "hot",
    "brief": "hot",
    "worker.handoff_bytes": "hot",
    "worker.report_debug": "hot",
    "worker.capability_descriptions": "restart",
    "llm.model": "restart",
    "llm.capability_models": "restart",
    "llm.fallback_model": "restart",
    "llm.temperature": "hot",
    "llm.max_output_tokens": "hot",
    "llm.timeout": "restart",
    "llm.retry_count": "restart",
    "tools": "restart",
    "pricing": "restart",
    "retention": "restart",
    "client_limits": "hot",
    "events": "restart",
    "webhook": "restart",
    "usage": "restart",
    "gateway.prometheus_url": "restart",
    "gateway.audit_retention_days": "restart",
    "gateway.trace_url": "restart",  # Console v2 Phase C (das-trace-debug Req 1.4)
}

ROLES: Final = ("gateway", "manager", "worker")
#: Sections that only some roles have; every other storable section applies to every role.
ROLE_SECTIONS: Final[Mapping[str, frozenset[str]]] = {
    "llm": frozenset({"manager", "worker"}),
    "worker": frozenset({"worker"}),
    "tools": frozenset({"worker"}),
}
SCOPES: Final = ("global", *(f"role:{r}" for r in ROLES))
_SCOPE_RE: Final = re.compile(r"global|role:(?:gateway|manager|worker)")
MAX_DOCUMENT_BYTES: Final = 262_144
MAX_NOTE_LENGTH: Final = 500


def is_scope(value: str) -> bool:
    return _SCOPE_RE.fullmatch(value) is not None


def scopes_for(role: str) -> tuple[str, str]:
    """The Config_Scopes an agent of ``role`` reads, lowest precedence first."""
    return "global", f"role:{role}"


def storable_root(path: str) -> str | None:
    """The :data:`STORABLE` entry that covers ``path`` (the path itself or a section above it), or ``None``."""
    parts = path.split(".")
    for i in range(len(parts), 0, -1):
        candidate = ".".join(parts[:i])
        if candidate in STORABLE:
            return candidate
    return None


def mode_of(path: str) -> FieldMode | None:
    root = storable_root(path)
    return None if root is None else STORABLE[root]


def leaves(doc: Mapping[str, Any], prefix: str = "") -> Iterator[tuple[str, Any]]:
    """``(dotted path, value)`` for every leaf: a value that is not a mapping, or a mapping at a storable path."""
    for key, value in doc.items():
        path = f"{prefix}{key}"
        if isinstance(value, Mapping) and path not in STORABLE and value:
            yield from leaves(value, f"{path}.")
        else:
            yield path, value


def _set(target: dict[str, Any], path: str, value: Any) -> None:
    node = target
    parts = path.split(".")
    for part in parts[:-1]:
        child = node.get(part)
        if not isinstance(child, dict):
            child = {}
            node[part] = child
        node = child
    node[parts[-1]] = copy.deepcopy(value)


def split_document(doc: Mapping[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """``(the storable part, the paths that are not storable)`` of a document (pure)."""
    kept: dict[str, Any] = {}
    refused: list[str] = []
    for path, value in leaves(doc):
        if storable_root(path) is None:
            refused.append(path)
        else:
            _set(kept, path, value)
    return kept, refused


def overlay(layers: Sequence[Mapping[str, Any]], role: str) -> dict[str, Any]:
    """The layers merged in order (later wins, leaf by leaf), keeping only the storable leaves that apply to
    ``role`` (:data:`ROLE_SECTIONS`)."""
    result: dict[str, Any] = {}
    for layer in layers:
        kept, _ = split_document(layer)
        for path, value in leaves(kept):
            if role not in ROLE_SECTIONS.get(path.split(".", 1)[0], frozenset(ROLES)):
                continue
            _set(result, path, value)
    return result


# --------------------------------------------------------------------------- validation through probes

_PROBE_BASE: Final[dict[str, Any]] = {
    "redis": {"url": "redis://probe:6379/0"},
    "transports": {"jobs": "rabbitmq", "control": "grpc"},
    "rabbitmq": {"url": "amqp://probe:5672/", "management_url": "http://probe:15672"},
    "grpc": {"bind": "0.0.0.0:50051", "advertise_host": "probe", "advertise_port": 50051},
    "llm": {"provider": "ollama", "model": "probe", "base_url": "http://probe:11434"},
}


def probe_file(role: str) -> dict[str, Any]:
    """A minimal valid configuration of ``role``, to validate a document against."""
    base = copy.deepcopy(_PROBE_BASE)
    if role == "gateway":
        return {"role": role, "redis": base["redis"], "api_keys": ["probe-key-0000000001"]}
    probe = {"role": role, **base}
    if role == "worker":
        probe["worker"] = {"capabilities": ["probe"]}
    return probe


def apply_layers(file_values: Mapping[str, Any], layers: Sequence[Mapping[str, Any]], role: str) -> dict[str, Any]:
    """File values with the layers applied (before env, which the loader applies last)."""
    from das.config.loader import deep_merge

    return deep_merge(file_values, overlay(layers, role))


def stored_overrides(doc: Mapping[str, Any]) -> frozenset[str]:
    """The fingerprints of the ``client_limits.overrides`` a stored document (or overlay) sets."""
    limits = doc.get("client_limits")
    overrides = limits.get("overrides") if isinstance(limits, Mapping) else None
    if not isinstance(overrides, list):
        return frozenset()
    return frozenset(o["fingerprint"] for o in overrides
                     if isinstance(o, Mapping) and isinstance(o.get("fingerprint"), str))


def document_errors(scope: str, doc: Mapping[str, Any]) -> list[FieldError]:
    """Why ``doc`` cannot be stored at ``scope``: non-storable paths, then the schema's errors on each role the scope
    reaches, validated over a minimal configuration of that role (Req 4.4, 4.5). Empty when it can be stored."""
    if not is_scope(scope):
        return [FieldError("scope", "must be global or role:gateway|manager|worker")]
    _, refused = split_document(doc)
    errors = [FieldError(p, "not storable: set it in env or the config file") for p in refused]
    if errors:
        return errors
    roles = ROLES if scope == "global" else (scope.split(":", 1)[1],)
    seen: set[tuple[str, str]] = set()
    for role in roles:
        try:
            validate_config(apply_layers(probe_file(role), [doc], role), stored_overrides(doc))
        except ConfigError as exc:
            for err in exc.errors:
                if (err.field, err.reason) not in seen:
                    seen.add((err.field, err.reason))
                    errors.append(err)
    return errors


# --------------------------------------------------------------------------- effective configuration


def _paths_set(values: Mapping[str, Any], prefix: str = "") -> set[str]:
    """The leaf paths ``values`` sets (a mapping is descended into; a list or scalar is a leaf)."""
    out: set[str] = set()
    for key, value in values.items():
        path = f"{prefix}{key}"
        if isinstance(value, Mapping) and value:
            out |= _paths_set(value, f"{path}.")
        else:
            out.add(path)
    return out


def _source(path: str, sets: Sequence[tuple[str, set[str]]]) -> str:
    parts = path.split(".")
    covering = {".".join(parts[: i + 1]) for i in range(len(parts))}
    below = path + "."
    for name, paths in sets:
        if covering & paths or any(p.startswith(below) for p in paths):
            return name
    return "default"


def effective_view(
    config: AgentConfig,
    *,
    env_values: Mapping[str, Any],
    redis_values: Mapping[str, Any],
    file_values: Mapping[str, Any],
    secrets: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Every leaf of ``config`` with its value and source, ``env`` > ``redis`` > ``file`` > ``default`` (Req 6.3).

    Secret fields are dumped by pydantic as ``"**********"``; a URL's password and any of ``secrets`` found inside
    another string are masked the same way, so the view never carries a credential.
    """
    dump = config.model_dump(mode="json")
    sets = [("env", _paths_set(env_values)), ("redis", _paths_set(redis_values)), ("file", _paths_set(file_values))]
    return [
        {"path": path, "value": _masked(value, secrets), "source": _source(path, sets), "mode": mode_of(path)}
        for path, value in _all_leaves(dump)
    ]


MASK: Final = "**********"
_USERINFO: Final = re.compile(r"(://[^/@:\s]*:)[^/@\s]+@")


def _masked(value: Any, secrets: Sequence[str]) -> Any:
    if isinstance(value, list):
        return [_masked(v, secrets) for v in value]
    if not isinstance(value, str):
        return value
    value = _USERINFO.sub(lambda m: f"{m.group(1)}{MASK}@", value)
    for secret in secrets:
        if secret and secret in value:
            value = value.replace(secret, MASK)
    return value


def config_report(
    config: AgentConfig,
    *,
    env: Mapping[str, str],
    applied: Mapping[str, Any],
    file_values: Mapping[str, Any],
    versions: Mapping[str, int],
    secrets: Sequence[str] = (),
    pending_restart: Sequence[str] = (),
) -> dict[str, Any]:
    """The report an agent keeps at ``das:agentconfig:{id}`` (Req 6.3): its Config_Versions, the ``restart`` fields
    that changed since it started (not applied yet) and :func:`effective_view`."""
    from das.config.loader import resolve

    return {
        "agent_id": str(config.agent_id),
        "role": config.role,
        "config_versions": dict(versions),
        "pending_restart": list(pending_restart),
        "fields": effective_view(
            config, env_values=resolve({}, env), redis_values=applied, file_values=file_values, secrets=secrets
        ),
    }


def changed_fields(old: AgentConfig, new: AgentConfig) -> tuple[list[str], list[str]]:
    """``(hot paths, restart paths)`` of the storable leaves whose value differs between ``old`` and ``new`` (pure;
    Req 5.3). A leaf outside :data:`STORABLE` never counts: only the Config_Store changes between two loads."""
    before = dict(_all_leaves(old.model_dump(mode="json")))
    after = dict(_all_leaves(new.model_dump(mode="json")))
    hot: list[str] = []
    restart: list[str] = []
    for path in sorted(set(before) | set(after)):
        mode = mode_of(path)
        if mode is None or before.get(path) == after.get(path):
            continue
        (hot if mode == "hot" else restart).append(path)
    return hot, restart


def _all_leaves(doc: Mapping[str, Any], prefix: str = "") -> Iterator[tuple[str, Any]]:
    for key, value in doc.items():
        path = f"{prefix}{key}"
        if isinstance(value, Mapping) and value:
            yield from _all_leaves(value, f"{path}.")
        else:
            yield path, value


__all__ = [
    "MAX_DOCUMENT_BYTES",
    "MAX_NOTE_LENGTH",
    "ROLES",
    "ROLE_SECTIONS",
    "SCOPES",
    "STORABLE",
    "FieldMode",
    "apply_layers",
    "changed_fields",
    "config_report",
    "document_errors",
    "effective_view",
    "is_scope",
    "leaves",
    "mode_of",
    "overlay",
    "probe_file",
    "scopes_for",
    "split_document",
    "storable_root",
]
