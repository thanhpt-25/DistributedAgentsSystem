"""Tenants and keys endpoints (Console v2 Phase D3, das-config-store Req 7, 8).

- ``GET  /v1/admin/tenants``: every tenant (an Operator) or the caller's own (a tenant admin)
- ``POST /v1/admin/tenants``: ``{"id", "document"?, "note"?}``, a run-time tenant (Operator)
- ``GET  /v1/admin/tenants/{tenant}/settings``: its settings and where they come from; ``ETag`` for a run-time tenant
- ``PUT  /v1/admin/tenants/{tenant}/settings``: ``If-Match``, ``{"document", "note"?}`` (Operator, run-time tenants)
- ``GET  /v1/admin/keys``: the keys of one tenant (``?tenant=``, an Operator only) or of the caller's tenant
- ``POST /v1/admin/keys``: ``{"tenant"?, "scopes", "expires_in_days"?, "note"?}``, a new Managed_Key, returned once
- ``POST /v1/admin/keys/{fingerprint}/revoke`` and ``.../rotate``

A tenant admin works only in their own tenant and never beyond the Scopes they hold (Q9, :func:`may_issue`); another
tenant's key or tenant answers exactly like a missing one. A configured key (YAML/env) is listed but cannot be revoked
or rotated here (Req 8.5). Each change is audited by the AuditMiddleware (Req 8.4); a response that carries a key
value is ``Cache-Control: no-store`` and the value is never logged or stored (Req 8.1).
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from pydantic import SecretStr, ValidationError

from das.clock import Clock, SystemClock
from das.config.storable import MAX_DOCUMENT_BYTES, MAX_NOTE_LENGTH
from das.config.schema import DEFAULT_TENANT_ID, TENANT_ID_PATTERN, TenantConfig, TenantDocument
from das.gateway.config_routes import parse_body, parse_if_match
from das.gateway.keyring import Keyring
from das.ops.keys import key_fingerprint
from das.state.store import StateStore
from das.tenancy.managed import KeyRecord, key_digest, may_issue, new_key, parse_scopes, tenant_scope
from das.tenancy.scopes import Principal, Scope, can_see

Bounded = Callable[..., Awaitable[Any]]

_TENANT_RE: Final = re.compile(TENANT_ID_PATTERN)
_FINGERPRINT_RE: Final = re.compile(r"[0-9a-f]{8}")
#: New keys drawn before giving up on a fingerprint that is already taken (8 hex characters: a clash is rare).
KEY_ATTEMPTS: Final = 5
MAX_LIFETIME_DAYS: Final = 3650
NOT_FOUND: Final = {"error": "not_found"}
NO_STORE: Final = {"Cache-Control": "no-store"}
_UNCLAIMED: Final = ("read", "submit")


@dataclass(frozen=True, slots=True)
class ConfiguredKey:
    """A key from YAML/env, by fingerprint only (Req 8.5)."""

    fingerprint: str
    tenant: str | None  # None: an Admin_API_Key (the Operator role)
    scopes: tuple[str, ...]
    operator: bool

    def view(self) -> dict[str, Any]:
        return {
            "fingerprint": self.fingerprint,
            "tenant": self.tenant,
            "scopes": list(self.scopes),
            "operator": self.operator,
            "source": "config",
            "state": "active",
        }


def configured_keys(
    api_keys: Iterable[SecretStr | str], admin_keys: Iterable[SecretStr | str], tenants: Sequence[TenantConfig]
) -> dict[str, ConfiguredKey]:
    """Every configured key by fingerprint: Operator keys, tenant keys and Default_Tenant keys (pure)."""

    def fingerprints(values: Iterable[SecretStr | str]) -> list[str]:
        raw = (v.get_secret_value() if isinstance(v, SecretStr) else v for v in values)
        return [key_fingerprint(r.encode("utf-8")) for r in raw if r]

    found: dict[str, ConfiguredKey] = {}
    claims = {k.fingerprint: (t.id, tuple(sorted(k.scopes))) for t in tenants for k in t.keys}
    for fp in fingerprints(api_keys):
        tenant, scopes = claims.get(fp, (DEFAULT_TENANT_ID, _UNCLAIMED))
        found[fp] = ConfiguredKey(fp, tenant, scopes, False)
    for fp, (tenant, scopes) in claims.items():
        found.setdefault(fp, ConfiguredKey(fp, tenant, scopes, False))
    for fp in fingerprints(admin_keys):
        found[fp] = ConfiguredKey(fp, None, tuple(sorted(s.value for s in Scope)), True)
    return found


def document_problems(exc: ValidationError) -> JSONResponse:
    errors = [{"field": ".".join(str(p) for p in e["loc"]) or "document", "reason": e["msg"]} for e in exc.errors()]
    return JSONResponse(status_code=422, content={"error": "invalid_document", "errors": errors})


def _bad(error: str, parameter: str, code: int = status.HTTP_400_BAD_REQUEST) -> JSONResponse:
    return JSONResponse(status_code=code, content={"error": error, "parameter": parameter})


def _not_found() -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=dict(NOT_FOUND))


def _lifetime_ms(raw: object) -> int | None:
    """Milliseconds of ``expires_in_days`` (absent: 0, never expires), or ``None`` when invalid."""
    if raw is None:
        return 0
    if not isinstance(raw, int) or isinstance(raw, bool) or not 1 <= raw <= MAX_LIFETIME_DAYS:
        return None
    return raw * 86_400_000


def register_tenant_routes(
    router: APIRouter,
    *,
    store: StateStore,
    bounded: Bounded,
    keyring: Keyring,
    api_keys: Iterable[SecretStr | str] = (),
    admin_keys: Iterable[SecretStr | str] = (),
    clock: Clock | None = None,
    token_bytes: Callable[[int], bytes] | None = None,
) -> None:
    """The tenants and keys routes on the ``/v1/admin`` router (Req 7.2, 8.4)."""
    clock = clock or SystemClock()
    configured = keyring.configured_tenants
    static = configured_keys(api_keys, admin_keys, list(configured.values()))
    draw = (lambda: new_key(token_bytes)) if token_bytes is not None else new_key

    def now() -> datetime:
        return datetime.fromtimestamp(clock.now(), tz=UTC)

    async def source_of(tenant: str) -> str | None:
        """Where ``tenant`` is defined: ``default``, ``config`` (YAML wins, Req 7.1), ``store`` or ``None``."""
        if tenant == DEFAULT_TENANT_ID:
            return "default"
        if tenant in configured:
            return "config"
        return "store" if await bounded(store.tenant_exists(tenant)) else None

    # ------------------------------------------------------------------ tenants

    @router.get("/tenants")
    async def tenants_list(request: Request) -> Any:
        principal: Principal = request.state.principal
        items = [{"id": DEFAULT_TENANT_ID, "source": "default"}]
        items += [{"id": t, "source": "config"} for t in sorted(configured)]
        items += [{"id": t, "source": "store"} for t in await bounded(store.tenant_ids()) if t not in configured]
        return {"items": [i for i in items if can_see(principal, str(i["id"]))]}

    @router.post("/tenants", status_code=status.HTTP_201_CREATED)
    async def tenants_create(request: Request) -> Any:
        principal: Principal = request.state.principal
        body, error = parse_body(await request.body(), "id")
        if error is not None or body is None:
            return error
        tenant = body["id"]
        if not isinstance(tenant, str) or _TENANT_RE.fullmatch(tenant) is None:
            return _bad("invalid_request", "id")
        raw = body.get("document")
        if raw is not None and not isinstance(raw, dict):
            return _bad("invalid_request", "document")
        try:
            document = TenantDocument.model_validate(raw or {})
        except ValidationError as exc:
            return document_problems(exc)
        if tenant == DEFAULT_TENANT_ID or tenant in configured or not await bounded(store.tenant_create(tenant)):
            return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "tenant_exists"})
        version = 0
        if raw:
            _, version = await bounded(store.config_put(
                tenant_scope(tenant), 0, document.model_dump(mode="json", exclude_defaults=True),
                {"fingerprint": principal.fingerprint, "note": body.get("note"), "action": "create",
                 "from_version": None}))
        keyring.invalidate()
        return JSONResponse(status_code=status.HTTP_201_CREATED,
                            content={"id": tenant, "source": "store", "version": version})

    @router.get("/tenants/{tenant}/settings")
    async def tenant_settings(request: Request, tenant: str) -> Any:
        principal: Principal = request.state.principal
        if _TENANT_RE.fullmatch(tenant) is None or not can_see(principal, tenant):
            return _not_found()
        source = await source_of(tenant)
        if source is None:
            return _not_found()
        if source == "default":
            return {"tenant": tenant, "source": source, "version": None, "document": {}}
        if source == "config":
            config = configured[tenant]
            document = TenantDocument(settings=config.settings, max_active_requests=config.max_active_requests,
                                      default_priority=config.default_priority, max_priority=config.max_priority)
            return {"tenant": tenant, "source": source, "version": None,
                    "document": document.model_dump(mode="json", exclude_none=True)}
        scope = tenant_scope(tenant)
        version = await bounded(store.config_active(scope))
        stored = await bounded(store.config_document(scope, version)) if version else None
        return JSONResponse(
            content={"tenant": tenant, "source": source, "version": version, "document": stored or {}},
            headers={"ETag": f'"{version}"'},
        )

    @router.put("/tenants/{tenant}/settings")
    async def tenant_settings_put(request: Request, tenant: str) -> Any:
        principal: Principal = request.state.principal
        if _TENANT_RE.fullmatch(tenant) is None:
            return _not_found()
        source = await source_of(tenant)
        if source is None:
            return _not_found()
        if source != "store":  # a configured tenant is changed in its configuration, and wins anyway (Req 7.1)
            return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "tenant_not_managed"})
        expected = parse_if_match(request.headers.get("if-match"))
        if expected is None:
            return _bad("precondition_required", "If-Match", status.HTTP_428_PRECONDITION_REQUIRED)
        body, error = parse_body(await request.body(), "document")
        if error is not None or body is None:
            return error
        raw = body["document"]
        if not isinstance(raw, dict):
            return _bad("invalid_request", "document")
        try:
            document = TenantDocument.model_validate(raw)
        except ValidationError as exc:
            return document_problems(exc)
        ok, version = await bounded(store.config_put(
            tenant_scope(tenant), expected, document.model_dump(mode="json", exclude_defaults=True),
            {"fingerprint": principal.fingerprint, "note": body.get("note"), "action": "put", "from_version": None}))
        if not ok:
            return JSONResponse(status_code=status.HTTP_409_CONFLICT,
                                content={"error": "version_conflict", "current": version})
        keyring.invalidate()
        return JSONResponse(content={"tenant": tenant, "version": version}, headers={"ETag": f'"{version}"'})

    # ------------------------------------------------------------------ keys

    async def visible_record(principal: Principal, fingerprint: str) -> tuple[str, KeyRecord] | JSONResponse:
        """The digest and record of a Managed_Key the caller may change, or the answer to give."""
        if _FINGERPRINT_RE.fullmatch(fingerprint) is None:
            return _not_found()
        known = static.get(fingerprint)
        if known is not None:
            if principal.operator or (known.tenant is not None and can_see(principal, known.tenant)):
                return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "key_not_managed"})
            return _not_found()
        digest = await bounded(store.key_digest_of(fingerprint))
        fields = await bounded(store.key_record(digest)) if digest else None
        record = KeyRecord.from_hash(fields) if fields else None
        if digest is None or record is None or not can_see(principal, record.tenant):
            return _not_found()
        if not may_issue(principal, record.tenant, record.scopes):
            return JSONResponse(status_code=status.HTTP_403_FORBIDDEN,
                                content={"error": "forbidden", "parameter": "scopes"})
        return digest, record

    async def issue(
        principal: Principal, tenant: str, scopes: frozenset[Scope], lifetime_ms: int, require_tenant: bool,
        rotate_digest: str | None = None,
    ) -> JSONResponse:
        for _ in range(KEY_ATTEMPTS):
            key = draw()
            digest = key_digest(key)
            fingerprint = digest[:8]
            if fingerprint in static:
                continue
            code, created_at, expires_at = await bounded(store.key_put(
                digest=digest, fingerprint=fingerprint, tenant=tenant, scopes=[s.value for s in scopes],
                lifetime_ms=lifetime_ms, created_by=principal.fingerprint, require_tenant=require_tenant,
                rotate_digest=rotate_digest))
            if code == "FINGERPRINT_TAKEN":
                continue
            if code == "NO_TENANT":
                return _not_found()
            if code == "NOT_FOUND":
                return _not_found()
            if code == "KEY_REVOKED":
                return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "key_revoked"})
            keyring.invalidate()
            record = KeyRecord(fingerprint, tenant, scopes, created_at or "", principal.fingerprint, expires_at)
            return JSONResponse(status_code=status.HTTP_201_CREATED, content={"key": key, **record.view(now())},
                                headers=dict(NO_STORE))
        return JSONResponse(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content={"error": "key_unavailable"})

    @router.get("/keys")
    async def keys_list(request: Request) -> Any:
        principal: Principal = request.state.principal
        values = request.query_params.getlist("tenant")
        if len(values) > 1 or (values and (not principal.operator or _TENANT_RE.fullmatch(values[0]) is None)):
            return _bad("invalid_query", "tenant")
        tenant = values[0] if values else (None if principal.operator else principal.tenant)
        at = now()
        items = [
            k.view() for k in static.values()
            if (tenant is None and principal.operator) or (k.tenant is not None and k.tenant == tenant)
        ]
        for fields in await bounded(store.key_records(tenant)):
            record = KeyRecord.from_hash(fields)
            if record is not None and can_see(principal, record.tenant):
                items.append(record.view(at))
        items.sort(key=lambda i: (str(i.get("tenant") or ""), str(i.get("created_at") or ""), str(i["fingerprint"])))
        return {"tenant": tenant, "items": items}

    @router.post("/keys", status_code=status.HTTP_201_CREATED)
    async def keys_create(request: Request) -> Any:
        principal: Principal = request.state.principal
        body, error = parse_body(await request.body(), "scopes")
        if error is not None or body is None:
            return error
        tenant = body.get("tenant", principal.tenant)
        if not isinstance(tenant, str) or _TENANT_RE.fullmatch(tenant) is None:
            return _bad("invalid_request", "tenant")
        scopes = parse_scopes(body["scopes"])
        if scopes is None:
            return _bad("invalid_request", "scopes")
        lifetime = _lifetime_ms(body.get("expires_in_days"))
        if lifetime is None:
            return _bad("invalid_request", "expires_in_days")
        if not can_see(principal, tenant):
            return _not_found()
        if not may_issue(principal, tenant, scopes):
            return JSONResponse(status_code=status.HTTP_403_FORBIDDEN,
                                content={"error": "forbidden", "parameter": "scopes"})
        known = tenant == DEFAULT_TENANT_ID or tenant in configured
        return await issue(principal, tenant, scopes, lifetime, require_tenant=not known)

    @router.post("/keys/{fingerprint}/revoke")
    async def keys_revoke(request: Request, fingerprint: str) -> Any:
        principal: Principal = request.state.principal
        found = await visible_record(principal, fingerprint)
        if isinstance(found, JSONResponse):
            return found
        digest, record = found
        revoked_at = await bounded(store.key_revoke(digest, fingerprint, principal.fingerprint))
        if revoked_at is None:
            return _not_found()
        keyring.invalidate()
        if record.revoked_at is None:
            record = KeyRecord(record.fingerprint, record.tenant, record.scopes, record.created_at, record.created_by,
                               record.expires_at, revoked_at, principal.fingerprint)
        return record.view(now())

    @router.post("/keys/{fingerprint}/rotate", status_code=status.HTTP_201_CREATED)
    async def keys_rotate(request: Request, fingerprint: str) -> Any:
        principal: Principal = request.state.principal
        body, error = _optional_body(await request.body())
        if error is not None or body is None:
            return error
        lifetime = _lifetime_ms(body.get("expires_in_days"))
        if lifetime is None:
            return _bad("invalid_request", "expires_in_days")
        found = await visible_record(principal, fingerprint)
        if isinstance(found, JSONResponse):
            return found
        digest, record = found
        if record.revoked_at is not None:
            return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "key_revoked"})
        known = record.tenant == DEFAULT_TENANT_ID or record.tenant in configured
        return await issue(principal, record.tenant, record.scopes, lifetime, require_tenant=not known,
                           rotate_digest=digest)


def _optional_body(raw: bytes) -> tuple[Mapping[str, Any] | None, JSONResponse | None]:
    """An optional JSON object body (``{}`` when empty) with an optional ``note``."""
    if len(raw) > MAX_DOCUMENT_BYTES:
        return None, _bad("invalid_request", "body")
    try:
        body = json.loads(raw) if raw.strip() else {}
    except ValueError:
        return None, _bad("invalid_request", "body")
    if not isinstance(body, dict):
        return None, _bad("invalid_request", "body")
    note = body.get("note")
    if note is not None and (not isinstance(note, str) or len(note) > MAX_NOTE_LENGTH):
        return None, _bad("invalid_request", "note")
    return body, None


__all__ = ["ConfiguredKey", "configured_keys", "register_tenant_routes"]
