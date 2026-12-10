"""The Gateway's key and tenant lookup (Console v2 Phase D3, das-config-store Req 7.1, 8.3, 8.5).

:class:`Keyring` turns a presented key into a Principal and the TenantConfig whose settings apply to it:

1. The configured keys first (``api_keys``, ``admin_api_keys``, ``tenants`` in YAML/env), through the static
   :class:`~das.tenancy.directory.KeyDirectory`. They never reach Redis and cannot be revoked by the API (Req 8.5).
2. Then, only for a key shaped like a Managed_Key (``das_`` + 43 characters), its record at ``das:keys:{sha256}``.
   A revoked or expired record is refused.

Records and run-time tenant settings are cached for at most :data:`CACHE_TTL` seconds, and the whole cache is dropped
on any message on ``das:keys:changed`` or ``das:config:changed``, so a revocation reaches every Gateway within 5 s
even when a message is lost (Req 8.3). A configured tenant wins over a run-time tenant of the same id (Req 7.1).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any, Final

from pydantic import ValidationError

from das.clock import Clock, SystemClock
from das.config.schema import TenantConfig, TenantDocument
from das.observability import get_logger
from das.state import keys
from das.state.store import StateStore
from das.tenancy.directory import KeyDirectory
from das.tenancy.managed import KeyRecord, is_managed_key, key_digest, tenant_scope
from das.tenancy.scopes import DEFAULT_TENANT, Principal

log = get_logger(__name__)

#: Longest time a cached record or tenant may be used (Req 8.3).
CACHE_TTL: Final = 5.0
#: Entries kept before the cache is dropped whole (bounds the memory unknown keys can take).
MAX_ENTRIES: Final = 4096

Bounded = Callable[[Awaitable[Any]], Awaitable[Any]]
Identity = tuple[Principal, TenantConfig | None]


async def _plain(op: Awaitable[Any]) -> Any:
    return await op


class Keyring:
    def __init__(
        self,
        directory: KeyDirectory,
        tenants: Sequence[TenantConfig] = (),
        store: StateStore | None = None,
        *,
        bounded: Bounded = _plain,
        clock: Clock | None = None,
        ttl: float = CACHE_TTL,
    ) -> None:
        self._directory = directory
        self._configured = {t.id: t for t in tenants}
        self._store = store
        self._bounded = bounded
        self._clock = clock or SystemClock()
        self._ttl = ttl
        self._records: dict[str, tuple[float, KeyRecord | None]] = {}
        self._tenants: dict[str, tuple[float, TenantConfig]] = {}

    @property
    def configured_tenants(self) -> dict[str, TenantConfig]:
        return dict(self._configured)

    def static(self, key: str | None) -> Principal | None:
        """The Principal of a configured key, or ``None``."""
        return self._directory.resolve(key)

    def invalidate(self) -> None:
        """Drop every cached record and tenant (on a change message)."""
        self._records.clear()
        self._tenants.clear()

    def _fresh(self, entry: tuple[float, Any] | None) -> bool:
        return entry is not None and self._clock.monotonic() < entry[0]

    def _remember(self, cache: dict[str, Any], name: str, value: Any) -> None:
        if len(cache) >= MAX_ENTRIES:
            cache.clear()
        cache[name] = (self._clock.monotonic() + self._ttl, value)

    async def record(self, digest: str) -> KeyRecord | None:
        """The Managed_Key record named by ``digest``, from the cache when fresh."""
        cached = self._records.get(digest)
        if cached is not None and self._fresh(cached):
            return cached[1]
        if self._store is None:
            return None
        fields = await self._bounded(self._store.key_record(digest))
        record = KeyRecord.from_hash(fields) if fields else None
        self._remember(self._records, digest, record)
        return record

    async def tenant(self, tenant: str) -> TenantConfig | None:
        """The TenantConfig of ``tenant``: the configured one, else the run-time document (defaults when it has
        none). ``None`` for the Default_Tenant, whose settings are ``client_limits.default`` alone."""
        configured = self._configured.get(tenant)
        if configured is not None:
            return configured
        if tenant == DEFAULT_TENANT:
            return None
        cached = self._tenants.get(tenant)
        if cached is not None and self._fresh(cached):
            return cached[1]
        document = TenantDocument()
        if self._store is not None:
            scope = tenant_scope(tenant)
            version = await self._bounded(self._store.config_active(scope))
            raw = await self._bounded(self._store.config_document(scope, version)) if version else None
            if raw is not None:
                try:
                    document = TenantDocument.model_validate(raw)
                except ValidationError as exc:
                    log.warning("tenant settings ignored", tenant=tenant, version=version,
                                errors=exc.error_count())
        config = document.as_tenant(tenant)
        self._remember(self._tenants, tenant, config)
        return config

    async def identify(self, key: str | None) -> Identity | None:
        """The Principal of ``key`` and its tenant's TenantConfig; ``None`` for an unknown, revoked or expired key."""
        principal = self._directory.resolve(key)
        if principal is not None:
            return principal, self._configured.get(principal.tenant)
        if not is_managed_key(key) or self._store is None:
            return None
        assert key is not None  # is_managed_key
        record = await self.record(key_digest(key))
        if record is None or not record.usable(datetime.fromtimestamp(self._clock.now(), tz=UTC)):
            return None
        return record.principal(), await self.tenant(record.tenant)

    async def run(self, stop: asyncio.Event) -> None:
        """Drop the cache on every change message until ``stop`` is set. Without the channel the TTL alone bounds
        how stale an answer can be, so a failure here is only logged."""
        if self._store is None:
            return
        pubsub: Any = None
        try:
            pubsub = self._store.client.pubsub()
            await pubsub.subscribe(keys.KEYS_CHANGED, keys.CONFIG_CHANGED)
            while not stop.is_set():
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message is not None:
                    self.invalidate()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the TTL still bounds staleness
            log.warning("key change channel lost; cached keys expire by age only", error=type(exc).__name__)
        finally:
            if pubsub is not None:
                try:
                    await pubsub.aclose()
                except Exception:  # noqa: BLE001, S110 - closing on the way out
                    pass


__all__ = ["CACHE_TTL", "Keyring"]
