"""Tenants and keys created at run time (Console v2 Phase D3, das-config-store Req 7, 8). Pure: no I/O, no logging.

A Managed_Key is a key the Admin_API created: 256 random bits, prefixed ``das_`` (Req 8.2). Redis keeps only its
SHA-256 digest (``das:keys:{sha256}``) and its record, never the value (Req 8.1). Its Key_Fingerprint is the first 8
hex characters of the same digest, as for every other key, so the audit log and the indexes name it the same way.

A run-time tenant is an id in ``das:tenants`` whose settings are the ``tenant:{t}`` Config_Scope (Req 7.1).
"""

from __future__ import annotations

import base64
import hashlib
import secrets
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from das.tenancy.scopes import Principal, Scope

__all__ = [
    "KEY_PREFIX",
    "KeyRecord",
    "is_managed_key",
    "key_digest",
    "may_issue",
    "new_key",
    "parse_scopes",
    "tenant_scope",
]

#: Every Managed_Key starts with this (Req 8.2); a presented key without it is never looked up in Redis.
KEY_PREFIX: Final = "das_"
#: 256 random bits (Req 8.2).
KEY_BYTES: Final = 32
#: Length of a Managed_Key: the prefix and 43 base64url characters (no padding).
KEY_LENGTH: Final = len(KEY_PREFIX) + 43


def new_key(token_bytes: Callable[[int], bytes] = secrets.token_bytes) -> str:
    """A new Managed_Key value: ``das_`` and 256 random bits in base64url without padding."""
    raw = token_bytes(KEY_BYTES)
    return KEY_PREFIX + base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def is_managed_key(key: str | None) -> bool:
    """Whether ``key`` has the shape of a Managed_Key (only those are looked up in Redis)."""
    return key is not None and len(key) == KEY_LENGTH and key.startswith(KEY_PREFIX)


def key_digest(key: str) -> str:
    """The full SHA-256 hex digest of a key, the name of its record; its first 8 characters are its fingerprint."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def tenant_scope(tenant: str) -> str:
    """The Config_Scope holding a run-time tenant's settings (Req 7.1)."""
    return f"tenant:{tenant}"


def parse_scopes(raw: object) -> frozenset[Scope] | None:
    """The Scopes a request body names: a non-empty list of distinct known Scopes, or ``None`` when it is not one."""
    if not isinstance(raw, list) or not raw or len(raw) > len(Scope):
        return None
    values = set()
    for item in raw:
        if not isinstance(item, str) or item not in Scope.__members__.values() or item in values:
            return None
        values.add(item)
    return frozenset(Scope(v) for v in values)


def may_issue(principal: Principal, tenant: str, scopes: Iterable[Scope]) -> bool:
    """Whether ``principal`` may create, rotate or revoke a key of ``tenant`` holding ``scopes`` (Req 8.4, Q9).

    An Operator may, for any tenant. A tenant admin only in their own tenant and only with Scopes they hold, so no key
    can give more than its issuer has.
    """
    if principal.operator:
        return True
    return Scope.ADMIN in principal.scopes and tenant == principal.tenant and set(scopes) <= principal.scopes


def _instant(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class KeyRecord:
    """The stored record of one Managed_Key (Req 8.1). Times are ISO-8601 UTC text, as the scripts write them."""

    fingerprint: str
    tenant: str
    scopes: frozenset[Scope]
    created_at: str
    created_by: str | None = None
    expires_at: str | None = None
    revoked_at: str | None = None
    revoked_by: str | None = None

    @classmethod
    def from_hash(cls, fields: Mapping[str, str]) -> KeyRecord | None:
        """The record of a ``das:keys:{sha256}`` hash, or ``None`` for a malformed one (never trusted as a key)."""
        fingerprint = fields.get("fingerprint")
        tenant = fields.get("tenant")
        created_at = fields.get("created_at")
        scopes = parse_scopes((fields.get("scopes") or "").split(",") if fields.get("scopes") else None)
        if not fingerprint or not tenant or not created_at or scopes is None:
            return None
        return cls(
            fingerprint=fingerprint,
            tenant=tenant,
            scopes=scopes,
            created_at=created_at,
            created_by=fields.get("created_by") or None,
            expires_at=fields.get("expires_at") or None,
            revoked_at=fields.get("revoked_at") or None,
            revoked_by=fields.get("revoked_by") or None,
        )

    def usable(self, now: datetime) -> bool:
        """Whether the key may authenticate at ``now`` (an aware datetime): not revoked, not expired."""
        if self.revoked_at:
            return False
        expires = _instant(self.expires_at)
        return expires is None or now < expires

    def principal(self) -> Principal:
        return Principal(self.tenant, self.scopes, False, self.fingerprint)

    def view(self, now: datetime) -> dict[str, object]:
        """The record as the Admin_API shows it; never the key."""
        state = "revoked" if self.revoked_at else ("active" if self.usable(now) else "expired")
        return {
            "fingerprint": self.fingerprint,
            "tenant": self.tenant,
            "scopes": sorted(s.value for s in self.scopes),
            "operator": False,
            "source": "store",
            "state": state,
            "created_at": self.created_at,
            "created_by": self.created_by,
            "expires_at": self.expires_at,
            "revoked_at": self.revoked_at,
            "revoked_by": self.revoked_by,
        }
