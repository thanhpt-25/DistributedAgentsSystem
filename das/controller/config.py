"""Configuration of ``das controller``: a YAML file plus ``DAS__`` environment variables, like an Agent_Config, but with
only what the controller needs. It holds no API key, LLM key or RabbitMQ credential (das-fleet-control Req 11.3)."""

from __future__ import annotations

import socket
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from das.config.loader import read_config_file, resolve
from das.config.schema import CAPABILITY_PATTERN, RedisConfig
from das.errors import ConfigError, FieldError

POOL_NAME_PATTERN: Final = r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$"
#: Kubernetes shortens the names of the pods of a Deployment with a longer name, and members are told by pod name.
MAX_DEPLOYMENT_NAME: Final = 47


class PoolSpec(BaseModel):
    """One Pool: an entry of ``workers:`` in the Helm values."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(pattern=POOL_NAME_PATTERN)
    deployment: str = Field(pattern=POOL_NAME_PATTERN, max_length=MAX_DEPLOYMENT_NAME)
    capabilities: list[str] = Field(min_length=1)
    #: Used while no Desired_Pool names a size. A KEDA Pool uses min and max instead.
    replicas: int = Field(default=1, ge=1)
    min_replicas: int | None = Field(default=None, ge=1)
    max_replicas: int | None = Field(default=None, ge=1)
    mode: Literal["replicas", "keda"] = "replicas"

    @model_validator(mode="after")
    def _check(self) -> PoolSpec:
        import re

        if any(re.fullmatch(CAPABILITY_PATTERN, c) is None for c in self.capabilities):
            raise ValueError("capabilities holds an invalid name")
        if self.mode == "keda" and (self.min_replicas is None or self.max_replicas is None):
            raise ValueError("min_replicas and max_replicas are required with mode keda")
        return self


class ControllerConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    agent_id: str = Field(default_factory=socket.gethostname, min_length=1)
    redis: RedisConfig
    namespace: str = Field(min_length=1, max_length=63)
    pools: list[PoolSpec] = Field(min_length=1, max_length=100)
    health_port: int = Field(default=8081, ge=0, le=65535)
    #: Seconds between two reconcile passes, and how long a silent controller keeps the lease.
    interval: float = Field(default=5, ge=0.1, le=60)
    lease_duration: float = Field(default=15, ge=1, le=300)
    drain_timeout: int = Field(default=600, ge=1, le=3600)
    max_replicas: int = Field(default=20, ge=1, le=1000)
    kubernetes_url: str = "https://kubernetes.default.svc"

    @model_validator(mode="after")
    def _check(self) -> ControllerConfig:
        if self.lease_duration < 2 * self.interval:
            raise ValueError("lease_duration must be at least twice interval")
        if len({p.name for p in self.pools}) != len(self.pools):
            raise ValueError("pools must have different names")
        redis = self.redis
        if redis.mode == "standalone" and not redis.url:
            raise ValueError("redis.url is required for redis.mode standalone")
        if redis.mode == "sentinel" and not (redis.sentinels and redis.master_name):
            raise ValueError("redis.sentinels and redis.master_name are required for redis.mode sentinel")
        return self


def load_controller_config(path: str | Path, env: Mapping[str, str]) -> ControllerConfig:
    """Raises :class:`ConfigError`, naming fields and never values."""
    values: dict[str, Any] = resolve(read_config_file(Path(path)), env)
    try:
        return ControllerConfig.model_validate(values)
    except ValidationError as exc:
        errors = [
            FieldError(".".join(str(p) for p in e["loc"]) or "controller", e["msg"])
            for e in exc.errors(include_input=False, include_url=False)
        ]
        raise ConfigError(errors, source=str(path), reason="invalid configuration") from None


__all__ = ["MAX_DEPLOYMENT_NAME", "ControllerConfig", "PoolSpec", "load_controller_config"]
