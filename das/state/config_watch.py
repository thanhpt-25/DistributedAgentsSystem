"""ConfigWatcher: apply new Config_Versions to a running agent (Console v2 Phase D2b, das-config-store Req 5.3).

The watcher wakes on a ``das:config:changed`` message and, so that a lost message only delays a change, at least once
per ``interval`` (the heartbeat interval). Each time it reads the active versions of the agent's scopes; when they
moved it reloads the configuration exactly as ``das run`` does at start (env > ``role:{role}`` > ``global`` > file >
default), then:

- ``hot`` fields that changed are handed to ``apply`` (the role's hook), and take effect for work started after it;
- ``restart`` fields that changed are logged and listed as ``pending_restart`` in the agent's report;
- a version this agent cannot validate is ignored with a warning, and the agent keeps what it runs (Req 5.4).

The report at ``das:agentconfig:{id}`` is rewritten with the versions now applied. Failures never stop the agent.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Final

from das.clock import Clock, SystemClock
from das.config import AgentConfig
from das.config.loader import load_config_detailed
from das.config.storable import changed_fields, config_report, scopes_for
from das.errors import ConfigError
from das.observability import get_logger
from das.state import keys
from das.state.store import StateStore

log = get_logger(__name__)

Apply = Callable[[AgentConfig], Awaitable[None] | None]
#: Seconds the agent's report lives without being rewritten (also set at start).
REPORT_TTL: Final = 30 * 86_400


class ConfigWatcher:
    def __init__(
        self,
        store: StateStore,
        *,
        path: str,
        env: Mapping[str, str],
        config: AgentConfig,
        versions: Mapping[str, int],
        apply: Apply,
        interval: float,
        secrets: Callable[[AgentConfig], Sequence[str]] = lambda _c: (),
        clock: Clock | None = None,
    ) -> None:
        if not interval > 0:
            raise ValueError("interval must be positive")
        self._store = store
        self._path = path
        self._env = env
        self._started = config
        self.config = config
        self.versions: dict[str, int] = dict(versions)
        self._apply = apply
        self._interval = float(interval)
        self._secrets = secrets
        self._clock: Clock = clock or SystemClock()
        #: Hot paths applied so far, for tests and logs.
        self.applied: list[str] = []

    async def check(self) -> bool:
        """Apply the active versions if they moved; ``True`` when a new configuration was taken."""
        layers, versions = await self._store.config_layers(scopes_for(self._started.role))
        if versions == self.versions:
            return False
        try:
            loaded, file_values, overlay = load_config_detailed(self._path, self._env, layers)
        except ConfigError as exc:
            log.warning("config store version ignored", versions=versions, fields=[e.field for e in exc.errors])
            self.versions = versions  # not retried until the versions move again
            return False
        new = loaded.model_copy(update={"agent_id": self._started.agent_id})
        hot, _ = changed_fields(self.config, new)
        _, pending = changed_fields(self._started, new)
        if hot:
            try:
                outcome = self._apply(new)
                if inspect.isawaitable(outcome):
                    await outcome
            except Exception as exc:  # noqa: BLE001 - the agent keeps what it runs
                log.warning("config change not applied", fields=hot, error=type(exc).__name__)
                return False
            self.applied.extend(hot)
            log.info("config change applied", versions=versions, fields=hot)
        if pending:
            log.warning("config change needs a restart", fields=pending)
        self.config, self.versions = new, versions
        report = config_report(
            new, env=self._env, applied=overlay, file_values=file_values, versions=versions,
            secrets=self._secrets(new), pending_restart=pending,
        )
        await self._store.put_agent_config(str(new.agent_id), report, REPORT_TTL)
        return True

    async def _wait(self, pubsub: Any) -> Any:
        """Wait up to ``interval`` for a change message; returns the pub/sub to keep using (``None`` once broken)."""
        if pubsub is not None:
            try:
                await pubsub.get_message(ignore_subscribe_messages=True, timeout=self._interval)
                return pubsub
            except Exception as exc:  # noqa: BLE001 - fall back to the periodic check
                log.warning("config change channel lost; checking every heartbeat", error=type(exc).__name__)
        await self._clock.sleep(self._interval)
        return None

    async def run(self, stop: asyncio.Event) -> None:
        pubsub: Any = None
        try:
            pubsub = self._store.client.pubsub()
            await pubsub.subscribe(keys.CONFIG_CHANGED)
        except Exception as exc:  # noqa: BLE001 - polling alone still applies every change
            log.warning("config change channel unavailable; checking every heartbeat", error=type(exc).__name__)
            pubsub = None
        try:
            while not stop.is_set():
                pubsub = await self._wait(pubsub)
                if stop.is_set():
                    break
                try:
                    if not await self.check():
                        # Still alive: the report's remaining TTL tells the console when this agent last checked in.
                        await self._store.touch_agent_config(str(self._started.agent_id), REPORT_TTL)
                except Exception as exc:  # noqa: BLE001 - Redis down: try again next time
                    log.warning("config store check failed", error=type(exc).__name__)
        finally:
            if pubsub is not None:
                try:
                    await pubsub.aclose()
                except Exception:  # noqa: BLE001, S110 - closing on the way out
                    pass


__all__ = ["REPORT_TTL", "ConfigWatcher"]
