"""``das controller --config FILE``: run the Fleet_Controller (das-fleet-control Req 6). It serves ``/livez`` and
``/readyz`` on ``health_port``; a controller that waits for the lease is ready too."""

from __future__ import annotations

import argparse
import asyncio
import signal
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from das.clock import SystemClock
from das.controller.agent import FleetController
from das.controller.config import ControllerConfig, load_controller_config
from das.controller.kube import Kube
from das.errors import EXIT_OK
from das.observability import configure_logging, get_logger

log = get_logger("das.controller")


def add_controller_parser(sub: Any, log_levels: Sequence[str]) -> None:
    parser = sub.add_parser("controller", help="scale the worker pools of a Helm release (Kubernetes only)")
    parser.add_argument("--config", required=True, help="path to the controller's YAML file")
    parser.add_argument("--log-level", default="info", choices=log_levels, help="log level")


async def run_controller(config: ControllerConfig, *, stop: asyncio.Event | None = None) -> int:
    from das.health.server import HealthServer, LivenessSource, create_ops_app, gateway_readiness
    from das.health.supervisor import EventLoopWatchdog, LoopSupervisor
    from das.registry import AgentRegistry
    from das.state import StateStore
    from das.state.redisclient import build_redis_client

    stop = stop or asyncio.Event()
    clock = SystemClock()
    redis = build_redis_client(config.redis, socket_timeout=5.0, connect_timeout=2.0)
    supervisor, watchdog = LoopSupervisor(), EventLoopWatchdog(clock)

    async def redis_ok() -> bool:
        return bool(await redis.ping())

    ops = HealthServer(
        create_ops_app(
            metrics=None,
            liveness=LivenessSource(supervisor, watchdog, clock),
            readiness=gateway_readiness(startup=lambda: True, state_store=redis_ok),
            healthz=None,
            clock=clock,
        ),
        config.health_port,
    )
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)
    kube = Kube(config.kubernetes_url, config.namespace)
    try:
        await ops.start()
        watchdog.start()
        controller = FleetController(config, StateStore(redis), AgentRegistry(redis), kube, clock=clock)
        log.info("fleet controller started", namespace=config.namespace, pools=[p.name for p in config.pools])
        task = asyncio.create_task(controller.run(stop), name="das-fleet-controller")
        supervisor.register("fleet_controller", task)
        await task
    finally:
        supervisor.mark_shutting_down()
        await ops.stop()
        await watchdog.stop()
        await kube.aclose()
        await redis.aclose()
    log.info("stopped")
    return EXIT_OK


def controller_main(
    args: argparse.Namespace, env: Mapping[str, str], *, fail: Callable[[BaseException], int]
) -> int:
    configure_logging("das-controller", level=args.log_level)
    try:
        config = load_controller_config(args.config, env)
        redis = config.redis
        secrets = [s.get_secret_value() for s in (redis.password, redis.sentinel_password) if s is not None]
        if redis.url:
            from das.cli import _url_credentials

            secrets += _url_credentials(redis.url)
        configure_logging(config.agent_id, secrets=secrets, level=args.log_level)
        return asyncio.run(run_controller(config))
    except Exception as exc:  # noqa: BLE001 - mapped to an exit code
        return fail(exc)


__all__ = ["add_controller_parser", "controller_main", "run_controller"]
