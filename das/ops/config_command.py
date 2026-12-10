"""``das config export`` and ``das config import`` (Console v2 Phase D2, das-config-store Req 5.6).

Both read the Redis connection from an Agent_Config file (``--config``) like ``das run`` does.

- ``export --scope S [--version N]`` prints ``{"scope", "version", "document"}`` as JSON on stdout.
- ``import --scope S --from FILE [--note TEXT]`` reads a YAML or JSON file (a whole role file is fine), keeps its
  storable part, validates it on every role the scope reaches and stores it as the next version. The paths left out
  are listed on stderr. Exit 0 stored, 1 another write won the race, 2 invalid input, 4 Redis unreachable.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TextIO

from das.config import AgentConfig, load_config
from das.config.loader import read_config_file
from das.config.storable import document_errors, is_scope, split_document
from das.errors import EXIT_GENERIC_FAILURE, EXIT_OK, ConfigError, DependencyUnreachable
from das.state import StateStore

RedisFactory = Callable[[AgentConfig], Any]


def _scope(value: str) -> str:
    if not is_scope(value):
        raise argparse.ArgumentTypeError("must be global or role:gateway|manager|worker")
    return value


def _version(value: str) -> int:
    if not value.isdigit() or int(value) < 1:
        raise argparse.ArgumentTypeError("must be a version number (1 or more)")
    return int(value)


def add_config_parser(sub: Any) -> None:
    config = sub.add_parser("config", help="export or import a Config_Store scope")
    actions = config.add_subparsers(dest="config_action", required=True)
    export = actions.add_parser("export", help="print a scope's document as JSON")
    export.add_argument("--config", required=True, help="Agent_Config file naming the Redis to use")
    export.add_argument("--scope", required=True, type=_scope, help="global or role:gateway|manager|worker")
    export.add_argument("--version", type=_version, help="a stored version (default: the active one)")
    imp = actions.add_parser("import", help="store a file's storable fields as the scope's next version")
    imp.add_argument("--config", required=True, help="Agent_Config file naming the Redis to use")
    imp.add_argument("--scope", required=True, type=_scope, help="global or role:gateway|manager|worker")
    imp.add_argument("--from", dest="source", required=True, help="YAML or JSON file to import")
    imp.add_argument("--note", default="das config import", help="note stored in the history (max 500 characters)")


async def _export(store: StateStore, scope: str, version: int | None, out: TextIO) -> int:
    active = await store.config_active(scope)
    wanted = version if version is not None else active
    document = await store.config_document(scope, wanted) if wanted else {}
    if document is None:
        print(f"version {wanted} of {scope} is not stored", file=sys.stderr)
        return EXIT_GENERIC_FAILURE
    json.dump({"scope": scope, "version": wanted, "document": document}, out, indent=2, sort_keys=True)
    out.write("\n")
    return EXIT_OK


async def _import(store: StateStore, scope: str, document: Mapping[str, Any], note: str, out: TextIO) -> int:
    expected = await store.config_active(scope)
    ok, version = await store.config_put(
        scope, expected, document, {"fingerprint": "cli", "note": note[:500], "action": "import", "from_version": None}
    )
    if not ok:
        print(f"{scope} changed to version {version} meanwhile; run the import again", file=sys.stderr)
        return EXIT_GENERIC_FAILURE
    json.dump({"scope": scope, "version": version}, out)
    out.write("\n")
    return EXIT_OK


def _read_import(source: str, scope: str) -> dict[str, Any]:
    """The storable part of ``source``, validated; raises :class:`ConfigError` naming every problem."""
    values = read_config_file(Path(source))
    document, refused = split_document(values)
    for path in refused:
        print(f"skipped (not storable): {path}", file=sys.stderr)
    errors = document_errors(scope, document)
    if errors:
        raise ConfigError(errors, source=source, reason="cannot be stored")
    return document


def config_main(
    args: argparse.Namespace,
    env: Mapping[str, str],
    *,
    fail: Callable[[BaseException], int],
    redis_factory: RedisFactory,
    out: TextIO = sys.stdout,
) -> int:
    try:
        agent_config = load_config(args.config, env)
        document = _read_import(args.source, args.scope) if args.config_action == "import" else None
    except ConfigError as exc:
        return fail(exc)

    async def run() -> int:
        client = redis_factory(agent_config)
        try:
            try:
                await client.ping()
            except Exception as exc:  # noqa: BLE001 - reported as an unreachable dependency
                raise DependencyUnreachable("redis", reason=type(exc).__name__) from exc
            store = StateStore(client)
            if document is not None:
                return await _import(store, args.scope, document, args.note, out)
            return await _export(store, args.scope, args.version, out)
        finally:
            await client.aclose()

    try:
        return asyncio.run(run())
    except DependencyUnreachable as exc:
        return fail(exc)


__all__ = ["add_config_parser", "config_main"]
