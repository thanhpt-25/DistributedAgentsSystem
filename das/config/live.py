"""A setting that a running agent can change (Console v2 Phase D2b, das-config-store Req 5.3).

Components that read a ``hot`` field per call hold a :class:`Live` and call :meth:`Live.get` each time, instead of
copying the value at construction; the agent's ConfigWatcher calls :meth:`Live.set` when a new Config_Version is
applied. Reads and writes happen on one event loop, so no lock is needed.
"""

from __future__ import annotations

from typing import Generic, TypeVar

T = TypeVar("T")


class Live(Generic[T]):
    __slots__ = ("_value",)

    def __init__(self, value: T) -> None:
        self._value = value

    def get(self) -> T:
        return self._value

    def set(self, value: T) -> None:
        self._value = value


def live(value: T | Live[T]) -> Live[T]:
    """``value`` itself when it already is a :class:`Live`, otherwise a fixed one holding it."""
    return value if isinstance(value, Live) else Live(value)


__all__ = ["Live", "live"]
