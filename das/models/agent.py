"""Agent_Registry record (Req 11)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from das.models.base import DasModel

# ``Draining`` (Req 17): alive and finishing in-flight work, but takes no new work.
AgentStatus = Literal["Available", "Unavailable", "Draining"]


class AgentRecord(DasModel):
    agent_id: str = Field(min_length=1)
    role: str = Field(min_length=1)
    host: str
    grpc_endpoint: str | None = None
    capabilities: frozenset[str] = frozenset()
    concurrency_limit: int | None = Field(default=None, ge=1, le=100)
    status: AgentStatus
    last_heartbeat: float
    # Jobs executing (Worker) or Leases held (Manager) per the latest heartbeat (Req 17.7).
    # v1 records lack it, so it defaults to 0.
    in_flight: int = Field(default=0, ge=0)
    #: Capability cards (Phase 8 Req 8): one line per Capability; records without them have none.
    capability_descriptions: dict[str, str] = Field(default_factory=dict)

    @model_serializer(mode="wrap")
    def _omit_no_descriptions(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if not data.get("capability_descriptions"):
            data.pop("capability_descriptions", None)
        return data
