"""The four Kubernetes calls of the Fleet_Controller, over httpx (das-fleet-control Req 11.2).

The Role of the chart allows exactly these, each on named objects: read a Deployment, patch its ``scale``, and read and
patch a ScaledObject. The token is read again for every call, because Kubernetes rotates it.
"""

from __future__ import annotations

import ssl
from pathlib import Path
from typing import Any, Final

import httpx

from das.controller.config import PoolSpec
from das.controller.plan import Workload

SERVICE_ACCOUNT: Final = Path("/var/run/secrets/kubernetes.io/serviceaccount")
FIELD_MANAGER: Final = "das-controller"
TIMEOUT: Final = 5.0
_MERGE: Final = "application/merge-patch+json"


class KubeError(Exception):
    """A call failed; the message names the call and the status, never a header or a body."""


class Kube:
    def __init__(
        self, base_url: str, namespace: str, *, account: Path = SERVICE_ACCOUNT,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._token = account / "token"
        self._apps = f"/apis/apps/v1/namespaces/{namespace}/deployments"
        self._keda = f"/apis/keda.sh/v1alpha1/namespaces/{namespace}/scaledobjects"
        verify: Any = True if transport is not None else ssl.create_default_context(cafile=str(account / "ca.crt"))
        self._client = httpx.AsyncClient(
            base_url=base_url, timeout=TIMEOUT, verify=verify, transport=transport, trust_env=False
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        what = f"{method} {path.rsplit('/namespaces/', 1)[-1]}"
        try:
            headers = {"Authorization": f"Bearer {self._token.read_text().strip()}"}
            if body is None:
                reply = await self._client.request(method, path, headers=headers)
            else:
                reply = await self._client.request(
                    method, path, json=body, headers=headers | {"Content-Type": _MERGE},
                    params={"fieldManager": FIELD_MANAGER},
                )
            if reply.status_code != 200:
                raise KubeError(f"{what}: HTTP {reply.status_code}")
            data = reply.json()
        except (httpx.HTTPError, OSError, ValueError) as exc:
            raise KubeError(f"{what}: {type(exc).__name__}") from exc
        if not isinstance(data, dict):
            raise KubeError(f"{what}: unexpected answer")
        return data

    async def workload(self, pool: PoolSpec) -> Workload:
        data = await self._call("GET", f"{self._apps}/{pool.deployment}")
        spec, status = data.get("spec") or {}, data.get("status") or {}
        low = high = None
        if pool.mode == "keda":
            scaled = (await self._call("GET", f"{self._keda}/{pool.deployment}")).get("spec") or {}
            low, high = scaled.get("minReplicaCount"), scaled.get("maxReplicaCount")
        # Kubernetes leaves a zero out of the answer; an absent spec.replicas means 1.
        return Workload(int(spec.get("replicas", 1)), int(status.get("readyReplicas") or 0), low, high)

    async def scale(self, pool: PoolSpec, replicas: int) -> None:
        await self._call("PATCH", f"{self._apps}/{pool.deployment}/scale", {"spec": {"replicas": replicas}})

    async def set_bounds(self, pool: PoolSpec, low: int, high: int) -> None:
        await self._call("PATCH", f"{self._keda}/{pool.deployment}",
                         {"spec": {"minReplicaCount": low, "maxReplicaCount": high}})


__all__ = ["Kube", "KubeError"]
