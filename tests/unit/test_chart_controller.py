"""The optional controller in the Helm chart (das-fleet-control Req 6.1, 7.8, 11).

The Role is the point of these tests: it is the only Kubernetes right the chart gives, so it is compared as a whole."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from das.controller.config import load_controller_config
from tests.unit.test_chart_skeleton import ALL, MIN, helm, needs_helm

pytestmark = needs_helm

ON = ("--set", "controller.enabled=true")


def render(*args: str, values: Path = MIN) -> list[dict[str, Any]]:
    done = helm("template", "das", "--namespace", "prod", *args, values=[values])
    assert done.returncode == 0, done.stderr
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def one(docs: list[dict[str, Any]], kind: str, name: str = "das-controller") -> dict[str, Any]:
    (doc,) = [d for d in docs if d["kind"] == kind and d["metadata"]["name"] == name]
    return doc


def test_there_is_no_controller_and_no_role_by_default() -> None:
    docs = render()
    assert not [d for d in docs if d["kind"] in ("Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding")]
    assert not [d for d in docs if "controller" in d["metadata"]["name"]]


@pytest.mark.parametrize("keda", [False, True])
def test_the_role_is_exactly_what_the_controller_needs(keda: bool) -> None:
    docs = render(*ON, "--set", f"keda.enabled={json.dumps(keda)}", "--set", "keda.minReplicaCount=1")
    workers = [d["metadata"]["name"] for d in docs if d["kind"] == "Deployment" and "-worker-" in d["metadata"]["name"]]
    assert workers
    scaling = (
        {"apiGroups": ["keda.sh"], "resources": ["scaledobjects"], "resourceNames": workers, "verbs": ["get", "patch"]}
        if keda else
        {"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": workers, "verbs": ["patch"]}
    )
    assert one(docs, "Role")["rules"] == [
        {"apiGroups": ["apps"], "resources": ["deployments"], "resourceNames": workers, "verbs": ["get"]}, scaling
    ]
    binding = one(docs, "RoleBinding")
    assert binding["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "das-controller"}
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": "das-controller", "namespace": "prod"}]
    assert not [d for d in docs if d["kind"] in ("ClusterRole", "ClusterRoleBinding")]


def test_only_the_controller_pod_gets_a_token_and_it_gets_no_other_credential() -> None:
    docs = render(*ON)
    for d in docs:
        if d["kind"] != "Deployment":
            continue
        pod = d["spec"]["template"]["spec"]
        mine = d["metadata"]["name"] == "das-controller"
        assert pod["automountServiceAccountToken"] is mine
        assert (pod["serviceAccountName"] == "das-controller") is mine
    assert one(docs, "ServiceAccount")["automountServiceAccountToken"] is False
    env = one(docs, "Deployment")["spec"]["template"]["spec"]["containers"][0]["env"]
    assert {e["name"] for e in env} == {"DAS__AGENT_ID", "DAS__REDIS__URL"}


@pytest.mark.parametrize("values", [MIN, ALL])
def test_the_rendered_config_loads(values: Path, tmp_path: Path) -> None:
    docs = render(*ON, values=values)
    text = one(docs, "ConfigMap")["data"]["config.yaml"]
    path = tmp_path / "config.yaml"
    path.write_text(text)
    config = load_controller_config(path, {"DAS__REDIS__URL": "redis://localhost:6379/0"})
    deployments = {d["metadata"]["name"] for d in docs if d["kind"] == "Deployment"}
    assert config.namespace == "prod" and {p.deployment for p in config.pools} <= deployments
    objects = {d["metadata"]["name"] for d in docs if d["kind"] == "ScaledObject"}
    assert {p.deployment for p in config.pools if p.mode == "keda"} == objects


def test_the_worker_deployments_leave_their_replicas_to_the_controller() -> None:
    def fixed(*args: str) -> set[bool]:
        return {"replicas" in d["spec"] for d in render(*args)
                if d["kind"] == "Deployment" and "-worker-" in d["metadata"]["name"]}

    assert fixed() == {True} and fixed(*ON) == {False}


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (("--set", "fullnameOverride=" + "a" * 40), "at most 47 characters"),
        (("--set", "nameOverride=" + "a" * 40), "at most 47 characters"),
        (("--set", "keda.enabled=true", "--set", "keda.minReplicaCount=0"), "keda.minReplicaCount"),
        (("--set", "keda.enabled=true", "--set", "keda.maxReplicaCount=21"), "controller.maxReplicas"),
        (("--set", "workers[0].name=research", "--set", "workers[0].capabilities={research}",
          "--set", "workers[0].replicas=21"), "more replicas than controller.maxReplicas"),
    ],
)
def test_values_the_controller_cannot_work_with_are_refused(args: tuple[str, ...], message: str) -> None:
    done = helm("template", "das", *ON, *args, values=[MIN])
    assert done.returncode != 0 and message in done.stderr


def test_the_config_map_is_yaml_with_nothing_secret() -> None:
    config = yaml.safe_load(one(render(*ON), "ConfigMap")["data"]["config.yaml"])
    assert set(config) == {"namespace", "health_port", "max_replicas", "drain_timeout", "pools"}
