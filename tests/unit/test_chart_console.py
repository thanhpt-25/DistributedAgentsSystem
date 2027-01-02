"""The admin console in the chart (das-quality Req 10): off by default; when on, a non-root nginx Deployment with a
read-only root file system, a Service, an optional Ingress, the Gateway named by its full DNS name, probes on a static
path, and a required resolver."""

from __future__ import annotations

import subprocess

from tests.unit.test_chart_skeleton import CHART, MIN, needs_helm
from tests.unit.test_chart_templates import container, env, of_kind, render

pytestmark = needs_helm

CONSOLE = "release-das-console"
ON = ["console.enabled=true", "console.resolver=10.96.0.10"]
CONSOLE_VALUES = CHART / "ci" / "values-console.yaml"


def test_the_console_is_off_by_default() -> None:
    docs = render()
    assert not [d for d in docs if d["metadata"]["name"] == CONSOLE]


def test_the_console_runs_the_console_image_as_a_non_root_user_with_a_read_only_root() -> None:
    d = of_kind(render(sets=ON), "Deployment")[CONSOLE]
    c = container(d)
    assert c["image"].startswith("das-console:")
    sc = c["securityContext"]
    assert sc["runAsNonRoot"] is True and sc["readOnlyRootFilesystem"] is True
    assert sc["allowPrivilegeEscalation"] is False and sc["capabilities"] == {"drop": ["ALL"]}
    pod = d["spec"]["template"]["spec"]
    assert pod["automountServiceAccountToken"] is False
    assert pod["securityContext"]["seccompProfile"] == {"type": "RuntimeDefault"}
    mounts = {m["mountPath"] for m in c["volumeMounts"]}
    assert mounts == {"/etc/nginx/conf.d", "/tmp", "/var/cache/nginx"}
    assert all("emptyDir" in v for v in pod["volumes"])


def test_the_console_proxies_to_the_gateway_service_by_its_full_name_and_probes_a_static_path() -> None:
    d = of_kind(render(sets=[*ON, "gateway.service.port=9090"]), "Deployment")[CONSOLE]
    e = env(d)
    assert e["DAS_GATEWAY_URL"]["value"] == "http://release-das-gateway.default.svc.cluster.local:9090"
    assert e["DAS_RESOLVER"]["value"] == "10.96.0.10"
    c = container(d)
    assert c["livenessProbe"]["httpGet"] == {"path": "/", "port": "http"}
    assert c["readinessProbe"]["httpGet"] == {"path": "/", "port": "http"}
    assert {p["name"]: p["containerPort"] for p in c["ports"]} == {"http": 8080}
    assert not [x for x in c.get("env", []) if "valueFrom" in x]  # the console holds no secret


def test_the_console_service_targets_its_pods_and_there_is_no_ingress_unless_asked() -> None:
    docs = render(sets=ON)
    service = of_kind(docs, "Service")[CONSOLE]
    assert service["spec"]["ports"] == [{"name": "http", "port": 8080, "targetPort": "http"}]
    labels = of_kind(docs, "Deployment")[CONSOLE]["spec"]["template"]["metadata"]["labels"]
    assert service["spec"]["selector"].items() <= labels.items()
    assert of_kind(docs, "Ingress") == {}


def test_the_ingress_routes_its_host_to_the_console_with_tls() -> None:
    ingress = of_kind(render([CONSOLE_VALUES]), "Ingress")[CONSOLE]
    assert ingress["spec"]["ingressClassName"] == "nginx"
    assert ingress["spec"]["tls"] == [{"hosts": ["das-console.example.test"], "secretName": "das-console-tls"}]
    (rule,) = ingress["spec"]["rules"]
    assert rule["host"] == "das-console.example.test"
    (path,) = rule["http"]["paths"]
    assert path["backend"] == {"service": {"name": CONSOLE, "port": {"name": "http"}}}


def _fails(*sets: str) -> str:
    cmd = ["helm", "template", "release", str(CHART), "-f", str(MIN)]
    for s in sets:
        cmd += ["--set", s]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    assert out.returncode != 0, "the chart rendered"
    return out.stderr


def test_the_console_needs_a_resolver_and_its_ingress_a_host() -> None:
    assert "console.resolver" in _fails("console.enabled=true")
    assert "console.ingress.host" in _fails(*ON, "console.ingress.enabled=true")
