#!/usr/bin/env python3
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import http.client
import json
import os
import pathlib
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

import yaml


ROOT = pathlib.Path(__file__).resolve().parents[1]
DEFAULT_KUBECONFIG = os.environ.get("KUBECONFIG") or os.path.expanduser("~/.kube/config")
NAMESPACE = "experiment-application"
DEPLOY_SCRIPT = ROOT / "harness/deploy_workload.sh"
SYSTEM_ROOT = pathlib.Path(os.environ.get("SLACKSCOPE_SYSTEM") or (ROOT / "slackscope")).resolve()
ARTIFACT_BUILDER = SYSTEM_ROOT / "src/core/dag_classifier/build_artifacts_from_spans.py"
WASM_PLUGIN = SYSTEM_ROOT / "src/core/wasm_filters/ingress/plugin.wasm"
RUNTIME_METADATA_CONFIGMAP = "slackscope-runtime-metadata"
LOADGEN_CONFIGMAP = "slackscope-loadgen"
DEFAULT_IMAGE_TAG = os.environ.get("SLACKSCOPE_IMAGE_TAG", "20260420-193500").strip() or "20260420-193500"
DEFAULT_PHASE_SPECS = ("fcfs_node:lr", "slack:sa")
LOADGEN_NODE = os.environ.get("SLACKSCOPE_LOADGEN_NODE", "").strip() or "kmaster"


class RunError(RuntimeError):
    pass


def log(message: str) -> None:
    print(message, flush=True)


def iso_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run_cmd(
    cmd: list[str],
    *,
    env: dict[str, str] | None = None,
    input_text: str | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        env=env,
    )
    if check and proc.returncode != 0:
        raise RunError(
            f"command failed ({proc.returncode}): {' '.join(shlex.quote(part) for part in cmd)}\n"
            f"stdout:\n{proc.stdout}\n"
            f"stderr:\n{proc.stderr}"
        )
    return proc


def kubectl_env(kubeconfig: str) -> dict[str, str]:
    env = os.environ.copy()
    env["KUBECONFIG"] = kubeconfig
    return env


def kubectl(kubeconfig: str, *args: str, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return run_cmd(["kubectl", *args], env=kubectl_env(kubeconfig), input_text=input_text, check=check)


def kubectl_json(kubeconfig: str, *args: str) -> dict:
    proc = kubectl(kubeconfig, *args, "-o", "json")
    return json.loads(proc.stdout)


def kubectl_raw_json(kubeconfig: str, path: str) -> dict:
    proc = kubectl(kubeconfig, "get", "--raw", path)
    return json.loads(proc.stdout) if proc.stdout else {}


def write_text(path: pathlib.Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def write_json(path: pathlib.Path, obj: object) -> None:
    write_text(path, json.dumps(obj, indent=2, sort_keys=True))


def http_json(method: str, url: str, body: dict | None = None, *, timeout: float = 5.0, retries: int = 3) -> dict:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    last_exc: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(url=url, method=method, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
        except (urllib.error.URLError, TimeoutError, socket.timeout, http.client.HTTPException, ConnectionError) as exc:
            last_exc = exc
            if attempt + 1 >= retries:
                break
            time.sleep(1.0)
    raise RunError(f"http {method} {url} failed after {retries} attempts: {last_exc}")


def get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def sha256_file(path: pathlib.Path) -> str:
    import hashlib

    h = hashlib.sha256()
    with path.open("rb") as fp:
        for chunk in iter(lambda: fp.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class PortForward:
    kubeconfig: str
    namespace: str
    resource: str
    remote_port: int
    local_port: int
    process: subprocess.Popen[str] | None = None

    def start(self) -> None:
        cmd = [
            "kubectl",
            "-n",
            self.namespace,
            "port-forward",
            self.resource,
            f"{self.local_port}:{self.remote_port}",
        ]
        self.process = subprocess.Popen(
            cmd,
            env=kubectl_env(self.kubeconfig),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        deadline = time.time() + 20
        output = []
        while time.time() < deadline:
            if self.process.poll() is not None:
                if self.process.stdout is not None:
                    output.append(self.process.stdout.read())
                raise RunError(f"port-forward failed for {self.resource}: {''.join(output)}")
            try:
                with socket.create_connection(("127.0.0.1", self.local_port), timeout=0.5):
                    return
            except OSError:
                time.sleep(0.2)
        raise RunError(f"timeout waiting for port-forward {self.resource}:{self.remote_port}")

    def stop(self) -> None:
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.process = None

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.local_port}{path}"


@dataclass(frozen=True)
class PhaseSpec:
    scheduler_mode: str
    lb_mode: str
    label: str
    condition: str = ""
    scaleout: bool = False


def apply_yaml(kubeconfig: str, manifest: str) -> None:
    kubectl(kubeconfig, "apply", "-f", "-", input_text=manifest)


def check_entry_ambiguity(runtime_metadata: Mapping[str, Any], recorded: float | None) -> None:
    deployed = runtime_metadata.get("entry_ambiguity")
    if (deployed is None) != (recorded is None) or (deployed is not None and abs(float(deployed) - float(recorded)) > 1e-9):
        raise RunError(f"the deployed workload has entry_ambiguity={deployed}, this run would record {recorded}: refusing to measure")


def load_runtime_config(kubeconfig: str, namespace: str) -> dict[str, dict]:
    cm = kubectl_json(kubeconfig, "-n", namespace, "get", f"configmap/{RUNTIME_METADATA_CONFIGMAP}")
    data = cm.get("data", {})
    required = ("runtime-metadata.json", "workload-config.json", "placement.json")
    missing = [key for key in required if not data.get(key)]
    if missing:
        raise RunError(f"{RUNTIME_METADATA_CONFIGMAP} missing keys: {missing}")
    return {
        "runtime_metadata": json.loads(data["runtime-metadata.json"]),
        "workload_config": json.loads(data["workload-config.json"]),
        "placement": json.loads(data["placement.json"]),
    }


LOADGEN_SCRIPT = ROOT / "harness/loadgen.py"


def sync_loadgen_script(kubeconfig: str, namespace: str) -> str:
    manifest = kubectl(kubeconfig, "-n", namespace, "create", "configmap", LOADGEN_CONFIGMAP,
                       f"--from-file=loadgen.py={LOADGEN_SCRIPT}", "--dry-run=client", "-o", "yaml").stdout
    apply_yaml(kubeconfig, manifest)
    return sha256_file(LOADGEN_SCRIPT)


def ensure_loadgen_runner(kubeconfig: str, namespace: str, image: str) -> str:
    pod_name = "slackscope-loadgen-runner"
    kubectl(kubeconfig, "-n", namespace, "delete", "pod", pod_name, "--ignore-not-found")
    manifest = f"""
apiVersion: v1
kind: Pod
metadata:
  name: {pod_name}
  namespace: {namespace}
  labels:
    app: slackscope-loadgen-runner
spec:
  restartPolicy: Always
  nodeSelector:
    kubernetes.io/hostname: {LOADGEN_NODE}
  containers:
  - name: runner
    image: {image}
    imagePullPolicy: IfNotPresent
    command: ["sh", "-c", "sleep infinity"]
    volumeMounts:
    - name: scripts
      mountPath: /scripts
    - name: runtime
      mountPath: /config
    resources:
      requests:
        cpu: 500m
        memory: 256Mi
      limits:
        memory: 1Gi
  volumes:
  - name: scripts
    configMap:
      name: {LOADGEN_CONFIGMAP}
      defaultMode: 493
  - name: runtime
    configMap:
      name: {RUNTIME_METADATA_CONFIGMAP}
"""
    apply_yaml(kubeconfig, manifest)
    kubectl(kubeconfig, "-n", namespace, "wait", "--for=condition=Ready", f"pod/{pod_name}", "--timeout=240s")
    pod = kubectl_json(kubeconfig, "-n", namespace, "get", "pod", pod_name)
    node = pod["spec"].get("nodeName")
    if node != LOADGEN_NODE:
        raise RunError(f"loadgen runner landed on {node}, expected {LOADGEN_NODE}")
    return pod_name


def route_mode_name(lb_mode: str) -> str:
    mapping = {
        "lr": "least_requests",
        "sa": "slack_aware",
        "least_requests": "least_requests",
        "slack_aware": "slack_aware",
        "llr": "local_least_requests",
        "local_least_requests": "local_least_requests",
        "fmarg": "marginal_deadline",
        "marginal_deadline": "marginal_deadline",
    }
    try:
        return mapping[lb_mode]
    except KeyError as exc:
        raise RunError(f"unsupported lb mode {lb_mode}") from exc


def agent_mode_name(scheduler_mode: str) -> str:
    mapping = {
        "fcfs": "fcfs_svc",
        "fcfs_node": "fcfs_node",
        "slack": "slack",
        "sjf": "sjf_svc",
        "sjf_node": "sjf_node",
        "tailclipper": "tailclipper_svc",
        "tailclipper_node": "tailclipper_node",
        "cameo": "cameo_svc",
        "grandslam": "grandslam",
        "grandslam_node": "grandslam_node",
        "fifer": "fifer",
        "fifer_node": "fifer_node",
        "edf": "edf_svc",
        "edf_svc": "edf_svc",
        "edf_node": "edf_node",
        "slackscope": "slackscope",
        "slackscope_reqdl": "slackscope_reqdl",
        "slackscope_dagslack": "slackscope_dagslack",
        "slackscope_noclf": "slackscope_noclf",
        "slackscope_reqdl_ll": "slackscope_reqdl",
        "slackscope_reqdl_sl": "slackscope_reqdl",
        "slackscope_noclf_ll": "slackscope_noclf",
        "slackscope_noclf_sl": "slackscope_noclf",
    }
    try:
        return mapping[scheduler_mode]
    except KeyError as exc:
        raise RunError(f"unsupported live scheduler mode {scheduler_mode}") from exc


POD_CPU_LIMITS = os.environ.get("SLACKSCOPE_POD_CPU_LIMITS", "0") == "1"


def scheduler_uses_pod_cpu_limits(scheduler_mode: str) -> bool:
    del scheduler_mode
    return POD_CPU_LIMITS


def scheduler_uses_service_level_control(scheduler_mode: str) -> bool:
    return str(scheduler_mode).strip().lower() in {"fcfs", "sjf", "tailclipper", "edf", "edf_svc", "cameo"}


def short_lb_mode(lb_mode: str) -> str:
    route_mode = route_mode_name(lb_mode)
    if route_mode == "least_requests":
        return "lr"
    if route_mode == "slack_aware":
        return "sa"
    if route_mode == "local_least_requests":
        return "llr"
    if route_mode == "marginal_deadline":
        return "fmarg"
    raise RunError(f"unsupported lb mode {lb_mode}")


def waypoint_name_for_node(node_name: str) -> str:
    return f"slackscope-waypoint-{node_name}"


def merged_conditions(base: Mapping[str, Mapping[str, str]], system: Mapping[str, Mapping[str, str]]) -> dict[str, dict[str, str]]:
    out = {name: dict(c) for name, c in base.items()}
    for name, c in system.items():
        entry = out.setdefault(name, {})
        for part, value in c.items():
            if part in ("agent", "route", "app") and part in entry:
                kv = dict(x.split("=", 1) for x in entry[part].split() if "=" in x)
                kv.update(dict(x.split("=", 1) for x in str(value).split() if "=" in x))
                entry[part] = " ".join(f"{k}={v}" for k, v in kv.items())
            else:
                entry[part] = value
    return out


def load_conditions() -> dict[str, dict[str, str]]:
    if not os.environ.get("SLACKSCOPE_CONDITIONS"):
        return {}
    base = json.load(open(os.environ["SLACKSCOPE_CONDITIONS"]))
    system = SYSTEM_ROOT / "conditions.json"
    return merged_conditions(base, json.load(open(system))) if system.is_file() else base


SLACKSCOPE_CONDITIONS: dict[str, dict[str, str]] = load_conditions()


def unset_condition_keys(part: str, current: list[str]) -> list[str]:
    keys = {kv.split("=", 1)[0] for c in SLACKSCOPE_CONDITIONS.values() for kv in c.get(part, "").split() if "=" in kv}
    have = {kv.split("=", 1)[0] for kv in current if "=" in kv}
    return [f"{k}-" for k in sorted(keys - have)]


NODE_APP_PODS: dict[str, int] = {}
SLACKSCOPE_QUEUE_PER_POD = 0


def node_app_pods(service_plan: Mapping[str, Any]) -> dict[str, int]:
    out: dict[str, int] = {}
    for replicas in service_plan.values():
        for replica in replicas:
            out[str(replica["node"])] = out.get(str(replica["node"]), 0) + 1
    return out


def per_pod_node_bound(node: str) -> int:
    return SLACKSCOPE_QUEUE_PER_POD * NODE_APP_PODS.get(node, 1)


def apply_condition(name: str) -> dict[str, str]:
    global SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV, SLACKSCOPE_PLAIN, SLACKSCOPE_QUEUE_PER_POD
    if not name:
        SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV = list(_INVOCATION_ENV[0]), list(_INVOCATION_ENV[1]), list(_INVOCATION_ENV[2])
        SLACKSCOPE_PLAIN = False
        SLACKSCOPE_QUEUE_PER_POD = 0
        return {}
    c = SLACKSCOPE_CONDITIONS[name]
    SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV = c["agent"].split(), c["route"].split(), application_env(c["app"].split())
    SLACKSCOPE_PLAIN = c.get("plain") == "1"
    SLACKSCOPE_QUEUE_PER_POD = int(c.get("queue_bound_per_pod", 0) or 0)
    return dict(c)


APP_ENV_NOT_READ = ("ROUTE_SERVICE_URL", "ROUTE_FALLBACK_MODE", "ROUTE_HINTS_JSON", "RELEASE_SLOT_ON_LOCAL_DONE")
APP_ENV_WIRING = ("HTTP_PROXY",)
APP_HTTP_PROXY = "http://$(HOST_IP):18082"
AGENT_WIRING_ENV = ["AGENT_ROUTER_PORT=8081", "AGENT_PROXY_PORT=8082"]


def application_env(kvs: list[str]) -> list[str]:
    return [kv for kv in kvs if kv.split("=", 1)[0] not in APP_ENV_NOT_READ + APP_ENV_WIRING]


def check_same_application_env() -> None:
    seen = {name: sorted(application_env(c.get("app", "").split())) for name, c in SLACKSCOPE_CONDITIONS.items()}
    if len({tuple(v) for v in seen.values()}) > 1:
        raise RunError("conditions configure the application differently: " + json.dumps(seen, sort_keys=True))


def application_wiring_env() -> list[str]:
    return [f"HTTP_PROXY={'' if SLACKSCOPE_PLAIN else APP_HTTP_PROXY}"]


def agent_wiring_env(route_mode: str, route_template_override: str) -> list[str]:
    return [*AGENT_WIRING_ENV, f"ROUTE_MODE={route_mode}", f"ROUTE_TEMPLATE_OVERRIDE_MODE={route_template_override}", call_deadline_env(),
            *routing_fix_env(), f"AGENT_EDGE_TEMPLATE={'true' if EDGE_TEMPLATE else 'false'}", *SLACKSCOPE_ROUTE_ENV]


CALL_DEADLINE = os.environ.get("SLACKSCOPE_CALL_DEADLINE", "0") == "1"


def call_deadline_env() -> str:
    return f"ROUTE_CALL_DEADLINE_ALPHA={VIRTUAL_DEADLINE_MULT if NO_SLO_DEADLINES and CALL_DEADLINE else '0'}"


EDGE_TEMPLATE = os.environ.get("SLACKSCOPE_EDGE_TEMPLATE", "0") == "1"
HERDING_GUARD = os.environ.get("SLACKSCOPE_HERDING_GUARD", "0") == "1"
CALL_DEADLINE_UNCERTAIN = os.environ.get("SLACKSCOPE_CALL_DEADLINE_UNCERTAIN", "caller")


def routing_fix_env() -> list[str]:
    return [f"ROUTE_HERDING_GUARD={'true' if HERDING_GUARD else 'false'}", f"ROUTE_CALL_DEADLINE_UNCERTAIN={CALL_DEADLINE_UNCERTAIN}"]


def require_node_proxy(kubeconfig: str, namespace: str, worker_nodes: list[str]) -> None:
    missing = [n for n in worker_nodes if not agent_address(kubeconfig, namespace, n).endswith(":18080")]
    if missing:
        raise RunError(f"no proxy for outgoing calls on {missing}: deploy with SLACKSCOPE_NODE_ADDRESSES (harness/deploy_workload.sh sets it)")


def parse_phase_specs(raw_values: list[str]) -> list[PhaseSpec]:
    tokens: list[str] = []
    for raw in raw_values:
        for token in str(raw).split(","):
            token = token.strip()
            if token:
                tokens.append(token)
    if not tokens:
        tokens = list(DEFAULT_PHASE_SPECS)

    phases: list[PhaseSpec] = []
    seen_labels: set[str] = set()
    for token in tokens:
        scaleout = token.endswith("+scaleout")
        if scaleout:
            token = token[: -len("+scaleout")]
        token, _, condition = token.partition("@")
        if condition and condition not in SLACKSCOPE_CONDITIONS:
            raise RunError(f"unknown condition {condition!r}; SLACKSCOPE_CONDITIONS has {sorted(SLACKSCOPE_CONDITIONS)}")
        scheduler_mode, sep, lb_mode = token.partition(":")
        scheduler_mode = scheduler_mode.strip()
        lb_mode = lb_mode.strip()
        if sep != ":" or not scheduler_mode or not lb_mode:
            raise RunError(f"invalid --phase value {token!r}; expected scheduler:lb")
        agent_mode_name(scheduler_mode)
        lb_short = short_lb_mode(lb_mode)
        label = f"{scheduler_mode}_{lb_short}" + (f"-{condition}" if condition else "") + ("-scaleout" if scaleout else "")
        if label in seen_labels:
            raise RunError(f"duplicate phase label {label}")
        seen_labels.add(label)
        phases.append(PhaseSpec(scheduler_mode=scheduler_mode, lb_mode=lb_mode, label=label, condition=condition, scaleout=scaleout))
    return phases


def rollout_wait_all(kubeconfig: str, namespace: str, worker_nodes: list[str], app_deploys: list[str]) -> None:
    kubectl(kubeconfig, "-n", namespace, "rollout", "status", "ds/route-service", "--timeout=240s")
    for node in worker_nodes:
        kubectl(kubeconfig, "-n", namespace, "rollout", "status", f"deploy/slack-node-agent-{node}", "--timeout=240s")
    for deploy in app_deploys:
        kubectl(kubeconfig, "-n", namespace, "rollout", "status", f"deploy/{deploy}", "--timeout=240s")


def patch_app_cpu_limits(
    kubeconfig: str,
    namespace: str,
    *,
    app_deploys: list[str],
    enabled: bool,
) -> None:
    def one(deploy: str) -> None:
        dep = kubectl_json(kubeconfig, "-n", namespace, "get", f"deploy/{deploy}")
        containers = dep["spec"]["template"]["spec"].get("containers", [])
        if len(containers) != 1:
            raise RunError(f"expected one container in deploy/{deploy}, found {len(containers)}")
        container = containers[0]
        resources = dict(container.get("resources", {}))
        requests = dict(resources.get("requests", {}))
        limits = dict(resources.get("limits", {}))
        cpu_request = str(requests.get("cpu", "")).strip()
        if enabled:
            if not cpu_request:
                raise RunError(f"deploy/{deploy} missing cpu request; cannot pin cpu limit")
            limits["cpu"] = cpu_request
        elif "cpu" in limits:
            limits["cpu"] = None
        patch = {
            "spec": {
                "template": {
                    "spec": {
                        "containers": [{
                            "name": str(container["name"]),
                            "resources": {
                                "requests": requests,
                                "limits": limits,
                            },
                        }]
                    }
                }
            }
        }
        kubectl(
            kubeconfig,
            "-n",
            namespace,
            "patch",
            f"deploy/{deploy}",
            "--type=strategic",
            "-p",
            json.dumps(patch, sort_keys=True),
        )

    _parallel(one, app_deploys)


LIVE_NODE_QUEUE_LIMIT = int(os.environ.get("SLACKSCOPE_NODE_QUEUE_LIMIT", "20"))
ADAPTIVE_CONTROL = os.environ.get("SLACKSCOPE_ADAPTIVE_CONTROL", "1") == "1"
SLO_TABLE_JSON = ""
SLO_MODE = ""
SLACKSCOPE_NODE_LEVEL_MODES = frozenset({"slackscope", "slackscope_reqdl", "slackscope_dagslack", "slackscope_noclf"})
NO_SLO_DEADLINES = False
VIRTUAL_DEADLINE_MULT = os.environ.get("SLACKSCOPE_VIRTUAL_DEADLINE_MULT", "1.5")
ENDPOINT_BUDGET_BASIS_JSON = ""
LATE_LAST = os.environ.get("SLACKSCOPE_LATE_LAST", "0") == "1"
SERVICE_WINDOWS = os.environ.get("SLACKSCOPE_SERVICE_WINDOWS", "0") == "1"
LIVE_SERVICE_QUEUE_LIMIT = int(os.environ.get("SLACKSCOPE_SERVICE_QUEUE_LIMIT", "20"))
LIVE_REMAINING_WORK_PATH = os.environ.get("SLACKSCOPE_REMAINING_WORK_PATH", "/etc/slackscope/remaining_work.json")


_AGENT_ADDRESSES: dict[str, str] = {}


def agent_address(kubeconfig: str, namespace: str, node: str) -> str:
    if not _AGENT_ADDRESSES:
        table = json.loads(kubectl_json(kubeconfig, "-n", namespace, "get", "configmap/slackscope-route-config")["data"]["route-config.json"])
        _AGENT_ADDRESSES.update({n: urllib.parse.urlsplit(u).netloc for n, u in table["node_stats"].items()})
    return _AGENT_ADDRESSES[node]


NODE_QUEUED_MODES = SLACKSCOPE_NODE_LEVEL_MODES | {"fcfs_node"}
PER_POD_MODES = frozenset({"fcfs_svc", "sjf_svc", "tailclipper_svc", "cameo_svc", "grandslam", "fifer", "edf_svc"})


def shedding_env(scheduler_mode: str, node: str, addresses: dict[str, str], *, calibration: bool = False) -> list[str]:
    mode = agent_mode_name(scheduler_mode)
    node_level = mode in SLACKSCOPE_NODE_LEVEL_MODES or (mode == "fcfs_node" and not calibration)
    ordering_variant = mode in SLACKSCOPE_NODE_LEVEL_MODES
    peers = ",".join(addresses.values())
    return [
        f"AGENT_NODE_QUEUE_LIMIT={LIVE_NODE_QUEUE_LIMIT if node_level else 0}",
        f"AGENT_SERVICE_QUEUE_LIMIT={0 if node_level else LIVE_SERVICE_QUEUE_LIMIT}",
        f"AGENT_EVICT_POLICY={'rescue' if node_level else 'drop_tail'}",
        f"AGENT_CANCEL_REQUESTS={'true' if node_level else 'false'}",
        f"AGENT_REMAINING_WORK_PATH={LIVE_REMAINING_WORK_PATH if node_level or mode == 'cameo_svc' or NO_SLO_DEADLINES else ''}",
        f"AGENT_VIRTUAL_DEADLINE_MULT={VIRTUAL_DEADLINE_MULT if NO_SLO_DEADLINES else '0'}",
        f"AGENT_ENDPOINT_BUDGET_BASIS_JSON={ENDPOINT_BUDGET_BASIS_JSON if NO_SLO_DEADLINES else ''}",
        f"AGENT_SLACK_LAST={'true' if ordering_variant and str(scheduler_mode).endswith('_sl') else 'false'}",
        f"AGENT_LATE_LAST={'true' if ordering_variant and (LATE_LAST or str(scheduler_mode).endswith('_ll')) else 'false'}",
        f"AGENT_PEERS={peers}",
        f"AGENT_SELF_ADDRESS={addresses[node]}",
    ]


SLACKSCOPE_AGENT_ENV = [kv for kv in os.environ.get("SLACKSCOPE_AGENT_ENV", "").split() if kv]
SLACKSCOPE_ORACLE_TYPE = os.environ.get("SLACKSCOPE_ORACLE_TYPE", "0") == "1"
SLACKSCOPE_ORACLE_WORK = os.environ.get("SLACKSCOPE_ORACLE_WORK", "0") == "1"
SLACKSCOPE_ROUTE_ENV = [kv for kv in os.environ.get("SLACKSCOPE_ROUTE_ENV", "").split() if kv]
SLACKSCOPE_APP_ENV = application_env([kv for kv in os.environ.get("SLACKSCOPE_APP_ENV", "").split() if kv])
SLACKSCOPE_PLAIN = False
_INVOCATION_ENV = (list(SLACKSCOPE_AGENT_ENV), list(SLACKSCOPE_ROUTE_ENV), list(SLACKSCOPE_APP_ENV))


def _parallel(fn, items, workers: int = 8) -> None:
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(workers) as ex:
        list(ex.map(fn, items))


def agent_settings(scheduler_mode: str, node: str, addresses: dict[str, str], *, calibration: bool = False) -> dict[str, str]:
    agent_mode = agent_mode_name(scheduler_mode)
    use_service_control = scheduler_uses_service_level_control(scheduler_mode)
    return dict(kv.split("=", 1) for kv in [
        f"AGENT_SCHEDULER_MODE={agent_mode}",
        f"AGENT_CONCURRENCY_CONTROL_MODE={('static' if (use_service_control and SERVICE_WINDOWS) else 'cpu_window') if ADAPTIVE_CONTROL else 'static'}",
        f"AGENT_SERVICE_CONTROL_MODE={('cpu_window' if (use_service_control and SERVICE_WINDOWS) else 'none') if ADAPTIVE_CONTROL else 'none'}",
        *shedding_env(scheduler_mode, node, addresses, calibration=calibration),
        *SLACKSCOPE_AGENT_ENV,
        *([f"AGENT_NODE_QUEUE_LIMIT={per_pod_node_bound(node)}"] if (SLACKSCOPE_QUEUE_PER_POD and not calibration) else []),
        *((["AGENT_CONCURRENCY_CONTROL_MODE=static", f"AGENT_MAX_CONCURRENCY={CALIBRATION_UNCAPPED_SLOTS}"])
          if (calibration and CALIBRATION_UNCAPPED) else []),
    ])


def set_modes(
    kubeconfig: str,
    namespace: str,
    *,
    worker_nodes: list[str],
    app_deploys: list[str],
    scheduler_mode: str,
    lb_mode: str,
    calibration: bool = False,
) -> None:
    route_mode = route_mode_name(lb_mode)
    route_template_override = ""
    patch_app_cpu_limits(
        kubeconfig,
        namespace,
        app_deploys=app_deploys,
        enabled=scheduler_uses_pod_cpu_limits(scheduler_mode),
    )
    require_node_proxy(kubeconfig, namespace, worker_nodes)
    app_env = SLACKSCOPE_APP_ENV + application_wiring_env()
    app_env = app_env + sorted(set(unset_condition_keys("app", app_env)) | {f"{k}-" for k in APP_ENV_NOT_READ})
    _parallel(lambda d: kubectl(kubeconfig, "-n", namespace, "set", "env", f"deploy/{d}", *app_env), app_deploys)

    addresses = {node: agent_address(kubeconfig, namespace, node) for node in worker_nodes}

    def configure_agent(node: str) -> None:
        settings = agent_settings(scheduler_mode, node, addresses, calibration=calibration)
        settings.update(kv.split("=", 1) for kv in agent_wiring_env(route_mode, route_template_override))
        current = [f"{k}={v}" for k, v in settings.items()]
        stale_route = [k for k in unset_condition_keys("route", SLACKSCOPE_ROUTE_ENV) if k not in ("ROUTE_MODE-", "ROUTE_TEMPLATE_OVERRIDE_MODE-")]
        kubectl(kubeconfig, "-n", namespace, "set", "env", f"deploy/slack-node-agent-{node}",
                *current, *unset_condition_keys("agent", current), *stale_route)

    _parallel(configure_agent, worker_nodes)
    kubectl(
        kubeconfig,
        "-n",
        namespace,
        "set",
        "env",
        "ds/route-service",
        f"ROUTE_MODE={route_mode}",
        f"ROUTE_TEMPLATE_OVERRIDE_MODE={route_template_override}",
        call_deadline_env(),
        *routing_fix_env(),
        *SLACKSCOPE_ROUTE_ENV,
        "ROUTE_LAZY_VIEWS=true",
        *[k for k in unset_condition_keys("route", SLACKSCOPE_ROUTE_ENV) if k not in ("ROUTE_MODE-", "ROUTE_TEMPLATE_OVERRIDE_MODE-", "ROUTE_LAZY_VIEWS-")],
    )
    kubectl(kubeconfig, "-n", namespace, "rollout", "restart", "ds/route-service")
    kubectl(kubeconfig, "-n", namespace, "rollout", "restart", *[f"deploy/slack-node-agent-{node}" for node in worker_nodes])
    kubectl(kubeconfig, "-n", namespace, "rollout", "restart", *[f"deploy/{deploy}" for deploy in app_deploys])
    rollout_wait_all(kubeconfig, namespace, worker_nodes, app_deploys)
    if RESTART_WAYPOINTS:
        restart_waypoints(kubeconfig, namespace, worker_nodes)
    wait_for_ready_endpoints(kubeconfig, namespace, app_deploys)


RESTART_WAYPOINTS = os.environ.get("SLACKSCOPE_RESTART_WAYPOINTS", "0") == "1"
CALIBRATION_UNCAPPED = os.environ.get("SLACKSCOPE_CALIBRATION_UNCAPPED", "1") == "1"
CALIBRATION_UNCAPPED_SLOTS = 1024
PLAIN_WAYPOINT = "slackscope-waypoint-plain"
WAYPOINT_LABEL = "gateway.networking.k8s.io/gateway-name"
LAST_WAYPOINT_RESTART: dict[str, Any] = {}


def waypoint_deploys(worker_nodes: list[str]) -> list[str]:
    return [waypoint_name_for_node(node) for node in worker_nodes] + [PLAIN_WAYPOINT]


def waypoint_pods(kubeconfig: str, namespace: str, names: list[str]) -> list[dict]:
    selector = f"{WAYPOINT_LABEL} in ({','.join(names)})"
    return list(kubectl_json(kubeconfig, "-n", namespace, "get", "pods", "-l", selector).get("items", []))


def fresh_waypoints_ready(pods: list[dict], endpoints: Mapping[str, list[str]], old: set[str], expected: Mapping[str, int]) -> list[str]:
    waiting: list[str] = []
    by_name: dict[str, list[dict]] = {name: [] for name in expected}
    for pod in pods:
        meta = pod.get("metadata", {})
        name = str(meta.get("labels", {}).get(WAYPOINT_LABEL, ""))
        if meta.get("name") in old:
            waiting.append(f"{meta.get('name')} (from before the restart) still present")
            continue
        if name in by_name:
            by_name[name].append(pod)
    for name, want in sorted(expected.items()):
        new = by_name[name]
        ready = [p for p in new if not p["metadata"].get("deletionTimestamp") and any(
            c.get("type") == "Ready" and c.get("status") == "True" for c in p.get("status", {}).get("conditions", []))]
        if len(ready) != want or len(new) != want:
            waiting.append(f"{name}: {len(ready)}/{want} new pods ready ({len(new)} present)")
            continue
        ips = sorted(str(p.get("status", {}).get("podIP", "")) for p in ready)
        if sorted(endpoints.get(name, [])) != ips:
            waiting.append(f"{name}: service endpoints {sorted(endpoints.get(name, []))} are not the new pods {ips}")
    return waiting


def waypoint_endpoints(kubeconfig: str, namespace: str, names: list[str]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for item in kubectl_json(kubeconfig, "-n", namespace, "get", "endpoints").get("items", []):
        name = str(item["metadata"]["name"])
        if name in names:
            out[name] = [str(a.get("ip")) for sub in (item.get("subsets") or []) for a in (sub.get("addresses") or [])]
    return out


def restart_waypoints(kubeconfig: str, namespace: str, worker_nodes: list[str], timeout_s: float = 300.0) -> dict[str, Any]:
    global LAST_WAYPOINT_RESTART
    names = waypoint_deploys(worker_nodes)
    expected = {name: 1 for name in names[:-1]}
    expected[PLAIN_WAYPOINT] = int(kubectl_json(kubeconfig, "-n", namespace, "get", f"deploy/{PLAIN_WAYPOINT}")["spec"]["replicas"])
    started = time.time()
    old = {str(p["metadata"]["name"]) for p in waypoint_pods(kubeconfig, namespace, names)}
    kubectl(kubeconfig, "-n", namespace, "rollout", "restart", *[f"deploy/{name}" for name in names])
    for name in names:
        kubectl(kubeconfig, "-n", namespace, "rollout", "status", f"deploy/{name}", f"--timeout={int(timeout_s)}s")
    deadline = started + timeout_s
    while True:
        waiting = fresh_waypoints_ready(waypoint_pods(kubeconfig, namespace, names), waypoint_endpoints(kubeconfig, namespace, names),
                                        old, expected)
        if not waiting:
            break
        if time.time() > deadline:
            raise RunError(f"waypoints not serving {timeout_s:.0f} s after their restart: {'; '.join(waiting[:6])}")
        time.sleep(1.0)
    LAST_WAYPOINT_RESTART = {"waypoints": names, "replaced_pods": len(old), "seconds": round(time.time() - started, 1)}
    log(f"waypoints restarted: {len(names)} deployments ({sum(expected.values())} pods, node and plain) serving after "
        f"{LAST_WAYPOINT_RESTART['seconds']:g} s")
    return LAST_WAYPOINT_RESTART


def wait_for_ready_endpoints(kubeconfig: str, namespace: str, app_deploys: list[str], timeout_s: float = 300.0) -> None:
    deadline = time.time() + timeout_s
    while True:
        payload = kubectl_json(kubeconfig, "-n", namespace, "get", "endpoints")
        ready = set()
        for item in payload.get("items", []):
            name = str(item["metadata"]["name"])
            if any(str(sub.get("addresses") or []) != "[]" for sub in (item.get("subsets") or [])):
                ready.add(name)
        missing = [d for d in app_deploys if d not in ready]
        if not missing:
            break
        if time.time() > deadline:
            raise RunError(f"services without ready endpoints after {timeout_s:.0f}s: {sorted(missing)[:8]}")
        time.sleep(3.0)
    time.sleep(30.0)


SETTINGS_CHECK = os.environ.get("SLACKSCOPE_SETTINGS_CHECK", "enforce").strip().lower() or "enforce"
DEFAULT_QUEUE_BOUND = int(os.environ.get("SLACKSCOPE_DEFAULT_QUEUE_BOUND", "20"))
AGENT_ENV_DEFAULTS = {
    "AGENT_SCHEDULER_MODE": "slack",
    "AGENT_NODE_QUEUE_LIMIT": "0",
    "AGENT_SERVICE_QUEUE_LIMIT": "0",
    "AGENT_EVICT_POLICY": "",
    "AGENT_CANCEL_REQUESTS": "true",
    "AGENT_SHED_HOPELESS": "false",
    "AGENT_SJF_ESTIMATE": "type",
    "AGENT_PIPELINE_DEADLINE": "endpoint",
    "AGENT_PIPELINE_RULE": "first",
    "AGENT_VIRTUAL_DEADLINE_MULT": "0",
    "AGENT_ORACLE_REQUEST_TYPE": "false",
    "AGENT_ORACLE_WORK": "false",
    "AGENT_CONCURRENCY_CONTROL_MODE": "static",
    "AGENT_SERVICE_CONTROL_MODE": "none",
    "AGENT_SERVICE_FIXED_LIMIT": "0",
}
ORACLE_KEYS = ("AGENT_ORACLE_REQUEST_TYPE", "AGENT_ORACLE_WORK", "ROUTE_ORACLE_REQUEST_TYPE", "LOADGEN_ORACLE_REQUEST_TYPE")


def _truthy(value: object) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def experiment_agent_env(env: Mapping[str, str]) -> dict[str, str]:
    out = dict(env)
    for key, default in AGENT_ENV_DEFAULTS.items():
        if str(out.get(key, "")).strip() == "":
            out[key] = default
    if not out["AGENT_EVICT_POLICY"]:
        base = str(out["AGENT_SCHEDULER_MODE"]).strip().lower()
        out["AGENT_EVICT_POLICY"] = "rescue" if base in SLACKSCOPE_NODE_LEVEL_MODES else "drop_tail"
    return out


def declared_oracles(condition: Mapping[str, Any]) -> set[str]:
    out = {t.strip() for t in str(condition.get("oracle", "") or "").split(",") if t.strip()}
    if SLACKSCOPE_ORACLE_TYPE:
        out.add("type")
    if SLACKSCOPE_ORACLE_WORK:
        out.add("work")
    return out


def arm_queue_scope(scheduler_mode: str, condition: Mapping[str, Any]) -> str:
    declared = str(condition.get("queue", "") or "").strip().lower()
    if condition.get("plain") == "1":
        return "none"
    if declared:
        if declared not in {"node", "pod", "none"}:
            raise RunError(f"condition queue {declared!r}: expected node, pod or none")
        return declared
    mode = agent_mode_name(scheduler_mode)
    if mode in NODE_QUEUED_MODES:
        return "node"
    if mode in PER_POD_MODES:
        return "pod"
    raise RunError(f"scheduler mode {scheduler_mode} ({mode}) has no queue rule; declare \"queue\" in its condition")


def _route_setting(condition: Mapping[str, Any], key: str, default: str) -> str:
    for kv in str(condition.get("route", "") or "").split():
        if kv.startswith(key + "="):
            return kv.split("=", 1)[1]
    return default


def check_arm_settings(
    scheduler_mode: str,
    condition: Mapping[str, Any],
    agent_envs: Mapping[str, Mapping[str, str]],
    other_envs: Mapping[str, Mapping[str, str]] | None = None,
) -> list[str]:
    violations: list[str] = []
    mode = agent_mode_name(scheduler_mode)
    scope = arm_queue_scope(scheduler_mode, condition)
    bound = int(condition.get("queue_bound", DEFAULT_QUEUE_BOUND) or DEFAULT_QUEUE_BOUND)
    if bound != DEFAULT_QUEUE_BOUND and not _truthy(condition.get("queue_bound_study", "")):
        violations.append(f"the condition sets queue_bound {bound} (default: {DEFAULT_QUEUE_BOUND}) without declaring queue_bound_study: true")
    per_pod = int(condition.get("queue_bound_per_pod", 0) or 0)
    if per_pod and (scope != "node" or not _truthy(condition.get("queue_bound_study", ""))):
        violations.append("queue_bound_per_pod (the equal-buffer control) needs a node-queued arm that declares queue_bound_study: true")
    oracles = declared_oracles(condition)
    for node, raw in sorted(agent_envs.items()):
        env = experiment_agent_env(raw)
        where = f"{node}:"
        if str(env["AGENT_SCHEDULER_MODE"]) != mode:
            violations.append(f"{where} AGENT_SCHEDULER_MODE={env['AGENT_SCHEDULER_MODE']}, the arm is {mode}")
        nq, sq = int(env["AGENT_NODE_QUEUE_LIMIT"] or 0), int(env["AGENT_SERVICE_QUEUE_LIMIT"] or 0)
        want = bound
        if per_pod:
            want = per_pod * NODE_APP_PODS[node] if node in NODE_APP_PODS else (nq if nq >= per_pod and nq % per_pod == 0 else per_pod)
        if scope == "node" and (nq, sq) != (want, 0):
            violations.append(f"{where} node-queued arm needs AGENT_NODE_QUEUE_LIMIT={want} and AGENT_SERVICE_QUEUE_LIMIT=0, has {nq} and {sq}")
        if scope == "pod" and (nq, sq) != (0, bound):
            violations.append(f"{where} per-pod arm needs AGENT_SERVICE_QUEUE_LIMIT={bound} and AGENT_NODE_QUEUE_LIMIT=0, has {sq} and {nq}")
        if mode == "fcfs_node" and scope == "node":
            if env["AGENT_EVICT_POLICY"] != "rescue" or not _truthy(env["AGENT_CANCEL_REQUESTS"]):
                violations.append(f"{where} node FCFS needs SlackScope's shedding (AGENT_EVICT_POLICY=rescue, AGENT_CANCEL_REQUESTS=true), "
                                  f"has {env['AGENT_EVICT_POLICY']} and {env['AGENT_CANCEL_REQUESTS']}")
        if mode in {"sjf_svc", "sjf_node"} and env["AGENT_SJF_ESTIMATE"] != "endpoint":
            violations.append(f"{where} SJF must order by the endpoint's average (AGENT_SJF_ESTIMATE=endpoint), has "
                              f"{env['AGENT_SJF_ESTIMATE']!r}, which asks SlackScope's classifier")
        if mode in {"grandslam", "grandslam_node", "fifer", "fifer_node"}:
            if env["AGENT_PIPELINE_DEADLINE"] != "derived":
                violations.append(f"{where} GrandSLAm/Fifer must use SlackScope's derived deadline (AGENT_PIPELINE_DEADLINE=derived), "
                                  f"has {env['AGENT_PIPELINE_DEADLINE']!r}")
            elif float(env["AGENT_VIRTUAL_DEADLINE_MULT"] or 0) <= 0:
                violations.append(f"{where} AGENT_PIPELINE_DEADLINE=derived is inert without AGENT_VIRTUAL_DEADLINE_MULT>0 "
                                  f"(run with --no-slo-deadlines)")
        want_term = _route_setting(condition, "ROUTE_MARGINAL_DEADLINE_TERM", "true").strip().lower()
        have_term = str(env.get("ROUTE_MARGINAL_DEADLINE_TERM", "") or "true").strip().lower()
        if have_term != want_term:
            violations.append(f"{where} ROUTE_MARGINAL_DEADLINE_TERM={have_term}, the arm's condition sets {want_term}")
        for key in ORACLE_KEYS:
            if _truthy(env.get(key, "")) and ("type" if "REQUEST_TYPE" in key else "work") not in oracles:
                violations.append(f"{where} {key} is on and the arm declares no {'type' if 'REQUEST_TYPE' in key else 'work'} oracle")
    for pod, env in sorted((other_envs or {}).items()):
        for key in ORACLE_KEYS:
            if _truthy(env.get(key, "")) and ("type" if "REQUEST_TYPE" in key else "work") not in oracles:
                violations.append(f"{pod}: {key} is on and the arm declares no oracle")
    return violations


def static_condition_check(phases: list[PhaseSpec]) -> dict[str, list[str]]:
    global SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV, SLACKSCOPE_PLAIN
    saved = (SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV, SLACKSCOPE_PLAIN)
    out: dict[str, list[str]] = {}
    try:
        for phase in phases:
            condition = apply_condition(phase.condition)
            settings = agent_settings(phase.scheduler_mode, "n", {"n": "agent:8080"})
            route = dict(kv.split("=", 1) for kv in SLACKSCOPE_ROUTE_ENV if "=" in kv)
            settings.update(route)
            app = dict(kv.split("=", 1) for kv in SLACKSCOPE_APP_ENV if "=" in kv)
            out[phase.label] = check_arm_settings(phase.scheduler_mode, condition, {"(planned)": settings},
                                                  {"(planned route)": route, "(planned app)": app})
    finally:
        SLACKSCOPE_AGENT_ENV, SLACKSCOPE_ROUTE_ENV, SLACKSCOPE_APP_ENV, SLACKSCOPE_PLAIN = saved
    return out


def _container_env(pod: Mapping[str, Any]) -> dict[str, str]:
    env: dict[str, str] = {}
    for container in pod["spec"].get("containers", []):
        if container.get("name") in ("istio-proxy",):
            continue
        for item in container.get("env", []) or []:
            env[str(item.get("name", ""))] = str(item["value"]) if "value" in item else f"<from {sorted(item.get('valueFrom', {}))}>"
        break
    return env


def collect_experiment_env(kubeconfig: str, namespace: str, worker_nodes: list[str]) -> dict[str, Any]:
    pods = [p for p in kubectl_json(kubeconfig, "-n", namespace, "get", "pods")["items"]
            if p["status"].get("phase") == "Running" and not p["metadata"].get("deletionTimestamp")]
    agents: dict[str, dict[str, str]] = {}
    routers: dict[str, dict[str, str]] = {}
    apps: dict[str, dict[str, str]] = {}
    for pod in pods:
        name = str(pod["metadata"]["name"])
        labels = pod["metadata"].get("labels", {}) or {}
        node = str(pod["spec"].get("nodeName", ""))
        if any(name.startswith(f"slack-node-agent-{n}-") for n in worker_nodes):
            if name.startswith(f"slack-node-agent-{node}-"):
                if node in agents:
                    raise RunError(f"two running node agents on {node}")
                agents[node] = _container_env(pod)
        elif name.startswith("route-service-"):
            routers[f"{name}@{node}"] = _container_env(pod)
        elif labels.get("experiment") == "slackscope-eval" and labels.get("app") not in {
                "trace-collector", "slack-node-agent", "route-service", "slackscope-wasm-http"}:
            apps[f"{name}@{node}"] = _container_env(pod)
    missing = [n for n in worker_nodes if n not in agents]
    if missing:
        raise RunError(f"no running node agent on {missing}")
    arm_keys = {kv.split("=", 1)[0] for kv in SLACKSCOPE_APP_ENV if "=" in kv} | set(ORACLE_KEYS)
    app_variants = sorted({json.dumps({k: e.get(k) for k in sorted(arm_keys) if k in e}, sort_keys=True) for e in apps.values()})
    return {"agents": agents, "routers": routers, "app_env_variants": [json.loads(v) for v in app_variants],
            "app_pods": sorted(apps), "app_env_sample": next(iter(apps.values()), {})}


def verify_arm_settings(kubeconfig: str, namespace: str, worker_nodes: list[str], phase: PhaseSpec,
                       condition: Mapping[str, Any], out_dir: pathlib.Path) -> dict[str, Any]:
    observed_env = collect_experiment_env(kubeconfig, namespace, worker_nodes)
    agents = {n: experiment_agent_env(e) for n, e in observed_env["agents"].items()}
    others = dict(observed_env["routers"])
    others.update({f"app variant {i}": e for i, e in enumerate(observed_env["app_env_variants"])})
    violations = check_arm_settings(phase.scheduler_mode, condition, agents, others)
    ruled = sorted({k for k in AGENT_ENV_DEFAULTS})
    for node in sorted(agents):
        log(f"{phase.label}: agent {node} starts with " + " ".join(f"{k}={agents[node][k]}" for k in ruled))
    if len(observed_env["app_env_variants"]) > 1:
        violations.append(f"application pods run with {len(observed_env['app_env_variants'])} different settings of the arm's "
                          f"variables: {observed_env['app_env_variants'][:2]}")
    record = {"settings_check": SETTINGS_CHECK, "queue_scope": arm_queue_scope(phase.scheduler_mode, condition),
              "queue_bound": int(condition.get("queue_bound", DEFAULT_QUEUE_BOUND) or DEFAULT_QUEUE_BOUND),
              "queue_bound_per_pod": int(condition.get("queue_bound_per_pod", 0) or 0),
              "node_app_pods": dict(NODE_APP_PODS),
              "declared_oracles": sorted(declared_oracles(condition)), "violations": violations,
              "agent_settings": agents, "agent_env": observed_env["agents"], "routers": observed_env["routers"],
              "app_env_variants": observed_env["app_env_variants"], "app_pods": observed_env["app_pods"],
              "app_env_sample": observed_env["app_env_sample"]}
    write_json(out_dir / "experiment_env.json", record)
    if record["queue_bound"] != DEFAULT_QUEUE_BOUND:
        log(f"{phase.label}: declared queue bound {record['queue_bound']} (default: {DEFAULT_QUEUE_BOUND}); a queue-bound study arm")
    if violations:
        message = f"{phase.label}: invalid settings: " + "; ".join(violations[:8]) + \
            (f" (+{len(violations) - 8} more)" if len(violations) > 8 else "")
        if SETTINGS_CHECK == "enforce":
            raise RunError(message)
        log("SETTINGS GUARD (warn only): " + message)
    return record


def endpoint_classes(workload_config: Mapping[str, Any]) -> dict[str, list[int]]:
    out: dict[str, list[int]] = {}
    for c in workload_config.get("classes", []):
        out.setdefault(f"{c['root_service']}{c['root_path']}", []).append(int(c["class_id"]))
    return out


def busiest_endpoint(workload_config: Mapping[str, Any], runtime_metadata: Mapping[str, Any]) -> str:
    arrivals = runtime_metadata.get("arrivals_by_class", {})
    by_ep = endpoint_classes(workload_config)
    return max(sorted(by_ep), key=lambda ep: sum(float(arrivals.get(str(c), {}).get("rps", 0)) for c in by_ep[ep]))


def busiest_service(workload_config: Mapping[str, Any], runtime_metadata: Mapping[str, Any], placement: Mapping[str, Any],
                    endpoint: str, multiplier: float) -> str:
    arrivals = runtime_metadata.get("arrivals_by_class", {})
    surged = set(endpoint_classes(workload_config)[endpoint])
    demand: dict[str, float] = {}
    for c in workload_config["classes"]:
        cid = int(c["class_id"])
        rps = float(arrivals.get(str(cid), {}).get("rps", 0)) * (multiplier if cid in surged else 1.0)
        for span in workload_config["templates"][str(cid)]["spans"]:
            demand[span["service"]] = demand.get(span["service"], 0.0) + rps * float(span["distribution"].get("mean_ms") or 0) / 1000.0
    visited = {span["service"] for cid in surged for span in workload_config["templates"][str(cid)]["spans"]}
    plan = placement["service_plan"]
    return max(sorted(visited), key=lambda s: demand.get(s, 0.0) / max(1, len(plan.get(s, []))))


def _cpu_milli(value: str) -> float:
    value = str(value or "0").strip()
    return float(value[:-1]) if value.endswith("m") else float(value) * 1000.0


class ScaleOut:

    def __init__(self, kubeconfig: str, namespace: str, service: str, placement: Mapping[str, Any],
                 worker_nodes: list[str], node: str = "") -> None:
        self.kubeconfig, self.namespace, self.service = kubeconfig, namespace, service
        copies = placement["service_plan"][service]
        self.source = str(copies[0]["host"])
        self.name = f"{service}-r{len(copies)}"
        hosting = {str(c["node"]) for c in copies}
        if not node:
            requested = {n: 0.0 for n in worker_nodes}
            for pod in kubectl_json(kubeconfig, "-n", namespace, "get", "pods", "-l", "experiment=slackscope-eval")["items"]:
                n = str(pod["spec"].get("nodeName", ""))
                if n in requested:
                    for ctr in pod["spec"].get("containers", []):
                        requested[n] += _cpu_milli(((ctr.get("resources") or {}).get("requests") or {}).get("cpu", "0"))
            free = [n for n in worker_nodes if n not in hosting]
            if not free:
                raise RunError(f"scale-out: every worker already holds a copy of {service}")
            node = min(free, key=lambda n: (requested[n], n))
        if node in hosting:
            raise RunError(f"scale-out node {node} already holds a copy of {service}")
        self.node = node
        self.record: dict[str, Any] = {"service": service, "copy": self.name, "node": node, "cloned_from": self.source}

    def _strip(self, obj: dict) -> dict:
        meta = obj["metadata"]
        for key in ("uid", "resourceVersion", "creationTimestamp", "generation", "managedFields", "selfLink"):
            meta.pop(key, None)
        meta.get("annotations", {}).pop("deployment.kubernetes.io/revision", None)
        meta.get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
        obj.pop("status", None)
        return obj

    def prepare(self) -> None:
        self.cleanup()
        svc = self._strip(kubectl_json(self.kubeconfig, "-n", self.namespace, "get", f"svc/{self.source}"))
        svc["metadata"]["name"] = self.name
        svc["metadata"]["labels"]["app"] = self.name
        svc["metadata"]["labels"]["istio.io/use-waypoint"] = waypoint_name_for_node(self.node)
        svc["spec"]["selector"]["replica-id"] = self.name
        for key in ("clusterIP", "clusterIPs"):
            svc["spec"].pop(key, None)
        dep = self._strip(kubectl_json(self.kubeconfig, "-n", self.namespace, "get", f"deploy/{self.source}"))
        dep["metadata"]["name"] = self.name
        for labels in (dep["metadata"]["labels"], dep["spec"]["selector"]["matchLabels"], dep["spec"]["template"]["metadata"]["labels"]):
            labels["replica-id"] = self.name
        dep["spec"]["replicas"] = 1
        dep["spec"]["template"]["spec"].setdefault("nodeSelector", {})["kubernetes.io/hostname"] = self.node
        dep["spec"]["template"]["metadata"].get("annotations", {}).pop("kubectl.kubernetes.io/restartedAt", None)
        self.deployment_manifest = json.dumps(dep)
        apply_yaml(self.kubeconfig, json.dumps(svc))
        self.record["service_created_unix_s"] = time.time()

    def fire(self) -> None:
        self.record["requested_unix_s"] = time.time()
        apply_yaml(self.kubeconfig, self.deployment_manifest)
        self.record["deployment_created_unix_s"] = time.time()
        deadline = time.time() + 120.0
        while time.time() < deadline:
            slices = kubectl_json(self.kubeconfig, "-n", self.namespace, "get", "endpointslices", "-l",
                                  f"kubernetes.io/service-name={self.name}")["items"]
            if any((ep.get("conditions") or {}).get("ready") for s in slices for ep in (s.get("endpoints") or [])):
                self.record["ready_unix_s"] = time.time()
                log(f"scale-out: {self.name} on {self.node} Ready {self.record['ready_unix_s'] - self.record['requested_unix_s']:.1f} s after the request")
                return
            time.sleep(0.5)
        self.record["ready_unix_s"] = None
        log(f"scale-out: {self.name} not Ready 120 s after the request")

    def cleanup(self) -> None:
        kubectl(self.kubeconfig, "-n", self.namespace, "delete", "deploy", self.name, "--ignore-not-found", "--wait=true", check=False)
        kubectl(self.kubeconfig, "-n", self.namespace, "delete", "svc", self.name, "--ignore-not-found", check=False)
        kubectl(self.kubeconfig, "-n", self.namespace, "wait", "--for=delete", "pod", "-l", f"replica-id={self.name}",
                "--timeout=120s", check=False)


def ensure_classifier_mounts(kubeconfig: str, namespace: str, worker_nodes: list[str]) -> None:
    for node in worker_nodes:
        deploy = f"slack-node-agent-{node}"
        patch = {
            "spec": {
                "template": {
                    "spec": {
                        "volumes": [{
                            "name": "classifier-artifact",
                            "configMap": {"name": "slackscope-classifier-artifact"},
                        }],
                        "containers": [{
                            "name": deploy,
                            "env": [{"name": "CLASSIFIER_ARTIFACT_PATH", "value": "/classifier/classifier-artifact.json"}],
                            "volumeMounts": [{
                                "name": "classifier-artifact",
                                "mountPath": "/classifier",
                                "readOnly": True,
                            }],
                        }],
                    }
                }
            }
        }
        kubectl(kubeconfig, "-n", namespace, "patch", f"deploy/{deploy}", "--type=strategic", "-p", json.dumps(patch))
    route_patch = {
        "spec": {
            "template": {
                "spec": {
                    "volumes": [{
                        "name": "classifier-artifact",
                        "configMap": {"name": "slackscope-classifier-artifact"},
                    }],
                    "containers": [{
                        "name": "route-service",
                        "env": [{"name": "CLASSIFIER_ARTIFACT_PATH", "value": "/classifier/classifier-artifact.json"}],
                        "volumeMounts": [{
                            "name": "classifier-artifact",
                            "mountPath": "/classifier",
                            "readOnly": True,
                        }],
                    }],
                }
            }
        }
    }
    kubectl(kubeconfig, "-n", namespace, "patch", "ds/route-service", "--type=strategic", "-p", json.dumps(route_patch))


REMAINING_WORK_CONFIGMAP = "slackscope-remaining-work"


def apply_remaining_work_artifact(kubeconfig: str, namespace: str, remaining: Mapping[str, Any]) -> None:
    manifest = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": REMAINING_WORK_CONFIGMAP, "namespace": namespace, "labels": {"experiment": "slackscope-eval"}},
        "data": {"remaining_work.json": json.dumps(remaining, sort_keys=True)},
    }
    apply_yaml(kubeconfig, json.dumps(manifest))


def mounted_remaining_work_source(kubeconfig: str, namespace: str) -> str:
    data = kubectl_json(kubeconfig, "-n", namespace, "get", f"configmap/{REMAINING_WORK_CONFIGMAP}")["data"]
    return str(json.loads(data["remaining_work.json"]).get("source", ""))


PLACEHOLDER_REMAINING_WORK = {"key_fields": ["service"], "source": "placeholder_before_calibration", "positions": {},
                              "static_remaining_by_service": {}}


def rollout_classifier_artifact(kubeconfig: str, namespace: str, artifact_path: pathlib.Path, worker_nodes: list[str], app_deploys: list[str],
                                remaining_path: pathlib.Path | None = None) -> str:
    if remaining_path is not None:
        apply_remaining_work_artifact(kubeconfig, namespace, json.loads(remaining_path.read_text(encoding="utf-8")))
    manifest = kubectl(
        kubeconfig,
        "-n",
        namespace,
        "create",
        "configmap",
        "slackscope-classifier-artifact",
        "--from-file",
        f"classifier-artifact.json={artifact_path}",
        "--dry-run=client",
        "-o",
        "yaml",
    ).stdout
    apply_yaml(kubeconfig, manifest)
    ensure_classifier_mounts(kubeconfig, namespace, worker_nodes)
    kubectl(kubeconfig, "-n", namespace, "rollout", "restart", "ds/route-service")
    for node in worker_nodes:
        kubectl(kubeconfig, "-n", namespace, "rollout", "restart", f"deploy/slack-node-agent-{node}")
    rollout_wait_all(kubeconfig, namespace, worker_nodes, app_deploys)
    return sha256_file(artifact_path)


def save_cluster_snapshot(kubeconfig: str, namespace: str, out_dir: pathlib.Path) -> None:
    write_json(out_dir / "nodes.json", kubectl_json(kubeconfig, "get", "nodes"))
    write_json(out_dir / "pods.json", kubectl_json(kubeconfig, "-n", namespace, "get", "pods"))
    write_json(out_dir / "services.json", kubectl_json(kubeconfig, "-n", namespace, "get", "svc"))
    with contextlib.suppress(Exception):
        write_text(out_dir / "wasmplugin.yaml", kubectl(kubeconfig, "-n", namespace, "get", "wasmplugin/slackscope-ingress-filter", "-o", "yaml").stdout)


def preflight_checks(
    kubeconfig: str,
    namespace: str,
    out_dir: pathlib.Path,
    *,
    runtime_cfg: Mapping[str, dict],
) -> None:
    save_cluster_snapshot(kubeconfig, namespace, out_dir)
    runtime_metadata = runtime_cfg["runtime_metadata"]
    placement = runtime_cfg["placement"]
    worker_nodes = [str(v) for v in runtime_metadata.get("worker_nodes", [])]
    nodes = kubectl_json(kubeconfig, "get", "nodes")["items"]
    by_name = {item["metadata"]["name"]: item for item in nodes}
    for node_name in [LOADGEN_NODE, *worker_nodes]:
        if node_name not in by_name:
            raise RunError(f"missing node {node_name}")
        conditions = {cond["type"]: cond["status"] for cond in by_name[node_name]["status"].get("conditions", [])}
        if conditions.get("Ready") != "True":
            raise RunError(f"node {node_name} is not Ready")

    pods = kubectl_json(kubeconfig, "-n", namespace, "get", "pods")["items"]
    running = [pod for pod in pods if pod["status"].get("phase") == "Running"]
    route_pods = [pod for pod in running if pod["metadata"]["name"].startswith("route-service-")]
    route_nodes = {str(pod["spec"].get("nodeName", "")) for pod in route_pods}
    expected_route_nodes = {str(v) for v in [LOADGEN_NODE, *worker_nodes]}
    if route_nodes != expected_route_nodes:
        raise RunError(f"route-service nodes mismatch: got {sorted(route_nodes)} expected {sorted(expected_route_nodes)}")
    agent_pods = [pod for pod in running if any(pod["metadata"]["name"].startswith(f"slack-node-agent-{n}-") for n in worker_nodes)]
    if len(agent_pods) != len(worker_nodes):
        raise RunError(f"expected {len(worker_nodes)} node-agent pods, found {len(agent_pods)}")
    waypoint_nodes = {
        pod["spec"].get("nodeName")
        for pod in running
        if any(pod["metadata"]["name"].startswith(f"{waypoint_name_for_node(n)}-") for n in worker_nodes)
    }
    missing_waypoints = [node for node in worker_nodes if node not in waypoint_nodes]
    if missing_waypoints:
        raise RunError(f"missing waypoint pod on nodes: {missing_waypoints}")

    allowed_nodes_by_service = {
        str(service): {str(replica["node"]) for replica in replicas}
        for service, replicas in placement["service_plan"].items()
    }
    app_pods = [
        pod for pod in running
        if pod["metadata"]["labels"].get("experiment") == "slackscope-eval"
        and pod["metadata"]["labels"].get("app") not in {"trace-collector", "slack-node-agent", "route-service", "slackscope-wasm-http"}
    ]
    for pod in app_pods:
        app_label = str(pod["metadata"]["labels"].get("app", ""))
        node_name = str(pod["spec"].get("nodeName", ""))
        if app_label not in allowed_nodes_by_service:
            continue
        if node_name not in allowed_nodes_by_service[app_label]:
            raise RunError(f"pod {pod['metadata']['name']} for {app_label} landed on {node_name}, expected {sorted(allowed_nodes_by_service[app_label])}")

    services = kubectl_json(kubeconfig, "-n", namespace, "get", "svc")["items"]
    services_by_name = {str(item["metadata"]["name"]): item for item in services}
    for node_name in worker_nodes:
        service_name = f"slack-node-agent-{node_name}"
        svc = services_by_name.get(service_name)
        if svc is None:
            raise RunError(f"missing node-agent service {service_name}")
        expected = waypoint_name_for_node(node_name)
        got = str(svc["metadata"].get("labels", {}).get("istio.io/use-waypoint", ""))
        if got != expected:
            raise RunError(f"node-agent service {service_name} waypoint mismatch: got {got!r} expected {expected!r}")
    for service_name, replicas in placement["service_plan"].items():
        service_nodes = sorted({str(replica["node"]) for replica in replicas})
        aggregate = services_by_name.get(str(service_name))
        if aggregate is None:
            raise RunError(f"missing service {service_name}")
        aggregate_waypoint = str(aggregate["metadata"].get("labels", {}).get("istio.io/use-waypoint", ""))
        if len(service_nodes) == 1:
            expected = waypoint_name_for_node(service_nodes[0])
            if aggregate_waypoint != expected:
                raise RunError(f"service {service_name} waypoint mismatch: got {aggregate_waypoint!r} expected {expected!r}")
        elif aggregate_waypoint:
            raise RunError(f"multi-node aggregate service {service_name} should not pin a single waypoint; got {aggregate_waypoint!r}")
        if len(replicas) <= 1:
            continue
        for replica in replicas:
            replica_name = str(replica["host"])
            replica_svc = services_by_name.get(replica_name)
            if replica_svc is None:
                raise RunError(f"missing replica service {replica_name}")
            expected = waypoint_name_for_node(str(replica["node"]))
            got = str(replica_svc["metadata"].get("labels", {}).get("istio.io/use-waypoint", ""))
            if got != expected:
                raise RunError(f"replica service {replica_name} waypoint mismatch: got {got!r} expected {expected!r}")

    wasm_yaml = kubectl(kubeconfig, "-n", namespace, "get", "wasmplugin/slackscope-ingress-filter", "-o", "yaml").stdout
    wasm_doc = yaml.safe_load(wasm_yaml)
    if "slackscope-wasm-http" not in str(wasm_doc["spec"].get("url", "")):
        raise RunError("WasmPlugin does not point at in-cluster wasm server")
    target_refs = list(wasm_doc.get("spec", {}).get("targetRefs", []) or [])
    target_names = sorted(str(item.get("name", "")) for item in target_refs)
    expected_targets = sorted(waypoint_name_for_node(node) for node in worker_nodes)
    if target_names != expected_targets:
        raise RunError(f"WasmPlugin targetRefs mismatch: got {target_names} expected {expected_targets}")
    local_sha = sha256_file(WASM_PLUGIN)
    if str(wasm_doc["spec"].get("sha256", "")) != local_sha:
        raise RunError("WasmPlugin sha does not match local plugin.wasm")


def get_logs_since(kubeconfig: str, namespace: str, resource: str, since_seconds: int, container: str | None = None) -> str:
    cmd = ["-n", namespace, "logs", resource, f"--since={since_seconds}s"]
    if container:
        cmd.extend(["-c", container])
    return kubectl(kubeconfig, *cmd).stdout


def clear_spans(collector_url: str) -> None:
    http_json("DELETE", collector_url + "/api/spans")


def query_spans(collector_url: str, request_id: str = "") -> dict:
    suffix = ""
    if request_id:
        suffix = "?" + urllib.parse.urlencode({"request_id": request_id})
    return http_json("GET", collector_url + "/api/spans" + suffix)


def query_summary(collector_url: str) -> dict:
    return http_json("GET", collector_url + "/api/summary")


def require_lossless_trace_summary(summary: dict, *, context: str, fatal: bool = True) -> None:
    retention = dict(summary.get("retention", {}) or {})
    dropped = int(retention.get("dropped_spans", 0) or 0)
    if not dropped:
        return
    if fatal:
        raise RunError(f"{context}: trace collector dropped {dropped} spans")
    log(f"{context}: trace collector dropped {dropped} spans; phase metrics come from the load generator")


def sample_all_stats(
    kubeconfig: str,
    namespace: str,
    *,
    last_stats: dict[str, dict] | None = None,
    context: str = "stats",
) -> dict[str, dict]:
    try:
        payload = kubectl_raw_json(
            kubeconfig,
            f"/api/v1/namespaces/{namespace}/services/http:route-service:8080/proxy/debug/all-stats",
        )
    except Exception as exc:
        if last_stats is not None:
            log(f"{context}: using cached stats after route-service aggregated stats fetch failure: {exc}")
            return last_stats
        raise RunError(f"{context}: unable to fetch aggregated stats from route-service: {exc}") from exc

    sampled = {str(node): dict(stats) for node, stats in dict(payload.get("nodes", {})).items()}
    errors = {str(node): str(err) for node, err in dict(payload.get("errors", {})).items()}
    if errors:
        recovered: list[str] = []
        missing: list[str] = []
        for node, err in errors.items():
            if last_stats is not None and node in last_stats:
                sampled[node] = last_stats[node]
                recovered.append(node)
                continue
            missing.append(f"{node}: {err}")
        if missing:
            for attempt in range(6):
                time.sleep(5.0)
                try:
                    payload = kubectl_raw_json(
                        kubeconfig,
                        f"/api/v1/namespaces/{namespace}/services/http:route-service:8080/proxy/debug/all-stats",
                    )
                except Exception:
                    continue
                retry_sampled = {str(node): dict(stats) for node, stats in dict(payload.get("nodes", {})).items()}
                retry_errors = {str(node): str(err) for node, err in dict(payload.get("errors", {})).items()}
                if not retry_errors:
                    log(f"{context}: aggregated stats recovered after {attempt + 1} retries")
                    return retry_sampled
            raise RunError(f"{context}: unable to fetch aggregated stats for all nodes: {'; '.join(missing)}")
        if recovered:
            log(f"{context}: using cached stats for nodes {sorted(recovered)} after route-service aggregation miss")
    return sampled


def route_selections(kubeconfig: str, namespace: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    with contextlib.suppress(Exception):
        for pod in kubectl_json(kubeconfig, "-n", namespace, "get", "pods", "-l", "app=route-service")["items"]:
            name = pod["metadata"]["name"]
            with contextlib.suppress(Exception):
                out[str(pod["spec"].get("nodeName", name))] = kubectl_raw_json(
                    kubeconfig, f"/api/v1/namespaces/{namespace}/pods/http:{name}:8080/proxy/debug/route-selections")
        for pod in kubectl_json(kubeconfig, "-n", namespace, "get", "pods", "-l", "app=slack-node-agent")["items"]:
            name = pod["metadata"]["name"]
            with contextlib.suppress(Exception):
                out[str(pod["spec"].get("nodeName", name)) + "/agent"] = kubectl_raw_json(
                    kubeconfig, f"/api/v1/namespaces/{namespace}/pods/http:{name}:8081/proxy/debug/route-selections")
    return out


def zero_stats(stats_map: dict[str, dict]) -> bool:
    return all(int(stats.get("active", 0)) == 0 and int(stats.get("queued", 0)) == 0 for stats in stats_map.values())


def poll_until_zero(kubeconfig: str, namespace: str, *, timeout_s: float = 20.0) -> dict[str, dict]:
    deadline = time.time() + timeout_s
    latest = sample_all_stats(kubeconfig, namespace, context="drain-check start")
    while time.time() < deadline:
        latest = sample_all_stats(kubeconfig, namespace, last_stats=latest, context="drain-check")
        if zero_stats(latest):
            return latest
        time.sleep(0.2)
    raise RunError(f"queues did not drain to zero within {timeout_s}s: {json.dumps(latest, sort_keys=True)}")


def build_artifact(
    spans_path: pathlib.Path,
    artifact_path: pathlib.Path,
    slo_multiplier: float = 1.0,
    *,
    edge_latency_path: pathlib.Path | None = None,
    remaining_path: pathlib.Path | None = None,
    assignments_path: pathlib.Path | None = None,
) -> dict:
    cmd = [
        sys.executable,
        str(ARTIFACT_BUILDER),
        "--input",
        str(spans_path),
        "--output",
        str(artifact_path),
        "--slo-multiplier",
        str(slo_multiplier),
    ]
    if edge_latency_path is not None:
        cmd += ["--edge-latency", str(edge_latency_path)]
    if remaining_path is not None:
        cmd += ["--remaining-work-output", str(remaining_path)]
    if assignments_path is not None:
        cmd += ["--assignments-output", str(assignments_path)]
    run_cmd(cmd)
    return json.loads(artifact_path.read_text(encoding="utf-8"))


def edge_latency_records(loadgen_summary: Mapping[str, Any]) -> dict[str, float]:
    return {str(r["request_id"]): float(r["latency_ms"]) for r in loadgen_summary.get("requests") or []
            if r.get("ok") and r.get("request_id") and r.get("latency_ms") is not None}


def zero_queue_quantile_by_class(workload_config: Mapping[str, Any], quantile: float = 0.9,
                                 samples: int = 5000) -> dict[str, float]:
    sys.path.insert(0, str(ROOT / "harness"))
    import loadgen as loadgen

    seed = str(workload_config["process_seed"])
    out: dict[str, float] = {}
    for class_id, template in workload_config["templates"].items():
        values = sorted(
            loadgen.compute_request_ideal_latency_ms(template, request_id=f"zq-{class_id}-{i}", process_seed=seed)
            for i in range(samples)
        )
        out[str(class_id)] = float(values[min(len(values) - 1, int(quantile * len(values)))])
    return out

def validate_artifact(artifact: Mapping[str, Any], remaining: Mapping[str, Any] | None = None) -> dict[str, Any]:
    templates = artifact.get("templates", {})
    if not templates:
        raise RunError("artifact contains no templates")
    if not artifact.get("fallback_request_type"):
        raise RunError("artifact missing fallback_request_type")
    for key, tmpl in templates.items():
        if key.startswith("class-") or str(tmpl.get("request_type", "")).startswith("class-"):
            raise RunError(f"template {key} is named after a generator class: the artifact was not learned from unlabelled traces")
        if float(tmpl.get("latency_p90_ms") or 0.0) <= 0.0:
            raise RunError(f"template {key} has no learned deadline basis (latency_p90_ms)")
        if "zero_queue_p90_ms" in tmpl:
            raise RunError(f"template {key} carries zero_queue_p90_ms, the scorer's profile")
    learning = artifact.get("learning") or {}
    if learning.get("latency_source") != "edge":
        raise RunError(f"artifact latencies come from {learning.get('latency_source')!r}, not the edge's records")
    if remaining is not None:
        if remaining.get("source") != "calibration_traces":
            raise RunError(f"remaining-work model source is {remaining.get('source')!r}, not calibration traces")
        covered = {p["template"] for rows in (remaining.get("positions") or {}).values() for p in rows}
        missing = sorted(set(templates) - covered)
        if missing:
            raise RunError(f"remaining-work model has no positions for templates {missing[:5]}")
    hints = artifact.get("root_endpoint_hints", {})
    log(f"artifact templates: {len(templates)} learned from {learning.get('requests')} requests "
        f"(span end: {learning.get('span_end')}); {len(hints)} unambiguous root-endpoint hint(s)")
    return {
        "template_count": len(templates),
        "fallback_request_type": artifact.get("fallback_request_type", ""),
        "root_endpoint_hints": len(hints),
        "learning": learning,
        "remaining_work_services": len((remaining or {}).get("positions") or {}),
    }


def assert_scheduling_oracles_off(kubeconfig: str, namespace: str) -> dict[str, Any]:
    offenders: list[str] = []
    seen: dict[str, str] = {}
    pods = kubectl_json(kubeconfig, "-n", namespace, "get", "pods")["items"]
    for pod in pods:
        name = pod["metadata"]["name"]
        for container in pod["spec"].get("containers", []):
            for env in container.get("env", []) or []:
                key = env.get("name", "")
                if key not in ("AGENT_ORACLE_REQUEST_TYPE", "ROUTE_ORACLE_REQUEST_TYPE",
                               "LOADGEN_ORACLE_REQUEST_TYPE", "AGENT_ORACLE_WORK"):
                    continue
                value = str(env.get("value", "")).strip().lower()
                seen[f"{name}:{key}"] = value
                if value in ("1", "true", "yes", "on"):
                    offenders.append(f"{name}:{key}={value}")
    if offenders:
        raise RunError("scheduling oracle enabled on measured pods: " + ", ".join(sorted(offenders)))
    log(f"oracle check: {len(seen)} oracle env var(s) inspected, all disabled")
    return {"checked": len(seen), "offenders": []}


def run_single_request(
    kubeconfig: str,
    namespace: str,
    pod_name: str,
    *,
    class_id: int,
) -> tuple[dict, list[dict]]:
    cmd = [
        "kubectl",
        "-n",
        namespace,
        "exec",
        pod_name,
        "--",
        "env",
        *(["LOADGEN_PLAIN_SUFFIX=-plain"] if SLACKSCOPE_PLAIN else []),
        *([f"SLO_MODE={SLO_MODE}"] if SLO_MODE else []),
        "python",
        "/scripts/loadgen.py",
        "--single-class",
        str(class_id),
    ]
    if NO_SLO_DEADLINES:
        cmd.append("--omit-slo-header")
    elif SLO_TABLE_JSON:
        cmd.extend(["--fixed-slo-json", SLO_TABLE_JSON])
    proc = subprocess.Popen(cmd, env=kubectl_env(kubeconfig), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    stats_samples: list[dict] = []
    last_stats: dict[str, dict] | None = None
    while proc.poll() is None:
        last_stats = sample_all_stats(kubeconfig, namespace, last_stats=last_stats, context=f"smoke class {class_id}")
        stats_samples.append({"ts": time.time(), "stats": last_stats})
        time.sleep(0.05)
    stdout, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RunError(f"single request failed: {stderr}\n{stdout}")
    last_stats = sample_all_stats(kubeconfig, namespace, last_stats=last_stats, context=f"smoke class {class_id} final")
    stats_samples.append({"ts": time.time(), "stats": last_stats})
    try:
        result = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RunError(f"invalid smoke output: {stdout}") from exc
    return result, stats_samples


MESH_STALE_RESET = "upstream connect error or disconnect/reset before headers. reset reason: connection termination"
SMOKE_ATTEMPTS = 12
SMOKE_SETTLE_S = 15.0
SMOKE_FLUSH_DURATION_S = 5.0
SMOKE_FLUSH_RPS_SCALE = 0.5
SMOKE_FLUSH_SETTLE_S = 2.0
SMOKE_FLUSH_SEED = 1


def stale_mesh_reset(result: Mapping[str, Any]) -> bool:
    try:
        status = int(result.get("status") or 0)
    except (TypeError, ValueError):
        return False
    return status in (502, 503) and MESH_STALE_RESET in str(result.get("body") or "")


def smoke_flush_command(namespace: str, pod_name: str, *, threads: int, duration_s: float = SMOKE_FLUSH_DURATION_S,
                        rps_scale: float = SMOKE_FLUSH_RPS_SCALE) -> list[str]:
    cmd = ["kubectl", "-n", namespace, "exec", pod_name, "--", "env",
           *(["LOADGEN_PLAIN_SUFFIX=-plain"] if SLACKSCOPE_PLAIN else []),
           *([f"SLO_MODE={SLO_MODE}"] if SLO_MODE else []),
           "python", "/scripts/loadgen.py",
           "--duration-s", str(duration_s), "--warmup-s", "0", "--cooldown-s", "0", "--rps-scale", str(rps_scale),
           "--threads", str(threads), "--seed", str(SMOKE_FLUSH_SEED), "--burst-k", "1.0"]
    if NO_SLO_DEADLINES:
        cmd.append("--omit-slo-header")
    elif SLO_TABLE_JSON:
        cmd.extend(["--fixed-slo-json", SLO_TABLE_JSON])
    return cmd


def flush_stale_mesh_connections(kubeconfig: str, namespace: str, pod_name: str, *, threads: int) -> dict[str, Any]:
    cmd = smoke_flush_command(namespace, pod_name, threads=threads)
    started = time.time()
    try:
        proc = subprocess.run(cmd, env=kubectl_env(kubeconfig), capture_output=True, text=True,
                              timeout=SMOKE_FLUSH_DURATION_S + 150.0)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "timed out", "seconds": round(time.time() - started, 1)}
    record: dict[str, Any] = {"ok": proc.returncode == 0, "seconds": round(time.time() - started, 1)}
    try:
        summary = json.loads(proc.stdout)
        record.update(requests=summary.get("completed_requests"), failed=summary.get("failure_count"))
    except (json.JSONDecodeError, AttributeError):
        record["error"] = (proc.stderr or proc.stdout or "")[-300:]
    return record


def probe_until_ok(probe, flush, *, class_id: int, attempts: int = SMOKE_ATTEMPTS, sleep=time.sleep) -> tuple[dict, list[dict], list[dict]]:
    flushes: list[dict] = []
    result: dict = {}
    samples: list[dict] = []
    for attempt in range(attempts):
        result, samples = probe()
        if result.get("ok"):
            break
        if stale_mesh_reset(result):
            log(f"smoke class {class_id}: attempt {attempt + 1} not ok (status={result.get('status')}, a waypoint reset a "
                f"stale pooled connection); flushing with {SMOKE_FLUSH_DURATION_S:g} s of unmeasured load")
            record = {"attempt": attempt + 1, **flush()}
            flushes.append(record)
            log(f"smoke class {class_id}: flush after attempt {attempt + 1}: {json.dumps(record, sort_keys=True)}")
            sleep(SMOKE_FLUSH_SETTLE_S)
        else:
            log(f"smoke class {class_id}: attempt {attempt + 1} not ok "
                f"(status={result.get('status')}); retrying after rollout settle")
            sleep(SMOKE_SETTLE_S)
    return result, samples, flushes


def validate_smoke(
    *,
    kubeconfig: str,
    namespace: str,
    smoke_result: Mapping[str, Any],
    spans_payload: Mapping[str, Any],
    waypoint_logs: Mapping[str, str],
    agent_logs: Mapping[str, str],
    placement: Mapping[str, Any],
    expected_span_count: int,
) -> dict[str, Any]:
    if int(smoke_result.get("status", 0)) != 200:
        raise RunError(f"smoke failed: {json.dumps(dict(smoke_result), sort_keys=True)}")
    spans = list(spans_payload.get("spans", []))
    if int(spans_payload.get("count", len(spans))) != expected_span_count:
        raise RunError(f"smoke span count mismatch: got {spans_payload.get('count')} expected {expected_span_count}")
    service_plan = placement["service_plan"]
    service_to_nodes = {str(service): {str(replica["node"]) for replica in replicas} for service, replicas in service_plan.items()}
    seen_service_nodes = {}
    for span in spans:
        service = str(span.get("service", "")).split(".", 1)[0]
        node = str(span.get("node_name", ""))
        if not service or not node:
            raise RunError(f"span missing service/node: {span}")
        if node not in service_to_nodes.get(service, set()):
            raise RunError(f"service {service} executed on {node}, expected {sorted(service_to_nodes.get(service, set()))}")
        seen_service_nodes[service] = node
    request_id = str(smoke_result["request_id"])
    filter_hits = {node for node, text in agent_logs.items() if request_id in text}
    for pod_name, text in waypoint_logs.items():
        if request_id not in text:
            continue
        for service, node_name in seen_service_nodes.items():
            if pod_name.startswith(f"{waypoint_name_for_node(node_name)}-") or pod_name == waypoint_name_for_node(node_name):
                filter_hits.add(node_name)
    missing_filter_nodes = sorted(set(seen_service_nodes.values()) - filter_hits)
    if missing_filter_nodes:
        raise RunError(f"missing ingress-filter evidence on nodes {missing_filter_nodes} for request {request_id}")
    for node_name, text in agent_logs.items():
        services_here = [svc for svc, node in seen_service_nodes.items() if node == node_name]
        if not services_here:
            continue
        if "[complete]" not in text:
            raise RunError(f"missing /complete logs on {node_name}")
        for service in services_here:
            if f"svc={service}" not in text:
                raise RunError(f"missing node-agent classify evidence for {service} on {node_name}")
    drained = poll_until_zero(kubeconfig, namespace)
    return {
        "service_to_node": seen_service_nodes,
        "final_stats": drained,
    }


def filter_measured_stats(stats_samples: list[dict], *, phase_start_ts: float, duration_s: float, warmup_s: float, cooldown_s: float) -> list[dict]:
    meas_lo = phase_start_ts + warmup_s
    meas_hi = phase_start_ts + duration_s - cooldown_s
    return [sample for sample in stats_samples if meas_lo <= float(sample["ts"]) <= meas_hi]


def run_loadgen_phase(
    kubeconfig: str,
    namespace: str,
    pod_name: str,
    *,
    label: str,
    out_dir: pathlib.Path,
    duration_s: float,
    warmup_s: float,
    cooldown_s: float,
    rps_scale: float,
    threads: int,
    include_request_records: bool = False,
    burst_k: float | None = None,
    load_segments: str = "",
    oracle_request_type: bool = False,
    oracle_work: bool = False,
    share: str = "",
    seed: str = "",
    start_at_unix_s: float | None = None,
    timed_actions: list[tuple[float, Any]] | None = None,
) -> tuple[dict, list[dict], list[dict]]:
    cmd = [
        "kubectl",
        "-n",
        namespace,
        "exec",
        pod_name,
        "--",
    ]
    env_prefix = []
    if oracle_request_type:
        env_prefix.append("LOADGEN_ORACLE_REQUEST_TYPE=1")
    if oracle_work:
        env_prefix.append("LOADGEN_ORACLE_WORK=1")
    if SLACKSCOPE_PLAIN:
        env_prefix.append("LOADGEN_PLAIN_SUFFIX=-plain")
    if share:
        env_prefix.append(f"LOADGEN_SHARE={share}")
    if seed:
        env_prefix.append(f"LOADGEN_SEED={seed}")
    if SLO_MODE:
        env_prefix.append(f"SLO_MODE={SLO_MODE}")
    if env_prefix:
        cmd.extend(["env"] + env_prefix)
    cmd += [
        "python",
        "/scripts/loadgen.py",
        "--duration-s",
        str(duration_s),
        "--warmup-s",
        str(warmup_s),
        "--cooldown-s",
        str(cooldown_s),
        "--rps-scale",
        str(rps_scale),
        "--threads",
        str(threads),
    ]
    if include_request_records:
        cmd.append("--include-results")
    if SLO_TABLE_JSON:
        cmd.extend(["--fixed-slo-json", SLO_TABLE_JSON])
    if NO_SLO_DEADLINES:
        cmd.append("--omit-slo-header")
    remote_output = f"/tmp/loadgen_{label}.json"
    cmd.extend(["--output", remote_output])
    if burst_k is not None:
        cmd.extend(["--burst-k", str(burst_k)])
    if load_segments:
        cmd.extend(["--load-segments", load_segments])
    if start_at_unix_s is not None:
        cmd.extend(["--start-at-unix-s", f"{start_at_unix_s:.3f}"])
    phase_start_ts = time.time()
    proc = subprocess.Popen(cmd, env=kubectl_env(kubeconfig), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    last_stats = sample_all_stats(kubeconfig, namespace, context=f"{label} pre")
    stats_samples = [{"ts": time.time(), "stats": last_stats}]
    deadline = phase_start_ts + float(duration_s) + float(warmup_s) + float(cooldown_s) + 240.0
    killed = False
    pending_actions = sorted(timed_actions or [], key=lambda a: a[0])
    action_threads: list[threading.Thread] = []
    while proc.poll() is None:
        while pending_actions and time.time() >= pending_actions[0][0]:
            t = threading.Thread(target=pending_actions.pop(0)[1], daemon=True)
            t.start()
            action_threads.append(t)
        last_stats = sample_all_stats(kubeconfig, namespace, last_stats=last_stats, context=label)
        stats_samples.append({"ts": time.time(), "stats": last_stats})
        if time.time() > deadline:
            log(f"{label}: loadgen exec still open {time.time() - phase_start_ts:.0f}s after start; killing it and reading {remote_output}")
            proc.kill()
            killed = True
            break
        time.sleep(0.25)
    stdout, stderr = proc.communicate()
    for t in action_threads:
        t.join(timeout=150.0)
    if pending_actions:
        log(f"{label}: {len(pending_actions)} timed action(s) never ran: the load generator ended first")
    if proc.returncode != 0 and not killed:
        raise RunError(f"{label} loadgen failed: {stderr}\n{stdout}")
    if "LOADGEN PHASE INVALID" in (stderr or ""):
        log(f"{label}: " + next(line for line in stderr.splitlines() if "LOADGEN PHASE INVALID" in line))
    last_stats = sample_all_stats(kubeconfig, namespace, last_stats=last_stats, context=f"{label} final")
    stats_samples.append({"ts": time.time(), "stats": last_stats})
    try:
        summary = json.loads(stdout)
    except json.JSONDecodeError:
        summary = {}
    if "groups" not in summary:
        fetched = subprocess.run(["kubectl", "-n", namespace, "cp", f"{pod_name}:{remote_output}", str(out_dir / f"{label}_loadgen_raw.json")],
                                 env=kubectl_env(kubeconfig), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=300)
        try:
            summary = json.load(open(out_dir / f"{label}_loadgen_raw.json"))
            (out_dir / f"{label}_loadgen_raw.json").unlink()
        except (OSError, json.JSONDecodeError) as exc:
            raise RunError(f"invalid {label} loadgen output (stdout and {remote_output}): {stdout[-500:]} {fetched.stderr}") from exc
    phase_start_ts = float((summary.get("loadgen") or {}).get("start_wall_unix_s") or phase_start_ts)
    measured_stats = filter_measured_stats(
        stats_samples,
        phase_start_ts=phase_start_ts,
        duration_s=duration_s,
        warmup_s=warmup_s,
        cooldown_s=cooldown_s,
    )
    validity = loadgen_validity(summary)
    summary["harness_validity"] = validity
    if not validity["valid"]:
        log(f"!!! {label}: PHASE INVALID, NOT TO BE SCORED: " + "; ".join(validity["reasons"]))
        write_text(out_dir / "INVALID.txt", "\n".join(validity["reasons"]) + "\n")
    write_json(out_dir / f"{label}_loadgen.json", summary)
    write_json(out_dir / f"{label}_stats_samples.json", stats_samples)
    write_json(out_dir / f"{label}_measured_stats_samples.json", measured_stats)
    return summary, stats_samples, measured_stats


def loadgen_validity(summary: Mapping[str, Any]) -> dict[str, Any]:
    block = summary.get("loadgen") or {}
    reasons: list[str] = []
    if not block.get("open_loop"):
        reasons.append("the load generator that ran is not the open-loop one")
    reasons += [str(r) for r in summary.get("invalid_reasons") or []]
    if block and summary.get("valid") is False and not summary.get("invalid_reasons"):
        reasons.append("the load generator marked the phase invalid")
    return {"valid": not reasons, "reasons": reasons, "version": block.get("version", ""),
            "send_lateness_ms": (block.get("send_lateness_ms") or {}).get("measured", {})}


FLAGGED_ERROR_FRACTION = float(os.environ.get("SLACKSCOPE_FLAGGED_ERROR_FRACTION", os.environ.get("SLACKSCOPE_MAX_ERROR_FRACTION", "0.005")))


def validate_measured_phase(summary: Mapping[str, Any], stats_samples: list[dict], *, label: str) -> dict[str, Any]:
    measured = int(summary.get("measured_requests", 0) or 0)
    reasons: list[str] = []
    if int(summary.get("submitted_requests", 0) or 0) <= 0:
        reasons.append("submitted no requests")
    if int(summary.get("completed_requests", 0) or 0) <= 0 or measured <= 0:
        reasons.append("no completed or measured requests")
    failures = list(summary.get("failures", []) or [])
    if "failure_count" in summary:
        errors = int(summary["failure_count"])
    elif ((summary.get("groups") or {}).get("all") or {}).get("error_count") is not None:
        errors = int(summary["groups"]["all"]["error_count"])
    else:
        errors = len(failures)
    rate = errors / measured if measured else 0.0
    flagged = rate > FLAGGED_ERROR_FRACTION
    if flagged:
        log(f"!!! {label}: {errors} of {measured} measured requests failed other than by admission ({100 * rate:.2f}%, above "
            f"{100 * FLAGGED_ERROR_FRACTION:.2f}%): scored as drops, phase flagged: {json.dumps(failures[:1], sort_keys=True)[:300]}")
    elif errors:
        log(f"{label}: {errors} non-shed request errors (counted as misses): {json.dumps(failures[:1], sort_keys=True)[:300]}")
    if reasons:
        log(f"!!! {label}: PHASE INVALID: " + "; ".join(reasons))
    by_node = {}
    for sample in stats_samples:
        for node_name, stats in sample.get("stats", {}).items():
            by_node.setdefault(node_name, {"active": 0, "queued": 0})
            by_node[node_name]["active"] = max(by_node[node_name]["active"], int(stats.get("active", 0)))
            by_node[node_name]["queued"] = max(by_node[node_name]["queued"], int(stats.get("queued", 0)))
    return {"hot_activity": by_node, "measured_requests": measured, "error_count": errors, "error_rate": rate,
            "flagged": flagged, "flagged_threshold": FLAGGED_ERROR_FRACTION, "invalid_reasons": reasons}


def phase_completion(phase_summary: Mapping[str, Any], record: Mapping[str, Any]) -> dict[str, Any]:
    hv = phase_summary.get("harness_validity") or {}
    reasons = list(hv.get("reasons") or []) + list(record.get("invalid_reasons") or [])
    return {"complete": True, "valid": bool(hv.get("valid", False)) and not record.get("invalid_reasons"),
            "invalid_reasons": reasons, "flagged": bool(record.get("flagged")), "error_count": int(record.get("error_count", 0)),
            "error_rate": float(record.get("error_rate", 0.0)), "flagged_threshold": float(record.get("flagged_threshold", 0.0)),
            "measured_requests": int(record.get("measured_requests", 0)), "drain_error": str(record.get("drain_error", "")),
            "completed_unix_s": time.time()}


def compare_metrics(fcfs: Mapping[str, Any], slack: Mapping[str, Any]) -> dict[str, Any]:
    wins = []
    for key in ("all",):
        fcfs_group = fcfs["groups"][key]
        slack_group = slack["groups"][key]
        if float(slack_group.get("miss_rate", 0.0)) < float(fcfs_group.get("miss_rate", 0.0)):
            wins.append({"metric": "miss_rate", "group": key})
        if float(slack_group.get("p95_ms", 0.0)) < float(fcfs_group.get("p95_ms", 0.0)):
            wins.append({"metric": "p95_ms", "group": key})
    return {"wins": wins}


def main() -> None:
    if not (SYSTEM_ROOT / "src" / "core").is_dir() and not {"-h", "--help"} & set(sys.argv[1:]):
        sys.exit(f"fetch failed: {SYSTEM_ROOT / 'src' / 'core'}")
    parser = argparse.ArgumentParser(description="Run one experiment point.")
    parser.add_argument("--kubeconfig", default=DEFAULT_KUBECONFIG)
    parser.add_argument("--namespace", default=NAMESPACE)
    parser.add_argument("--loadgen-image", default="python:3.11-slim")
    parser.add_argument("--output-dir", default="")
    parser.add_argument("--skip-deploy", action="store_true")
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SLACKSCOPE_SEED", "42")))
    parser.add_argument("--total-rps", type=float, default=float(os.environ.get("SLACKSCOPE_TOTAL_RPS", "40")))
    parser.add_argument("--burst-k", type=float, default=float(os.environ.get("SLACKSCOPE_BURST_K", "0.8")))
    parser.add_argument("--placement-algorithm", default=os.environ.get("SLACKSCOPE_PLACEMENT_ALGORITHM", "cpu_envelope_pairgain"))
    parser.add_argument("--depth", type=int, default=None)
    parser.add_argument("--width", type=int, default=None)
    parser.add_argument("--family-mix", default=None)
    parser.add_argument("--slackable-span-fraction", type=float, default=None)
    parser.add_argument("--slack-contrast-ratio", type=float, default=None)
    parser.add_argument("--disambiguation-probability", type=float, default=None)
    parser.add_argument("--entry-ambiguity", type=float, default=None)
    parser.add_argument("--duration-s", type=float, default=60.0)
    parser.add_argument("--warmup-s", type=float, default=5.0)
    parser.add_argument("--cooldown-s", type=float, default=5.0)
    parser.add_argument("--calibration-duration-s", type=float, default=120.0)
    parser.add_argument("--calibration-rps-scale", type=float, default=0.25)
    parser.add_argument("--calibration-burst-k", type=float, default=1.0)
    parser.add_argument("--calibrate-only", action="store_true")
    parser.add_argument("--classifier-artifact", default="")
    parser.add_argument("--remaining-work-artifact", default="")
    parser.add_argument("--phase-rps-scale", type=float, default=1.0)
    parser.add_argument("--phase-burst-k", type=float, default=None)
    parser.add_argument("--phase-load-segments", default="")
    parser.add_argument("--phase-load-step", default="")
    parser.add_argument("--phase-endpoint-surge", default="")
    parser.add_argument("--surge-endpoint", default="")
    parser.add_argument("--scaleout-service", default="")
    parser.add_argument("--scaleout-node", default="")
    parser.add_argument("--case-start-lead-s", type=float, default=25.0)
    parser.add_argument("--threads", type=int, default=256)
    parser.add_argument("--include-request-records", action="store_true")
    parser.add_argument("--slo-table", default="")
    parser.add_argument("--slo-mode", default="", choices=("", "per_request_oracle", "fixed_class"))
    parser.add_argument("--score-class-p90", action="store_true")
    parser.add_argument("--unqueued-profile", default="")
    parser.add_argument("--dump-phase-traces", action="store_true")
    parser.add_argument("--no-slo-deadlines", action="store_true")
    parser.add_argument(
        "--phase",
        action="append",
        default=[],
    )
    args = parser.parse_args()
    global ENDPOINT_BUDGET_BASIS_JSON
    phases = parse_phase_specs(args.phase)
    check_same_application_env()
    if args.no_slo_deadlines:
        global NO_SLO_DEADLINES
        NO_SLO_DEADLINES = True
        log(f"no operator SLO: agents derive deadlines from predicted call graphs (multiplier {VIRTUAL_DEADLINE_MULT})")
    if args.slo_table:
        global SLO_TABLE_JSON, SLO_MODE
        SLO_TABLE_JSON = json.dumps({str(k): round(float(v), 3) for k, v in json.load(open(args.slo_table)).items()}, sort_keys=True)
        log(f"live SLO table from {args.slo_table}: {SLO_TABLE_JSON}")
    if args.slo_mode:
        SLO_MODE = args.slo_mode
        log(f"scoring mode: {SLO_MODE}")
    if args.calibrate_only and args.classifier_artifact:
        raise RunError("--calibrate-only and --classifier-artifact exclude each other")
    saved_artifact = pathlib.Path(args.classifier_artifact).resolve() if args.classifier_artifact else None
    saved_remaining = None
    if saved_artifact is not None:
        saved_remaining = (pathlib.Path(args.remaining_work_artifact).resolve() if args.remaining_work_artifact
                           else saved_artifact.parent / "remaining_work.json")
        for path in (saved_artifact, saved_remaining):
            if not path.is_file():
                raise RunError(f"saved calibration artifact not found: {path}")
    elif args.remaining_work_artifact:
        raise RunError("--remaining-work-artifact needs --classifier-artifact")
    if SETTINGS_CHECK != "off" and not args.calibrate_only:
        planned = static_condition_check(phases)
        bad = {label: v for label, v in planned.items() if v}
        for label, v in bad.items():
            log(f"SETTINGS GUARD: {label}: " + "; ".join(v))
        if bad and SETTINGS_CHECK == "enforce":
            raise RunError(f"refusing to start: {len(bad)} arm(s) with invalid settings: {sorted(bad)}")
    if any(p.scaleout for p in phases) and not args.phase_endpoint_surge:
        raise RunError("a +scaleout phase needs --phase-endpoint-surge T:M")

    timestamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    started_at = iso_now()
    output_dir = pathlib.Path(args.output_dir) if args.output_dir else (ROOT / "results" / "live_runs" / timestamp)
    output_dir.mkdir(parents=True, exist_ok=True)
    write_text(output_dir / "started_at.txt", started_at + "\n")

    phase_summaries: dict[str, dict] = {}
    calibration_summary: dict[str, object] = {}
    invalid_phases: dict[str, list[str]] = {}
    case_record: dict[str, Any] = {}

    def emit_final_summary(*, success: bool = False) -> None:
        comparison = {"wins": []}
        if "fcfs_node_lr" in phase_summaries and "slack_sa" in phase_summaries:
            comparison = compare_metrics(phase_summaries["fcfs_node_lr"], phase_summaries["slack_sa"])
        final_summary = {
            "started_at": started_at,
            "operating_point": {
                "seed": int(args.seed),
                "total_rps": float(args.total_rps),
                "burst_k": float(args.burst_k),
                "placement_algorithm": str(args.placement_algorithm),
                "depth": None if args.depth is None else int(args.depth),
                "width": None if args.width is None else int(args.width),
                "family_mix": None if args.family_mix is None else str(args.family_mix),
                "slackable_span_fraction": None if args.slackable_span_fraction is None else float(args.slackable_span_fraction),
                "slack_contrast_ratio": None if args.slack_contrast_ratio is None else float(args.slack_contrast_ratio),
                "disambiguation_probability": None if args.disambiguation_probability is None else float(args.disambiguation_probability),
                "entry_ambiguity": None if args.entry_ambiguity is None else float(args.entry_ambiguity),
                "duration_s": float(args.duration_s),
                "warmup_s": float(args.warmup_s),
                "cooldown_s": float(args.cooldown_s),
                "calibration_duration_s": float(args.calibration_duration_s),
                "calibration_rps_scale": float(args.calibration_rps_scale),
                "calibration_burst_k": float(args.calibration_burst_k),
                "classifier_artifact": str(saved_artifact or ""),
                "remaining_work_artifact": str(saved_remaining or ""),
            },
            "runtime_metadata": runtime_metadata if "runtime_metadata" in locals() else {},
            "placement": placement if "placement" in locals() else {},
            "calibration": calibration_summary,
            "phases": {phase.label: {"scheduler_mode": phase.scheduler_mode, "lb_mode": route_mode_name(phase.lb_mode)} for phase in phases},
            "results": phase_summaries,
            "comparison": comparison,
            "invalid_phases": invalid_phases,
            "case_study": case_record,
        }
        write_json(output_dir / "final_summary.json", final_summary)
        if success and invalid_phases:
            write_text(output_dir / "INVALID.txt", "".join(f"{k}: {'; '.join(v)}\n" for k, v in sorted(invalid_phases.items())))
            log(f"!!! INVALID phases (not open-loop within bounds), not to be scored: {sorted(invalid_phases)}")
        elif success:
            write_text(output_dir / "SUCCESS.txt", "ok\n")

    if not args.skip_deploy:
        log("Deploying the workload.")
        deploy_proc = run_cmd(
            ["/bin/bash", str(DEPLOY_SCRIPT)],
            env={
                **kubectl_env(args.kubeconfig),
                "SLACKSCOPE_IMAGE_TAG": DEFAULT_IMAGE_TAG,
                "SLACKSCOPE_SEED": str(args.seed),
                "SLACKSCOPE_TOTAL_RPS": str(args.total_rps),
                "SLACKSCOPE_BURST_K": str(args.burst_k),
                "SLACKSCOPE_PLACEMENT_ALGORITHM": str(args.placement_algorithm),
                "SLACKSCOPE_DEPTH": "" if args.depth is None else str(args.depth),
                "SLACKSCOPE_WIDTH": "" if args.width is None else str(args.width),
                "SLACKSCOPE_FAMILY_MIX": "" if args.family_mix is None else str(args.family_mix),
                "SLACKSCOPE_SLACKABLE_SPAN_FRACTION": "" if args.slackable_span_fraction is None else str(args.slackable_span_fraction),
                "SLACKSCOPE_SLACK_CONTRAST_RATIO": "" if args.slack_contrast_ratio is None else str(args.slack_contrast_ratio),
                "SLACKSCOPE_DISAMBIGUATION_PROBABILITY": "" if args.disambiguation_probability is None else str(args.disambiguation_probability),
                "SLACKSCOPE_ENTRY_AMBIGUITY": "" if args.entry_ambiguity is None else str(args.entry_ambiguity),
            },
        )
        write_text(output_dir / "deploy.stdout.txt", deploy_proc.stdout)
        write_text(output_dir / "deploy.stderr.txt", deploy_proc.stderr)

    runtime_cfg = load_runtime_config(args.kubeconfig, args.namespace)
    runtime_metadata = runtime_cfg["runtime_metadata"]
    workload_config = runtime_cfg["workload_config"]
    check_entry_ambiguity(runtime_metadata, args.entry_ambiguity)
    zero_queue_p90: dict[str, float] = {}
    if args.score_class_p90:
        alpha = float(VIRTUAL_DEADLINE_MULT)
        if args.unqueued_profile:
            zero_queue_p90 = {str(k): float(v) for k, v in json.load(open(args.unqueued_profile)).items()}
            log(f"zero-queue basis: measured unqueued profile {args.unqueued_profile}")
        else:
            zero_queue_p90 = zero_queue_quantile_by_class(workload_config, quantile=0.9)
            log("zero-queue basis: spec work only")
        SLO_TABLE_JSON = json.dumps({k: round(alpha * v, 3) for k, v in zero_queue_p90.items()}, sort_keys=True)
        SLO_MODE = "fixed_class"
        log(f"scoring: alpha={alpha} x per-class p90 zero-queue latency {SLO_TABLE_JSON}")
    placement = runtime_cfg["placement"]
    worker_nodes = [str(v) for v in runtime_metadata["worker_nodes"]]
    app_deploys = sorted({str(replica["host"]) for replicas in placement["service_plan"].values() for replica in replicas})
    NODE_APP_PODS.clear()
    NODE_APP_PODS.update(node_app_pods(placement["service_plan"]))

    preflight_dir = output_dir / "preflight"
    preflight_dir.mkdir(parents=True, exist_ok=True)
    preflight_checks(args.kubeconfig, args.namespace, preflight_dir, runtime_cfg=runtime_cfg)

    log(f"Preparing load generator runner on {LOADGEN_NODE}.")
    loadgen_sha = sync_loadgen_script(args.kubeconfig, args.namespace)
    write_text(output_dir / "loadgen_script.sha256.txt", loadgen_sha + "\n")
    loadgen_pod = ensure_loadgen_runner(args.kubeconfig, args.namespace, args.loadgen_image)

    case_segments = json.loads(args.phase_load_segments) if args.phase_load_segments else []
    if args.phase_load_step:
        t_s, d_s, m = (float(x) for x in args.phase_load_step.split(":"))
        case_segments.append({"start_s": t_s, "end_s": t_s + d_s, "rps_multiplier": m})
        case_record["load_step"] = {"start_s": t_s, "duration_s": d_s, "multiplier": m}
    if args.phase_endpoint_surge:
        t_s, m = (float(x) for x in args.phase_endpoint_surge.split(":"))
        endpoint = args.surge_endpoint or busiest_endpoint(workload_config, runtime_metadata)
        classes = endpoint_classes(workload_config).get(endpoint)
        if not classes:
            raise RunError(f"no classes with root endpoint {endpoint!r}; have {sorted(endpoint_classes(workload_config))}")
        case_segments.append({"start_s": t_s, "end_s": float(args.duration_s), "rps_multiplier": m, "classes": classes})
        service = args.scaleout_service or busiest_service(workload_config, runtime_metadata, placement, endpoint, m)
        case_record["surge"] = {"start_s": t_s, "multiplier": m, "endpoint": endpoint, "classes": classes,
                                "scaleout_service": service}
        log(f"case study: {endpoint} x{m} from {t_s:g} s (classes {classes}); +scaleout phases add a copy of {service} then")
    phase_load_segments = json.dumps(case_segments) if case_segments else ""
    active_scaleouts: list[ScaleOut] = []

    collector_pf = PortForward(args.kubeconfig, args.namespace, "svc/trace-collector", 8080, get_free_port())
    forwards = [collector_pf]

    def refresh_runtime_port_forwards() -> None:
        return None

    def smoke_classes() -> list[int]:
        out = []
        seen = set()
        groups = dict(workload_config.get("groups", {}))
        for group_name, values in sorted(groups.items()):
            if group_name == "all":
                continue
            for value in values:
                cls = int(value)
                if cls not in seen:
                    out.append(cls)
                    seen.add(cls)
                    break
        return out or [int(workload_config["classes"][0]["class_id"])]

    try:
        collector_pf.start()

        if RESTART_WAYPOINTS:
            log("SLACKSCOPE_RESTART_WAYPOINTS=1: every set_modes (the calibration and each arm) restarts the node and plain waypoints")
        log("Calibration: FCFS node queueing + least_requests, fresh traces.")
        apply_remaining_work_artifact(args.kubeconfig, args.namespace, PLACEHOLDER_REMAINING_WORK)
        set_modes(args.kubeconfig, args.namespace, worker_nodes=worker_nodes, app_deploys=app_deploys, scheduler_mode="fcfs_node", lb_mode="lr",
                  calibration=True)
        refresh_runtime_port_forwards()
        clear_spans(collector_pf.url(""))

        calibration_dir = output_dir / "calibration"
        calibration_dir.mkdir(parents=True, exist_ok=True)
        for class_id in smoke_classes():
            start = time.time()
            smoke_result, stats_samples, smoke_flushes = probe_until_ok(
                lambda cid=class_id: run_single_request(args.kubeconfig, args.namespace, loadgen_pod, class_id=cid),
                lambda: flush_stale_mesh_connections(args.kubeconfig, args.namespace, loadgen_pod, threads=args.threads),
                class_id=class_id,
            )
            if smoke_flushes:
                write_json(calibration_dir / f"class_{class_id}_smoke_flushes.json", smoke_flushes)
            spans_payload = query_spans(collector_pf.url(""), smoke_result["request_id"])
            since_s = max(30, int(time.time() - start) + 10)
            waypoint_pods = [
                item["metadata"]["name"]
                for item in kubectl_json(args.kubeconfig, "-n", args.namespace, "get", "pods")["items"]
                if item["metadata"]["name"].startswith("slackscope-waypoint-")
            ]
            waypoint_logs = {
                pod: get_logs_since(args.kubeconfig, args.namespace, pod, since_s, container="istio-proxy")
                for pod in waypoint_pods
            }
            agent_logs = {
                node: get_logs_since(args.kubeconfig, args.namespace, f"deploy/slack-node-agent-{node}", since_s)
                for node in worker_nodes
            }
            expected_span_count = len(workload_config["templates"][str(class_id)]["spans"])
            validation = validate_smoke(
                kubeconfig=args.kubeconfig,
                namespace=args.namespace,
                smoke_result=smoke_result,
                spans_payload=spans_payload,
                waypoint_logs=waypoint_logs,
                agent_logs=agent_logs,
                placement=placement,
                expected_span_count=expected_span_count,
            )
            write_json(calibration_dir / f"class_{class_id}_smoke_result.json", smoke_result)
            write_json(calibration_dir / f"class_{class_id}_smoke_stats_samples.json", stats_samples)
            write_json(calibration_dir / f"class_{class_id}_spans.json", spans_payload)
            write_json(calibration_dir / f"class_{class_id}_smoke_validation.json", validation)

        clear_spans(collector_pf.url(""))

        artifact_path = calibration_dir / "classifier-artifact.json"
        remaining_path = calibration_dir / "remaining_work.json"
        if saved_artifact is not None:
            log(f"Calibration skipped: rolling out {saved_artifact} and {saved_remaining}")
            artifact_path.write_bytes(saved_artifact.read_bytes())
            remaining_path.write_bytes(saved_remaining.read_bytes())
            calibration_summary = {"saved_artifact": str(saved_artifact), "saved_remaining_work": str(saved_remaining),
                                   "artifact_sha256": sha256_file(saved_artifact)}
        else:
            calibration_summary, _, _ = run_loadgen_phase(
                args.kubeconfig,
                args.namespace,
                loadgen_pod,
                label="calibration",
                out_dir=calibration_dir,
                oracle_request_type=False,
                duration_s=args.calibration_duration_s,
                warmup_s=0.0,
                cooldown_s=0.0,
                rps_scale=args.calibration_rps_scale,
                burst_k=None if args.calibration_burst_k < 0 else float(args.calibration_burst_k),
                threads=args.threads,
                include_request_records=True,
            )
            calibration_collector_summary = query_summary(collector_pf.url(""))
            write_json(calibration_dir / "collector_summary.json", calibration_collector_summary)
            require_lossless_trace_summary(calibration_collector_summary, context="calibration")
            all_spans = query_spans(collector_pf.url(""))
            write_json(calibration_dir / "spans_all.json", all_spans)
            edge_path = calibration_dir / "edge_latency.json"
            write_json(edge_path, edge_latency_records(calibration_summary))
            assignments_path = calibration_dir / "template_assignments.json"
            artifact = build_artifact(
                calibration_dir / "spans_all.json",
                artifact_path,
                slo_multiplier=float(workload_config.get("default_slo_multiplier", 1.0)),
                edge_latency_path=edge_path,
                remaining_path=remaining_path,
                assignments_path=assignments_path,
            )
            sys.path.insert(0, str(SYSTEM_ROOT / "src" / "core" / "dag_classifier"))
            import label_report

            report = label_report.template_label_report(
                json.loads(assignments_path.read_text(encoding="utf-8")),
                label_report.true_types(calibration_summary.get("requests") or []))
            write_json(calibration_dir / "template_label_report.json", report)
            log(f"learned templates vs true types: {report['templates']} templates, {report['true_types']} types, "
                f"purity {report['purity']}, merged {len(report['merged'])}, split {len(report['split'])}")
            artifact["oracle_template_by_type"] = report["oracle_template_by_type"]
            write_json(artifact_path, artifact)
        artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
        remaining = json.loads(remaining_path.read_text(encoding="utf-8"))
        artifact_validation = validate_artifact(artifact, remaining)
        basis = {str(k): round(float(v), 3) for k, v in (artifact.get("endpoint_latency_p90_ms") or {}).items() if float(v) > 0}
        ENDPOINT_BUDGET_BASIS_JSON = json.dumps(basis, sort_keys=True, separators=(",", ":")) if basis else ""
        log(f"class-free deadline basis (calibration traces): {ENDPOINT_BUDGET_BASIS_JSON or 'none'}")
        if args.calibrate_only:
            write_json(calibration_dir / "artifact_validation.json", artifact_validation)
            write_text(calibration_dir / "artifact.sha256.txt", sha256_file(artifact_path) + "\n")
            write_text(calibration_dir / "remaining_work.sha256.txt", sha256_file(remaining_path) + "\n")
            write_json(calibration_dir / "calibration_summary.json", calibration_summary)
            emit_final_summary(success=True)
            log(f"calibrate-only: artifacts in {calibration_dir}")
            return
        artifact_sha = rollout_classifier_artifact(args.kubeconfig, args.namespace, artifact_path, worker_nodes, app_deploys,
                                                   remaining_path=remaining_path)
        if mounted_remaining_work_source(args.kubeconfig, args.namespace) != "calibration_traces":
            raise RunError("the agents' remaining-work ConfigMap is not the learned one after rollout")
        refresh_runtime_port_forwards()
        write_json(calibration_dir / "artifact_validation.json", artifact_validation)
        write_text(calibration_dir / "artifact.sha256.txt", artifact_sha + "\n")
        write_text(calibration_dir / "remaining_work.sha256.txt", sha256_file(remaining_path) + "\n")
        write_json(calibration_dir / "calibration_summary.json", calibration_summary)
        emit_final_summary()

        declared = [n for n, on in (("request_type", SLACKSCOPE_ORACLE_TYPE), ("work", SLACKSCOPE_ORACLE_WORK)) if on]
        oracle_check = {"declared_oracle": declared} if declared else assert_scheduling_oracles_off(args.kubeconfig, args.namespace)
        write_json(calibration_dir / "oracle_check.json", oracle_check)

        for phase in phases:
            log(f"Phase run: {phase.label}.")
            condition_env = apply_condition(phase.condition)
            set_modes(
                args.kubeconfig,
                args.namespace,
                worker_nodes=worker_nodes,
                app_deploys=app_deploys,
                scheduler_mode=phase.scheduler_mode,
                lb_mode=phase.lb_mode,
            )
            refresh_runtime_port_forwards()
            phase_dir = output_dir / phase.label
            phase_dir.mkdir(parents=True, exist_ok=True)
            settings_record = verify_arm_settings(args.kubeconfig, args.namespace, worker_nodes, phase, condition_env, phase_dir) \
                if SETTINGS_CHECK != "off" else {}
            oracles = declared_oracles(condition_env)
            write_json(
                phase_dir / "phase.json",
                {
                    "scheduler_mode": phase.scheduler_mode,
                    "lb_mode": route_mode_name(phase.lb_mode),
                    "lb_mode_short": short_lb_mode(phase.lb_mode),
                    "label": phase.label,
                    "condition": phase.condition,
                    "condition_env": condition_env,
                    "loadgen_seed": os.environ.get("SLACKSCOPE_LOADGEN_SEED", ""),
                    "declared_oracles": sorted(oracles),
                    "settings_violations": settings_record.get("violations", []),
                    "scaleout": phase.scaleout,
                    **({"waypoint_restart": dict(LAST_WAYPOINT_RESTART)} if RESTART_WAYPOINTS else {}),
                    "load_segments": json.loads(phase_load_segments) if phase_load_segments else [],
                },
            )
            clear_spans(collector_pf.url(""))
            for class_id in smoke_classes():
                smoke_result, stats_samples = run_single_request(
                    args.kubeconfig,
                    args.namespace,
                    loadgen_pod,
                    class_id=class_id,
                )
                write_json(phase_dir / f"class_{class_id}_smoke_result.json", smoke_result)
                write_json(phase_dir / f"class_{class_id}_smoke_stats_samples.json", stats_samples)

            write_json(
                phase_dir / "route_debug_config.json",
                kubectl_raw_json(
                    args.kubeconfig,
                    f"/api/v1/namespaces/{args.namespace}/services/http:route-service:8080/proxy/debug/config",
                ),
            )
            write_json(phase_dir / "stats_before.json", sample_all_stats(args.kubeconfig, args.namespace, context=f"{phase.label} before"))
            scaleout = None
            start_at = None
            actions: list[tuple[float, Any]] = []
            if phase.scaleout:
                scaleout = ScaleOut(args.kubeconfig, args.namespace, case_record["surge"]["scaleout_service"], placement,
                                    worker_nodes, node=args.scaleout_node)
                active_scaleouts.append(scaleout)
                scaleout.prepare()
                start_at = time.time() + float(args.case_start_lead_s)
                actions.append((start_at + float(case_record["surge"]["start_s"]), scaleout.fire))
                log(f"{phase.label}: phase clock starts at {start_at:.1f}; {scaleout.name} on {scaleout.node} requested at "
                    f"+{case_record['surge']['start_s']:g} s")
            phase_summary, _, phase_measured_stats = run_loadgen_phase(
                args.kubeconfig,
                args.namespace,
                loadgen_pod,
                label=phase.label,
                out_dir=phase_dir,
                duration_s=args.duration_s,
                warmup_s=args.warmup_s,
                cooldown_s=args.cooldown_s,
                rps_scale=float(args.phase_rps_scale),
                burst_k=args.phase_burst_k,
                load_segments=phase_load_segments,
                threads=args.threads,
                oracle_request_type="type" in oracles,
                oracle_work="work" in oracles,
                start_at_unix_s=start_at,
                timed_actions=actions,
                share=os.environ.get("SLACKSCOPE_LOADGEN_SHARE", ""),
                seed=os.environ.get("SLACKSCOPE_LOADGEN_SEED", ""),
                include_request_records=args.include_request_records,
            )
            if scaleout is not None:
                scaleout.record["phase_start_unix_s"] = start_at
                if scaleout.record.get("ready_unix_s"):
                    scaleout.record["ready_at_phase_s"] = scaleout.record["ready_unix_s"] - start_at
                write_json(phase_dir / "scaleout.json", scaleout.record)
                phase_summary["scaleout"] = scaleout.record
                scaleout.cleanup()
                active_scaleouts.remove(scaleout)
            if not phase_summary.get("harness_validity", {}).get("valid", False):
                invalid_phases[phase.label] = list(phase_summary.get("harness_validity", {}).get("reasons", ["no validity record"]))
            drain_error = ""
            try:
                write_json(phase_dir / "stats_after.json", poll_until_zero(args.kubeconfig, args.namespace))
            except RunError as exc:
                drain_error = str(exc)[:500]
                log(f"!!! {phase.label}: {drain_error}")
            write_json(phase_dir / "route_selections.json", route_selections(args.kubeconfig, args.namespace))
            phase_collector_summary = query_summary(collector_pf.url(""))
            write_json(phase_dir / "collector_summary.json", phase_collector_summary)
            require_lossless_trace_summary(phase_collector_summary, context=phase.label, fatal=False)
            if args.dump_phase_traces:
                (phase_dir / "agent_logs").mkdir(exist_ok=True)
                for node in worker_nodes:
                    write_text(phase_dir / "agent_logs" / f"{node}.log",
                               kubectl(args.kubeconfig, "-n", args.namespace, "logs", f"deploy/slack-node-agent-{node}",
                                       check=False).stdout)
                try:
                    write_json(phase_dir / "spans.json", query_spans(collector_pf.url("")))
                except RunError as exc:
                    log(f"{phase.label}: spans not saved: {exc}")
                    collector_pf.stop()
                    kubectl(args.kubeconfig, "-n", args.namespace, "rollout", "status", "deploy/trace-collector",
                            "--timeout=180s", check=False)
                    collector_pf.start()
            phase_record = validate_measured_phase(phase_summary, phase_measured_stats, label=phase.label)
            write_json(phase_dir / "hot_activity.json", phase_record["hot_activity"])
            if drain_error:
                phase_record["flagged"] = True
                phase_record["drain_error"] = drain_error
            phase_summary["phase_record"] = {k: v for k, v in phase_record.items() if k != "hot_activity"}
            if phase_record["invalid_reasons"]:
                invalid_phases.setdefault(phase.label, []).extend(phase_record["invalid_reasons"])
                write_text(phase_dir / "INVALID.txt", "\n".join(invalid_phases[phase.label]) + "\n")
            write_json(phase_dir / "PHASE_COMPLETE.json", phase_completion(phase_summary, phase_record))
            phase_summaries[phase.label] = phase_summary
            emit_final_summary()

        emit_final_summary(success=True)
    finally:
        for extra_copy in list(locals().get("active_scaleouts", [])):
            with contextlib.suppress(Exception):
                extra_copy.cleanup()
        for pf in forwards:
            with contextlib.suppress(Exception):
                pf.stop()


if __name__ == "__main__":
    main()
