#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import re
import sys
from collections import defaultdict
from copy import deepcopy
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, Iterable, Mapping, MutableMapping, Sequence

import networkx as nx
import yaml


THIS_DIR = Path(__file__).resolve().parent
SLACKSCOPE_ROOT = THIS_DIR.parent
if str(SLACKSCOPE_ROOT) not in sys.path:
    sys.path.insert(0, str(SLACKSCOPE_ROOT))
SYSTEM_ROOT = Path(os.environ.get("SLACKSCOPE_SYSTEM") or (SLACKSCOPE_ROOT / "slackscope")).resolve()
if not (SYSTEM_ROOT / "exps" / "__init__.py").is_file():
    sys.exit(f"fetch failed: {SYSTEM_ROOT / 'exps' / '__init__.py'}")
if str(SYSTEM_ROOT) not in sys.path:
    sys.path.insert(1, str(SYSTEM_ROOT))

from exps.trace_apps.runner import (
    build_arrivals_by_class,
    build_placement_problem,
    size_replicas,
    solve_replica_assignment,
)
from exps.synth import slo_policy
from exps.synth.config import DEFAULTS

DEFAULTS["workload_generator"] = os.environ.get("SLACKSCOPE_WORKLOAD_GENERATOR", "").strip() or "alibaba_v2"
DEFAULTS["slo_policy"] = os.environ.get("SLACKSCOPE_SLO_POLICY", "endpoint_quantile")
_V2_PARAMS = os.environ.get("SLACKSCOPE_V2_PARAMS", str(THIS_DIR / "workload_params.json"))
with open(_V2_PARAMS, encoding="utf-8") as _fp:
    DEFAULTS["workload_v2_params"] = json.load(_fp)["params"]


import nodes as live_nodes

try:
    _WORKER_NAMES = live_nodes.worker_nodes()
except ValueError as _exc:
    raise SystemExit(f"worker nodes: {_exc}")
if len(_WORKER_NAMES) != int(DEFAULTS["node_count"]):
    from exps.trace_apps.config import DEFAULTS as _DEFAULTS_TRACE_APPS

    DEFAULTS["node_count"] = DEFAULTS["num_nodes"] = _DEFAULTS_TRACE_APPS["node_count"] = len(_WORKER_NAMES)
    DEFAULTS["node_ids"] = [f"n{i}" for i in range(len(_WORKER_NAMES))]

NAMESPACE = "experiment-application"
REMAINING_WORK_CONFIGMAP = "slackscope-remaining-work"
LIVE_SIZING = os.environ.get("SLACKSCOPE_SIZING", "provision").strip().lower() or "provision"
LIVE_PROVISION_FILL = float(os.environ.get("SLACKSCOPE_PROVISION_FILL", "0.75"))
DEFAULTS["min_replicas"] = int(os.environ.get("SLACKSCOPE_MIN_REPLICAS", str(DEFAULTS["min_replicas"])))
DEFAULTS["max_replicas"] = int(os.environ.get("SLACKSCOPE_MAX_REPLICAS", str(DEFAULTS["max_replicas"])))
DEFAULTS["single_copy_below"] = float(os.environ.get("SLACKSCOPE_SINGLE_COPY_BELOW", "0") or 0)
if DEFAULTS["min_replicas"] <= int(DEFAULTS["node_count"]) < DEFAULTS["max_replicas"]:
    print(f"copies per service capped at the {DEFAULTS['node_count']} worker nodes (SLACKSCOPE_MAX_REPLICAS={DEFAULTS['max_replicas']})",
          file=sys.stderr)
    DEFAULTS["max_replicas"] = int(DEFAULTS["node_count"])
if not 1 <= DEFAULTS["min_replicas"] <= DEFAULTS["max_replicas"] <= int(DEFAULTS["node_count"]):
    raise SystemExit(f"need 1 <= SLACKSCOPE_MIN_REPLICAS <= SLACKSCOPE_MAX_REPLICAS <= {DEFAULTS['node_count']} nodes, "
                     f"got {DEFAULTS['min_replicas']} and {DEFAULTS['max_replicas']}")
LIVE_SLO_SOURCE = os.environ.get("SLACKSCOPE_SLO_SOURCE", "model").strip().lower() or "model"
EXPERIMENT = "slackscope-eval"
PORT = 8080
WORKER_NODE_IDS = [f"n{i}" for i in range(int(DEFAULTS["node_count"]))]
WORKER_NODE_NAMES = list(_WORKER_NAMES)
NODE_ID_TO_K8S = dict(zip(WORKER_NODE_IDS, WORKER_NODE_NAMES))
K8S_TO_NODE_ID = {v: k for k, v in NODE_ID_TO_K8S.items()}
LOADGEN_NODE = live_nodes.loadgen_node()
ROUTE_NODE_NAMES = [LOADGEN_NODE, *WORKER_NODE_NAMES]

DEFAULT_IMAGE_TAG = os.environ.get("SLACKSCOPE_IMAGE_TAG", "20260420-193500").strip() or "20260420-193500"
APP_IMAGE = os.environ.get("SLACKSCOPE_APP_IMAGE", f"slackscope/experiment-service:{DEFAULT_IMAGE_TAG}")
NODE_AGENT_IMAGE = os.environ.get("SLACKSCOPE_NODE_AGENT_IMAGE", f"slackscope/node-agent:{DEFAULT_IMAGE_TAG}")
TRACE_IMAGE = os.environ.get("SLACKSCOPE_TRACE_IMAGE", f"slackscope/trace-collector:{DEFAULT_IMAGE_TAG}")
ROUTE_IMAGE = os.environ.get("SLACKSCOPE_ROUTE_IMAGE", f"slackscope/route-service:{DEFAULT_IMAGE_TAG}")

APP_REQUEST_SCALE = float(os.environ.get("SLACKSCOPE_APP_REQUEST_SCALE", "1.0"))
AGENT_CPU_REQUEST = os.environ.get("SLACKSCOPE_AGENT_CPU_REQUEST", "100m")
ROUTE_CPU_REQUEST = os.environ.get("SLACKSCOPE_ROUTE_CPU_REQUEST", "50m")
CONTROL_PATH_LABELS = {} if os.environ.get("SLACKSCOPE_CONTROL_PATH", "direct").strip().lower() == "mesh" else {"istio.io/dataplane-mode": "none"}
APP_WORK_MODE = os.environ.get("SLACKSCOPE_WORK_MODE", "cpu").strip().lower() or "cpu"
INITIAL_AGENT_MODE = os.environ.get("SLACKSCOPE_INITIAL_AGENT_MODE", "fcfs_node").strip().lower() or "fcfs_node"
INITIAL_ROUTE_MODE = os.environ.get("SLACKSCOPE_INITIAL_ROUTE_MODE", "least_requests").strip().lower() or "least_requests"
AGENT_CONTROL_MODE = os.environ.get("SLACKSCOPE_AGENT_CONTROL_MODE", "cpu_window").strip().lower() or "cpu_window"
AGENT_MAX_CONCURRENCY = int(os.environ.get("SLACKSCOPE_AGENT_MAX_CONCURRENCY", "16"))
AGENT_MIN_WINDOW = int(os.environ.get("SLACKSCOPE_AGENT_MIN_WINDOW", "1"))
AGENT_INITIAL_WINDOW = int(os.environ.get("SLACKSCOPE_AGENT_INITIAL_WINDOW", str(DEFAULTS["default_node_concurrency_limit"])))
AGENT_CONTROL_TICK_MS = os.environ.get("SLACKSCOPE_AGENT_CONTROL_TICK_MS", "100").strip() or "100"
AGENT_WINDOW_INCREASE_STEP = os.environ.get("SLACKSCOPE_AGENT_WINDOW_INCREASE_STEP", "1").strip() or "1"
AGENT_WINDOW_DECREASE_MULTIPLIER = os.environ.get("SLACKSCOPE_AGENT_WINDOW_DECREASE_MULTIPLIER", "0.85").strip() or "0.85"
AGENT_CPU_HIGH_WATERMARK = os.environ.get("SLACKSCOPE_AGENT_CPU_HIGH_WATERMARK", "0.80").strip() or "0.80"
AGENT_CPU_LOW_WATERMARK = os.environ.get("SLACKSCOPE_AGENT_CPU_LOW_WATERMARK", "0.65").strip() or "0.65"
AGENT_CPU_EWMA_ALPHA = os.environ.get("SLACKSCOPE_AGENT_CPU_EWMA_ALPHA", "0.2").strip() or "0.2"
AGENT_QUEUE_DEMAND_THRESHOLD = os.environ.get("SLACKSCOPE_AGENT_QUEUE_DEMAND_THRESHOLD", "1").strip() or "1"
AGENT_LOCAL_CONTROL_MODE = os.environ.get("SLACKSCOPE_AGENT_LOCAL_CONTROL_MODE", "none").strip().lower() or "none"
AGENT_LOCAL_CONTROL_TICK_MS = os.environ.get("SLACKSCOPE_AGENT_LOCAL_CONTROL_TICK_MS", "500").strip() or "500"
AGENT_LOCAL_CPU_GUARD = os.environ.get("SLACKSCOPE_AGENT_LOCAL_CPU_GUARD", AGENT_CPU_HIGH_WATERMARK).strip() or AGENT_CPU_HIGH_WATERMARK
AGENT_LOCAL_SLOWDOWN_HIGH_WATERMARK = os.environ.get("SLACKSCOPE_AGENT_LOCAL_SLOWDOWN_HIGH_WATERMARK", "1.50").strip() or "1.50"
AGENT_LOCAL_SLOWDOWN_LOW_WATERMARK = os.environ.get("SLACKSCOPE_AGENT_LOCAL_SLOWDOWN_LOW_WATERMARK", "1.20").strip() or "1.20"
AGENT_LOCAL_WINDOW_INCREASE_STEP = os.environ.get("SLACKSCOPE_AGENT_LOCAL_WINDOW_INCREASE_STEP", "1").strip() or "1"
AGENT_LOCAL_WINDOW_DECREASE_MULTIPLIER = os.environ.get("SLACKSCOPE_AGENT_LOCAL_WINDOW_DECREASE_MULTIPLIER", "0.85").strip() or "0.85"
AGENT_LOCAL_MIN_SAMPLES = os.environ.get("SLACKSCOPE_AGENT_LOCAL_MIN_SAMPLES", "16").strip() or "16"
AGENT_LOCAL_SHRINK_CONSECUTIVE = os.environ.get("SLACKSCOPE_AGENT_LOCAL_SHRINK_CONSECUTIVE", "2").strip() or "2"
AGENT_LOCAL_CURRENT_EWMA_ALPHA = os.environ.get("SLACKSCOPE_AGENT_LOCAL_CURRENT_EWMA_ALPHA", "0.20").strip() or "0.20"
AGENT_LOCAL_BASELINE_RISE_ALPHA = os.environ.get("SLACKSCOPE_AGENT_LOCAL_BASELINE_RISE_ALPHA", "0.01").strip() or "0.01"
AGENT_LOCAL_BASELINE_FALL_ALPHA = os.environ.get("SLACKSCOPE_AGENT_LOCAL_BASELINE_FALL_ALPHA", "0.30").strip() or "0.30"
AGENT_LOCAL_INITIAL_CAP = os.environ.get("SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP", str(AGENT_MAX_CONCURRENCY)).strip() or str(AGENT_MAX_CONCURRENCY)
AGENT_LOCAL_INITIAL_CAP_FRACTION = os.environ.get("SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP_FRACTION", "1.0").strip() or "1.0"
AGENT_LOCAL_MIN_CAP = os.environ.get("SLACKSCOPE_AGENT_LOCAL_MIN_CAP", "1").strip() or "1"
AGENT_SERVICE_CONTROL_MODE = os.environ.get("SLACKSCOPE_AGENT_SERVICE_CONTROL_MODE", "none").strip().lower() or "none"
AGENT_SERVICE_CONTROL_TICK_MS = os.environ.get("SLACKSCOPE_AGENT_SERVICE_CONTROL_TICK_MS", "1000").strip() or "1000"
AGENT_REPLICA_CAPACITY_MODE = os.environ.get("SLACKSCOPE_AGENT_REPLICA_CAPACITY_MODE", "cpu_ratio").strip().lower() or "cpu_ratio"
AGENT_REPLICA_CAPACITY_POLL_MS = os.environ.get("SLACKSCOPE_AGENT_REPLICA_CAPACITY_POLL_MS", "500").strip() or "500"
DEADLINE_DEBT_MODE = os.environ.get("SLACKSCOPE_DEADLINE_DEBT_MODE", "none").strip().lower() or "none"
APP_CPU_LIMIT_MODE = os.environ.get("SLACKSCOPE_APP_CPU_LIMIT_MODE", "auto").strip().lower() or "auto"

DEFAULT_TOTAL_RPS = float(os.environ.get("SLACKSCOPE_TOTAL_RPS", str(DEFAULTS["rps_search_start"])))
DEFAULT_BURST_K = float(os.environ.get("SLACKSCOPE_BURST_K", str(DEFAULTS["default_burst_k"])))
DEFAULT_SLO_MULTIPLIER = float(os.environ.get("SLACKSCOPE_SLO_MULTIPLIER", str(DEFAULTS["default_slo_multiplier"])))
DEFAULT_PLACEMENT_ALGORITHM = os.environ.get("SLACKSCOPE_PLACEMENT_ALGORITHM", str(DEFAULTS["slack_placement_algorithm"])).strip() or str(DEFAULTS["slack_placement_algorithm"])

TRACE_COLLECTOR_URL = f"http://trace-collector.{NAMESPACE}.svc.cluster.local:{PORT}/api/spans"
SERVICE_TIME_ESTIMATOR_URL = f"http://trace-collector.{NAMESPACE}.svc.cluster.local:{PORT}/api/service-time-estimates"
ROUTE_CONFIG_PATH = "/config/route-config.json"
ROUTE_CONFIGMAP = "slackscope-route-config"
PLAIN_MESH = os.environ.get("SLACKSCOPE_PLAIN_MESH", "0") == "1"
PLAIN_WAYPOINT = "slackscope-waypoint-plain"
NODE_ADDRESSES = dict(kv.split("=", 1) for kv in os.environ.get("SLACKSCOPE_NODE_ADDRESSES", "").split())
AGENT_HOST_PORT, AGENT_ROUTER_HOST_PORT, AGENT_PROXY_PORT, AGENT_PROXY_HOST_PORT = 18080, 18081, 8082, 18082
APP_HTTP_PROXY = f"http://$(HOST_IP):{AGENT_PROXY_HOST_PORT}"
AGENT_ROUTER_PORT = 8081
CLASSIFIER_CONFIGMAP = "slackscope-classifier-artifact"
CLASSIFIER_ARTIFACT_PATH = "/classifier/classifier-artifact.json"


def slugify(raw: str) -> str:
    raw = raw.strip().lower()
    raw = re.sub(r"[^a-z0-9]+", "-", raw)
    raw = raw.strip("-")
    return raw or "x"


def parse_family_mix(level: str | Mapping[str, Any] | None) -> Dict[str, float] | None:
    if level is None:
        return None
    if isinstance(level, Mapping):
        raw = {
            "serial_like": float(level.get("serial_like", 0.0)),
            "mixed": float(level.get("mixed", 0.0)),
            "parallel_like": float(level.get("parallel_like", 0.0)),
        }
    else:
        text = str(level).strip()
        if not text:
            return None
        if ":" in text:
            _label, ratios = text.split(":", 1)
        else:
            ratios = text
        parts = [float(part) for part in ratios.split("/")]
        if len(parts) != 3:
            raise ValueError(f"could not parse family mix {level!r}")
        raw = {
            "serial_like": float(parts[0]),
            "mixed": float(parts[1]),
            "parallel_like": float(parts[2]),
        }
    total = sum(raw.values()) or 1.0
    return {key: float(value) / float(total) for key, value in raw.items()}


def is_default_family_mix(level: str | Mapping[str, Any] | None) -> bool:
    parsed = parse_family_mix(level)
    default = parse_family_mix(DEFAULTS.get("default_family_mix"))
    if parsed is None or default is None:
        return parsed is None and default is None
    for key in ("serial_like", "mixed", "parallel_like"):
        if not math.isclose(float(parsed[key]), float(default[key]), rel_tol=0.0, abs_tol=1e-6):
            return False
    return True


def service_alias_map(app: Mapping[str, Any]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for idx, service_id in enumerate(sorted(str(sid) for sid in app["services_spec"])):
        out[service_id] = f"svc-{idx:02d}-{slugify(service_id)[:32]}"
    return out


def compute_fair_guaranteed_slots(service_ids: Sequence[str], concurrency_limit: int) -> Dict[str, int]:
    ordered = sorted({str(service_id) for service_id in service_ids if str(service_id).strip()})
    limit = max(0, int(concurrency_limit))
    if limit <= 0 or not ordered:
        return {}
    base = limit // len(ordered)
    remainder = limit % len(ordered)
    return {
        service_id: int(base + (1 if idx < remainder else 0))
        for idx, service_id in enumerate(ordered)
    }


def class_request_type(class_id: int) -> str:
    return f"class-{int(class_id)}"


def operation_slug(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "-", str(raw or "")).strip("-").lower()
    return cleaned or "op"


def operation_path(service_alias: str, observable: Mapping[str, Any] | None) -> str:
    obs = dict(observable or {})
    endpoint = operation_slug(obs.get("endpoint") or "")
    kind = operation_slug(obs.get("request_type") or "call")
    return f"/op/{operation_slug(service_alias)}/{kind}/{endpoint}"


def cpu_to_k8s(cpu_cores: float) -> str:
    milli = max(1, int(round(float(cpu_cores) * 1000.0)))
    return f"{milli}m"


def waypoint_name_for_node(node_name: str) -> str:
    return f"slackscope-waypoint-{str(node_name).strip()}"


def scheduler_uses_pod_cpu_limits(scheduler_mode: str) -> bool:
    normalized = str(scheduler_mode).strip().lower()
    return normalized not in {"", "slack", "cameo"}


def resolve_app_cpu_limit(cpu_request: str) -> str | None:
    mode = APP_CPU_LIMIT_MODE
    if mode == "request":
        return cpu_request
    if mode == "none":
        return None
    if mode == "auto":
        return cpu_request if scheduler_uses_pod_cpu_limits(INITIAL_AGENT_MODE) else None
    raise ValueError(f"unsupported SLACKSCOPE_APP_CPU_LIMIT_MODE={APP_CPU_LIMIT_MODE!r}")


TIME_STRETCH = float(os.environ.get("SLACKSCOPE_TIME_STRETCH", "1"))


def process_dist_from_empirical(empirical: Mapping[str, Any]) -> Dict[str, Any]:
    if TIME_STRETCH != 1.0:
        empirical = {
            "values_ms": [float(v) * TIME_STRETCH for v in empirical.get("values_ms", [])],
            "mean_ms": float(empirical.get("mean_ms", 0.0)) * TIME_STRETCH,
        }
    values = [round(float(v), 3) for v in empirical.get("values_ms", [])]
    out = {
        "type": "empirical" if values else "normal",
        "values_ms": values,
        "mean_ms": round(float(empirical.get("mean_ms", 0.0)), 4),
        "min_ms": round(float(min(values)), 4) if values else round(float(empirical.get("mean_ms", 0.0)), 4),
        "max_ms": round(float(max(values)), 4) if values else round(float(empirical.get("mean_ms", 0.0)), 4),
    }
    if not values:
        out["std_ms"] = 0.0
    return out


def topological_positions(dag: nx.DiGraph) -> Dict[str, int]:
    return {str(node): idx for idx, node in enumerate(nx.topological_sort(dag))}


def finish_owner_map(class_id: int, dag: nx.DiGraph) -> Dict[str, str]:
    owners: Dict[str, str] = {}
    topo_pos = topological_positions(dag)
    start_children_by_span = {
        str(span_id): {
            str(child)
            for child in dag.successors(span_id)
            if str(dag.edges[span_id, child].get("dep", "start")) == "start"
        }
        for span_id in dag.nodes()
    }
    for child in dag.nodes():
        child = str(child)
        finish_preds = [
            str(pred)
            for pred in dag.predecessors(child)
            if str(dag.edges[pred, child].get("dep", "start")) != "start"
        ]
        if not finish_preds:
            continue
        candidates = [
            pred
            for pred in finish_preds
            if set(finish_preds) - {pred} <= start_children_by_span.get(pred, set())
        ]
        if not candidates:
            raise ValueError(
                f"class {class_id} child {child} has unsupported finish predecessors {sorted(finish_preds)}"
            )
        candidates.sort(key=lambda pred: (topo_pos.get(pred, 1 << 30), pred))
        owners[child] = candidates[0]
    return owners


def validate_template_encodability(class_id: int, dag: nx.DiGraph) -> None:
    owners = finish_owner_map(class_id, dag)
    for span_id in dag.nodes():
        succs = list(dag.successors(span_id))
        start_children = [child for child in succs if str(dag.edges[span_id, child].get("dep", "start")) == "start"]
        for child in start_children:
            preds = set(dag.predecessors(child))
            if preds != {span_id}:
                raise ValueError(
                    f"class {class_id} span {span_id} has start-child {child} with unsupported predecessors {sorted(preds)}"
                )
        for child in succs:
            if str(dag.edges[span_id, child].get("dep", "start")) == "start":
                continue
            if owners.get(str(child)) != str(span_id):
                continue
            finish_preds = {
                str(pred)
                for pred in dag.predecessors(child)
                if str(dag.edges[pred, child].get("dep", "start")) != "start"
            }
            other_preds = finish_preds - {str(span_id)}
            if not other_preds.issubset(set(str(v) for v in start_children)):
                raise ValueError(
                    f"class {class_id} span {span_id} has finish-child {child} with unsupported join predecessors {sorted(other_preds)}"
                )


def build_endpoint_configs(
    app: Mapping[str, Any],
    alias_by_original: Mapping[str, str],
) -> tuple[Dict[str, Dict[str, Any]], Dict[str, Any]]:
    configs: Dict[str, Dict[str, Any]] = defaultdict(lambda: {"endpoints": {}})
    workload_classes = []
    template_graphs: Dict[str, Any] = {}
    groups = {str(name): [int(v) for v in vals] for name, vals in app["parallelism_groups"].items()}
    groups["all"] = sorted(int(cls) for cls in app["dag_by_class"])

    for cls, dag in sorted(app["dag_by_class"].items()):
        validate_template_encodability(int(cls), dag)
        finish_owners = finish_owner_map(int(cls), dag)
        topo_pos = topological_positions(dag)
        span_to_service = app["span_to_service_by_class"][int(cls)]
        empirical = app["span_empirical_by_class"][int(cls)]
        observable_by_span = (app.get("span_observable_by_class") or {}).get(int(cls)) or {}
        roots = [str(node) for node in dag.nodes() if dag.in_degree(node) == 0]
        if len(roots) != 1:
            raise ValueError(f"class {cls} expected exactly one root span, found {roots}")
        root_span = roots[0]
        root_service_original = str(span_to_service[root_span])
        root_service_alias = alias_by_original[root_service_original]
        request_type = class_request_type(int(cls))
        family = str(app["parallelism_group_by_class"][int(cls)])

        spans_payload = []
        for span_id in nx.topological_sort(dag):
            span_id = str(span_id)
            service_original = str(span_to_service[span_id])
            service_alias = alias_by_original[service_original]
            path = operation_path(service_alias, observable_by_span.get(span_id))
            succs = sorted((str(child) for child in dag.successors(span_id)), key=lambda child: topo_pos[str(child)])
            start_children = [child for child in succs if str(dag.edges[span_id, child].get("dep", "start")) == "start"]
            finish_children = [
                child
                for child in succs
                if str(dag.edges[span_id, child].get("dep", "start")) != "start"
                and finish_owners.get(child) == span_id
            ]
            endpoint = {
                "process": process_dist_from_empirical(empirical[span_id]),
            }
            if start_children:
                endpoint["parallel_calls"] = [
                    {
                        "service": alias_by_original[str(span_to_service[child])],
                        "port": PORT,
                        "path": operation_path(alias_by_original[str(span_to_service[child])], observable_by_span.get(child)),
                        "method": "POST",
                    }
                    for child in start_children
                ]
            if finish_children:
                endpoint["sequential_calls"] = [
                    {
                        "service": alias_by_original[str(span_to_service[child])],
                        "port": PORT,
                        "path": operation_path(alias_by_original[str(span_to_service[child])], observable_by_span.get(child)),
                        "method": "POST",
                    }
                    for child in finish_children
                ]
            configs[service_alias]["endpoints"][path] = endpoint
            spans_payload.append(
                {
                    "span_id": span_id,
                    "service": service_alias,
                    "service_original": service_original,
                    "path": path,
                    "distribution": deepcopy(endpoint["process"]),
                    "children": [
                        {
                            "span_id": child,
                            "dep": str(dag.edges[span_id, child].get("dep", "start")),
                        }
                        for child in succs
                    ],
                }
            )

        workload_classes.append(
            {
                "class_id": int(cls),
                "request_type": request_type,
                "group": family,
                "root_service": root_service_alias,
                "root_service_original": root_service_original,
                "root_path": operation_path(root_service_alias, observable_by_span.get(root_span)),
            }
        )
        def _plan_for(span_id: str) -> Dict[str, Any]:
            service_alias = alias_by_original[str(span_to_service[span_id])]
            node: Dict[str, Any] = {
                "span_id": span_id,
                "service": service_alias,
                "path": operation_path(service_alias, observable_by_span.get(span_id)),
            }
            succs = sorted(
                (str(child) for child in dag.successors(span_id)),
                key=lambda child: topo_pos[str(child)],
            )
            parallel = [c for c in succs if str(dag.edges[span_id, c].get("dep", "start")) == "start"]
            sequential = [
                c for c in succs
                if str(dag.edges[span_id, c].get("dep", "start")) != "start"
                and finish_owners.get(c) == span_id
            ]
            if parallel:
                node["parallel"] = [_plan_for(c) for c in parallel]
            if sequential:
                node["sequential"] = [_plan_for(c) for c in sequential]
            return node

        template_graphs[str(cls)] = {
            "plan": _plan_for(root_span),
            "class_id": int(cls),
            "request_type": request_type,
            "group": family,
            "root_span_id": root_span,
            "root_service": root_service_alias,
            "root_service_original": root_service_original,
            "spans": spans_payload,
            "edges": [
                {
                    "from": str(u),
                    "to": str(v),
                    "dep": str((data or {}).get("dep", "start")),
                }
                for u, v, data in dag.edges(data=True)
            ],
        }

    workload_config = {
        "process_seed": EXPERIMENT,
        "groups": groups,
        "classes": workload_classes,
        "templates": template_graphs,
        "default_slo_multiplier": DEFAULT_SLO_MULTIPLIER,
        "fixed_slo_ms_by_class": endpoint_slo_ms_by_class(
            app, template_graphs, alias_by_original, multiplier=DEFAULT_SLO_MULTIPLIER
        ),
    }
    return dict(configs), workload_config


def endpoint_slo_ms_by_class(
    app: Mapping[str, Any],
    template_graphs: Mapping[str, Any],
    alias_by_original: Mapping[str, str],
    *,
    multiplier: float,
    quantile: float = 0.9,
    samples: int = 2000,
) -> Dict[str, float]:
    rng = random.Random(20260916)
    latencies_by_class: Dict[int, list[float]] = {}
    for cls_key, template in template_graphs.items():
        cls = int(cls_key)
        spans = {str(sp["span_id"]): sp for sp in template["spans"]}
        children = {sid: [str(c["span_id"]) for c in sp.get("children", [])] for sid, sp in spans.items()}
        dep = {
            (sid, str(c["span_id"])): str(c.get("dep", "start"))
            for sid, sp in spans.items()
            for c in sp.get("children", [])
        }
        order = list(nx.topological_sort(app["dag_by_class"][cls]))
        draws = []
        for _ in range(int(samples)):
            work = {
                sid: float(rng.choice(sp["distribution"].get("values_ms") or [sp["distribution"].get("mean_ms", 0.0)]))
                for sid, sp in spans.items()
            }
            start: Dict[str, float] = {}
            finish: Dict[str, float] = {}
            for sid in (str(n) for n in order):
                ready = 0.0
                for parent, kids in children.items():
                    if sid in kids:
                        ready = max(ready, start[parent] if dep[(parent, sid)] == "start" else finish[parent])
                start[sid] = ready
                finish[sid] = ready + work[sid]
            draws.append(max(finish.values()))
        latencies_by_class[cls] = draws

    weights = {int(c): float(w) for c, w in (app.get("class_weights") or {}).items()}
    by_endpoint: Dict[str, list[int]] = {}
    for cls_key, template in template_graphs.items():
        by_endpoint.setdefault(str(template["plan"]["path"]), []).append(int(cls_key))

    out: Dict[str, float] = {}
    for _endpoint, classes in by_endpoint.items():
        values: list[tuple[float, float]] = []
        for cls in classes:
            weight = weights.get(cls, 1.0) / max(len(latencies_by_class[cls]), 1)
            values.extend((v, weight) for v in latencies_by_class[cls])
        values.sort(key=lambda pair: pair[0])
        total = sum(w for _, w in values) or 1.0
        acc, budget = 0.0, values[-1][0]
        for value, weight in values:
            acc += weight / total
            if acc >= quantile:
                budget = value
                break
        rounded = max(25.0, 25.0 * round(float(multiplier) * budget / 25.0))
        for cls in classes:
            out[str(cls)] = rounded
    return out


def structural_params_override(slackable_span_fraction: float | None, slack_contrast_ratio: float | None) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    if slackable_span_fraction is not None:
        if not 0.0 <= float(slackable_span_fraction) <= 1.0:
            raise ValueError(f"slackable_span_fraction must be in [0, 1], got {slackable_span_fraction}")
        out["slackable_side_prob"] = float(slackable_span_fraction)
    if slack_contrast_ratio is not None:
        if not 0.0 < float(slack_contrast_ratio) < 1.0:
            raise ValueError(f"slack_contrast_ratio must be in (0, 1), got {slack_contrast_ratio}")
        out["slack_frac_median"] = float(slack_contrast_ratio)
    return out


def structural_knobs(depth: int | None, family_mix: Any, slackable_span_fraction: float | None,
                     slack_contrast_ratio: float | None, width: int | None = None) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    if depth is not None:
        out["depth"] = int(depth)
    if width is not None:
        out["width"] = int(width)
    if family_mix is not None and not is_default_family_mix(family_mix):
        out["family_mix"] = parse_family_mix(family_mix)
    if slackable_span_fraction is not None:
        out["slackable_span_fraction"] = float(slackable_span_fraction)
    if slack_contrast_ratio is not None:
        out["slack_contrast_ratio"] = float(slack_contrast_ratio)
    return out


def live_app(*, seed: int, depth: int | None = None, width: int | None = None, slackable_span_fraction: float | None = None,
             slack_contrast_ratio: float | None = None, disambiguation_probability: float | None = None,
             max_empirical_values: int | None = None, entry_ambiguity: float | None = None) -> Dict[str, Any]:
    from exps.synth.runner import _build_app_v2

    params_override = structural_params_override(slackable_span_fraction, slack_contrast_ratio)
    saved_max_values = DEFAULTS["max_empirical_values"]
    if max_empirical_values:
        DEFAULTS["max_empirical_values"] = int(max_empirical_values)
    try:
        return _build_app_v2(smoke=False, seed=int(seed), depth=depth, width=width,
                             disambiguation_probability=disambiguation_probability, entry_ambiguity=entry_ambiguity,
                             **({"params_override": params_override} if params_override else {}))
    finally:
        DEFAULTS["max_empirical_values"] = saved_max_values


def provisioned_rps(app: Mapping[str, Any], family_mix: Any = None) -> float:
    from exps.synth import hardened_study

    hardened_study.PROVISION_FILL = LIVE_PROVISION_FILL
    rps, _ = hardened_study.provision(app, parse_family_mix(family_mix))
    return float(rps)


def build_runtime_inputs(
    *,
    seed: int,
    total_rps: float,
    burst_k: float,
    placement_algorithm: str,
    depth: int | None,
    width: int | None,
    family_mix: str | Mapping[str, Any] | None,
    slackable_span_fraction: float | None,
    slack_contrast_ratio: float | None,
    disambiguation_probability: float | None,
    max_empirical_values: int | None,
    entry_ambiguity: float | None = None,
) -> Dict[str, Any]:
    app = live_app(seed=seed, depth=depth, width=width, slackable_span_fraction=slackable_span_fraction,
                   slack_contrast_ratio=slack_contrast_ratio, disambiguation_probability=disambiguation_probability,
                   max_empirical_values=max_empirical_values, entry_ambiguity=entry_ambiguity)
    arrivals_by_class = build_arrivals_by_class(
        app,
        total_rps=float(total_rps),
        burst_k=float(burst_k),
        family_mix=parse_family_mix(family_mix),
    )
    if LIVE_SIZING == "provision":
        from exps.synth import hardened_study

        hardened_study.PROVISION_FILL = LIVE_PROVISION_FILL
        _, replica_profiles = hardened_study.provision(app, parse_family_mix(family_mix))
    else:
        replica_profiles = size_replicas(
            app,
            arrivals_by_class,
            min_replicas=int(DEFAULTS["min_replicas"]),
            max_replicas=int(DEFAULTS["max_replicas"]),
            target_pod_cpu=float(DEFAULTS["target_pod_cpu"]),
            target_pod_utilization=float(DEFAULTS["target_pod_utilization"]),
            min_cpu_request=float(DEFAULTS["min_cpu_request"]),
            single_copy_below=float(DEFAULTS["single_copy_below"]),
        )
    from exps.synth.runner import operator_class_slo_ms

    operator_slo, _ = operator_class_slo_ms(app, seed=int(seed))
    placement_problem = build_placement_problem(
        app,
        arrivals_by_class,
        replica_profiles,
        node_count=int(DEFAULTS["node_count"]),
        node_cpu=float(DEFAULTS["node_cpu"]),
        class_slo_ms=operator_slo,
        calibration_trace_seconds=float(DEFAULTS["classifier_calibration_duration_ms"]) / 1000.0,
        calibration_seed=int(seed) + 555,
        node_slots=int(DEFAULTS["default_node_concurrency_limit"]),
    )
    if str(placement_algorithm) == LEARNED_PLACEMENT and not PLACEMENT_FILE:
        raise ValueError("placement 'learned' needs SLACKSCOPE_PLACEMENT_FILE (src/core/service_placement/learned_placement.py)")
    placement = solve_replica_assignment(
        placement_problem,
        algorithm="k8s_default" if str(placement_algorithm) == LEARNED_PLACEMENT else str(placement_algorithm),
    )
    if PLACEMENT_FILE:
        placement = dict(placement)
        placement["computed_replica_assignment"] = placement["replica_assignment"]
        placement["replica_assignment"] = pinned_assignment(placement["replica_assignment"])
        placement["placement_file"] = os.path.abspath(PLACEMENT_FILE)
        with open(PLACEMENT_FILE, "rb") as fp:
            placement["placement_file_sha256"] = hashlib.sha256(fp.read()).hexdigest()
    return {
        "app": app,
        "arrivals_by_class": arrivals_by_class,
        "replica_profiles": replica_profiles,
        "placement_problem": placement_problem,
        "placement": placement,
        "family_mix": None if is_default_family_mix(family_mix) else parse_family_mix(family_mix),
        "entry_ambiguity": None if entry_ambiguity is None else float(entry_ambiguity),
        "structural": structural_knobs(depth, family_mix, slackable_span_fraction, slack_contrast_ratio, width),
    }


PLACEMENT_FILE = os.environ.get("SLACKSCOPE_PLACEMENT_FILE", "").strip()
LEARNED_PLACEMENT = "learned"


def pinned_assignment(computed: Mapping[str, Sequence[Any]]) -> Dict[str, list[str]]:
    with open(PLACEMENT_FILE) as fp:
        fixed = {str(k): [str(n) for n in v] for k, v in json.load(fp)["replica_assignment"].items()}
    want = {str(k): len(v) for k, v in computed.items()}
    if {k: len(v) for k, v in fixed.items()} != want:
        raise ValueError("the pinned placement changes the services or their number of replicas")
    for service, nodes in fixed.items():
        if len(set(nodes)) != len(nodes) or not set(nodes) <= set(NODE_ID_TO_K8S):
            raise ValueError(f"the pinned placement of {service} repeats a node or names an unknown one: {nodes}")
    return fixed


def placement_plan(
    app: Mapping[str, Any],
    placement: Mapping[str, Any],
    alias_by_original: Mapping[str, str],
) -> Dict[str, list[dict[str, Any]]]:
    out: Dict[str, list[dict[str, Any]]] = {}
    replica_assignment = placement["replica_assignment"]
    for service_original, alias in sorted(alias_by_original.items(), key=lambda item: item[1]):
        node_ids = list(replica_assignment.get(service_original, []))
        if not node_ids:
            raise ValueError(f"placement missing replicas for {service_original}")
        if len(set(node_ids)) < len(node_ids) and os.environ.get("SLACKSCOPE_ALLOW_SHARED_NODE", "0") != "1":
            raise ValueError(f"placement puts two copies of {service_original} on one node: {node_ids}")
        replicas = []
        multi = len(node_ids) > 1
        for idx, node_id in enumerate(node_ids):
            node_name = NODE_ID_TO_K8S[str(node_id)]
            host = alias if not multi else f"{alias}-r{idx}"
            replicas.append(
                {
                    "host": host,
                    "node_id": str(node_id),
                    "node": node_name,
                    "service_alias": alias,
                    "service_original": service_original,
                }
            )
        out[alias] = replicas
    return out


@lru_cache(maxsize=1)
def _default_inputs_cached() -> Dict[str, Any]:
    return build_runtime_inputs(
        seed=42,
        total_rps=DEFAULT_TOTAL_RPS,
        burst_k=DEFAULT_BURST_K,
        placement_algorithm=DEFAULT_PLACEMENT_ALGORITHM,
        depth=None,
        width=None,
        slackable_span_fraction=None,
        slack_contrast_ratio=None,
        disambiguation_probability=None,
        max_empirical_values=None,
    )


def default_placement_plan() -> Dict[str, list[dict[str, Any]]]:
    inputs = _default_inputs_cached()
    alias_by_original = service_alias_map(inputs["app"])
    return placement_plan(inputs["app"], inputs["placement"], alias_by_original)


def route_config(plan: Mapping[str, Sequence[Mapping[str, Any]]]) -> Dict[str, Any]:
    replicas = {
        service_alias: [
            {
                "node": str(replica["node"]),
                "host": str(replica["host"]),
                "port": PORT,
            }
            for replica in replicas_for_service
        ]
        for service_alias, replicas_for_service in sorted(plan.items())
    }
    node_stats = {
        node_name: f"http://{NODE_ADDRESSES[node_name]}:{AGENT_HOST_PORT}/stats" if NODE_ADDRESSES
        else f"http://slack-node-agent-{node_name}.{NAMESPACE}.svc.cluster.local:{PORT}/stats"
        for node_name in WORKER_NODE_NAMES
    }
    return {
        "replicas": replicas,
        "node_stats": node_stats,
    }


def route_hints(plan: Mapping[str, Sequence[Mapping[str, Any]]]) -> Dict[str, Dict[str, Any]]:
    hints: Dict[str, Dict[str, Any]] = {}
    for service_alias, replicas in plan.items():
        if len(replicas) != 1:
            continue
        replica = replicas[0]
        hints[service_alias] = {
            "host": str(replica["host"]),
            "node": str(replica["node"]),
            "port": PORT,
        }
    return hints


def wasm_service_node_map(plan: Mapping[str, Sequence[Mapping[str, Any]]] | None = None) -> Dict[str, str]:
    if plan is None:
        plan = default_placement_plan()
    out: Dict[str, str] = {}
    for service_alias, replicas in plan.items():
        nodes = {str(replica["node"]) for replica in replicas}
        if len(nodes) == 1 and replicas:
            out[service_alias] = str(replicas[0]["node"])
        for replica in replicas:
            out[str(replica["host"])] = str(replica["node"])
    return out


def app_labels(name: str) -> Dict[str, str]:
    return {"app": name, "experiment": EXPERIMENT}


def service_metadata(name: str, *, waypoint_name: str = "") -> Dict[str, Any]:
    labels = app_labels(name)
    waypoint_name = str(waypoint_name).strip()
    if waypoint_name:
        labels["istio.io/use-waypoint"] = waypoint_name
    return {"name": name, "namespace": NAMESPACE, "labels": labels}


def make_service(name: str, selector: Mapping[str, str], *, waypoint_name: str = "") -> Dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": service_metadata(name, waypoint_name=waypoint_name),
        "spec": {
            "selector": dict(selector),
            "ports": [{"name": "http", "port": PORT, "targetPort": PORT, "protocol": "TCP"}],
        },
    }


def pod_spec(
    *,
    name: str,
    image: str,
    env: list[dict[str, Any]],
    cpu_request: str,
    cpu_limit: str | None,
    memory_request: str,
    memory_limit: str,
    node_name: str,
    labels: Mapping[str, str],
    extra_volume_mounts: Sequence[Mapping[str, Any]] | None = None,
    extra_volumes: Sequence[Mapping[str, Any]] | None = None,
    extra_tolerations: Sequence[Mapping[str, Any]] | None = None,
    service_account_name: str | None = None,
    image_pull_secret: bool = True,
) -> Dict[str, Any]:
    resources = {
        "requests": {"cpu": cpu_request, "memory": memory_request},
        "limits": {"memory": memory_limit},
    }
    if cpu_limit:
        resources["limits"]["cpu"] = cpu_limit
    spec = {
        "containers": [{
            "name": name,
            "image": image,
            "imagePullPolicy": "IfNotPresent",
            "env": env,
            "ports": [{"containerPort": PORT}],
            "readinessProbe": {"httpGet": {"path": "/health", "port": PORT}, "initialDelaySeconds": 3, "periodSeconds": 5},
            "livenessProbe": {"httpGet": {"path": "/health", "port": PORT}, "initialDelaySeconds": 10, "periodSeconds": 10},
            "resources": resources,
        }],
        "nodeSelector": {"kubernetes.io/hostname": node_name},
    }
    if image_pull_secret:
        spec["imagePullSecrets"] = [{"name": "docker-creds"}]
    if extra_volume_mounts:
        spec["containers"][0]["volumeMounts"] = list(extra_volume_mounts)
    if extra_volumes:
        spec["volumes"] = list(extra_volumes)
    if extra_tolerations:
        spec["tolerations"] = list(extra_tolerations)
    if service_account_name:
        spec["serviceAccountName"] = str(service_account_name)
    return {
        "metadata": {"labels": dict(labels)},
        "spec": spec,
    }


def make_deployment(
    *,
    name: str,
    image: str,
    env: list[dict[str, Any]],
    node_name: str,
    labels: Mapping[str, str],
    cpu_request: str,
    cpu_limit: str | None = None,
    memory_request: str = "64Mi",
    memory_limit: str = "256Mi",
    extra_pod_labels: Mapping[str, str] | None = None,
    extra_volume_mounts: Sequence[Mapping[str, Any]] | None = None,
    extra_volumes: Sequence[Mapping[str, Any]] | None = None,
    extra_tolerations: Sequence[Mapping[str, Any]] | None = None,
    service_account_name: str | None = None,
) -> Dict[str, Any]:
    selector_labels = dict(labels)
    template_labels = dict(labels)
    if extra_pod_labels:
        template_labels.update(dict(extra_pod_labels))
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": dict(labels)},
        "spec": {
            "replicas": 1,
            "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 1}},
            "selector": {"matchLabels": selector_labels},
            "template": pod_spec(
                name=name,
                image=image,
                env=env,
                cpu_request=cpu_request,
                cpu_limit=cpu_limit,
                memory_request=memory_request,
                memory_limit=memory_limit,
                node_name=node_name,
                labels=template_labels,
                extra_volume_mounts=extra_volume_mounts,
                extra_volumes=extra_volumes,
                extra_tolerations=extra_tolerations,
                service_account_name=service_account_name,
            ),
        },
    }


def make_node_agent_deployment(node_name: str, service_slots: Mapping[str, int]) -> Dict[str, Any]:
    labels = {"app": "slack-node-agent", "experiment": EXPERIMENT, "slackscope-node": node_name}
    env = [
        {"name": "AGENT_PORT", "value": str(PORT)},
        {"name": "AGENT_MAX_CONCURRENCY", "value": str(AGENT_MAX_CONCURRENCY)},
        {"name": "AGENT_CONCURRENCY_CONTROL_MODE", "value": AGENT_CONTROL_MODE},
        {"name": "AGENT_INITIAL_WINDOW", "value": str(AGENT_INITIAL_WINDOW)},
        {"name": "AGENT_MIN_WINDOW", "value": str(AGENT_MIN_WINDOW)},
        {"name": "AGENT_CONTROL_TICK_MS", "value": AGENT_CONTROL_TICK_MS},
        {"name": "AGENT_WINDOW_INCREASE_STEP", "value": AGENT_WINDOW_INCREASE_STEP},
        {"name": "AGENT_WINDOW_DECREASE_MULTIPLIER", "value": AGENT_WINDOW_DECREASE_MULTIPLIER},
        {"name": "AGENT_CPU_HIGH_WATERMARK", "value": AGENT_CPU_HIGH_WATERMARK},
        {"name": "AGENT_CPU_LOW_WATERMARK", "value": AGENT_CPU_LOW_WATERMARK},
        {"name": "AGENT_CPU_EWMA_ALPHA", "value": AGENT_CPU_EWMA_ALPHA},
        {"name": "AGENT_QUEUE_DEMAND_THRESHOLD", "value": AGENT_QUEUE_DEMAND_THRESHOLD},
        {"name": "AGENT_SERVICE_CONTROL_MODE", "value": AGENT_SERVICE_CONTROL_MODE},
        {"name": "AGENT_SERVICE_CONTROL_TICK_MS", "value": AGENT_SERVICE_CONTROL_TICK_MS},
        {"name": "AGENT_REPLICA_CAPACITY_MODE", "value": AGENT_REPLICA_CAPACITY_MODE},
        {"name": "AGENT_REPLICA_CAPACITY_BASE_WINDOW", "value": str(AGENT_INITIAL_WINDOW)},
        {"name": "AGENT_REPLICA_CAPACITY_POLL_MS", "value": AGENT_REPLICA_CAPACITY_POLL_MS},
        {"name": "AGENT_DEADLINE_DEBT_MODE", "value": DEADLINE_DEBT_MODE},
        {"name": "CLASSIFIER_ARTIFACT_PATH", "value": CLASSIFIER_ARTIFACT_PATH},
        {"name": "AGENT_SERVICE_TIME_ESTIMATOR_MODE", "value": "sliding_window"},
        {"name": "AGENT_SERVICE_TIME_ESTIMATOR_URL", "value": SERVICE_TIME_ESTIMATOR_URL},
        {"name": "AGENT_SERVICE_TIME_ESTIMATOR_STATISTIC", "value": "mean"},
        {"name": "AGENT_SERVICE_TIME_ESTIMATOR_MIN_SAMPLES", "value": "30"},
        {"name": "AGENT_SERVICE_TIME_ESTIMATOR_POLL_MS", "value": "1000"},
        {"name": "AGENT_LOCAL_CONTROL_MODE", "value": AGENT_LOCAL_CONTROL_MODE},
        {"name": "AGENT_LOCAL_CONTROL_TICK_MS", "value": AGENT_LOCAL_CONTROL_TICK_MS},
        {"name": "AGENT_LOCAL_CPU_GUARD", "value": AGENT_LOCAL_CPU_GUARD},
        {"name": "AGENT_LOCAL_SLOWDOWN_HIGH_WATERMARK", "value": AGENT_LOCAL_SLOWDOWN_HIGH_WATERMARK},
        {"name": "AGENT_LOCAL_SLOWDOWN_LOW_WATERMARK", "value": AGENT_LOCAL_SLOWDOWN_LOW_WATERMARK},
        {"name": "AGENT_LOCAL_WINDOW_INCREASE_STEP", "value": AGENT_LOCAL_WINDOW_INCREASE_STEP},
        {"name": "AGENT_LOCAL_WINDOW_DECREASE_MULTIPLIER", "value": AGENT_LOCAL_WINDOW_DECREASE_MULTIPLIER},
        {"name": "AGENT_LOCAL_MIN_SAMPLES", "value": AGENT_LOCAL_MIN_SAMPLES},
        {"name": "AGENT_LOCAL_SHRINK_CONSECUTIVE", "value": AGENT_LOCAL_SHRINK_CONSECUTIVE},
        {"name": "AGENT_LOCAL_CURRENT_EWMA_ALPHA", "value": AGENT_LOCAL_CURRENT_EWMA_ALPHA},
        {"name": "AGENT_LOCAL_BASELINE_RISE_ALPHA", "value": AGENT_LOCAL_BASELINE_RISE_ALPHA},
        {"name": "AGENT_LOCAL_BASELINE_FALL_ALPHA", "value": AGENT_LOCAL_BASELINE_FALL_ALPHA},
        {"name": "AGENT_LOCAL_INITIAL_CAP", "value": AGENT_LOCAL_INITIAL_CAP},
        {"name": "AGENT_LOCAL_INITIAL_CAP_FRACTION", "value": AGENT_LOCAL_INITIAL_CAP_FRACTION},
        {"name": "AGENT_LOCAL_MIN_CAP", "value": AGENT_LOCAL_MIN_CAP},
        {"name": "AGENT_SERVICE_GUARANTEED_SLOTS_JSON", "value": json.dumps(dict(service_slots), sort_keys=True)},
        {"name": "NODE_CPU_STAT_PATH", "value": "/host/proc/stat"},
        {"name": "AGENT_SCHEDULER_MODE", "value": INITIAL_AGENT_MODE},
        {"name": "AGENT_ROUTER_PORT", "value": str(AGENT_ROUTER_PORT) if NODE_ADDRESSES else "0"},
        {"name": "ROUTE_MODE", "value": INITIAL_ROUTE_MODE},
        {"name": "ROUTE_CONFIG_PATH", "value": ROUTE_CONFIG_PATH},
        {"name": "ROUTE_SLACK_LOAD_BAND_REQUESTS", "value": "1"},
        {"name": "ROUTE_ENDPOINT_DISCOVERY_MODE", "value": "endpointslice"},
        {"name": "ROUTE_ENDPOINT_POLL_MS", "value": "500"},
        {"name": "ROUTE_STATS_CACHE_MS", "value": "10"},
        {"name": "ROUTE_DEADLINE_DEBT_MODE", "value": DEADLINE_DEBT_MODE},
        {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_MODE", "value": "sliding_window"},
        {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_URL", "value": SERVICE_TIME_ESTIMATOR_URL},
        {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_STATISTIC", "value": "mean"},
        {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_MIN_SAMPLES", "value": "30"},
        {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_POLL_MS", "value": "1000"},
        {"name": "NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}},
        {"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
    ]
    if NODE_ADDRESSES:
        loadgen = [f"{a}/32" for a in os.environ.get("SLACKSCOPE_LOADGEN_ADDRESS", "").split() if a]
        clients = [os.environ.get("SLACKSCOPE_POD_CIDR", "192.168.0.0/16"), *(f"{ip}/32" for ip in NODE_ADDRESSES.values()), *loadgen]
        env += [{"name": "AGENT_PROXY_PORT", "value": str(AGENT_PROXY_PORT)}, {"name": "AGENT_PROXY_CLIENTS", "value": ",".join(clients)}]
    deployment = make_deployment(
        extra_pod_labels={} if NODE_ADDRESSES else CONTROL_PATH_LABELS,
        name=f"slack-node-agent-{node_name}",
        image=NODE_AGENT_IMAGE,
        env=env,
        node_name=node_name,
        labels=labels,
        cpu_request=AGENT_CPU_REQUEST,
        cpu_limit=None,
        memory_request="64Mi",
        memory_limit="256Mi",
        extra_volume_mounts=[
            {"name": "host-proc-stat", "mountPath": "/host/proc/stat", "readOnly": True},
            {"name": "classifier-artifact", "mountPath": "/classifier", "readOnly": True},
            {"name": "remaining-work", "mountPath": "/etc/slackscope", "readOnly": True},
            {"name": "route-config", "mountPath": "/config", "readOnly": True},
        ],
        extra_volumes=[
            {"name": "host-proc-stat", "hostPath": {"path": "/proc/stat", "type": "File"}},
            {
                "name": "classifier-artifact",
                "configMap": {
                    "name": CLASSIFIER_CONFIGMAP,
                    "items": [{"key": "classifier-artifact.json", "path": "classifier-artifact.json"}],
                },
            },
            {
                "name": "remaining-work",
                "configMap": {
                    "name": REMAINING_WORK_CONFIGMAP,
                    "items": [{"key": "remaining_work.json", "path": "remaining_work.json"}],
                },
            },
            {"name": "route-config", "configMap": {"name": ROUTE_CONFIGMAP}},
        ],
        service_account_name="slack-node-agent",
    )
    if NODE_ADDRESSES:
        template = deployment["spec"]["template"]
        template["metadata"]["annotations"] = {"ambient.istio.io/bypass-inbound-capture": "true"}
        template["spec"]["containers"][0]["ports"] = [
            {"name": "http", "containerPort": PORT, "hostPort": AGENT_HOST_PORT, "protocol": "TCP"},
            {"name": "http-route", "containerPort": AGENT_ROUTER_PORT, "hostPort": AGENT_ROUTER_HOST_PORT, "protocol": "TCP"},
            {"name": "http-proxy", "containerPort": AGENT_PROXY_PORT, "hostPort": AGENT_PROXY_HOST_PORT, "protocol": "TCP"},
        ]
    return deployment


def node_address_docs(node_name: str) -> list[dict[str, Any]]:
    name = f"slack-node-agent-at-{node_name}"
    labels = {"app": "slack-node-agent-at", "experiment": EXPERIMENT, "slackscope-node": node_name}
    return [{
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": {**labels, "istio.io/use-waypoint": waypoint_name_for_node(node_name)}},
        "spec": {"ports": [{"name": "http", "port": PORT, "targetPort": AGENT_HOST_PORT, "protocol": "TCP"}]},
    }, {
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSlice",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": {**labels, "kubernetes.io/service-name": name, "endpointslice.kubernetes.io/managed-by": "slackscope-deploy"}},
        "addressType": "IPv4",
        "endpoints": [{"addresses": [NODE_ADDRESSES[node_name]], "conditions": {"ready": True}}],
        "ports": [{"name": "http", "port": AGENT_HOST_PORT, "protocol": "TCP"}],
    }]


def build_docs(bundle: Mapping[str, Any]) -> list[dict[str, Any]]:
    app = bundle["app"]
    arrivals_by_class = bundle["arrivals_by_class"]
    replica_profiles = bundle["replica_profiles"]
    placement = bundle["placement"]
    alias_by_original = bundle["alias_by_original"]
    endpoint_configs = bundle["endpoint_configs"]
    workload_config = bundle["workload_config"]
    service_plan = bundle["service_plan"]
    route_cfg = bundle["route_config"]
    route_hint_map = bundle["route_hints"]

    docs: list[dict[str, Any]] = []

    from src.core.dag_classifier.build_remaining_work_artifact import build_artifact as build_remaining_work_artifact

    remaining_work = build_remaining_work_artifact(
        app, {int(c): float(spec["rps"]) for c, spec in arrivals_by_class.items()}, service_alias=alias_by_original
    )
    docs.append({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": REMAINING_WORK_CONFIGMAP, "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "data": {"remaining_work.json": json.dumps(remaining_work, sort_keys=True)},
    })

    docs.append({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": ROUTE_CONFIGMAP, "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "data": {"route-config.json": json.dumps(route_cfg, indent=2, sort_keys=True)},
    })
    docs.append({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "slackscope-runtime-metadata", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "data": {
            "runtime-metadata.json": json.dumps(
                {
                    "seed": int(bundle["seed"]),
                    "total_rps": float(bundle["total_rps"]),
                    "burst_k": float(bundle["burst_k"]),
                    "placement_algorithm": str(bundle["placement_algorithm"]),
                    "default_slo_multiplier": DEFAULT_SLO_MULTIPLIER,
                    "worker_nodes": list(WORKER_NODE_NAMES),
                    "parallelism_groups": workload_config["groups"],
                    "service_alias_by_original_name": alias_by_original,
                    "service_original_name_by_alias": {alias: original for original, alias in alias_by_original.items()},
                    "replica_profiles": replica_profiles,
                    "arrivals_by_class": arrivals_by_class,
                    "placement": placement,
                    "sizing": {"mode": LIVE_SIZING, "provision_fill": LIVE_PROVISION_FILL, "app_request_scale": APP_REQUEST_SCALE,
                               "min_replicas": int(DEFAULTS["min_replicas"]), "max_replicas": int(DEFAULTS["max_replicas"]),
                               "single_copy_below": float(DEFAULTS["single_copy_below"])},
                    **({} if bundle.get("entry_ambiguity") is None else {"entry_ambiguity": float(bundle["entry_ambiguity"])}),
                    **({"structural": dict(bundle["structural"])} if bundle.get("structural") else {}),
                },
                indent=2,
                sort_keys=True,
            ),
            "workload-config.json": json.dumps(workload_config, indent=2, sort_keys=True),
            "placement.json": json.dumps(
                {
                    "service_plan": service_plan,
                    "route_config": route_cfg,
                    "route_hints": route_hint_map,
                },
                indent=2,
                sort_keys=True,
            ),
        },
    })
    docs.append({
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {"name": "slack-node-agent", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
    })
    docs.append({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "Role",
        "metadata": {"name": "slack-node-agent-reader", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "rules": [
            {
                "apiGroups": [""],
                "resources": ["pods"],
                "verbs": ["get", "list", "watch"],
            },
            {
                "apiGroups": ["metrics.k8s.io"],
                "resources": ["pods"],
                "verbs": ["get", "list", "watch"],
            },
        ],
    })
    docs.append({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {"name": "slack-node-agent-reader", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "subjects": [{"kind": "ServiceAccount", "name": "slack-node-agent", "namespace": NAMESPACE}],
        "roleRef": {
            "apiGroup": "rbac.authorization.k8s.io",
            "kind": "Role",
            "name": "slack-node-agent-reader",
        },
    })

    docs.append({
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {"name": "slack-route-service", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
    })
    docs.append({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "Role",
        "metadata": {"name": "slack-route-endpointslice-reader", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "rules": [{
            "apiGroups": ["discovery.k8s.io"],
            "resources": ["endpointslices"],
            "verbs": ["get", "list", "watch"],
        }],
    })
    docs.append({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {"name": "slack-route-endpointslice-reader", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "subjects": [{"kind": "ServiceAccount", "name": "slack-route-service", "namespace": NAMESPACE}],
        "roleRef": {
            "apiGroup": "rbac.authorization.k8s.io",
            "kind": "Role",
            "name": "slack-route-endpointslice-reader",
        },
    })

    docs.append({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {"name": "slack-node-agent-endpointslice-reader", "namespace": NAMESPACE, "labels": {"experiment": EXPERIMENT}},
        "subjects": [{"kind": "ServiceAccount", "name": "slack-node-agent", "namespace": NAMESPACE}],
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "slack-route-endpointslice-reader"},
    })

    docs.append({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": "slack-node-agent",
            "namespace": NAMESPACE,
            "labels": {
                "app": "slack-node-agent",
                "experiment": EXPERIMENT,
            },
        },
        "spec": {
            "selector": {"app": "slack-node-agent", "experiment": EXPERIMENT},
            "ports": [
                {"name": "http", "port": PORT, "targetPort": PORT, "protocol": "TCP"},
                {"name": "http-route", "port": AGENT_ROUTER_PORT, "targetPort": AGENT_ROUTER_PORT, "protocol": "TCP"},
            ],
            "internalTrafficPolicy": "Local",
        },
    })
    services_by_node: dict[str, list[str]] = {node_name: [] for node_name in WORKER_NODE_NAMES}
    for service_alias, replicas in sorted(service_plan.items()):
        for replica in replicas:
            services_by_node.setdefault(str(replica["node"]), []).append(str(service_alias))
    for node_name in WORKER_NODE_NAMES:
        service_slots = compute_fair_guaranteed_slots(services_by_node.get(node_name, []), AGENT_MAX_CONCURRENCY)
        docs.append(make_node_agent_deployment(node_name, service_slots))
        if NODE_ADDRESSES:
            docs.extend(node_address_docs(node_name))
        docs.append({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": f"slack-node-agent-{node_name}",
                "namespace": NAMESPACE,
                "labels": {
                    "app": "slack-node-agent",
                    "experiment": EXPERIMENT,
                    "slackscope-node": node_name,
                    "istio.io/use-waypoint": waypoint_name_for_node(node_name),
                },
            },
            "spec": {
                "selector": {"app": "slack-node-agent", "experiment": EXPERIMENT, "slackscope-node": node_name},
                "ports": [{"name": "http", "port": PORT, "targetPort": PORT, "protocol": "TCP"}],
            },
        })

    docs.append(make_service("trace-collector", {"app": "trace-collector", "experiment": EXPERIMENT}))
    docs.append(make_deployment(
        name="trace-collector",
        image=TRACE_IMAGE,
        env=[
            {"name": "TRACE_COLLECTOR_PORT", "value": str(PORT)},
            {"name": "TRACE_STORE_PATH", "value": "/data/spans.ndjson"},
            {"name": "TRACE_MAX_SPANS", "value": os.environ.get("SLACKSCOPE_TRACE_MAX_SPANS", "300000")},
            {"name": "TRACE_MAX_STORE_BYTES", "value": str(64 * 1024 * 1024)},
            {"name": "TRACE_ESTIMATOR_WINDOW", "value": "256"},
        ],
        node_name=LOADGEN_NODE,
        labels={"app": "trace-collector", "experiment": EXPERIMENT},
        cpu_request="50m",
        cpu_limit=None,
        memory_request="64Mi",
        memory_limit="192Mi",
        extra_pod_labels={"istio.io/dataplane-mode": "none"},
        extra_volume_mounts=[{"name": "trace-data", "mountPath": "/data"}],
        extra_volumes=[{"name": "trace-data", "emptyDir": {}}],
    ))

    docs.append({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": "route-service", "namespace": NAMESPACE, "labels": {"app": "route-service", "experiment": EXPERIMENT}},
        "spec": {
            "selector": {"app": "route-service", "experiment": EXPERIMENT},
            "ports": [{"name": "http", "port": PORT, "targetPort": PORT, "protocol": "TCP"}],
            "internalTrafficPolicy": "Local",
        },
    })
    docs.append({
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": {"name": "route-service", "namespace": NAMESPACE, "labels": {"app": "route-service", "experiment": EXPERIMENT}},
        "spec": {
            "selector": {"matchLabels": {"app": "route-service", "experiment": EXPERIMENT}},
            "template": {
                "metadata": {"labels": {"app": "route-service", "experiment": EXPERIMENT, **CONTROL_PATH_LABELS}},
                "spec": {
                    "serviceAccountName": "slack-route-service",
                    "nodeSelector": {"kubernetes.io/os": "linux"},
                    "affinity": {
                        "nodeAffinity": {
                            "requiredDuringSchedulingIgnoredDuringExecution": {
                                "nodeSelectorTerms": [{
                                    "matchExpressions": [{
                                        "key": "kubernetes.io/hostname",
                                        "operator": "In",
                                        "values": list(ROUTE_NODE_NAMES),
                                    }]
                                }]
                            }
                        }
                    },
                    "imagePullSecrets": [{"name": "docker-creds"}],
                    "containers": [{
                        "name": "route-service",
                        "image": ROUTE_IMAGE,
                        "imagePullPolicy": "IfNotPresent",
                        "env": [
                            {"name": "ROUTE_PORT", "value": str(PORT)},
                            {"name": "NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}},
                            {"name": "ROUTE_MODE", "value": INITIAL_ROUTE_MODE},
                            {"name": "ROUTE_SLACK_LOAD_BAND_REQUESTS", "value": "1"},
                            {"name": "ROUTE_CONFIG_PATH", "value": ROUTE_CONFIG_PATH},
                            {"name": "ROUTE_ENDPOINT_DISCOVERY_MODE", "value": "endpointslice"},
                            {"name": "ROUTE_ENDPOINT_POLL_MS", "value": "500"},
                            {"name": "ROUTE_STATS_CACHE_MS", "value": "10"},
                            {"name": "ROUTE_DEADLINE_DEBT_MODE", "value": DEADLINE_DEBT_MODE},
                            {"name": "CLASSIFIER_ARTIFACT_PATH", "value": CLASSIFIER_ARTIFACT_PATH},
                            {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_MODE", "value": "sliding_window"},
                            {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_URL", "value": SERVICE_TIME_ESTIMATOR_URL},
                            {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_STATISTIC", "value": "mean"},
                            {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_MIN_SAMPLES", "value": "30"},
                            {"name": "ROUTE_SERVICE_TIME_ESTIMATOR_POLL_MS", "value": "1000"},
                            {"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
                        ],
                        "ports": [{"containerPort": PORT}],
                        "readinessProbe": {"httpGet": {"path": "/health", "port": PORT}, "initialDelaySeconds": 3, "periodSeconds": 5},
                        "livenessProbe": {"httpGet": {"path": "/health", "port": PORT}, "initialDelaySeconds": 10, "periodSeconds": 10},
                        "resources": {"requests": {"cpu": ROUTE_CPU_REQUEST, "memory": "64Mi"}, "limits": {"memory": "192Mi"}},
                        "volumeMounts": [
                            {"name": "route-config", "mountPath": "/config"},
                            {"name": "classifier-artifact", "mountPath": "/classifier", "readOnly": True},
                        ],
                    }],
                    "volumes": [
                        {"name": "route-config", "configMap": {"name": ROUTE_CONFIGMAP}},
                        {
                            "name": "classifier-artifact",
                            "configMap": {
                                "name": CLASSIFIER_CONFIGMAP,
                                "items": [{"key": "classifier-artifact.json", "path": "classifier-artifact.json"}],
                            },
                        },
                    ],
                },
            },
        },
    })

    for service_alias, replicas in sorted(service_plan.items()):
        selector = {"app": service_alias, "experiment": EXPERIMENT}
        nodes = sorted({str(replica["node"]) for replica in replicas})
        aggregate_waypoint = waypoint_name_for_node(nodes[0]) if len(nodes) == 1 else ""
        docs.append(make_service(service_alias, selector, waypoint_name=aggregate_waypoint))
        if PLAIN_MESH:
            docs.append(make_service(f"{service_alias}-plain", selector, waypoint_name=PLAIN_WAYPOINT))
        for replica in replicas:
            deploy_name = str(replica["host"])
            labels = deepcopy(selector)
            if len(replicas) > 1:
                labels["replica-id"] = deploy_name
                docs.append(make_service(deploy_name, labels, waypoint_name=waypoint_name_for_node(str(replica["node"]))))
            env = [
                {"name": "SERVICE_NAME", "value": service_alias},
                {"name": "SERVICE_PORT", "value": str(PORT)},
                {"name": "WORK_MODE", "value": APP_WORK_MODE},
                {"name": "PROCESS_SEED", "value": EXPERIMENT},
                {"name": "TRACE_COLLECTOR_URL", "value": TRACE_COLLECTOR_URL},
                {"name": "NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}},
                {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                {"name": "POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}},
                {"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
                {"name": "ENDPOINTS_CONFIG", "value": json.dumps(endpoint_configs[service_alias], sort_keys=True)},
                *([{"name": "HOST_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}}}, {"name": "HTTP_PROXY", "value": APP_HTTP_PROXY}] if NODE_ADDRESSES else []),
            ]
            service_original = str(replica["service_original"])
            cpu_request = cpu_to_k8s(float(replica_profiles[service_original]["cpu_per_pod"]) * APP_REQUEST_SCALE)
            docs.append(make_deployment(
                name=deploy_name,
                image=APP_IMAGE,
                env=env,
                node_name=str(replica["node"]),
                labels=labels,
                cpu_request=cpu_request,
                cpu_limit=resolve_app_cpu_limit(cpu_request),
                memory_request="64Mi",
                memory_limit="256Mi",
            ))

    return docs


def build_bundle(
    *,
    seed: int,
    total_rps: float,
    burst_k: float,
    placement_algorithm: str,
    depth: int | None,
    width: int | None,
    family_mix: str | Mapping[str, Any] | None,
    slackable_span_fraction: float | None,
    slack_contrast_ratio: float | None,
    disambiguation_probability: float | None,
    max_empirical_values: int | None,
    entry_ambiguity: float | None = None,
) -> Dict[str, Any]:
    inputs = build_runtime_inputs(
        seed=seed,
        total_rps=total_rps,
        burst_k=burst_k,
        placement_algorithm=placement_algorithm,
        depth=depth,
        width=width,
        family_mix=family_mix,
        slackable_span_fraction=slackable_span_fraction,
        slack_contrast_ratio=slack_contrast_ratio,
        disambiguation_probability=disambiguation_probability,
        max_empirical_values=max_empirical_values,
        entry_ambiguity=entry_ambiguity,
    )
    app = inputs["app"]
    alias_by_original = service_alias_map(app)
    endpoint_configs, workload_config = build_endpoint_configs(app, alias_by_original)
    if LIVE_SLO_SOURCE == "model":
        from exps.synth.runner import operator_class_slo_ms

        class_slo, _ = operator_class_slo_ms(app, seed=int(seed))
        if class_slo:
            workload_config["fixed_slo_ms_by_class"] = {str(c): round(float(v), 3) for c, v in sorted(class_slo.items())}
    service_plan = placement_plan(app, inputs["placement"], alias_by_original)
    route_cfg = route_config(service_plan)
    bundle = {
        **inputs,
        "seed": int(seed),
        "total_rps": float(total_rps),
        "burst_k": float(burst_k),
        "placement_algorithm": str(placement_algorithm),
        "family_mix": None if is_default_family_mix(family_mix) else parse_family_mix(family_mix),
        "alias_by_original": alias_by_original,
        "endpoint_configs": endpoint_configs,
        "workload_config": workload_config,
        "service_plan": service_plan,
        "route_config": route_cfg,
        "route_hints": route_hints(service_plan),
    }
    bundle["docs"] = build_docs(bundle)
    return bundle


def write_manifest(docs: Sequence[Mapping[str, Any]], output_path: str) -> None:
    with open(output_path, "w", encoding="utf-8") as fp:
        for idx, doc in enumerate(docs):
            if idx:
                fp.write("---\n")
            yaml.safe_dump(doc, fp, default_flow_style=False, sort_keys=False)


def _env_float_or_none(name: str) -> float | None:
    raw = os.environ.get(name, "").strip()
    return float(raw) if raw else None


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Generate the workload manifests.")
    ap.add_argument("--output", default=str(THIS_DIR / "slackscope-eval.yaml"))
    ap.add_argument("--seed", type=int, default=int(os.environ.get("SLACKSCOPE_SEED", "42")))
    ap.add_argument("--total-rps", type=float, default=DEFAULT_TOTAL_RPS)
    ap.add_argument("--burst-k", type=float, default=DEFAULT_BURST_K)
    ap.add_argument("--placement-algorithm", default=DEFAULT_PLACEMENT_ALGORITHM)
    ap.add_argument("--depth", type=int, default=None)
    ap.add_argument("--width", type=int, default=None)
    ap.add_argument("--family-mix", default=None)
    ap.add_argument("--slackable-span-fraction", type=float, default=None)
    ap.add_argument("--slack-contrast-ratio", type=float, default=None)
    ap.add_argument("--disambiguation-probability", type=float, default=None)
    ap.add_argument("--entry-ambiguity", type=float, default=_env_float_or_none("SLACKSCOPE_ENTRY_AMBIGUITY"))
    ap.add_argument("--max-empirical-values", type=int, default=None)
    ap.add_argument("--bundle-out", default="")
    return ap.parse_args()


def jsonable_bundle(bundle: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        "seed": bundle["seed"],
        "total_rps": bundle["total_rps"],
        "burst_k": bundle["burst_k"],
        "placement_algorithm": bundle["placement_algorithm"],
        "family_mix": bundle.get("family_mix"),
        "alias_by_original": bundle["alias_by_original"],
        "workload_config": bundle["workload_config"],
        "service_plan": bundle["service_plan"],
        "route_config": bundle["route_config"],
        "route_hints": bundle["route_hints"],
        "replica_profiles": bundle["replica_profiles"],
        "arrivals_by_class": bundle["arrivals_by_class"],
        "placement": bundle["placement"],
        **({} if bundle.get("entry_ambiguity") is None else {"entry_ambiguity": float(bundle["entry_ambiguity"])}),
        **({"structural": dict(bundle["structural"])} if bundle.get("structural") else {}),
    }


def main() -> None:
    args = parse_args()
    bundle = build_bundle(
        seed=int(args.seed),
        total_rps=float(args.total_rps),
        burst_k=float(args.burst_k),
        placement_algorithm=str(args.placement_algorithm),
        depth=args.depth,
        width=args.width,
        family_mix=args.family_mix,
        slackable_span_fraction=args.slackable_span_fraction,
        slack_contrast_ratio=args.slack_contrast_ratio,
        disambiguation_probability=args.disambiguation_probability,
        max_empirical_values=args.max_empirical_values,
        entry_ambiguity=args.entry_ambiguity,
    )
    write_manifest(bundle["docs"], args.output)
    if args.bundle_out:
        with open(args.bundle_out, "w", encoding="utf-8") as fp:
            json.dump(jsonable_bundle(bundle), fp, indent=2, sort_keys=True)
    print(f"generated {len(bundle['docs'])} resources -> {args.output}")


if __name__ == "__main__":
    main()
