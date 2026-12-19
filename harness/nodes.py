#!/usr/bin/env python3

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from typing import List, Mapping, Optional, Sequence

DEFAULT_NODE_COUNT = 10
LOADGEN_NODE_DEFAULT = "kmaster"
NAME_RE = re.compile(r"^[a-z]([-a-z0-9]{0,41}[a-z0-9])?$")
RESERVED = ("plain",)


def _natural(name: str) -> tuple:
    return tuple(int(t) if t.isdigit() else t for t in re.split(r"(\d+)", name))


def discover(nodes_json: Mapping, loadgen_node: str = LOADGEN_NODE_DEFAULT) -> List[str]:
    out = []
    for item in nodes_json.get("items", []):
        name = str(item["metadata"]["name"])
        labels = item["metadata"].get("labels") or {}
        spec = item.get("spec") or {}
        ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in (item.get("status") or {}).get("conditions") or [])
        if (name == loadgen_node or "node-role.kubernetes.io/control-plane" in labels or "node-role.kubernetes.io/master" in labels
                or spec.get("unschedulable") or not ready
                or any(t.get("effect") in ("NoSchedule", "NoExecute") for t in spec.get("taints") or [])):
            continue
        out.append(name)
    return sorted(out, key=_natural)


def loadgen_node(env: Optional[Mapping[str, str]] = None) -> str:
    env = os.environ if env is None else env
    return env.get("SLACKSCOPE_LOADGEN_NODE", "").strip() or LOADGEN_NODE_DEFAULT


def worker_nodes(env: Optional[Mapping[str, str]] = None, *, nodes_json: Optional[Mapping] = None) -> List[str]:
    env = os.environ if env is None else env
    raw = env.get("SLACKSCOPE_WORKER_NODES", "").strip()
    count_raw = env.get("SLACKSCOPE_NODE_COUNT", "").strip()
    count = int(count_raw) if count_raw else None
    if count is not None and count < 1:
        raise ValueError(f"SLACKSCOPE_NODE_COUNT must be at least 1, got {count}")
    loadgen = loadgen_node(env)
    if raw == "discover":
        if nodes_json is None:
            proc = subprocess.run(["kubectl", "get", "nodes", "-o", "json"], check=True, capture_output=True, text=True)
            nodes_json = json.loads(proc.stdout)
        names = discover(nodes_json, loadgen)
        if count is not None:
            if count > len(names):
                raise ValueError(f"SLACKSCOPE_NODE_COUNT={count}, but the cluster has {len(names)} usable workers: {names}")
            names = names[:count]
    elif raw:
        names = raw.replace(",", " ").split()
        if count is not None and count != len(names):
            raise ValueError(f"SLACKSCOPE_NODE_COUNT={count} but SLACKSCOPE_WORKER_NODES names {len(names)} nodes")
    else:
        names = [f"knode{i + 1}" for i in range(DEFAULT_NODE_COUNT if count is None else count)]
    check(names, loadgen)
    return names


def check(names: Sequence[str], loadgen_node: str = LOADGEN_NODE_DEFAULT) -> None:
    if not names:
        raise ValueError("no worker nodes")
    if len(set(names)) != len(names):
        raise ValueError(f"a worker is named twice: {list(names)}")
    for name in names:
        if not NAME_RE.match(name) or name in RESERVED or name.startswith("at-"):
            raise ValueError(f"worker name {name!r} cannot be used in the deployment's object names (a lower-case DNS label of at most "
                             f"43 characters, not {', '.join(RESERVED)} or at-*): rename the node or choose others")
        if name == loadgen_node:
            raise ValueError(f"{name} runs the load generator; it cannot also be a worker")


if __name__ == "__main__":
    if sys.argv[1:] == ["--loadgen-node"]:
        print(loadgen_node())
        sys.exit(0)
    try:
        print(" ".join(worker_nodes()))
    except (ValueError, subprocess.CalledProcessError) as exc:
        print(f"live_nodes: {exc}", file=sys.stderr)
        sys.exit(2)
