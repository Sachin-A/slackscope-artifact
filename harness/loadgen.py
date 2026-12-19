#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import bisect
import collections
import contextlib
import gc
import hashlib
import json
import math
import os
import random
import socket
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Mapping

LOADGEN_VERSION = "open-loop-2"


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    ordered = sorted(values)
    pos = (len(ordered) - 1) * pct
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return ordered[lo]
    weight = pos - lo
    return ordered[lo] * (1.0 - weight) + ordered[hi] * weight


def load_json(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as fp:
        return json.load(fp)


def deterministic_unit(seed_key: str, salt: int) -> float:
    data = seed_key.encode("utf-8") + bytes([salt & 0xFF])
    digest = hashlib.sha1(data).digest()
    n = int.from_bytes(digest[:8], "big", signed=False)
    v = float(n % 9_999_999_999) / 9_999_999_999.0
    if v <= 0.0:
        return 1e-12
    if v >= 1.0:
        return 1.0 - 1e-12
    return v


def deterministic_index(seed_key: str, salt: int, size: int) -> int:
    if size <= 1:
        return 0
    data = seed_key.encode("utf-8") + bytes([salt & 0xFF])
    digest = hashlib.sha1(data).digest()
    n = int.from_bytes(digest[:8], "big", signed=False)
    return int(n % size)


def clamp_work(value: float, min_v: float, max_v: float) -> float:
    if min_v > 0.0 and value < min_v:
        value = min_v
    if max_v > 0.0 and value > max_v:
        value = max_v
    return max(0.0, value)


def sample_distribution_ms(
    dist: Mapping[str, Any],
    *,
    process_seed: str,
    request_id: str,
    service: str,
    path: str,
) -> float:
    dist_type = str(dist.get("type", "constant") or "constant").strip().lower()
    mean_ms = float(dist.get("mean_ms", dist.get("constant_ms", 0.0)) or 0.0)
    std_ms = float(dist.get("std_ms", 0.0) or 0.0)
    min_ms = float(dist.get("min_ms", 0.0) or 0.0)
    max_ms = float(dist.get("max_ms", 0.0) or 0.0)
    values_ms = [float(v) for v in (dist.get("values_ms") or [])]
    seed_key = f"{process_seed}|{request_id}|{service}|{path}"

    if dist_type in ("constant", "fixed", "deterministic"):
        return clamp_work(float(dist.get("constant_ms", mean_ms) or mean_ms), min_ms, max_ms)
    if dist_type == "empirical":
        if not values_ms:
            return clamp_work(mean_ms, min_ms, max_ms)
        idx = deterministic_index(seed_key, 0x33, len(values_ms))
        return clamp_work(values_ms[idx], min_ms, max_ms)
    if dist_type in ("normal", "gaussian"):
        if std_ms == 0.0:
            return clamp_work(mean_ms, min_ms, max_ms)
        u1 = deterministic_unit(seed_key, 0x11)
        u2 = deterministic_unit(seed_key, 0x22)
        z = math.sqrt(-2.0 * math.log(u1)) * math.cos(2.0 * math.pi * u2)
        return clamp_work(mean_ms + std_ms * z, min_ms, max_ms)
    return clamp_work(mean_ms, min_ms, max_ms)


def compute_stage_latency_ms(
    span_id: str,
    spans_by_id: Mapping[str, Mapping[str, Any]],
    *,
    request_id: str,
    process_seed: str,
    memo: dict[str, float],
) -> float:
    if span_id in memo:
        return memo[span_id]
    span = spans_by_id[span_id]
    work_ms = sample_distribution_ms(
        span["distribution"],
        process_seed=process_seed,
        request_id=request_id,
        service=str(span["service"]),
        path=str(span["path"]),
    )
    start_children = [child["span_id"] for child in span.get("children", []) if str(child.get("dep", "start")) == "start"]
    finish_children = [child["span_id"] for child in span.get("children", []) if str(child.get("dep", "start")) != "start"]
    parallel_ms = 0.0
    if start_children:
        parallel_ms = max(
            compute_stage_latency_ms(child_id, spans_by_id, request_id=request_id, process_seed=process_seed, memo=memo)
            for child_id in start_children
        )
    sequential_ms = sum(
        compute_stage_latency_ms(child_id, spans_by_id, request_id=request_id, process_seed=process_seed, memo=memo)
        for child_id in finish_children
    )
    total = work_ms + parallel_ms + sequential_ms
    memo[span_id] = total
    return total


def compute_request_ideal_latency_ms(
    template: Mapping[str, Any],
    *,
    request_id: str,
    process_seed: str,
) -> float:
    spans_by_id = {str(span["span_id"]): span for span in template.get("spans", [])}
    work_ms = {
        span_id: sample_distribution_ms(
            span["distribution"],
            process_seed=process_seed,
            request_id=request_id,
            service=str(span["service"]),
            path=str(span["path"]),
        )
        for span_id, span in spans_by_id.items()
    }
    successors: dict[str, dict[str, str]] = {span_id: {} for span_id in spans_by_id}
    indegree = collections.Counter({span_id: 0 for span_id in spans_by_id})
    for span_id, span in spans_by_id.items():
        for child in span.get("children", []):
            child_id = str(child["span_id"])
            if child_id not in spans_by_id or child_id in successors[span_id]:
                continue
            successors[span_id][child_id] = str(child.get("dep", "finish")).lower()
            indegree[child_id] += 1

    ready = collections.deque(sorted(span_id for span_id, degree in indegree.items() if degree == 0))
    earliest_start = {span_id: 0.0 for span_id in spans_by_id}
    visited = 0
    makespan = 0.0
    while ready:
        span_id = ready.popleft()
        visited += 1
        finish = earliest_start[span_id] + work_ms[span_id]
        makespan = max(makespan, finish)
        for child_id in sorted(successors[span_id]):
            release = earliest_start[span_id] if successors[span_id][child_id] == "start" else finish
            earliest_start[child_id] = max(earliest_start[child_id], release)
            indegree[child_id] -= 1
            if indegree[child_id] == 0:
                ready.append(child_id)
    if visited != len(spans_by_id):
        raise ValueError("workload template contains a precedence cycle")
    return makespan


def build_work_plan(
    plan: Mapping[str, Any],
    *,
    request_id: str,
    process_seed: str,
    distribution_by_span: Mapping[str, Any],
) -> dict[str, Any]:
    span_id = str(plan["span_id"])
    node: dict[str, Any] = {
        "span_id": span_id,
        "service": str(plan["service"]),
        "path": str(plan["path"]),
        "work_ms": sample_distribution_ms(
            distribution_by_span[span_id],
            process_seed=process_seed,
            request_id=request_id,
            service=str(plan["service"]),
            path=str(plan["path"]),
        ),
    }
    for key in ("parallel", "sequential"):
        children = plan.get(key) or []
        if children:
            node[key] = [
                build_work_plan(
                    child,
                    request_id=request_id,
                    process_seed=process_seed,
                    distribution_by_span=distribution_by_span,
                )
                for child in children
            ]
    return node


def build_headers(
    request_type: str,
    request_class: int,
    *,
    request_id: str,
    tenant_id: str = "0",
    absolute_due_ms: float | None = None,
    oracle_request_type: bool = False,
) -> dict[str, str]:
    headers = {
        "X-Slackscope-Tenant-Id": tenant_id,
        "X-Slackscope-Request-Id": request_id,
        "X-Request-Id": request_id,
        "X-Slackscope-Id": request_id,
        "X-B3-Sampled": "1",
    }
    if absolute_due_ms is not None:
        headers["X-Slackscope-Absolute-Due-Ms"] = str(int(absolute_due_ms))
    if oracle_request_type:
        headers["X-Slackscope-Request-Type"] = request_type
        headers["X-Request-Class"] = str(request_class)
    return headers


def oracle_work_header(plan: Mapping[str, Any]) -> str:
    out: dict[str, tuple[float, float]] = {}

    def left(node: Mapping[str, Any]) -> float:
        own = float(node["work_ms"])
        total = max([own] + [left(c) for c in node.get("parallel") or []]) + sum(left(c) for c in node.get("sequential") or [])
        key = f"{node['service']}|{node['path']}"
        if total > out.get(key, (-1.0, 0.0))[0]:
            out[key] = (total, own)
        return total

    left(plan)
    return ";".join(f"{k}={int(t * 10 + 0.5)}:{int(o * 10 + 0.5)}" for k, (t, o) in out.items())


SHED_HEADER = "X-Slackscope-Shed"


def summarize_requests(items: list[dict[str, Any]], window_s: float, *, fail_latency_ms: float = 60_000.0) -> dict[str, Any]:
    oks = [r for r in items if r["ok"]]
    shed = sum(1 for r in items if not r["ok"] and r.get("shed"))
    late_ok = sum(1 for r in oks if float(r["latency_ms"]) > float(r["slo_ms"]))
    on_time = [float(r["latency_ms"]) for r in oks if float(r["latency_ms"]) <= float(r["slo_ms"])]
    latencies = [float(r["latency_ms"]) for r in oks]
    all_latencies = latencies + [float(fail_latency_ms)] * (len(items) - len(oks))
    slowdowns = [float(r["latency_ms"]) / float(r["ideal_latency_ms"]) for r in oks if float(r.get("ideal_latency_ms") or 0) > 0]
    ideal_latencies = [float(r["ideal_latency_ms"]) for r in items]
    count = len(items)
    errors = count - len(oks) - shed

    def rate(n: int) -> float:
        return (n / count) if count else 0.0

    return {
        "count": count,
        "ok_count": len(oks),
        "shed_count": shed,
        "error_count": errors,
        "late_count": late_ok,
        "miss_rate": rate(late_ok + count - len(oks)),
        "late_rate": rate(late_ok),
        "shed_rate": rate(shed),
        "error_rate": rate(errors),
        "drop_rate": rate(count - len(oks)),
        "miss_rate_ok_only": (late_ok / len(oks)) if oks else 0.0,
        "offered_rps": (count / window_s) if window_s > 0 else 0.0,
        "goodput_rps": (len(on_time) / window_s) if window_s > 0 else 0.0,
        "on_time_throughput_rps": (len(on_time) / window_s) if window_s > 0 else 0.0,
        "p99_on_time_ms": percentile(on_time, 0.99),
        "mean_ms": statistics.mean(latencies) if latencies else 0.0,
        "p50_ms": percentile(latencies, 0.50),
        "p95_ms": percentile(latencies, 0.95),
        "p99_ms": percentile(latencies, 0.99),
        "p50_all_ms": percentile(all_latencies, 0.50),
        "p95_all_ms": percentile(all_latencies, 0.95),
        "p99_all_ms": percentile(all_latencies, 0.99),
        "fail_latency_ms": float(fail_latency_ms),
        "p50_slowdown": percentile(slowdowns, 0.50),
        "p95_slowdown": percentile(slowdowns, 0.95),
        "p99_slowdown": percentile(slowdowns, 0.99),
        "mean_ideal_ms": statistics.mean(ideal_latencies) if ideal_latencies else 0.0,
    }


def failure_summary(measured: list[dict[str, Any]], sample: int = 50) -> dict[str, Any]:
    failed = [r for r in measured if not r["ok"] and not r.get("shed")]
    return {"failure_count": len(failed), "failures": failed[:sample]}


def per_second_series(items: list[dict[str, Any]], *, fail_latency_ms: float, bucket_s: float = 1.0) -> list[dict[str, Any]]:
    buckets: dict[int, list[dict[str, Any]]] = collections.defaultdict(list)
    for r in items:
        buckets[int(math.floor(float(r["sent_offset_s"]) / bucket_s))].append(r)
    out = []
    for b in sorted(buckets):
        rs = buckets[b]
        served = [r for r in rs if r["ok"]]
        ratio_served = [float(r["latency_ms"]) / float(r["slo_ms"]) for r in served if float(r["slo_ms"]) > 0]
        ratio_all = ratio_served + [float(fail_latency_ms) / float(r["slo_ms"]) for r in rs if not r["ok"] and float(r["slo_ms"]) > 0]
        late = [float(r.get("send_lateness_ms", 0.0) or 0.0) for r in rs]
        out.append({
            "t_s": b * bucket_s,
            "count": len(rs),
            "ok": len(served),
            "dropped": len(rs) - len(served),
            "late": sum(1 for r in served if float(r["latency_ms"]) > float(r["slo_ms"])),
            "p95_latency_over_budget_served": percentile(ratio_served, 0.95),
            "p95_latency_over_budget_all": percentile(ratio_all, 0.95),
            "send_lateness_p99_ms": percentile(late, 0.99),
            "send_lateness_max_ms": max(late) if late else 0.0,
        })
    return out


@dataclass(frozen=True)
class ScheduledRequest:
    offset_s: float
    class_id: int
    seq: int
    stream: str
    request_id: str = ""


def opaque_request_id(seed: int, index: int) -> str:
    return f"r{hashlib.sha256(f'{int(seed)}:{int(index)}'.encode('ascii')).hexdigest()[:16]}-{int(index)}"


def _gamma_stream(*, seed: int, rps: float, k: float, start_s: float, stop_s: float, seq0: int, class_id: int,
                  stream: str, share: int, shares: int) -> list[ScheduledRequest]:
    if rps <= 0.0 or k <= 0.0:
        return []
    rng = random.Random(seed)
    scale = (1.0 / rps) / k
    out: list[ScheduledRequest] = []
    next_send = float(start_s)
    seq = seq0
    while next_send <= stop_s:
        if seq % shares == share:
            out.append(ScheduledRequest(offset_s=next_send, class_id=int(class_id), seq=seq, stream=stream))
        seq += 1
        next_send += rng.gammavariate(k, scale)
    return out


def build_schedule(
    class_specs: Mapping[int, Mapping[str, Any]],
    *,
    seed: int,
    rps_scale: float,
    stop_s: float,
    burst_k: float | None = None,
    segments: list[Mapping[str, Any]] | None = None,
    share: int = 0,
    shares: int = 1,
) -> list[ScheduledRequest]:
    out: list[ScheduledRequest] = []
    ordered = sorted(class_specs)
    for idx, class_id in enumerate(ordered):
        spec = class_specs[class_id]
        k = float(burst_k) if burst_k is not None else float(spec["burst_k"])
        out += _gamma_stream(seed=seed + 1000 + idx, rps=float(spec["rps"]) * float(rps_scale), k=k, start_s=0.0,
                             stop_s=stop_s, seq0=0, class_id=class_id, stream="base", share=0, shares=1)
    for seg_idx, segment in enumerate(segments or []):
        extra = float(segment["rps_multiplier"]) - 1.0
        if extra <= 0.0:
            continue
        only = {int(c) for c in segment["classes"]} if segment.get("classes") is not None else None
        for idx, class_id in enumerate(ordered):
            if only is not None and int(class_id) not in only:
                continue
            spec = class_specs[class_id]
            k = float(burst_k) if burst_k is not None else float(spec["burst_k"])
            seed_offset = 5000 + 100 * seg_idx + idx
            out += _gamma_stream(seed=seed + seed_offset, rps=float(spec["rps"]) * float(rps_scale) * extra, k=k,
                                 start_s=float(segment["start_s"]), stop_s=min(stop_s, float(segment["end_s"])),
                                 seq0=1_000_000 * (seed_offset % 1000 + 1), class_id=class_id,
                                 stream=f"segment{seg_idx}", share=0, shares=1)
    out.sort(key=lambda e: (e.offset_s, e.class_id, e.seq))
    out = [ScheduledRequest(e.offset_s, e.class_id, e.seq, e.stream, opaque_request_id(seed, i)) for i, e in enumerate(out)]
    if len({e.request_id for e in out}) != len(out):
        raise SystemExit("request schedule has duplicate request ids")
    return [e for e in out if e.seq % shares == share]


def schedule_digest(schedule: list[ScheduledRequest]) -> str:
    h = hashlib.sha256()
    for e in schedule:
        h.update(f"{e.request_id}@{e.offset_s:.6f};".encode("ascii"))
    return h.hexdigest()[:16]


class _Resolver:

    def __init__(self, ttl_s: float = 5.0) -> None:
        self.ttl_s = ttl_s
        self._cache: dict[tuple[str, int], tuple[str, float]] = {}
        self._pending: dict[tuple[str, int], "asyncio.Task[str]"] = {}
        self.lookups = 0

    async def resolve(self, host: str, port: int) -> str:
        loop = asyncio.get_running_loop()
        key = (host, port)
        hit = self._cache.get(key)
        if hit is not None and loop.time() - hit[1] < self.ttl_s:
            return hit[0]
        task = self._pending.get(key)
        if task is None:
            async def lookup() -> str:
                self.lookups += 1
                infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
                addr = str(infos[0][4][0])
                self._cache[key] = (addr, loop.time())
                return addr
            task = loop.create_task(lookup())
            self._pending[key] = task
            task.add_done_callback(lambda _t, key=key: self._pending.pop(key, None))
        return await asyncio.shield(task)


async def _read_body(reader: "asyncio.StreamReader", headers: Mapping[str, str], status: int, method: str) -> bytes:
    if method == "HEAD" or status in (204, 304) or 100 <= status < 200:
        return b""
    if "chunked" in headers.get("transfer-encoding", "").lower():
        chunks = []
        while True:
            size_line = await reader.readline()
            if not size_line:
                break
            size = int(size_line.split(b";", 1)[0].strip() or b"0", 16)
            if size == 0:
                while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                    pass
                break
            chunks.append(await reader.readexactly(size))
            await reader.readexactly(2)
        return b"".join(chunks)
    if "content-length" in headers:
        return await reader.readexactly(int(headers["content-length"]))
    return await reader.read()


async def _http_exchange(method: str, url: str, headers: Mapping[str, str], body: bytes | None,
                         resolver: _Resolver) -> tuple[int, dict[str, str], bytes]:
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    port = int(parts.port or 80)
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    addr = await resolver.resolve(host, port)
    reader, writer = await asyncio.open_connection(addr, port)
    try:
        lines = [f"{method} {path} HTTP/1.1", f"Host: {host}" + (f":{port}" if port != 80 else ""),
                 "Accept-Encoding: identity"]
        if body is not None:
            lines.append(f"Content-Length: {len(body)}")
        lines += [f"{k}: {v}" for k, v in headers.items()]
        lines += [f"User-Agent: Python-urllib/{sys.version_info[0]}.{sys.version_info[1]}", "Connection: close", "", ""]
        writer.write("\r\n".join(lines).encode("latin-1") + (body or b""))
        await writer.drain()
        status_line = await reader.readline()
        if not status_line:
            raise ConnectionError("connection closed before a response")
        fields = status_line.decode("latin-1").split(None, 2)
        status = int(fields[1])
        resp_headers: dict[str, str] = {}
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
            name, _, value = line.decode("latin-1").partition(":")
            resp_headers[name.strip().lower()] = value.strip()
        payload = await _read_body(reader, resp_headers, status, method)
        return status, resp_headers, payload
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()


async def async_send_request(url: str, headers: Mapping[str, str], *, timeout_s: float, resolver: _Resolver,
                             plan: Mapping[str, Any] | None = None, body: bytes | None = None) -> tuple[int, str]:
    data = body
    hdrs = dict(headers)
    if data is None and plan is not None:
        data = json.dumps(plan).encode("utf-8")
    if data is not None:
        hdrs["Content-Type"] = "application/json"
    try:
        status, resp_headers, payload = await asyncio.wait_for(
            _http_exchange("POST" if data else "GET", url, hdrs, data, resolver), timeout=timeout_s)
    except asyncio.TimeoutError:
        return 0, f"timed out after {timeout_s:g} s"
    except Exception as exc:
        return 0, f"{type(exc).__name__}: {exc}"
    text = payload.decode("utf-8", errors="replace")
    if status >= 400 and resp_headers.get(SHED_HEADER.lower()):
        text = "shed:" + text
    return status, text


async def async_post_json(url: str, body: Mapping[str, Any], *, timeout_s: float, resolver: _Resolver) -> dict[str, Any]:
    raw = json.dumps(dict(body), sort_keys=True).encode("utf-8")
    status, _, payload = await asyncio.wait_for(
        _http_exchange("POST", url, {"Content-Type": "application/json"}, raw, resolver), timeout=timeout_s)
    if status >= 400:
        raise RuntimeError(f"HTTP {status} from {url}")
    text = payload.decode("utf-8", errors="replace")
    return json.loads(text) if text else {}


ADMISSION_DROP_MARKER = "dropped by admission queue bound"


def is_shed_response(status: int, body: str) -> bool:
    return (status == 503 and body.startswith("shed:")) or (status in (502, 503) and ADMISSION_DROP_MARKER in body)


def send_request(
    url: str,
    headers: Mapping[str, str],
    *,
    timeout_s: float,
    plan: Mapping[str, Any] | None = None,
) -> tuple[int, float, str]:
    data = None
    hdrs = dict(headers)
    if plan is not None:
        data = json.dumps(plan).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url=url, data=data, headers=hdrs, method="POST" if data else "GET")
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = resp.read()
            latency_ms = (time.perf_counter() - start) * 1000.0
            return int(resp.status), latency_ms, body.decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        latency_ms = (time.perf_counter() - start) * 1000.0
        body = exc.read().decode("utf-8", errors="replace")
        if exc.headers is not None and exc.headers.get(SHED_HEADER):
            body = "shed:" + body
        return int(exc.code), latency_ms, body
    except Exception as exc:
        latency_ms = (time.perf_counter() - start) * 1000.0
        return 0, latency_ms, str(exc)


def post_json(url: str, body: Mapping[str, Any], *, timeout_s: float) -> dict[str, Any]:
    raw = json.dumps(dict(body), sort_keys=True).encode("utf-8")
    req = urllib.request.Request(
        url=url,
        data=raw,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        payload = resp.read().decode("utf-8", errors="replace")
    return json.loads(payload) if payload else {}


def _raise_nofile_limit() -> int:
    try:
        import resource

        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        target = hard if hard != resource.RLIM_INFINITY else 1_048_576
        if soft < target:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
        return int(resource.getrlimit(resource.RLIMIT_NOFILE)[0])
    except Exception:
        return -1


async def _route_url_async(
    spec: Mapping[str, Any],
    request_id: str,
    root_arrival_ns: int,
    *,
    namespace: str,
    route_service_url: str,
    route_fallback_mode: str,
    plain_suffix: str,
    timeout_s: float,
    resolver: _Resolver,
) -> tuple[str, str, str]:
    if plain_suffix:
        return f"http://{spec['root_service']}{plain_suffix}.{namespace}.svc.cluster.local:8080{spec['root_path']}", "", ""
    body = {
        "destination_service": str(spec["root_service"]),
        "request_id": request_id,
        "parent_span_id": "",
        "caller_service": "",
        "root_endpoint": str(spec["root_path"]),
        "request_type": str(spec["request_type"]),
        "path_services": [],
        "root_arrival_ns": int(root_arrival_ns),
    }
    try:
        resp = await async_post_json(route_service_url, body, timeout_s=min(timeout_s, 10.0), resolver=resolver)
        host = str(resp.get("host", "")).strip()
        port = int(resp.get("port", 8080) or 8080)
        node = str(resp.get("node", "")).strip()
        token = str(resp.get("route_token", "")).strip()
        if host:
            return f"http://{host}.{namespace}.svc.cluster.local:{port}{spec['root_path']}", node, token
    except Exception:
        if route_fallback_mode not in {"legacy", "hint_only"}:
            raise
    fallback_replicas = list(spec.get("root_replicas", []))
    if len(fallback_replicas) == 1:
        replica = fallback_replicas[0]
        return f"http://{replica['host']}.{namespace}.svc.cluster.local:8080{spec['root_path']}", str(replica.get("node", "")), ""
    if route_fallback_mode == "legacy":
        if fallback_replicas:
            replica = fallback_replicas[deterministic_index(request_id, 0x44, len(fallback_replicas))]
            return f"http://{replica['host']}.{namespace}.svc.cluster.local:8080{spec['root_path']}", str(replica.get("node", "")), ""
        return str(spec["url"]), "", ""
    raise RuntimeError(f"route selection failed for {spec['root_service']} request_id={request_id}")


async def run_open_loop(
    schedule: list[ScheduledRequest],
    *,
    class_specs: Mapping[int, Mapping[str, Any]],
    args: argparse.Namespace,
    process_seed: str,
    oracle_request_type: bool,
    oracle_work: bool,
    plan_for: Any,
    request_slo_ms: Any,
    route_service_url: str,
    completion_url: str,
    route_fallback_mode: str,
    plain_suffix: str,
    lead_s: float = 0.25,
) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    nofile = _raise_nofile_limit()
    resolver = _Resolver()
    results: list[dict[str, Any]] = []
    tasks: set[asyncio.Task[None]] = set()
    background: set[asyncio.Task[Any]] = set()
    counters = {"started": 0, "finished": 0, "max_in_flight": 0}
    offsets = [e.offset_s for e in schedule]
    per_second: dict[int, dict[str, int]] = {}
    timeout_s = float(args.request_timeout_s)

    prepared: list[tuple[bytes | None, str, float, float]] = []
    for e in schedule:
        spec = class_specs[e.class_id]
        plan = plan_for(spec, e.request_id)
        ideal_ms = compute_request_ideal_latency_ms(spec["template"], request_id=e.request_id, process_seed=process_seed)
        prepared.append((json.dumps(plan).encode("utf-8") if plan is not None else None,
                         oracle_work_header(plan) if (oracle_work and plan) else "",
                         ideal_ms, float(request_slo_ms(spec, ideal_ms))))
    gc.collect()
    gc.freeze()
    gc.disable()
    start_at = getattr(args, "start_at_unix_s", None)
    late_start_s = 0.0
    now_loop, now_wall_ns = loop.time(), time.time_ns()
    if start_at:
        lead = float(start_at) - now_wall_ns / 1e9
        late_start_s = max(0.0, -lead)
        lead = max(lead, 0.05)
    else:
        lead = lead_s
    t0 = now_loop + lead
    wall0_ns = now_wall_ns + int(lead * 1e9)

    def note_in_flight() -> int:
        in_flight = counters["started"] - counters["finished"]
        counters["max_in_flight"] = max(counters["max_in_flight"], in_flight)
        return in_flight

    async def complete_route(token: str) -> None:
        with contextlib.suppress(Exception):
            await async_post_json(completion_url, {"route_token": token}, timeout_s=2.0, resolver=resolver)

    async def one(e: ScheduledRequest, pre: tuple[bytes | None, str, float, float]) -> None:
        body, oracle_header, ideal_ms, slo_ms = pre
        spec = class_specs[e.class_id]
        request_id = e.request_id
        intended = t0 + e.offset_s
        root_arrival_ns = wall0_ns + int(round(e.offset_s * 1e9))
        slo_for_request = slo_ms if args.slo_mode == "fixed_class" else None
        headers = build_headers(
            str(spec["request_type"]), int(spec["class_id"]), request_id=request_id,
            absolute_due_ms=None if args.omit_slo_header else ((root_arrival_ns / 1e6 + slo_for_request) if slo_for_request else None),
            oracle_request_type=oracle_request_type,
        )
        if oracle_header:
            headers["X-Slackscope-Oracle-Work"] = oracle_header
        record: dict[str, Any] = {
            "class_id": int(spec["class_id"]),
            "request_type": str(spec["request_type"]),
            "group": str(spec["group"]),
            "request_id": request_id,
            "stream": e.stream,
            "sent_offset_s": e.offset_s,
        }
        send_at = loop.time()
        record["actual_send_offset_s"] = send_at - t0
        record["send_lateness_ms"] = max(0.0, (send_at - intended) * 1000.0)
        counters["started"] += 1
        if note_in_flight() > int(args.max_in_flight):
            counters["finished"] += 1
            record.update(status=-1, latency_ms=0.0, service_latency_ms=0.0, route_ms=0.0, sent=False,
                          error="not sent: generator in-flight cap")
        else:
            record["sent"] = True
            route_ms = 0.0
            service_start = send_at
            status, text = 0, ""
            try:
                url, dest_node, route_token = await _route_url_async(
                    spec, request_id, root_arrival_ns, namespace=args.namespace, route_service_url=route_service_url,
                    route_fallback_mode=route_fallback_mode, plain_suffix=plain_suffix, timeout_s=timeout_s,
                    resolver=resolver)
                service_start = loop.time()
                route_ms = (service_start - send_at) * 1000.0
                headers["X-Slackscope-Destination-Service"] = str(spec["root_service"])
                if dest_node:
                    headers["X-Slackscope-Destination-Node"] = dest_node
                status, text = await async_send_request(url, headers, timeout_s=timeout_s, resolver=resolver, body=body)
                if route_token:
                    t = loop.create_task(complete_route(route_token))
                    background.add(t)
                    t.add_done_callback(background.discard)
            except asyncio.CancelledError:
                status, text = 0, "generator stopped waiting"
                raise
            except Exception as exc:
                status, text = 0, str(exc)
            finally:
                done = loop.time()
                counters["finished"] += 1
                record.update(status=status, latency_ms=(done - intended) * 1000.0,
                              service_latency_ms=(done - service_start) * 1000.0, route_ms=route_ms)
                record["error"] = "" if status == 200 else text
                record["shed"] = is_shed_response(status, text)
                record["ok"] = status == 200
                record["ideal_latency_ms"] = ideal_ms
                record["slo_ms"] = slo_ms
                results.append(record)
            return
        record.update(ok=False, shed=False, ideal_latency_ms=ideal_ms, slo_ms=slo_ms)
        results.append(record)

    dispatching = True

    async def sampler() -> None:
        ticks = 0
        while dispatching or tasks:
            rel = loop.time() - t0
            due = bisect.bisect_right(offsets, rel)
            backlog = max(0, due - counters["started"])
            in_flight = note_in_flight()
            slot = per_second.setdefault(int(math.floor(rel)), {"in_flight_max": 0, "backlog_max": 0})
            slot["in_flight_max"] = max(slot["in_flight_max"], in_flight)
            slot["backlog_max"] = max(slot["backlog_max"], backlog)
            ticks += 1
            if ticks % 20 == 0:
                gc.collect(1)
            await asyncio.sleep(0.05)

    sampler_task = loop.create_task(sampler())
    for e, pre in zip(schedule, prepared):
        delay = (t0 + e.offset_s) - loop.time()
        await asyncio.sleep(delay if delay > 0 else 0)
        task = loop.create_task(one(e, pre))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
    dispatching = False
    unfinished = 0
    if tasks:
        _, pending = await asyncio.wait(set(tasks), timeout=timeout_s + 15.0)
        unfinished = len(pending)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=5.0)
    if background:
        _, pending_bg = await asyncio.wait(set(background), timeout=3.0)
        for task in pending_bg:
            task.cancel()
    await sampler_task
    gc.unfreeze()
    gc.enable()
    max_backlog = max((s["backlog_max"] for s in per_second.values()), default=0)
    return {
        "results": results,
        "unfinished": unfinished,
        "max_in_flight": counters["max_in_flight"],
        "max_backlog": max_backlog,
        "dns_lookups": resolver.lookups,
        "nofile_limit": nofile,
        "start_wall_unix_s": wall0_ns / 1e9,
        "late_start_s": late_start_s,
        "samples": [{"t_s": t, **per_second[t]} for t in sorted(per_second)],
    }


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Open-loop load generator.")
    ap.add_argument("--namespace", default=os.environ.get("NAMESPACE", "experiment-application"))
    ap.add_argument("--workload-config", default=os.environ.get("WORKLOAD_CONFIG", "/config/workload-config.json"))
    ap.add_argument("--runtime-metadata", default=os.environ.get("RUNTIME_METADATA", "/config/runtime-metadata.json"))
    ap.add_argument("--placement-config", default=os.environ.get("PLACEMENT_CONFIG", "/config/placement.json"))
    ap.add_argument("--route-service-url", default=os.environ.get("ROUTE_SERVICE_URL", ""))
    ap.add_argument("--duration-s", type=float, default=float(os.environ.get("DURATION_S", "30")))
    ap.add_argument("--warmup-s", type=float, default=float(os.environ.get("WARMUP_S", "5")))
    ap.add_argument("--cooldown-s", type=float, default=float(os.environ.get("COOLDOWN_S", "5")))
    ap.add_argument("--rps-scale", type=float, default=float(os.environ.get("RPS_SCALE", "1.0")))
    ap.add_argument("--burst-k", type=float, default=(float(os.environ["BURST_K"]) if os.environ.get("BURST_K") else None))
    ap.add_argument("--load-segments", default=os.environ.get("LOAD_SEGMENTS", ""))
    ap.add_argument("--fixed-slo-json", default=os.environ.get("FIXED_SLO_JSON", ""))
    ap.add_argument("--omit-slo-header", action="store_true", default=os.environ.get("OMIT_SLO_HEADER", "") == "1")
    ap.add_argument("--threads", type=int, default=int(os.environ.get("LOADGEN_THREADS", "256")))
    ap.add_argument("--max-p99-lateness-ms", type=float, default=float(os.environ.get("LOADGEN_MAX_P99_LATENESS_MS", "50")))
    ap.add_argument("--max-lateness-ms", type=float, default=float(os.environ.get("LOADGEN_MAX_LATENESS_MS", "1000")))
    ap.add_argument("--max-in-flight", type=int, default=int(os.environ.get("LOADGEN_MAX_IN_FLIGHT", "16384")))
    ap.add_argument("--seed", type=int, default=int(os.environ.get("LOADGEN_SEED", "42")))
    ap.add_argument("--start-at-unix-s", type=float, default=None)
    ap.add_argument("--request-timeout-s", type=float, default=float(os.environ.get("REQUEST_TIMEOUT_S", "60")))
    ap.add_argument("--route-fallback-mode", default=os.environ.get("ROUTE_FALLBACK_MODE", "hint_only"))
    ap.add_argument("--slo-multiplier", type=float, default=(float(os.environ["SLO_MULTIPLIER"]) if os.environ.get("SLO_MULTIPLIER") else None))
    ap.add_argument(
        "--slo-mode",
        choices=("per_request_oracle", "fixed_class"),
        default=os.environ.get("SLO_MODE", "fixed_class"),
    )
    ap.add_argument("--single-class", type=int, default=(int(os.environ["SINGLE_CLASS"]) if os.environ.get("SINGLE_CLASS") else None))
    ap.add_argument("--single-request-id", default=os.environ.get("SINGLE_REQUEST_ID", ""))
    ap.add_argument(
        "--include-results",
        action="store_true",
        default=str(os.environ.get("INCLUDE_RESULTS", "")).strip().lower() in {"1", "true", "yes", "on"},
    )
    ap.add_argument("--output", default=os.environ.get("LOADGEN_OUTPUT", ""))
    return ap.parse_args()


def main() -> None:
    args = parse_args()
    workload_config = load_json(args.workload_config)
    runtime_metadata = load_json(args.runtime_metadata)
    placement_config = load_json(args.placement_config)

    process_seed = str(workload_config.get("process_seed", "slackscope-eval"))
    route_service_url = str(args.route_service_url or f"http://route-service.{args.namespace}.svc.cluster.local:8080/route")
    route_fallback_mode = str(args.route_fallback_mode or "hint_only").strip().lower() or "hint_only"
    classes = {
        int(entry["class_id"]): dict(entry)
        for entry in workload_config.get("classes", [])
    }
    templates = {
        int(template_key): dict(template_value)
        for template_key, template_value in dict(workload_config.get("templates", {})).items()
    }
    groups = {
        str(name): [int(v) for v in values]
        for name, values in dict(workload_config.get("groups", {})).items()
    }
    if "all" not in groups:
        groups["all"] = sorted(classes)
    arrivals_by_class = {
        int(class_id): dict(spec)
        for class_id, spec in dict(runtime_metadata.get("arrivals_by_class", {})).items()
    }
    _slo_src = dict(workload_config.get("fixed_slo_ms_by_class")
                    or runtime_metadata.get("fixed_slo_ms_by_class", {}))
    if args.fixed_slo_json:
        _slo_src = json.loads(args.fixed_slo_json)
    fixed_slo_ms_by_class = {int(class_id): float(value) for class_id, value in _slo_src.items()}
    service_plan = {
        str(service): list(replicas)
        for service, replicas in dict(placement_config.get("service_plan", {})).items()
    }

    if args.slo_multiplier is None:
        args.slo_multiplier = float(
            runtime_metadata.get(
                "default_slo_multiplier",
                workload_config.get("default_slo_multiplier", 1.5),
            )
        )
    if args.slo_multiplier <= 0:
        raise SystemExit("--slo-multiplier must be > 0")
    if args.rps_scale <= 0:
        raise SystemExit("--rps-scale must be > 0")
    if args.duration_s <= 0 or args.warmup_s < 0 or args.cooldown_s < 0:
        raise SystemExit("invalid duration/warmup/cooldown")

    class_specs: dict[int, dict[str, Any]] = {}
    for class_id, class_entry in classes.items():
        template = templates[class_id]
        root_service = str(class_entry["root_service"])
        root_path = str(class_entry["root_path"])
        base_url = f"http://{root_service}.{args.namespace}.svc.cluster.local:8080{root_path}"
        arrival = arrivals_by_class.get(class_id, {})
        class_specs[class_id] = {
            "class_id": class_id,
            "request_type": str(class_entry["request_type"]),
            "group": str(class_entry["group"]),
            "root_service": root_service,
            "root_path": root_path,
            "url": base_url,
            "root_replicas": list(service_plan.get(root_service, [])),
            "rps": float(arrival.get("rps", 0.0)),
            "burst_k": float(arrival.get("k", 1.0)),
            "template": template,
            "fixed_slo_ms": fixed_slo_ms_by_class.get(class_id),
        }

    if args.slo_mode == "fixed_class":
        missing_slos = sorted(
            class_id
            for class_id, spec in class_specs.items()
            if float(spec["rps"]) > 0 and spec["fixed_slo_ms"] is None
        )
        if missing_slos:
            raise SystemExit(f"fixed_slo_ms_by_class missing active classes: {missing_slos}")

    oracle_request_type = str(os.environ.get("LOADGEN_ORACLE_REQUEST_TYPE", "")).strip().lower() in {"1", "true", "yes", "on"}

    oracle_work = str(os.environ.get("LOADGEN_ORACLE_WORK", "")).strip().lower() in {"1", "true", "yes", "on"}

    def plan_for(spec: Mapping[str, Any], request_id: str) -> dict[str, Any] | None:
        skeleton = (spec.get("template") or {}).get("plan")
        if not skeleton:
            return None
        dists = {str(sp["span_id"]): sp["distribution"] for sp in spec["template"].get("spans", [])}
        plan = build_work_plan(skeleton, request_id=request_id, process_seed=process_seed,
                               distribution_by_span=dists)
        if plain_suffix:
            def rename(node: dict[str, Any]) -> None:
                node["service"] = str(node["service"]) + plain_suffix
                for child in [*(node.get("parallel") or []), *(node.get("sequential") or [])]:
                    rename(child)
            rename(plan)
        return plan

    def request_slo_ms(spec: Mapping[str, Any], ideal_ms: float) -> float:
        if args.slo_mode == "fixed_class":
            return float(spec["fixed_slo_ms"])
        return ideal_ms * float(args.slo_multiplier)

    completion_url = (
        route_service_url[:-len("/route")]
        if route_service_url.endswith("/route")
        else route_service_url
    ) + "/complete-route"

    plain_suffix = os.environ.get("LOADGEN_PLAIN_SUFFIX", "")

    def route_url(spec: Mapping[str, Any], request_id: str, root_arrival_ns: int) -> tuple[str, str, str]:
        if plain_suffix:
            return f"http://{spec['root_service']}{plain_suffix}.{args.namespace}.svc.cluster.local:8080{spec['root_path']}", "", ""
        body = {
            "destination_service": str(spec["root_service"]),
            "request_id": request_id,
            "parent_span_id": "",
            "caller_service": "",
            "root_endpoint": str(spec["root_path"]),
            "request_type": str(spec["request_type"]),
            "path_services": [],
            "root_arrival_ns": int(root_arrival_ns),
        }
        try:
            resp = post_json(route_service_url, body, timeout_s=min(args.request_timeout_s, 10.0))
            host = str(resp.get("host", "")).strip()
            port = int(resp.get("port", 8080) or 8080)
            node = str(resp.get("node", "")).strip()
            token = str(resp.get("route_token", "")).strip()
            if host:
                return f"http://{host}.{args.namespace}.svc.cluster.local:{port}{spec['root_path']}", node, token
        except Exception:
            if route_fallback_mode not in {"legacy", "hint_only"}:
                raise
        fallback_replicas = list(spec.get("root_replicas", []))
        if len(fallback_replicas) == 1:
            replica = fallback_replicas[0]
            host = str(replica["host"])
            node = str(replica.get("node", ""))
            return f"http://{host}.{args.namespace}.svc.cluster.local:8080{spec['root_path']}", node, ""
        if route_fallback_mode == "legacy":
            if fallback_replicas:
                idx = deterministic_index(request_id, 0x44, len(fallback_replicas))
                replica = fallback_replicas[idx]
                host = str(replica["host"])
                node = str(replica.get("node", ""))
                return f"http://{host}.{args.namespace}.svc.cluster.local:8080{spec['root_path']}", node, ""
            return str(spec["url"]), "", ""
        raise RuntimeError(f"route selection failed for {spec['root_service']} request_id={request_id}")

    if args.single_class is not None:
        spec = class_specs[int(args.single_class)]
        request_id = args.single_request_id or f"probe-{hashlib.sha256(str(time.time_ns()).encode()).hexdigest()[:16]}"
        root_arrival_ns = time.time_ns()
        url, dest_node, route_token = route_url(spec, request_id, root_arrival_ns)
        slo_for_request = request_slo_ms(spec, 0.0) if args.slo_mode == "fixed_class" else None
        headers = build_headers(
            spec["request_type"], spec["class_id"], request_id=request_id,
            absolute_due_ms=None if args.omit_slo_header else ((root_arrival_ns / 1e6 + slo_for_request) if slo_for_request else None),
            oracle_request_type=oracle_request_type,
        )
        headers["X-Slackscope-Destination-Service"] = str(spec["root_service"])
        if dest_node:
            headers["X-Slackscope-Destination-Node"] = dest_node
        plan = plan_for(spec, request_id)
        if oracle_work and plan:
            headers["X-Slackscope-Oracle-Work"] = oracle_work_header(plan)
        status, latency_ms, body = send_request(url, headers, timeout_s=args.request_timeout_s, plan=plan)
        if route_token:
            try:
                post_json(completion_url, {"route_token": route_token}, timeout_s=2.0)
            except Exception:
                pass
        ideal_ms = compute_request_ideal_latency_ms(spec["template"], request_id=request_id, process_seed=process_seed)
        out = {
            "class_id": spec["class_id"],
            "request_type": spec["request_type"],
            "group": spec["group"],
            "request_id": request_id,
            "status": status,
            "latency_ms": latency_ms,
            "ideal_latency_ms": ideal_ms,
            "slo_ms": request_slo_ms(spec, ideal_ms),
            "ok": status == 200,
            "body": body,
        }
        rendered = json.dumps(out, indent=2, sort_keys=True)
        print(rendered)
        if args.output:
            with open(args.output, "w", encoding="utf-8") as fp:
                fp.write(rendered)
        return

    stop_at = float(args.duration_s)
    measured_end = float(args.duration_s) - float(args.cooldown_s)
    if measured_end <= float(args.warmup_s):
        raise SystemExit("measured window is empty")

    share, shares = (int(x) for x in (os.environ.get("LOADGEN_SHARE") or "0/1").split("/"))
    if not 0 <= share < shares:
        raise SystemExit(f"bad LOADGEN_SHARE {share}/{shares}")

    schedule = build_schedule(
        class_specs, seed=int(args.seed), rps_scale=float(args.rps_scale), stop_s=stop_at, burst_k=args.burst_k,
        segments=json.loads(args.load_segments) if args.load_segments else [], share=share, shares=shares,
    )
    run = asyncio.run(run_open_loop(
        schedule,
        class_specs=class_specs,
        args=args,
        process_seed=process_seed,
        oracle_request_type=oracle_request_type,
        oracle_work=oracle_work,
        plan_for=plan_for,
        request_slo_ms=request_slo_ms,
        route_service_url=route_service_url,
        completion_url=completion_url,
        route_fallback_mode=route_fallback_mode,
        plain_suffix=plain_suffix,
    ))
    results = run["results"]

    measured = [r for r in results if float(args.warmup_s) <= float(r["sent_offset_s"]) <= measured_end]
    fail_latency_ms = float(args.request_timeout_s) * 1000.0
    lateness = [float(r["send_lateness_ms"]) for r in measured if r.get("sent")]
    lateness_all = [float(r["send_lateness_ms"]) for r in results if r.get("sent")]
    invalid: list[str] = []
    p99_late = percentile(lateness, 0.99)
    max_late = max(lateness) if lateness else 0.0
    if p99_late > float(args.max_p99_lateness_ms):
        invalid.append(f"send lateness p99 {p99_late:.1f} ms > bound {args.max_p99_lateness_ms:g} ms")
    if max_late > float(args.max_lateness_ms):
        invalid.append(f"send lateness max {max_late:.1f} ms > bound {args.max_lateness_ms:g} ms")
    not_sent = sum(1 for r in results if not r.get("sent"))
    if not_sent:
        invalid.append(f"{not_sent} request(s) not sent (in-flight cap {args.max_in_flight})")
    if run["unfinished"]:
        invalid.append(f"{run['unfinished']} request(s) still open when the generator stopped waiting")
    if run["late_start_s"] > 1.0:
        invalid.append(f"started {run['late_start_s']:.1f} s after the agreed start time")
    if len(results) != len(schedule):
        invalid.append(f"{len(schedule) - len(results)} scheduled request(s) without a record")
    loadgen_block = {
        "version": LOADGEN_VERSION,
        "open_loop": True,
        "client": "asyncio, one connection per request (Connection: close), cached DNS",
        "latency_from": "intended send time",
        "fail_latency_ms": fail_latency_ms,
        "scheduled_requests": len(schedule),
        "schedule_digest": schedule_digest(schedule),
        "bounds": {"max_p99_lateness_ms": float(args.max_p99_lateness_ms), "max_lateness_ms": float(args.max_lateness_ms),
                   "max_in_flight": int(args.max_in_flight)},
        "send_lateness_ms": {
            "measured": {"p50": percentile(lateness, 0.50), "p99": p99_late, "p999": percentile(lateness, 0.999), "max": max_late},
            "all": {"p50": percentile(lateness_all, 0.50), "p99": percentile(lateness_all, 0.99),
                    "max": max(lateness_all) if lateness_all else 0.0},
        },
        "max_in_flight_seen": run["max_in_flight"],
        "max_backlog_seen": run["max_backlog"],
        "not_sent": not_sent,
        "unfinished": run["unfinished"],
        "dns_lookups": run["dns_lookups"],
        "nofile_limit": run["nofile_limit"],
        "start_wall_unix_s": run["start_wall_unix_s"],
        "late_start_s": run["late_start_s"],
        "samples": run["samples"],
    }
    summary: dict[str, Any] = {
        "config": {
            "namespace": args.namespace,
            "workload_config": args.workload_config,
            "runtime_metadata": args.runtime_metadata,
            "duration_s": args.duration_s,
            "warmup_s": args.warmup_s,
            "cooldown_s": args.cooldown_s,
            "rps_scale": args.rps_scale,
            "burst_k": args.burst_k,
            "load_segments": json.loads(args.load_segments) if args.load_segments else [],
            "threads": "ignored (asynchronous generator)",
            "seed": args.seed,
            "share": f"{share}/{shares}",
            "request_timeout_s": args.request_timeout_s,
            "slo_multiplier": args.slo_multiplier,
            "slo_mode": args.slo_mode,
            "fixed_slo_ms_by_class": {
                str(class_id): spec["fixed_slo_ms"]
                for class_id, spec in sorted(class_specs.items())
                if spec["fixed_slo_ms"] is not None
            },
        },
        "loadgen": loadgen_block,
        "valid": not invalid,
        "invalid_reasons": invalid,
        "submitted_requests": sum(1 for r in results if r.get("sent")),
        "completed_requests": len(results),
        "measured_requests": len(measured),
        "generated_at_unix_s": time.time(),
        "groups": {},
        "classes": {},
        **failure_summary(measured),
        "shed_requests": sum(1 for r in measured if r.get("shed")),
        "timeseries": per_second_series([r for r in results if r.get("sent")], fail_latency_ms=fail_latency_ms),
    }
    if invalid:
        print("LOADGEN PHASE INVALID (not open-loop within its bounds): " + "; ".join(invalid), file=sys.stderr, flush=True)

    window_s = max(0.0, float(measured_end) - float(args.warmup_s))

    def group_summary(items: list[dict[str, Any]]) -> dict[str, Any]:
        return summarize_requests(items, window_s, fail_latency_ms=fail_latency_ms)

    for group_name, class_ids in sorted(groups.items()):
        group_items = [r for r in measured if int(r["class_id"]) in set(class_ids)]
        summary["groups"][group_name] = group_summary(group_items)

    for class_id in sorted(class_specs):
        class_items = [r for r in measured if int(r["class_id"]) == class_id]
        entry = group_summary(class_items)
        entry["request_type"] = class_specs[class_id]["request_type"]
        entry["group"] = class_specs[class_id]["group"]
        summary["classes"][str(class_id)] = entry

    if args.include_results:
        summary["requests"] = sorted(
            measured,
            key=lambda r: (int(r["class_id"]), float(r["sent_offset_s"]), str(r["request_id"])),
        )

    rendered = json.dumps(summary, indent=2, sort_keys=True)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as fp:
            fp.write(rendered)
        print(json.dumps({"output": args.output, "bytes": len(rendered)}), flush=True)
    else:
        print(rendered, flush=True)


if __name__ == "__main__":
    main()
