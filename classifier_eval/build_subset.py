import argparse
import copy
import csv
import glob
import io
import json
import os
import re
import sys
import tarfile

MISSING = ["(?)", "NAN", "nan", ""]
MAX_ROWS = 200
EXPECTED_HEADER = ["", "traceid", "timestamp", "rpcid", "um", "rpctype", "dm", "interface", "rt"]
SOURCE = "Alibaba cluster-trace-microservices-v2021, MSCallGraph"

_COMPONENT = re.compile(r"(\d+ | [a-z]+ | \.)", re.VERBOSE)


def version_key(rpcid):
    parts = [p for p in _COMPONENT.split(rpcid) if p and p != "."]
    return [int(p) if p.isdigit() else p for p in parts]


def missing_col(entry):
    return entry in MISSING


def missing_info(span):
    return any(missing_col(e) for e in span)


def parent_of(rpcid):
    return ".".join(rpcid.split(".")[:-1])


def check_copy_relaxed(span1, span2, col):
    indices = {4: [1, 3, 5, 6], 6: [1, 3, 4, 5], -1: [1, 3, 4, 5, 6]}[col]
    if [span1[x] for x in indices] == [span2[x] for x in indices]:
        a, b = int(span1[8]), int(span2[8])
        if (a > 0 and b < 0) or (a < 0 and b > 0):
            return True
    return False


def has_same_callee(trace, parent_rpc_id):
    return len({span[6] for span in trace if span[3] == parent_rpc_id}) == 1


def check_neighbours(trace, row, col, rpc_id_count):
    if col != 4 and col != 6:
        return False
    rpc_id = trace[row][3]
    parent_rpc_id = parent_of(rpc_id)
    for i, span in enumerate(trace):
        if col == 4:
            if span[3] == parent_rpc_id and not missing_col(span[col + 2]):
                if rpc_id_count.get(span[3], 0) == 1 or has_same_callee(trace, span[3]):
                    trace[row][col] = str(span[col + 2])
                    return True
            if parent_of(span[3]) == parent_rpc_id and not missing_col(span[col]):
                if rpc_id_count.get(span[3], 0) == 1 or has_same_callee(trace, span[3]):
                    trace[row][col] = str(span[col])
                    return True
        elif col == 6:
            if parent_of(span[3]) == rpc_id and not missing_col(span[col]):
                if rpc_id_count.get(span[3], 0) == 1 or has_same_callee(trace, span[3]):
                    trace[row][col] = str(span[col - 2])
                    return True
        if (i != row and span[3] == rpc_id and not missing_col(span[col])
                and rpc_id_count.get(span[3], 0) == 2 and check_copy_relaxed(trace[row], span, col)):
            trace[row][col] = str(span[col])
            return True
    return False


def fill_missing_in_span(trace, row, rpc_id_count):
    for col, entry in enumerate(trace[row]):
        if col == 7:
            continue
        if missing_col(entry) and not check_neighbours(trace, row, col, rpc_id_count):
            return False
    return True


def is_leaf(span, trace):
    return not any(span[3] == parent_of(other[3]) for other in trace)


def fill_missing_in_trace(trace):
    missing = 0
    rpc_id_count = {}
    len_root = len(trace[0][3].split("."))
    for span in trace:
        rpc_id_count[span[3]] = rpc_id_count.get(span[3], 0) + 1
    for i, span in enumerate(trace):
        sub0 = span[:7] + span[8:]
        if not missing_info(sub0):
            continue
        if fill_missing_in_span(trace, i, rpc_id_count):
            continue
        sub1 = sub0[:4] + sub0[5:]
        if len(span[3].split(".")) == len_root and not missing_info(sub1):
            if missing_col(trace[i][4]):
                trace[i][4] = "client"
            continue
        sub2 = sub0[:6] + sub0[7:]
        if is_leaf(span, trace) and not missing_info(sub2):
            if missing_col(trace[i][6]):
                trace[i][6] = "leaf"
            continue
        missing += 1
    return missing


def dedupe_spans(trace):
    by_id = {}
    for span in trace:
        by_id.setdefault(span[3], []).append(span)
    copies, distinct_a, distinct_b = set(), set(), set()
    for i in range(len(trace)):
        for j in range(i + 1, len(trace)):
            if trace[i][3] == trace[j][3]:
                n = len(by_id[trace[i][3]])
                if n == 2:
                    (copies if check_copy_relaxed(trace[i], trace[j], -1) else distinct_a).add(j)
                elif n > 2:
                    distinct_b.add(j)
    for k in sorted(copies, reverse=True):
        del trace[k]
    return len(distinct_a), len(distinct_b)


def check_orphans(trace):
    len_root = len(trace[0][3].split("."))
    ids = {span[3] for span in trace}
    return sum(1 for span in trace if len(span[3].split(".")) != len_root and parent_of(span[3]) not in ids)


def check_multi_root(trace):
    len_root = len(trace[0][3].split("."))
    return sum(1 for i, span in enumerate(trace) if i != 0 and len(span[3].split(".")) == len_root)


def build_call_graph(trace):
    graph = {"root": trace[0][3]}
    len_root = len(trace[0][3].split("."))
    for i, span in enumerate(trace):
        if i != 0 and len(span[3].split(".")) == len_root:
            return None
        if span[3] in graph:
            return None
        graph[span[3]] = []
        if i != 0:
            parent = parent_of(span[3])
            if parent not in graph:
                return None
            graph[parent].append(span[3])
    return graph


def to_jaeger(trace, graph):
    spans = []
    for span in trace:
        server = {
            "traceID": span[1],
            "startTime": int(span[2]) * 1000,
            "spanID": span[3],
            "caller": span[4],
            "requestType": span[5],
            "callee": span[6],
            "interface": span[7],
            "duration": abs(int(span[8]) * 1000),
            "tags": [{"key": "span.kind", "value": "server"}],
            "references": [],
        }
        if span[3] != graph["root"]:
            server["references"].append({"refType": "CHILD_OF", "traceID": span[1], "spanID": parent_of(span[3])})
        server["processID"] = span[6]
        spans.append(server)
        if span[3] != graph["root"]:
            client = copy.deepcopy(server)
            client["tags"][0]["value"] = "client"
            client["processID"] = span[4]
            spans.append(client)
    return {"data": [{"traceID": trace[0][1], "spans": spans}]}


def convert(rows):
    trace = [list(r) for r in rows]
    trace.sort(key=lambda r: version_key(r[3]))
    if len(trace) > MAX_ROWS:
        return None, "more than %d rows" % MAX_ROWS
    a = fill_missing_in_trace(trace)
    b1, b2 = dedupe_spans(trace)
    if a or b1 or b2 or check_orphans(trace) or check_multi_root(trace):
        return None, "missing fields, duplicates, orphans or several roots"
    graph = build_call_graph(trace)
    if graph is None:
        return None, "not a tree"
    return to_jaeger(trace, graph), ""


def earliest_root_start(doc):
    spans = doc["data"][0]["spans"]
    roots = [s["startTime"] for s in spans if not any(r["refType"] == "CHILD_OF" for r in s.get("references", []))]
    return min(roots) if roots else min(s["startTime"] for s in spans)


class _Raw(io.RawIOBase):

    def __init__(self, f):
        self.f = f

    def readable(self):
        return True

    def readinto(self, b):
        data = self.f.read(len(b))
        b[:len(data)] = data
        return len(data)


def csv_streams(directory):
    def index(path):
        m = re.search(r"MSCallGraph_(\d+)", os.path.basename(path))
        return int(m.group(1)) if m else -1
    paths = glob.glob(os.path.join(directory, "MSCallGraph_*.tar.gz")) + glob.glob(os.path.join(directory, "MSCallGraph_*.csv"))
    by_index = {}
    for p in paths:
        i = index(p)
        if i not in by_index or p.endswith(".csv"):
            by_index[i] = p
    for i in sorted(by_index):
        p = by_index[i]
        if p.endswith(".csv"):
            with open(p, newline="", encoding="utf-8") as f:
                yield p, f
            continue
        with tarfile.open(p, mode="r|gz") as tar:
            for member in tar:
                if member.isfile() and member.name.endswith(".csv"):
                    with io.TextIOWrapper(io.BufferedReader(_Raw(tar.extractfile(member)), 1 << 20), newline="", encoding="utf-8") as f:
                        yield "%s:%s" % (os.path.basename(p), member.name), f


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--tarballs", required=True, help="directory with MSCallGraph_<i>.tar.gz or .csv files")
    ap.add_argument("--out", required=True, help="output directory; alibaba_subset/ is created in it")
    args = ap.parse_args()

    manifest = json.load(open(args.manifest))
    wanted = {}
    for cg, entry in manifest["call_graphs"].items():
        for trace_id, earliest in entry["traces"]:
            wanted[trace_id] = (cg, earliest)
    rows = {t: [] for t in wanted}

    n_files = 0
    for name, stream in csv_streams(args.tarballs):
        n_files += 1
        print("reading %s" % name, flush=True)
        for k, row in enumerate(csv.reader(stream)):
            if k == 0 and len(row) > 1 and row[1] == "traceid":
                if row != EXPECTED_HEADER:
                    print("  note: header %s, expected %s; columns are read by position" % (row, EXPECTED_HEADER))
                continue
            if len(row) > 1 and row[1] in rows:
                rows[row[1]].append(row)
    if n_files == 0:
        sys.exit("no MSCallGraph_<i>.tar.gz or .csv files in %s" % args.tarballs)

    out = os.path.join(args.out, "alibaba_subset")
    problems = []
    index = {"source": SOURCE, "call_graphs": {}}
    for cg, entry in manifest["call_graphs"].items():
        os.makedirs(os.path.join(out, cg), exist_ok=True)
        selected = []
        for trace_id, earliest in entry["traces"]:
            rel = "%s/%s.json" % (cg, trace_id)
            selected.append([rel, earliest])
            if not rows[trace_id]:
                problems.append("%s: no rows found" % trace_id)
                continue
            doc, why = convert(rows[trace_id])
            if doc is None:
                problems.append("%s: %s" % (trace_id, why))
                continue
            if earliest_root_start(doc) != earliest:
                problems.append("%s: earliest start %s, manifest %s" % (trace_id, earliest_root_start(doc), earliest))
            with open(os.path.join(out, rel), "w", encoding="utf-8") as f:
                json.dump(doc, f, ensure_ascii=False, indent=4)
        index["call_graphs"][cg] = {"count": entry["count"], "selected": selected}
    with open(os.path.join(out, "index.json"), "w") as f:
        f.write(json.dumps(index, indent=0))

    n = len(wanted)
    print("%d of %d traces written to %s" % (n - len(problems), n, out))
    if problems:
        print("%d traces could not be rebuilt (first 10 below); if rows are missing, include more tarballs" % len(problems))
        for p in problems[:10]:
            print("  " + p)
        sys.exit(1)


if __name__ == "__main__":
    main()
