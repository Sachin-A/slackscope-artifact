import json, os, runpy, sys

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir))
SYSTEM = os.path.abspath(os.environ.get("SLACKSCOPE_SYSTEM") or os.path.join(REPO, "slackscope"))
if not os.path.isfile(os.path.join(SYSTEM, "exps", "__init__.py")):
    sys.exit(f"fetch failed: {os.path.join(SYSTEM, 'exps', '__init__.py')}")
subset, out = map(os.path.abspath, sys.argv[1:3])
meta = json.load(open(os.path.join(subset, "index.json")))
index = {}
for cg, v in meta["call_graphs"].items():
    sel = [(os.path.join(subset, rel), earliest) for rel, earliest in v["selected"]]
    index[cg] = [("", 0)] * (int(v["count"]) - len(sel)) + sel

sys.path.insert(0, SYSTEM)
os.environ.setdefault("SLACKSCOPE_SIBLING_ORDER", "group")
import exps.trace_apps.alibaba_app as A
A._load_sorted_index = lambda _path: index
sys.argv = ["evaluate_latest_runtime_inference.py", "--families", "alibaba_traces", "--out_dir", out]
runpy.run_path(os.path.join(SYSTEM, "exps", "evaluate_latest_runtime_inference.py"), run_name="__main__")
