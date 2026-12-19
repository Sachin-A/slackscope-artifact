import json, sys
try:
    d = json.load(open(sys.argv[1] + "/final_summary.json"))["results"]
    print("  ".join(f"{k}={100*v['groups']['all']['miss_rate']:.1f}%(shed {100*v['groups']['all']['shed_count']/v['groups']['all']['count']:.1f})" for k, v in d.items()) or "no results")
except Exception as e: print("no summary:", e)
