"""Fails (exit 1) when a run's result breaks the lab's promises. Used by CI.

    python -m lab.eval.check results/tmp/run.json [--min-complete 99.9]
"""
import argparse
import json
import sys

ap = argparse.ArgumentParser()
ap.add_argument("result")
ap.add_argument("--min-complete", type=float, default=99.9)
a = ap.parse_args()
r = json.load(open(a.result))
problems = []
for s, v in r["sources"].items():
    if v["wrong"]:
        problems.append(f"{s}: {v['wrong']} stored items differ from the truth")
    if v["unknown"]:
        problems.append(f"{s}: {v['unknown']} stored items do not exist on the site (junk)")
    if v["completeness_pct"] < a.min_complete:
        problems.append(f"{s}: {v['completeness_pct']}% complete, under {a.min_complete}%")
print("\n".join(problems) or f"ok: {r['totals']['stored']:,} items, all correct, every source >= {a.min_complete}%")
sys.exit(1 if problems else 0)
