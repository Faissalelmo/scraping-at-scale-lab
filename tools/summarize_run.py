"""Numbers for the README from a finished run: python tools/summarize_run.py results/tmp/scenarios5.json"""
import json
import sys
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path

r = json.load(open(sys.argv[1]))
t0, end = r["t0"], r["t0"] + r["seconds"] + 20


def prom(q):
    u = urllib.parse.urlencode({"query": q, "time": end})
    res = json.loads(urllib.request.urlopen("http://127.0.0.1:9090/api/v1/query?" + u).read())["data"]["result"]
    return {json.dumps(x["metric"]): round(float(x["value"][1])) for x in res}


win = f"{int(r['seconds']) + 30}s"
print("totals", r["totals"])
print("events", r["events"])
for e in r.get("alert_timeline") or []:
    print("alert", e)
for q in [f"sum(increase(lab_items_duplicate_total[{win}]))", f"sum(increase(lab_logins_total[{win}]))",
          f"sum(increase(lab_session_expired_total[{win}]))", f"sum by (result) (increase(lab_screenshots_total[{win}]))",
          f"sum(increase(lab_kafka_write_errors_total[{win}]))", f"sum by (reason) (increase(lab_dead_letter_total[{win}]))",
          f"sum(increase(lab_repair_tasks_total[{win}]))", f"sum(increase(lab_pages_total[{win}]))"]:
    print(q, prom(q))
idx = Path("data/screens/index.jsonl")
if idx.exists():
    rows = [json.loads(x) for x in idx.read_text().splitlines()]
    ids = Counter(x["id"] for x in rows)
    span = max(x["at"] for x in rows) - min(x["at"] for x in rows)
    print(f"screenshots: {len(rows)} captures, {len(ids)} articles, {sum(1 for v in ids.values() if v > 1)} twice, "
          f"{len(rows) / span:.2f}/s over {span:.0f}s, median {sorted(x['bytes'] for x in rows)[len(rows)//2]} bytes")
