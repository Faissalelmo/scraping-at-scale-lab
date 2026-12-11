"""When each alert started and stopped firing during a run, from Prometheus' ALERTS series.

    python -m lab.eval.alert_timeline results/tmp/scenarios.json     # adds "alert_timeline" to the file

Only episodes that start after the run's start count (an alert still firing from an earlier run is not a detection).
"""
import json
import sys
import urllib.parse
import urllib.request


def timeline(t0: float, t1: float, step: int = 2) -> list[dict]:
    q = urllib.parse.urlencode({"query": 'ALERTS{alertstate="firing"}', "start": t0 - 60, "end": t1, "step": step})
    data = json.loads(urllib.request.urlopen(f"http://127.0.0.1:9090/api/v1/query_range?{q}", timeout=10).read())
    out = []
    for series in data["data"]["result"]:
        lab = series["metric"]
        who = lab.get("source") or lab.get("instance", "")
        times = [float(ts) for ts, _ in series["values"]]
        start = prev = times[0]
        for t in times[1:] + [None]:
            if t is None or t - prev > step * 1.5:
                if t0 + 10 < start <= t1 - 30:  # began during this run (not the shutdown at the end)
                    out.append({"alert": lab["alertname"], "on": who, "fired_s": round(start - t0, 1),
                                "cleared_s": round(prev - t0, 1) if prev < t1 - step * 2 else None})
                if t is not None:
                    start = t
            if t is not None:
                prev = t
    return sorted(out, key=lambda x: x["fired_s"])


if __name__ == "__main__":
    path = sys.argv[1]
    r = json.load(open(path))
    t0 = r["t0"]
    tl = timeline(t0, r["last_write"] + 30)
    r["alert_timeline"] = tl
    json.dump(r, open(path, "w"), indent=2)
    for e in tl:
        print(f"{e['fired_s']:>7}s  {e['alert']:<18} {e['on']:<32} cleared {e['cleared_s']}")
