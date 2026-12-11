"""Writes monitoring/grafana/dashboards/lab.json (python tools/make_dashboard.py)."""
import json
from pathlib import Path

panels, y = [], 0


def add(title, exprs, kind="timeseries", w=12, h=8, unit=None, desc="", legend="{{source}}"):
    global y
    x = 0 if not panels or panels[-1]["gridPos"]["x"] + panels[-1]["gridPos"]["w"] + w > 24 else \
        panels[-1]["gridPos"]["x"] + panels[-1]["gridPos"]["w"]
    if x == 0 and panels:
        y = panels[-1]["gridPos"]["y"] + panels[-1]["gridPos"]["h"]
    p = {"id": len(panels) + 1, "type": kind, "title": title, "description": desc,
         "datasource": {"type": "prometheus", "uid": "prom"}, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": legend} for i, e in enumerate(exprs)],
         "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": []}, "options": {}}
    if kind == "stat":  # one neutral color: a count is not good or bad by itself
        p["fieldConfig"]["defaults"]["color"] = {"mode": "fixed", "fixedColor": "#8ab8ff"}
        p["fieldConfig"]["defaults"]["thresholds"] = {"mode": "absolute", "steps": [{"color": "#8ab8ff", "value": None}]}
        p["options"] = {"colorMode": "value", "graphMode": "area", "reduceOptions": {"calcs": ["lastNotNull"]}}
    if kind == "alertlist":
        p.pop("targets"); p.pop("datasource")
        p["options"] = {"stateFilter": {"firing": True, "pending": True}, "maxItems": 20,
                        "alertInstanceLabelFilter": "", "datasource": "Prometheus", "viewMode": "list"}
    panels.append(p)


add("Items stored / s", ["sum(rate(lab_items_stored_total[1m]))"], "stat", 6, 4, "short", legend="all")
add("Items in store", ["sum(lab_items_in_store)"], "stat", 6, 4, "short", legend="all")
add("Request success rate", ['sum(rate(lab_requests_total{outcome="ok"}[2m])) / sum(rate(lab_requests_total[2m]))'],
    "stat", 6, 4, "percentunit", legend="all")
add("Dead letters (last 15 min)", ["sum(increase(lab_dead_letter_total[15m]))"], "stat", 6, 4, "short", legend="all")
add("Alerts", [], "alertlist", 24, 6)
add("New items stored / s, by source", ["sum by (source) (rate(lab_items_stored_total[1m]))"], unit="short")
add("Requests / s, by outcome", ["sum by (outcome) (rate(lab_requests_total[1m]))"], unit="reqps", legend="{{outcome}}")
add("Pace chosen vs ceiling learned (jobs)", ['max(lab_pace_rps{source="jobs"})', 'max(lab_pace_ceiling_rps{source="jobs"}) < 100'],
    unit="reqps", desc="jobs blocks above 25 req/s. After a block, a ceiling is learned and the pace stays under it.",
    legend="")
panels[-1]["targets"][0]["legendFormat"], panels[-1]["targets"][1]["legendFormat"] = "pace", "ceiling learned"
add("Freshness p95 (publication to storage)",
    ["histogram_quantile(0.95, sum by (source, le) (rate(lab_freshness_seconds_bucket[5m])))"], unit="s")
add("Tasks waiting (queue lag)", ["lab_queue_lag"], unit="short")
add("Dead letters / min, by reason", ["sum by (source, reason) (rate(lab_dead_letter_total[1m])) * 60"],
    legend="{{source}} {{reason}}")
add("Missing ids found by the completeness check (source idle)", ["lab_gaps"], unit="short")
add("Duplicates ignored / s", ["sum by (source) (rate(lab_items_duplicate_total[1m]))"], unit="short")
add("Response time p95", ["histogram_quantile(0.95, sum by (source, le) (rate(lab_request_seconds_bucket[2m])))"], unit="s")
add("Screenshots / min, by result", ["sum by (result) (rate(lab_screenshots_total[1m])) * 60"], legend="{{result}}")

dash = {"uid": "scraping-lab", "title": "Scraping at scale lab", "time": {"from": "now-30m", "to": "now"},
        "refresh": "10s", "schemaVersion": 41, "panels": panels, "tags": ["lab"]}
Path("monitoring/grafana/dashboards/lab.json").write_text(json.dumps(dash, indent=1))
print(len(panels), "panels")
