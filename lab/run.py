"""Run the whole lab: simulated web, sink, workers, browser worker, scheduler; then stop and evaluate.

    python -m lab.run --minutes 15 --workers 3
    python -m lab.run --minutes 10 --layout-change shop=240     # the shop redesigns its pages after 4 minutes
    python -m lab.run --minutes 10 --kill-worker-at 120         # kill worker 1 after 2 minutes (crash test)
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

from lab import config

PY = sys.executable


def metric_sum(port: int, name: str) -> float:
    try:
        text = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2).read().decode()
    except OSError:
        return 0.0
    return sum(float(v) for v in re.findall(rf"^{name}(?:{{[^}}]*}})? ([0-9.e+]+)$", text, re.M))


def start(args, name, env=None):
    log = open(config.RUN_DIR / f"{name}.log", "w")
    return subprocess.Popen([PY, "-m", *args], stdout=log, stderr=subprocess.STDOUT, env={**os.environ, **(env or {})},
                            start_new_session=os.name != "nt")


def kill_tree(p):
    """Kill a process and its children (on Windows the venv's python.exe is a launcher with the real Python as a
    child; on Linux each process gets its own process group)."""
    if os.name == "nt":
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(p.pid)], capture_output=True)
    else:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    p.kill()


def kill_leftovers():
    """Processes of an earlier run that did not stop would keep the ports and serve an old world."""
    if os.name == "nt":
        ps = (r"Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'lab\.(web|collect)\.' } | "
              "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }")
        subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True)
    else:
        subprocess.run(["pkill", "-9", "-f", r"lab\.(web|collect)\."], capture_output=True)


def firing_alerts() -> list[str]:
    """Alerts Prometheus has firing now (empty if Prometheus is not running)."""
    try:
        data = json.loads(urllib.request.urlopen("http://127.0.0.1:9090/api/v1/alerts", timeout=2).read())
    except OSError:
        return []
    return [f"{x['labels']['alertname']} {x['labels'].get('source', x['labels'].get('instance', ''))}".strip()
            for x in data["data"]["alerts"] if x["state"] == "firing"]


def fix_layout(procs, workers):
    """Deploy the v2 parser: restart the workers with it, then send the dead-letter pages back to the queue."""
    for w in range(1, workers + 1):
        kill_tree(procs[f"worker{w}"])
    for w in range(1, workers + 1):
        procs[f"worker{w}"] = start(["lab.collect.worker", str(w)], f"worker{w}b", {"LAB_EXTRA_LAYOUTS": "shop:v2"})
    subprocess.run([PY, "-m", "lab.collect.replay", "--source", "shop"], check=False)


def wait_port(port, seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/__stats", timeout=1)
            return
        except OSError:
            time.sleep(0.3)
    raise SystemExit(f"port {port} did not answer")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--layout-change", action="append", default=[])
    ap.add_argument("--kill-worker-at", type=float, help="seconds after the start: kill worker 1 without warning")
    ap.add_argument("--fix-layout-at", type=float, help="seconds after the start: restart the workers with the shop v2 "
                                                        "parser and replay the dead-letter topic")
    ap.add_argument("--down", action="append", default=[], help="source=seconds@at: the source answers 503 for a while")
    ap.add_argument("--kafka-down", help="seconds@at: the Kafka broker is stopped for that long")
    ap.add_argument("--out", default="results/tmp/run.json")
    a = ap.parse_args()

    # fresh start
    config.RUN_DIR.mkdir(parents=True, exist_ok=True)
    (config.RUN_DIR / "stop").unlink(missing_ok=True)
    kill_leftovers()
    shutil.rmtree(config.DATA_DIR, ignore_errors=True)
    config.DATA_DIR.mkdir(parents=True)
    subprocess.run([PY, "-m", "lab.collect.topics", "--reset"], check=True)

    sim_args = ["lab.web.run"] + [x for lc in a.layout_change for x in ("--layout-change", lc)]
    procs = {"web": start(sim_args, "web")}
    time.sleep(1.5)
    for s in config.SOURCES:
        wait_port(config.SOURCES[s]["port"])
    t0 = config.sim_state()["t0"]
    procs["sink"] = start(["lab.collect.sink"], "sink")
    for w in range(1, a.workers + 1):
        procs[f"worker{w}"] = start(["lab.collect.worker", str(w)], f"worker{w}")
    if not a.no_browser:
        procs["browser"] = start(["lab.collect.browser"], "browser")
    time.sleep(3)
    procs["scheduler"] = start(["lab.collect.scheduler"], "scheduler")
    print(f"started {', '.join(procs)}; running {a.minutes} min", flush=True)

    end = t0 + a.minutes * 60
    events = {}   # what was done to the system, seconds after the start
    alerts_now = set(firing_alerts())  # already firing before this run: not news
    for lc in a.layout_change:
        events[f"layout change {lc.split('=')[0]}"] = float(lc.split("=")[1])
    todo = []
    if a.kill_worker_at:
        todo.append((a.kill_worker_at, "worker1 killed", lambda: kill_tree(procs["worker1"])))
    if a.fix_layout_at:
        todo.append((a.fix_layout_at, "shop v2 parser deployed + replay", lambda: fix_layout(procs, a.workers)))
    for d in a.down:  # source=seconds@at
        src, rest = d.split("=")
        secs, at = rest.split("@")
        todo.append((float(at), f"{src} down {secs}s", lambda src=src, secs=secs: urllib.request.urlopen(
            urllib.request.Request(f"{config.url(src)}/__down?seconds={secs}", method="POST"), timeout=5)))
    if a.kafka_down:  # seconds@at: stop the broker, start it again after that many seconds
        secs, at = (float(x) for x in a.kafka_down.split("@"))
        todo.append((at, f"Kafka broker stopped for {secs:.0f}s", lambda: (
            subprocess.run(["docker", "stop", "-t", "0", "scraping-lab-redpanda-1"], capture_output=True),
            threading.Timer(secs, lambda: subprocess.run(["docker", "start", "scraping-lab-redpanda-1"],
                                                         capture_output=True)).start())))
    last_print = 0.0
    while time.time() < end:
        time.sleep(2)
        el = time.time() - t0
        for item in [x for x in todo if el >= x[0]]:
            todo.remove(item)
            print(f"[{el:5.0f}s] EVENT: {item[1]}", flush=True)
            events[item[1]] = round(el, 1)
            item[2]()
        for al in firing_alerts():
            if al not in alerts_now:
                print(f"[{time.time() - t0:5.0f}s] ALERT firing: {al}", flush=True)
        alerts_now = set(firing_alerts())
        if el - last_print >= 15:
            last_print = el
            stored = metric_sum(9300, "lab_items_stored_total")
            pages = sum(metric_sum(9200 + w, "lab_pages_total") for w in range(1, a.workers + 1))
            dlq = sum(metric_sum(9200 + w, "lab_dead_letter_total") for w in range(1, a.workers + 1))
            shots = metric_sum(9310, "lab_screenshots_total")
            print(f"[{el:5.0f}s] stored {stored:>11,.0f} items | {stored / max(el, 1):>8,.0f} items/s | pages "
                  f"{pages:>8,.0f} | dead letters {dlq:>4,.0f} | screenshots {shots:>6,.0f}", flush=True)

    (config.RUN_DIR / "stop").write_text("stop")
    for name in ["scheduler", "browser"] + [f"worker{w}" for w in range(1, a.workers + 1)] + ["sink"]:
        p = procs.get(name)
        if p is None:
            continue
        if name != "scheduler":
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                pass
        kill_tree(p)
    kill_tree(procs["web"])
    kill_leftovers()
    (config.RUN_DIR / "stop").unlink(missing_ok=True)

    from lab.eval import compare
    res = compare.evaluate()
    res["events"] = events
    try:
        from lab.eval.alert_timeline import timeline
        res["alert_timeline"] = timeline(t0, end + 30)
    except OSError:
        res["alert_timeline"] = None  # Prometheus not running
    for e in res["alert_timeline"] or []:
        print(f"alert {e['alert']:<18} {e['on']:<28} fired {e['fired_s']:>6}s  cleared {e['cleared_s']}")
    compare.show(res)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(res, indent=2))
    print("saved", a.out)


if __name__ == "__main__":
    main()
