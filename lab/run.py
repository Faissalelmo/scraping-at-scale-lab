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
import subprocess
import sys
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
    return subprocess.Popen([PY, "-m", *args], stdout=log, stderr=subprocess.STDOUT, env={**os.environ, **(env or {})})


def kill_tree(p):
    """The venv's python.exe is a launcher that starts the real Python as a child: kill the whole tree."""
    subprocess.run(["taskkill", "/F", "/T", "/PID", str(p.pid)], capture_output=True)
    p.kill()


def kill_leftovers():
    """Processes of an earlier run that did not stop would keep the ports and serve an old world."""
    ps = ("Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'lab\.(web|collect)\.' } | "
          "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }")
    subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True)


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
    killed = fixed = False
    while time.time() < end:
        time.sleep(15)
        el = time.time() - t0
        if a.kill_worker_at and not killed and el >= a.kill_worker_at:
            kill_tree(procs["worker1"])
            killed = True
            print(f"[{el:5.0f}s] worker1 KILLED (no warning, no commit)", flush=True)
        if a.fix_layout_at and not fixed and el >= a.fix_layout_at:
            fixed = True
            print(f"[{el:5.0f}s] deploying the shop v2 parser: restarting workers, replaying dead letters", flush=True)
            env = {"LAB_EXTRA_LAYOUTS": "shop:v2"}
            for w in range(1, a.workers + 1):
                kill_tree(procs[f"worker{w}"])
            for w in range(1, a.workers + 1):
                procs[f"worker{w}"] = start(["lab.collect.worker", str(w)], f"worker{w}b", env)
            subprocess.run([PY, "-m", "lab.collect.replay", "--source", "shop"], check=False)
        stored = metric_sum(9300, "lab_items_stored_total")
        pages = sum(metric_sum(9200 + w, "lab_pages_total") for w in range(1, a.workers + 1))
        dlq = sum(metric_sum(9200 + w, "lab_dead_letter_total") for w in range(1, a.workers + 1))
        shots = metric_sum(9310, "lab_screenshots_total")
        print(f"[{el:5.0f}s] stored {stored:>11,.0f} items | {stored / max(el, 1):>8,.0f} items/s | pages {pages:>8,.0f} "
              f"| dead letters {dlq:>4,.0f} | screenshots {shots:>6,.0f}", flush=True)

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
    compare.show(res)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(res, indent=2))
    print("saved", a.out)


if __name__ == "__main__":
    main()
