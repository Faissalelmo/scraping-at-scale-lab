"""Start the simulated web: one process per source, so one busy source never slows another.

    python -m lab.web.run                          # all sources, start time = now
    python -m lab.web.run --layout-change shop=600 # the shop redesigns its pages 600 s after the start

Writes run/sim.json (start time and planned events), which only the evaluator reads.
"""
import argparse
import json
import subprocess
import sys
import time

from lab import config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sources", default=",".join(config.SOURCES))
    ap.add_argument("--layout-change", action="append", default=[], help="source=seconds after start")
    args = ap.parse_args()
    plan = {"layout_change_at": {k: float(v) for k, v in (x.split("=") for x in args.layout_change)}}
    config.RUN_DIR.mkdir(parents=True, exist_ok=True)
    state = {"t0": time.time(), "plan": plan, "scale": config.SCALE, "seed": config.SEED}
    (config.RUN_DIR / "sim.json").write_text(json.dumps(state, indent=2))
    procs = [subprocess.Popen([sys.executable, "-m", "lab.web.serve", s]) for s in args.sources.split(",")]
    print(f"simulated web started: {args.sources} (t0={state['t0']:.0f}, plan={plan})", flush=True)
    try:
        for p in procs:
            p.wait()
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()


if __name__ == "__main__":
    main()
