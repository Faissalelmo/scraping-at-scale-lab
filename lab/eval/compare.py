"""Compare what was stored with the truth of the simulated web, after a run (the sink must be stopped).

    python -m lab.eval.compare [--json results/run.json]

For each source:
- expected   items that existed GRACE seconds before the last write (newer ones may still be on their way)
- stored     items in the store, of which: correct (every field equal to the truth), wrong (a field differs), and
             unknown (an id the site never had: a challenge page or junk stored as data)
- missing    expected items not stored
- crawl_done when the last item that existed at the start was stored (seconds after the start)
"""
import argparse
import json
from pathlib import Path

import duckdb

from lab import config
from lab.web import catalog

GRACE = 60


def evaluate(db_path=None) -> dict:
    state = config.sim_state()
    t0 = state["t0"]
    con = duckdb.connect(str(db_path or config.DATA_DIR / "items.duckdb"), read_only=True)
    first, last = con.execute("SELECT min(stored_at), max(stored_at) FROM items").fetchone()
    out = {"t0": t0, "first_write": first, "last_write": last, "seconds": round(last - t0, 1), "sources": {}}
    for s in config.SOURCES:
        expected_n = catalog.count_at(s, last - GRACE, t0)
        start_n = config.items_at_start(s)
        rows = con.execute("SELECT id, data, stored_at FROM items WHERE source = ?", [s]).fetchall()
        correct = wrong = unknown = 0
        examples = []
        crawl_done = None
        stored_ids = set()
        total_now = catalog.count_at(s, last, t0)
        for i, data, stored_at in rows:
            stored_ids.add(i)
            if i >= total_now or i < 0:
                unknown += 1
                continue
            truth = catalog.item(s, i, t0)
            got = json.loads(data)
            diff = {k: (got.get(k), truth[k]) for k in got if k in truth and got[k] != truth[k]}
            if diff:
                wrong += 1
                if len(examples) < 3:
                    examples.append({"id": i, "diff": diff})
            else:
                correct += 1
            if i < start_n:
                crawl_done = max(crawl_done or 0, stored_at)
        missing = sum(1 for i in range(expected_n) if i not in stored_ids)
        out["sources"][s] = {
            "expected": expected_n, "stored": len(rows), "correct": correct, "wrong": wrong, "unknown": unknown,
            "missing": missing, "completeness_pct": round(100 * (expected_n - missing) / expected_n, 3),
            "start_items_all_stored": all(i in stored_ids for i in range(start_n)),
            "crawl_done_s": round(crawl_done - t0, 1) if crawl_done and all(i in stored_ids for i in range(start_n)) else None,
            "wrong_examples": examples,
        }
    stored = sum(v["stored"] for v in out["sources"].values())
    out["totals"] = {"stored": stored, "correct": sum(v["correct"] for v in out["sources"].values()),
                     "wrong": sum(v["wrong"] for v in out["sources"].values()),
                     "unknown": sum(v["unknown"] for v in out["sources"].values()),
                     "missing": sum(v["missing"] for v in out["sources"].values()),
                     "expected": sum(v["expected"] for v in out["sources"].values())}
    con.close()
    return out


def show(r: dict):
    print(f"run: {r['seconds']} s after the start")
    print(f"{'source':9} {'expected':>9} {'stored':>9} {'missing':>8} {'wrong':>6} {'unknown':>8} {'complete %':>10} {'crawl done':>10}")
    for s, v in r["sources"].items():
        done = f"{v['crawl_done_s']} s" if v["crawl_done_s"] is not None else "not yet"
        print(f"{s:9} {v['expected']:>9,} {v['stored']:>9,} {v['missing']:>8,} {v['wrong']:>6} {v['unknown']:>8} "
              f"{v['completeness_pct']:>10} {done:>10}")
        for ex in v["wrong_examples"]:
            print("    wrong:", ex)
    t = r["totals"]
    print(f"total: {t['stored']:,} stored, {t['correct']:,} correct, {t['wrong']} wrong, {t['unknown']} unknown, "
          f"{t['missing']:,} missing of {t['expected']:,} expected")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    a = ap.parse_args()
    res = evaluate()
    show(res)
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(res, indent=2))
