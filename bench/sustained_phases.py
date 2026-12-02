"""Sustained-run phases (G9): do batches stay under the trigger once the 10-minute watermark state is full?

Splits the real batches of one experiment's progress log into
  filling : first 600 s after the first batch with data (dedup state still growing toward rate x 600 s)
  full    : after 600 s (dedup state at its steady size)
and reports per query: batches, batch duration p50 / p95 / max, batches over the trigger, and the dedup state size.
Writes bench/results/S_phases_<experiment>.json.

Usage (from 99-project):  .venv\\Scripts\\python.exe bench\\sustained_phases.py --experiment g9_sust800 [--trigger-s 10]
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))
from spark_jobs.metrics import quantile, real_batches  # noqa: E402

WATERMARK_S = 600


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def phase_stats(batches, trigger_ms):
    d = sorted(p["dur_ms"] or 0 for p in batches)
    dedup = [o["state"] for p in batches for o in p["ops"] if o["op"] == "dedupeWithinWatermark" and o["state"] is not None]
    return {"batches": len(d), "dur_p50_ms": quantile(d, 0.5), "dur_p95_ms": quantile(d, 0.95),
            "dur_max_ms": d[-1] if d else None, "over_trigger": sum(1 for x in d if x > trigger_ms),
            "rows": sum(p["input"] for p in batches), "dedup_state_rows_max": max(dedup) if dedup else None}


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--experiment", required=True)
    a.add_argument("--trigger-s", type=int, default=10)
    args = a.parse_args()
    prog = PROJECT / "runs" / args.experiment / "spark_progress.jsonl"
    rb = real_batches(json.loads(x) for x in open(prog, encoding="utf-8"))
    t0 = min(ts(p["ts"]) for p in rb.values())
    out = {"experiment": args.experiment, "trigger_s": args.trigger_s, "watermark_s": WATERMARK_S,
           "first_data_batch_utc": datetime.fromtimestamp(t0, timezone.utc).isoformat(), "queries": {}}
    for q in sorted({k[0] for k in rb}):
        bs = [p for (qn, _), p in rb.items() if qn == q]
        out["queries"][q] = {"filling_0_600s": phase_stats([p for p in bs if ts(p["ts"]) - t0 < WATERMARK_S], args.trigger_s * 1000),
                             "full_after_600s": phase_stats([p for p in bs if ts(p["ts"]) - t0 >= WATERMARK_S], args.trigger_s * 1000)}
    # Dedup eviction: an id expires at event_time + 10 min and is evicted once the watermark (max event time - 10 min)
    # passes it, i.e. ~20 min of event time later. Steady state ~ rate x 1200 s, reached only in runs > 20 min.
    ded = sorted((p for (qn, _), p in rb.items() if qn == "agg_product"), key=lambda p: ts(p["ts"]))
    states = [o["state"] for p in ded for o in p["ops"] if o["op"] == "dedupeWithinWatermark"]
    rows = sum(p["input"] for p in ded)
    out["dedup_state"] = {"final_rows": states[-1] if states else None, "max_rows": max(states) if states else None,
                          "records_read": rows, "evicted_rows": rows - (states[-1] if states else 0),
                          "reached_steady_state": bool(states) and states[-1] < max(states),
                          "note": "steady state ~ rate x 1200 s (expiry event_time + 10 min, evicted when watermark = "
                                  "max event time - 10 min passes it); runs shorter than ~20 min never evict"}
    full = [v["full_after_600s"] for v in out["queries"].values() if v["full_after_600s"]["batches"]]
    out["full_phase_worst_p95_ms"] = max((v["dur_p95_ms"] or 0) for v in full) if full else None
    out["full_phase_over_trigger"] = sum(v["over_trigger"] for v in full)
    out["sustained_under_trigger"] = bool(full) and out["full_phase_worst_p95_ms"] < args.trigger_s * 1000
    path = PROJECT / "bench" / "results" / f"S_phases_{args.experiment}.json"
    path.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    for q, v in out["queries"].items():
        f, u = v["filling_0_600s"], v["full_after_600s"]
        print(f"{q:<18} filling: n={f['batches']:>3} p50={f['dur_p50_ms']} p95={f['dur_p95_ms']} max={f['dur_max_ms']} "
              f"over={f['over_trigger']} dedup_max={f['dedup_state_rows_max']} | full: n={u['batches']:>3} "
              f"p50={u['dur_p50_ms']} p95={u['dur_p95_ms']} max={u['dur_max_ms']} over={u['over_trigger']} "
              f"dedup_max={u['dedup_state_rows_max']}")
    print(f"dedup state (agg_product): {out['dedup_state']}")
    print(f"full phase: worst p95 {out['full_phase_worst_p95_ms']} ms, over trigger {out['full_phase_over_trigger']}, "
          f"sustained under trigger: {out['sustained_under_trigger']} -> {path.relative_to(PROJECT)}")


if __name__ == "__main__":
    main()
