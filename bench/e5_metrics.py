"""E5 recovery metrics from the Spark progress log of one experiment (both driver lifetimes append to it).

  downtime   = first batch of the restarted driver (start) - last batch of the killed driver (end, committed)
  backlog    = Kafka records available but unread when the restarted driver began (sum of its catch-up batches)
  catch-up   = from the restarted driver's first batch until the first batch that is back to steady size:
               input <= min(1.2 x rate x trigger, 0.9 x maxOffsetsPerTrigger). Batches AT the cap are still catching up.
Writes bench/results/E5_recovery_<run_id>.json (with the reconcile result passed in).

Usage: python bench\\e5_metrics.py --progress runs\\g8_e5\\spark_progress.jsonl --run runs\\<id>\\run_summary.json \\
           --kill-at <iso> --reconcile docs\\progress\\G8_logs\\reconcile_e5.txt
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))
sys.path.insert(0, str(PROJECT / "bench"))
from spark_jobs.metrics import real_batches  # noqa: E402
from summarize import hardware  # noqa: E402


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--progress", required=True)
    a.add_argument("--run", required=True)
    a.add_argument("--kill-at", required=True)
    a.add_argument("--reconcile", required=True)
    a.add_argument("--trigger-s", type=int, default=10)
    args = a.parse_args()
    s = json.loads(Path(args.run).read_text(encoding="utf-8"))
    kill = datetime.fromisoformat(args.kill_at).astimezone(timezone.utc)
    q = sorted((p for (qn, _), p in real_batches(json.loads(x) for x in open(args.progress, encoding="utf-8")).items()
                if qn == "agg_product"), key=lambda p: ts(p["ts"]))
    before = [p for p in q if ts(p["ts"]) < kill]
    after = [p for p in q if ts(p["ts"]) >= kill]
    last_before = before[-1]
    last_end = ts(last_before["ts"]).timestamp() + (last_before["dur_ms"] or 0) / 1000
    first_after = after[0]
    rate = s["avg_rate_ev_s"]
    cap = int(rate * 30 / 3)   # maxOffsetsPerTrigger of the E5 pipeline
    # a catch-up batch is one that hit the cap; steady = clearly below the cap AND about one trigger of new data
    steady = min(1.2 * rate * args.trigger_s, 0.9 * cap)
    caught = next((p for p in after if p["input"] <= steady), None)
    catch_up = [p for p in after if ts(p["ts"]) < ts(caught["ts"])] if caught else after
    rec = Path(args.reconcile).read_text(encoding="utf-8").strip().splitlines()
    result = {
        "exp": "E5_recovery", "run_id": s["run_id"], "hardware": hardware(),
        "settings": {"master": "yarn client", "executors": 2, "executor_cores": 2, "executor_memory": "1g",
                     "trigger_s": args.trigger_s, "maxOffsetsPerTrigger": int(rate * 30 / 3), "checkpoints": "hdfs",
                     "anomalies": "invalid 1%, dup 2%, late-within 1%, late-beyond 0.5%", "rate_ev_s": rate},
        "kill_at_utc": kill.isoformat(),
        "last_batch_before_kill": {"batch": last_before["batch"], "ended_utc": datetime.fromtimestamp(last_end, timezone.utc).isoformat()},
        "first_batch_after_restart": {"batch": first_after["batch"], "started_utc": first_after["ts"], "input": first_after["input"]},
        "downtime_s": round(ts(first_after["ts"]).timestamp() - last_end, 1),
        "catch_up": {"batches": len(catch_up), "records": sum(p["input"] for p in catch_up),
                     "seconds": round(ts(caught["ts"]).timestamp() - ts(first_after["ts"]).timestamp(), 1) if caught else None,
                     "steady_threshold_rows": steady,
                     "first_steady_batch": caught["batch"] if caught else None},
        "batch_ids_continuous": [p["batch"] for p in q] == list(range(q[0]["batch"], q[-1]["batch"] + 1)),
        "reconcile_result": rec[-1],
    }
    out = PROJECT / "bench" / "results" / f"E5_recovery_{s['run_id']}.json"
    out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("kill_at_utc", "last_batch_before_kill", "first_batch_after_restart",
                                             "downtime_s", "catch_up", "batch_ids_continuous", "reconcile_result")}, indent=1))
    print("->", out.relative_to(PROJECT))


if __name__ == "__main__":
    main()
