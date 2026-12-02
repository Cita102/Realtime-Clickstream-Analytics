"""Benchmark summariser (G8): one replay run -> bench/results/<exp>_<run_id>.json

For the batches that read the run's Kafka offset range (from run_summary.json; exact, no time guessing):
  * batch duration per query: p50 / p95 / max, batches over the trigger
  * consumer lag (Kafka source maxOffsetsBehindLatest per agg_product batch): first-third vs last-third mean, max
  * POOLED record-level e2e latency: every record's Kafka CreateTime is read back from
    Kafka and subtracted from its batch's sink_commit_at; p50 / p95 / p99 over ALL records of the run
    (nearest-index quantiles, spark_jobs/metrics.py). Not a median of per-batch quantiles.
Every result carries the hardware line and the settings it was measured with.

Usage (from 99-project):
  .venv\\Scripts\\python.exe bench\\summarize.py --exp E4_step --run runs\\<id>\\run_summary.json --trigger-s 10 \\
      --settings "{\\"master\\": \\"yarn\\", ...}"
"""
import argparse
import json
import platform
import statistics
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))
sys.path.insert(0, str(PROJECT / "scripts" / "g2"))
sys.path.insert(0, str(PROJECT / "scripts" / "g3"))
from confluent_kafka import Consumer, TopicPartition  # noqa: E402
from db import connect  # noqa: E402
from kafka_config import CLIENT, TOPIC  # noqa: E402
from spark_jobs.metrics import quantile  # noqa: E402

RESULTS = PROJECT / "bench" / "results"


def hardware():
    def ps(cmd):
        r = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True)
        return r.stdout.strip()
    docker = subprocess.run(["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} B"],
                            capture_output=True, text=True).stdout.strip()
    return {"host_cpu": ps("(Get-CimInstance Win32_Processor | Select-Object -First 1).Name"),
            "host_logical_cpus": ps("(Get-CimInstance Win32_ComputerSystem).NumberOfLogicalProcessors"),
            "host_ram_gb": ps("[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)"),
            "docker_vm": docker, "os": platform.platform(),
            "versions": "Spark 3.5.7 (Scala 2.12, Java 17), Python 3.10.13 (Spark), Kafka cp-kafka 7.6.1 x3, "
                        "PostgreSQL 16.3, Hadoop 3.3.6 (1 NodeManager, 1 DataNode)"}


def overlaps(batch_start, batch_end, run_before, run_after):
    """Does the batch's offset range intersect the run's offset range on any partition?"""
    for p, e in batch_end.items():
        s = batch_start.get(p, e)
        lo, hi = run_before.get(p), run_after.get(p)
        if lo is None:
            continue
        if s < hi and e > lo:
            return True
    return False


def kafka_create_times_ms(consumer, start, end, run_before, run_after):
    """CreateTime of every record in the batch range, clipped to the run's range."""
    out = []
    for p, e in end.items():
        s = max(start.get(p, e), run_before[p])
        e = min(e, run_after[p])
        if e <= s:
            continue
        consumer.assign([TopicPartition(TOPIC, int(p), s)])
        n = e - s
        while n > 0:
            for m in consumer.consume(min(n, 1000), timeout=10):
                if m.error():
                    continue
                if m.offset() >= e:
                    n = 0
                    break
                out.append(m.timestamp()[1])
                n -= 1
    return out


def stats(vals):
    v = sorted(vals)
    return {"n": len(v), "p50": quantile(v, 0.5), "p95": quantile(v, 0.95), "p99": quantile(v, 0.99),
            "max": v[-1] if v else None}


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--exp", required=True)
    a.add_argument("--run", required=True)
    a.add_argument("--trigger-s", type=int, required=True)
    a.add_argument("--settings", default="{}")
    a.add_argument("--label", default="")
    # parse_known_args: Windows PowerShell 5.1 can split a JSON --settings string into several argv tokens;
    # the summary must still be written (the next reset_experiment truncates the metrics it needs)
    args, unknown = a.parse_known_args()
    if args.settings.startswith("@"):
        args.settings = Path(args.settings[1:]).read_text(encoding="utf-8")
    try:
        json.loads(args.settings)
    except ValueError:
        args.settings = json.dumps({"note": "settings argument mangled by PowerShell 5.1 quoting; see bench/fresh_run.ps1",
                                    "raw": " ".join([args.settings, *unknown])})
    s = json.loads(Path(args.run).read_text(encoding="utf-8"))
    before = {k: int(v) for k, v in s["kafka"]["end_offsets_before"].items()}
    after = {k: int(v) for k, v in s["kafka"]["end_offsets_after"].items()}

    conn = connect()
    with conn.cursor() as cur:
        cur.execute("""SELECT query_name, batch_id, input_rows, batch_duration_ms, start_offsets, end_offsets,
                              offsets_behind_max, sink_commit_at, committed_at
                       FROM pipeline_batch_metrics ORDER BY committed_at""")
        rows = cur.fetchall()
        cur.execute("SELECT name FROM experiment WHERE run_id = %s", (s["run_id"],))
        hit = cur.fetchone()
    conn.close()
    experiment = hit[0] if hit else None

    per_query, lag, lat_batches = {}, [], []
    for q, b, n, dur, so, eo, behind, commit, committed in rows:
        if not eo:
            continue
        st = json.loads(so)[TOPIC] if so else {}
        en = json.loads(eo)[TOPIC]
        st = {k: int(v) for k, v in st.items()}
        en = {k: int(v) for k, v in en.items()}
        if not overlaps(st, en, before, after):
            continue
        per_query.setdefault(q, []).append(dur)
        if q == "agg_product":
            lag.append((committed, behind or 0))
            lat_batches.append((commit, st, en))

    c = Consumer({**CLIENT, "group.id": "g8-bench-summary", "enable.auto.commit": False})
    latencies = []
    for commit, st, en in lat_batches:
        if commit is None:
            continue
        for ts in kafka_create_times_ms(c, st, en, before, after):
            latencies.append(commit.timestamp() * 1000.0 - ts)
    c.close()

    third = max(1, len(lag) // 3)
    first = [x for _, x in lag[:third]]
    last = [x for _, x in lag[-third:]]
    trigger_ms = args.trigger_s * 1000
    wall = (s.get("wall_end") or 0) - (s.get("wall_start") or 0)
    result = {
        "exp": args.exp, "label": args.label, "run_id": s["run_id"], "experiment": experiment,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "hardware": hardware(), "settings": {**json.loads(args.settings), "trigger_s": args.trigger_s},
        "input": {"records": s["acked"], "target_rate_ev_s": s["avg_rate_ev_s"],
                  "achieved_rate_ev_s": round(s["acked"] / wall, 1) if wall > 0 else None, "send_wall_s": round(wall, 1)},
        "batch_duration_ms": {q: {**stats(v), "over_trigger": sum(1 for d in v if d and d > trigger_ms)}
                              for q, v in sorted(per_query.items())},
        "lag_offsets_behind": {"batches": len(lag), "first_third_mean": round(statistics.mean(first), 1) if first else None,
                               "last_third_mean": round(statistics.mean(last), 1) if last else None,
                               "max": max((x for _, x in lag), default=None),
                               "final": lag[-1][1] if lag else None},
        "e2e_latency_ms_pooled": {k: (round(v) if isinstance(v, float) else v)
                                  for k, v in stats(latencies).items()},
        "method": "pooled record-level latency = sink_commit_at(agg_product batch) - Kafka CreateTime(record); "
                  "nearest-index quantiles; host/VM clock skew 0..+180 ms (G6) not subtracted",
    }
    ap = result["batch_duration_ms"].get("agg_product", {})
    worst_p95 = max((v["p95"] or 0) for v in result["batch_duration_ms"].values()) if per_query else None
    lag_grows = (result["lag_offsets_behind"]["last_third_mean"] or 0) > max(
        1.5 * (result["lag_offsets_behind"]["first_third_mean"] or 0), s["avg_rate_ev_s"] * args.trigger_s)
    result["verdict"] = {"worst_query_batch_p95_ms": worst_p95, "p95_below_trigger": worst_p95 is not None and worst_p95 < trigger_ms,
                         "lag_grows": lag_grows,
                         "sustainable": worst_p95 is not None and worst_p95 < trigger_ms and not lag_grows,
                         "rule": "sustainable = p95 batch duration of every query < trigger AND lag does not grow "
                                 "(last-third mean > max(1.5 x first-third mean, one trigger of input))"}
    # every record of the run must be in a committed batch, otherwise the run had not drained when summarised
    result["latency_records_complete"] = result["e2e_latency_ms_pooled"]["n"] == s["acked"]
    if not result["latency_records_complete"]:
        print(f"WARNING: pooled latency covers {result['e2e_latency_ms_pooled']['n']} of {s['acked']} records: "
              "the pipeline has not finished this run's batches yet; re-run after it drains")
    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / f"{args.exp}_{s['run_id']}.json"
    out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("exp", "label", "input", "lag_offsets_behind", "e2e_latency_ms_pooled",
                                             "verdict")}, indent=None))
    print("agg_product batch ms:", ap, "->", out.relative_to(PROJECT))


if __name__ == "__main__":
    main()
