"""Replay the frozen real events into Kafka topic glamira.events.raw.

  new_ts = run_start_k + floor((orig_ts - orig_min) / speedup); each record is sent when the wall
  clock reaches its send time, so the Kafka CreateTime ~= the event time (except injected late ones).

Examples (from 99-project):
  .venv\\Scripts\\python.exe scripts\\g2\\replay.py --dry-run --count 10000 --rate 500 --invalid-pct 1 --dup-pct 2
  .venv\\Scripts\\python.exe scripts\\g2\\replay.py --count 10000 --rate 500 --seed 7 --invalid-pct 1 --dup-pct 2 \\
        --late-within-pct 1 --late-beyond-pct 0.5

Writes runs/<run_id>/run_summary.json. Never prints raw values (they contain real IPs).
"""
import argparse
import json
import math
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from replay_plan import VN_TZ, Params, load_source, plan, summarize

PROJECT = Path(__file__).resolve().parents[2]


def mask_ip(v):
    parts = str(v).split(".")
    return ".".join(parts[:2] + ["x", "x"]) if len(parts) == 4 else "<masked>"


def printable(r):
    """A record for the console: IP masked, invalid values not shown (they may hold a real IP)."""
    if r["kind"].startswith("invalid"):
        return {"kind": r["kind"], "send_at": r["send_at"], "value_bytes": len(r["value"])}
    d = json.loads(r["value"])
    if "ip" in d:
        d["ip"] = mask_ip(d["ip"])
    return {"kind": r["kind"], "send_at": r["send_at"], "key": r["key"].decode(), "value": d}


def parse_args():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = a.add_mutually_exclusive_group()
    g.add_argument("--speedup", type=float, help="time compression factor (1 = real pace, ~5.8 ev/s)")
    g.add_argument("--rate", type=float, help="target AVERAGE events/s; sets speedup = rate / base rate")
    a.add_argument("--count", type=int, default=0, help="base events to send (0 = full file); loops added as needed")
    a.add_argument("--loops", type=int, default=0, help="number of passes (default: from --count, else 1)")
    a.add_argument("--seed", type=int, default=42)
    a.add_argument("--run-start", type=int, default=0, help="unix seconds (default: now + 5 s)")
    a.add_argument("--invalid-pct", type=float, default=0.0)
    a.add_argument("--dup-pct", type=float, default=0.0)
    a.add_argument("--late-within-pct", type=float, default=0.0)
    a.add_argument("--late-beyond-pct", type=float, default=0.0)
    a.add_argument("--allow-midnight", action="store_true", help="allow a run that crosses 00:00 Asia/Ho_Chi_Minh")
    a.add_argument("--dry-run", action="store_true", help="plan only: print stats + 5 sample records, no Kafka")
    a.add_argument("--samples", type=int, default=5)
    a.add_argument("--experiment", help="registered experiment (reset_experiment.py --new) to record this run's id "
                                        "in; must be the latest experiment and have no run yet")
    return a.parse_args()


def _db():
    sys.path.insert(0, str(PROJECT / "scripts" / "g3"))
    from db import connect
    return connect()


def check_experiment(name):
    conn = _db()
    with conn.cursor() as cur:
        cur.execute("SELECT name, run_id FROM experiment ORDER BY started_at DESC LIMIT 1")
        latest = cur.fetchone()
    conn.close()
    if not latest or latest[0] != name:
        sys.exit(f"REFUSED: experiment {name!r} is not the latest registered experiment ({latest})")
    if latest[1]:
        sys.exit(f"REFUSED: experiment {name!r} already holds run {latest[1]}; reset with --new first")


def record_experiment_run(name, run_id):
    conn = _db()
    with conn, conn.cursor() as cur:
        cur.execute("UPDATE experiment SET run_id = %s WHERE name = %s AND run_id IS NULL", (run_id, name))
        print(f"experiment {name}: run_id={run_id} recorded ({cur.rowcount} row)")
    conn.close()


def main():
    args = parse_args()
    events, sha = load_source()
    span = events[-1]["time_stamp"] - events[0]["time_stamp"] + 1
    base_rate = len(events) / span
    speedup = args.speedup or (args.rate / base_rate if args.rate else 1.0)
    loops = args.loops or (math.ceil(args.count / len(events)) if args.count else 1)
    p = Params(run_start=args.run_start or int(time.time()) + 5, speedup=speedup, count=args.count, loops=loops,
               seed=args.seed, invalid_pct=args.invalid_pct, dup_pct=args.dup_pct,
               late_within_pct=args.late_within_pct, late_beyond_pct=args.late_beyond_pct)

    s = summarize(events, p)
    s.update({"source_sha256": sha, "base_rate_ev_s": round(base_rate, 3), "avg_rate_ev_s": round(base_rate * speedup, 1)})
    print(json.dumps({k: s[k] for k in ("records", "by_kind", "views_by_kind", "first_send_local", "last_send_local",
                                        "duration_s", "local_dates", "crosses_local_midnight", "plan_sha256",
                                        "avg_rate_ev_s")}, indent=1))
    print(f"params: speedup={speedup:.3f} loops={loops} count={args.count} seed={args.seed}")
    if s["crosses_local_midnight"] and not args.allow_midnight:
        sys.exit("REFUSED: run crosses 00:00 Asia/Ho_Chi_Minh, so 'today' reports would split. "
                 "Choose another --run-start or pass --allow-midnight.")

    if args.experiment and not args.dry_run:
        check_experiment(args.experiment)

    if args.dry_run:
        for i, r in enumerate(plan(events, p)):
            if i >= args.samples:
                break
            print(json.dumps(printable(r), ensure_ascii=False))
        return

    from confluent_kafka import Consumer, Producer, TopicPartition
    from kafka_config import CLIENT, PARTITIONS, PRODUCER, TOPIC

    probe = Consumer({**CLIENT, "group.id": "g2-offset-probe", "enable.auto.commit": False})

    def end_offsets():
        return {pt: probe.get_watermark_offsets(TopicPartition(TOPIC, pt), timeout=15)[1] for pt in range(PARTITIONS)}

    if TOPIC not in probe.list_topics(timeout=15).topics:
        sys.exit(f"topic {TOPIC} does not exist: run scripts/g2/create_topic.py first")
    before = end_offsets()

    acked, failed, per_part = Counter(), Counter(), Counter()

    def on_delivery(err, msg):
        if err is None:
            acked[msg.kind] += 1
            per_part[msg.partition()] += 1
        else:
            failed[str(err.code())] += 1

    prod = Producer(PRODUCER)
    run_id = datetime.fromtimestamp(p.run_start, VN_TZ).strftime("%Y%m%dT%H%M%S") + f"_s{p.seed}"
    out_dir = PROJECT / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    sent_at = {}            # wall send time of trigger records (only those that late_beyond records wait for)
    triggers = set()
    late_log, sent, last_log = [], Counter(), time.time()
    for r in plan(events, p):
        if r["kind"] == "late_beyond":
            triggers.add(r["trigger_id"])
    wall_start = time.time()   # actual send window (E2 producer ceiling = acked / (wall_end - wall_start))
    for r in plan(events, p):
        wait = r["send_at"] - time.time()
        if r["kind"] == "late_beyond":   # wall-clock rule: >= trigger_wait_s after the trigger was ACTUALLY sent
            wait = max(wait, sent_at[r["trigger_id"]] + p.trigger_wait_s - time.time())
        if wait > 0:
            prod.poll(0)
            time.sleep(wait)
        while True:
            try:
                prod.produce(TOPIC, key=r["key"], value=r["value"],
                             on_delivery=lambda err, msg, kind=r["kind"]: on_delivery(err, _Tagged(msg, kind)))
                break
            except BufferError:
                prod.poll(0.1)
        now = time.time()
        sent[r["kind"]] += 1
        if r["kind"] == "base" and r["id"] in triggers:
            sent_at.setdefault(r["id"], now)
        if r["kind"] == "late_beyond":
            late_log.append({"id": r["id"], "event_ts": r["event_ts"], "planned_send_at": r["send_at"],
                             "sent_wall": round(now, 3), "trigger_id": r["trigger_id"], "trigger_event_ts": r["trigger_ts"],
                             "trigger_sent_wall": round(sent_at[r["trigger_id"]], 3),
                             "event_ts_gap_s": r["trigger_ts"] - r["event_ts"],
                             "wall_wait_after_trigger_s": round(now - sent_at[r["trigger_id"]], 3)})
        prod.poll(0)
        if now - last_log >= 10:
            print(f"  sent={sum(sent.values())} acked={sum(acked.values())} failed={sum(failed.values())}", flush=True)
            last_log = now
    remaining = prod.flush(120)
    wall_end = time.time()     # after flush: every record acked or failed
    after = end_offsets()
    probe.close()

    summary = {
        "run_id": run_id, **s,
        "kafka": {"topic": TOPIC, "end_offsets_before": before, "end_offsets_after": after,
                  "delta_end_offsets": sum(after[k] - before[k] for k in after), "producer": {
                      k: v for k, v in PRODUCER.items() if k not in ("sasl.password",)}},
        "wall_start": round(wall_start, 3), "wall_end": round(wall_end, 3),
        "acked_per_s": round(sum(acked.values()) / max(1e-9, wall_end - wall_start), 1),
        "generated": sum(sent.values()), "sent_by_kind": dict(sent),
        "acked": sum(acked.values()), "acked_by_kind": dict(acked), "acked_by_partition": dict(sorted(per_part.items())),
        "failed": sum(failed.values()), "failed_by_error": dict(failed), "unflushed": remaining,
        "late_beyond_log": late_log,
    }
    (out_dir / "run_summary.json").write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("run_id", "generated", "sent_by_kind", "acked", "acked_by_partition",
                                               "failed", "unflushed")}, indent=1))
    print("delta_end_offsets:", summary["kafka"]["delta_end_offsets"], "->", (out_dir / "run_summary.json").relative_to(PROJECT))
    if args.experiment:
        record_experiment_run(args.experiment, run_id)
    sys.exit(0 if summary["failed"] == 0 and remaining == 0 and summary["acked"] == summary["generated"] else 1)


class _Tagged:
    """Delivery-report message + the record kind, so acks can be counted per kind."""
    def __init__(self, msg, kind):
        self._m, self.kind = msg, kind

    def partition(self):
        return self._m.partition()


if __name__ == "__main__":
    main()
