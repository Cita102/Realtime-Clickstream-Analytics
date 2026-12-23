"""Verify a replay run against Kafka: acked == delta of end offsets (total and per partition), partition balance.

Usage (from the repository root):  python -m clickstream.kafka.verify_offsets runs/<run_id>/run_summary.json
Valid only while nothing else writes to the topic between the run and this check.
"""
import json
import sys

from confluent_kafka import Consumer, TopicPartition

from clickstream.kafka.config import CLIENT, PARTITIONS, TOPIC


def main():
    s = json.loads(open(sys.argv[1], encoding="utf-8").read())
    before = {int(k): v for k, v in s["kafka"]["end_offsets_before"].items()}
    acked_p = {int(k): v for k, v in s["acked_by_partition"].items()}
    c = Consumer({**CLIENT, "group.id": "replay-offset-probe", "enable.auto.commit": False})
    ok, total = True, 0
    print("partition  low   end_before  end_now  delta  acked  share")
    for pt in range(PARTITIONS):
        low, high = c.get_watermark_offsets(TopicPartition(TOPIC, pt), timeout=15)
        delta = high - before[pt]
        total += delta
        share = delta / max(1, s["acked"])
        same = delta == acked_p.get(pt, 0)
        balanced = abs(share - 1 / PARTITIONS) <= 0.10 / PARTITIONS   # within ±10% of 1/3
        ok &= same and balanced
        print(f"{pt:>9} {low:>5} {before[pt]:>11} {high:>8} {delta:>6} {acked_p.get(pt, 0):>6}  {share:.4f}"
              f"  {'OK' if same else 'DELTA!=ACKED'} {'balanced' if balanced else 'UNBALANCED'}")
    c.close()
    print(f"total: delta={total} acked={s['acked']} generated={s['generated']} failed={s['failed']}")
    ok &= total == s["acked"] == s["generated"] and s["failed"] == 0
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
