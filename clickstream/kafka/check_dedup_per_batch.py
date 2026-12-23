"""Per-batch check of the dedup metric: for each aggregate batch (agg_product, from the Spark progress log), read
the batch's exact Kafka offset range, count valid records whose id was already seen (= duplicates the dedup operator
must drop) and compare with numDroppedDuplicateRows. Read-only; prints counts only.

Usage (from the repository root):  python -m clickstream.kafka.check_dedup_per_batch runs/<label>/spark_progress.jsonl
"""
import json
import sys

from confluent_kafka import Consumer, TopicPartition

from clickstream.kafka.config import CLIENT, TOPIC
from clickstream.rules import reason_for_raw


def load_batches(path):
    """agg_product batches with input; a re-executed batch keeps the record with the most input."""
    batches = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            p = json.loads(line)
            if p["query"] != "agg_product" or not p["input"]:
                continue
            k = p["batch"]
            if k not in batches or p["input"] >= batches[k]["input"]:
                batches[k] = p
    return batches


def read_range(consumer, start, end):
    """All records in one batch's offset range."""
    records = []
    for part, stop in end.items():
        first = start.get(part, stop)
        if stop <= first:
            continue
        consumer.assign([TopicPartition(TOPIC, int(part), first)])
        n = stop - first
        while n > 0:
            for m in consumer.consume(min(n, 500), timeout=10):
                if m.error():
                    continue
                records.append(m)
                n -= 1
    return records


def count_seen_again(records, seen):
    """Valid records whose id is already in `seen`; adds every valid id to `seen`."""
    repeated = 0
    for m in records:
        raw = m.value().decode("utf-8", "replace") if m.value() else None
        if reason_for_raw(raw, m.timestamp()[1] // 1000) is not None:
            continue
        event_id = json.loads(raw)["id"]
        repeated += event_id in seen
        seen.add(event_id)
    return repeated


def main():
    batches = load_batches(sys.argv[1])
    consumer = Consumer({**CLIENT, "group.id": "dedup-per-batch-check", "enable.auto.commit": False})
    seen = set()
    total_expected = total_metric = 0
    for b in sorted(batches):
        p = batches[b]
        records = read_range(consumer, (p["start"] or {}).get(TOPIC, {}), p["end"][TOPIC])
        expected = count_seen_again(records, seen)
        metric = sum((o["dups"] or 0) for o in p["ops"] if o["op"] == "dedupeWithinWatermark")
        total_expected += expected
        total_metric += metric
        print(f"batch {b:>2} rows {len(records):>4} (input {p['input']}) expected_dup_drops {expected:>3} "
              f"metric {metric:>3}" + ("   <-- differs" if expected != metric else ""))
    consumer.close()
    print("total expected", total_expected, "metric", total_metric)


if __name__ == "__main__":
    main()
