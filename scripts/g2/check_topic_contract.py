"""Read the whole topic back and check the value contract. Prints counts only (values hold real IPs).

Checks: every parseable value has only course fields; `email` is always ""; time_stamp is an int;
key == device_id. Unparseable values are counted (expected = injected INVALID_JSON).
Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g2\\check_topic_contract.py
"""
import json
import sys
import uuid
from collections import Counter
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

from kafka_config import CLIENT, PARTITIONS, TOPIC

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g1"))
from rules import COURSE_FIELDS  # noqa: E402


def main():
    c = Consumer({**CLIENT, "group.id": f"g2-contract-{uuid.uuid4()}", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    ends = {p: c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=15)[1] for p in range(PARTITIONS)}
    c.assign([TopicPartition(TOPIC, p, OFFSET_BEGINNING) for p in range(PARTITIONS)])
    done, stats, field_sets = set(), Counter(), Counter()
    while len(done) < PARTITIONS:
        m = c.poll(5)
        if m is None:
            break
        if m.error():
            continue
        stats["messages"] += 1
        try:
            d = json.loads(m.value())
        except ValueError:
            stats["unparseable"] += 1
        else:
            field_sets[len(d)] += 1
            stats["extra_fields"] += bool(set(d) - set(COURSE_FIELDS))
            stats["email_not_empty"] += d.get("email", "") != ""
            stats["email_missing"] += "email" not in d
            stats["time_stamp_not_int"] += not isinstance(d.get("time_stamp"), int)
            stats["key_ne_device_id"] += (m.key() or b"").decode() != (d.get("device_id") or "")
            stats["missing_id"] += "id" not in d
        if m.offset() + 1 >= ends[m.partition()]:
            done.add(m.partition())
    c.close()
    print("end offsets:", ends, "sum:", sum(ends.values()))
    print("stats:", dict(stats))
    print("number of fields per parseable message:", dict(sorted(field_sets.items())))
    ok = (stats["messages"] == sum(ends.values()) and stats["extra_fields"] == 0 and stats["email_not_empty"] == 0
          and stats["email_missing"] == 0 and stats["time_stamp_not_int"] == 0 and stats["key_ne_device_id"] == 0)
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
