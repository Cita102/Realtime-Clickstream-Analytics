"""Create the pipeline topic (idempotent) and verify partitions, replication and configs.

Creates `glamira.events.raw` only if it does not exist. If it exists, nothing is changed:
the script only verifies and exits 1 on any mismatch (fixing a live topic is a manual decision).

Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g2\\create_topic.py
"""
import sys
import time

from confluent_kafka.admin import AdminClient, ConfigResource, ConfigSource, NewTopic

from kafka_config import CLIENT, PARTITIONS, REPLICATION, TOPIC, TOPIC_CONFIG


def main():
    global TOPIC
    if len(sys.argv) > 1:   # optional name override, used only to test the create path on a throwaway topic
        TOPIC = sys.argv[1]
    admin = AdminClient(CLIENT)
    existing = admin.list_topics(timeout=15).topics
    if TOPIC in existing:
        print(f"topic {TOPIC} exists: verifying only")
    else:
        fut = admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=REPLICATION,
                                            config=TOPIC_CONFIG)])[TOPIC]
        fut.result(timeout=30)
        print(f"topic {TOPIC} created")

    # Right after creation the brokers' metadata can still report 0 partitions: wait up to 15 s.
    for _ in range(30):
        md = admin.list_topics(topic=TOPIC, timeout=15).topics[TOPIC]
        if len(md.partitions) == PARTITIONS and md.error is None:
            break
        time.sleep(0.5)
    ok = True
    print(f"partitions={len(md.partitions)} (expected {PARTITIONS})")
    ok &= len(md.partitions) == PARTITIONS
    for pid, p in sorted(md.partitions.items()):
        print(f"  partition {pid}: leader={p.leader} replicas={p.replicas} isr={p.isrs}")
        ok &= len(p.replicas) == REPLICATION and len(p.isrs) == REPLICATION

    res = ConfigResource(ConfigResource.Type.TOPIC, TOPIC)
    cfg = admin.describe_configs([res])[res].result(timeout=15)
    for k, want in TOPIC_CONFIG.items():
        got = cfg[k].value
        print(f"  {k}={got} (expected {want}, source={ConfigSource(cfg[k].source).name})")
        ok &= got == want
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
