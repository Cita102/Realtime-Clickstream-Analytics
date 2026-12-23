"""Create the pipeline topic (idempotent) and verify partitions, replication and configs.

Creates `glamira.events.raw` only if it does not exist. If it exists, nothing is changed:
the script only verifies and exits 1 on any mismatch (fixing a live topic is a manual decision).

Usage (from the repository root):  python -m clickstream.kafka.create_topic
"""
import sys
import time

from confluent_kafka.admin import AdminClient, ConfigResource, ConfigSource, NewTopic

from clickstream.kafka.config import CLIENT, PARTITIONS, REPLICATION, TOPIC, TOPIC_CONFIG


def main():
    # optional name override, used only to test the create path on a throwaway topic
    topic = sys.argv[1] if len(sys.argv) > 1 else TOPIC
    admin = AdminClient(CLIENT)
    existing = admin.list_topics(timeout=15).topics
    if topic in existing:
        print(f"topic {topic} exists: verifying only")
    else:
        fut = admin.create_topics([NewTopic(topic, num_partitions=PARTITIONS, replication_factor=REPLICATION,
                                            config=TOPIC_CONFIG)])[topic]
        fut.result(timeout=30)
        print(f"topic {topic} created")

    # Right after creation the brokers' metadata can still report 0 partitions: wait up to 15 s.
    for _ in range(30):
        md = admin.list_topics(topic=topic, timeout=15).topics[topic]
        if len(md.partitions) == PARTITIONS and md.error is None:
            break
        time.sleep(0.5)
    ok = True
    print(f"partitions={len(md.partitions)} (expected {PARTITIONS})")
    ok &= len(md.partitions) == PARTITIONS
    for pid, p in sorted(md.partitions.items()):
        print(f"  partition {pid}: leader={p.leader} replicas={p.replicas} isr={p.isrs}")
        ok &= len(p.replicas) == REPLICATION and len(p.isrs) == REPLICATION

    res = ConfigResource(ConfigResource.Type.TOPIC, topic)
    cfg = admin.describe_configs([res])[res].result(timeout=15)
    for k, want in TOPIC_CONFIG.items():
        got = cfg[k].value
        print(f"  {k}={got} (expected {want}, source={ConfigSource(cfg[k].source).name})")
        ok &= got == want
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
