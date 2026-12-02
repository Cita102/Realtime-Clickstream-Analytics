r"""Per-batch check of the dedup metric: for each aggregate batch (agg_product, from the Spark progress log), read
the batch's exact Kafka offset range, count valid records whose id was already seen (= duplicates the dedup operator
must drop) and compare with numDroppedDuplicateRows. Read-only; prints counts only.

Usage (from 99-project):  .venv\Scripts\python.exe scripts\g5\dup_per_batch.py runs\<label>\spark_progress.jsonl
"""
import json, sys
sys.path.insert(0, 'scripts/g2'); sys.path.insert(0, 'scripts/g1')
from confluent_kafka import Consumer, TopicPartition
from kafka_config import CLIENT, TOPIC
from rules import reason_for_raw
prog = {}
for l in open(sys.argv[1], encoding='utf-8'):
    p = json.loads(l)
    if p['query'] != 'agg_product' or not p['input']:
        continue
    k = p['batch']
    if k not in prog or p['input'] >= prog[k]['input']:
        prog[k] = p
c = Consumer({**CLIENT, 'group.id': 'g5-dup-analysis', 'enable.auto.commit': False})
seen = set()
tot_exp = tot_got = 0
for b in sorted(prog):
    p = prog[b]
    start = p['start'] or {}
    end = p['end'][TOPIC]
    st = start.get(TOPIC, {}) if start else {}
    recs = []
    for part, e in end.items():
        s = st.get(part, e)
        if e <= s: continue
        c.assign([TopicPartition(TOPIC, int(part), s)])
        n = e - s
        while n > 0:
            for m in c.consume(min(n, 500), timeout=10):
                if m.error(): continue
                recs.append(m); n -= 1
    exp = 0
    for m in recs:
        raw = m.value().decode('utf-8', 'replace') if m.value() else None
        if reason_for_raw(raw, m.timestamp()[1] // 1000) is not None:
            continue
        i = json.loads(raw)['id']
        if i in seen: exp += 1
        seen.add(i)
    got = sum((o['dups'] or 0) for o in p['ops'] if o['op'] == 'dedupeWithinWatermark')
    tot_exp += exp; tot_got += got
    print(f"batch {b:>2} rows {len(recs):>4} (input {p['input']}) expected_dup_drops {exp:>3} metric {got:>3}" + ("   <-- differs" if exp != got else ""))
print('total expected', tot_exp, 'metric', tot_got)
