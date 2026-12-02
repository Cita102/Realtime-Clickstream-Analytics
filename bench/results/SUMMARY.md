# Benchmark results (G8)

**Hardware:** 12th Gen Intel(R) Core(TM) i7-12700H, 20 logical CPUs, 15.7 GB RAM; Docker VM 20 CPUs, 10429509632 B; Windows-11-10.0.26300-SP0.  
**Software:** Spark 3.5.7 (Scala 2.12, Java 17), Python 3.10.13 (Spark), Kafka cp-kafka 7.6.1 x3, PostgreSQL 16.3, Hadoop 3.3.6 (1 NodeManager, 1 DataNode).  
**Cluster settings (unless stated):** YARN client mode, 2 executors × 2 cores × 1 GB, HDFS checkpoints, 5 streaming queries (quarantine + 4 aggregates), Python UDF enrichment, trigger **10 s**.  
**Data:** real Glamira events replayed with re-keyed ids and timestamps shifted to now (looped for volume).  
**Latency** = pooled over ALL records of a run: sink commit time of the record's `agg_product` batch − its Kafka CreateTime (nearest-index quantiles). **Always quoted with its trigger interval.**

## E1: correctness on YARN (acceptance run)

Live anomaly replay, 8,240 records at ~50 ev/s, `maxOffsetsPerTrigger` 500: `reconcile.py` **PASS 69/69**, late-data test VALID (`docs/evidence/reconcile_yarn_accept.txt`). Pooled e2e latency p50 / p95 / p99 = 10.5 / 15.6 / 17.0 s at a 10 s trigger (`E1_yarn_acceptance_20261201T191659_s51.json`).

## E2: producer ceiling (no Spark)

`replay.py` flat out, 3 × 150,000 records, acks=all + idempotence: **median 35,905 acked/s** (min 25,712, max 36,428) (`E2_producer_ceiling_20261201T192500.json`). Far above anything Spark sustains here, so the producer is never the bottleneck.

## E4: step load (one pipeline, steps of ~3 min, trigger 10 s, no offset cap, no anomalies)

| Target ev/s | Achieved ev/s | Records | Batch p95 worst query (s) | Batches > trigger (all queries) | e2e p50 / p95 / p99 (s) | Sustainable | File |
|---|---|---|---|---|---|---|---|
| 50 | 31.9 | 9,000 | 7.6 | 2 | 9.7 / 14.8 / 15.9 | yes | `E4_step_20261201T192808_s101.json` |
| 100 | 81.0 | 18,000 | 7.4 | 0 | 10.3 / 15.5 / 16.5 | yes | `E4_step_20261201T193337_s102.json` |
| 200 | 208.0 | 36,000 | 7.2 | 0 | 10.2 / 15.2 / 16.2 | yes | `E4_step_20261201T193807_s103.json` |
| 400 | 378.5 | 72,000 | 7.0 | 0 | 9.6 / 14.5 / 15.8 | yes | `E4_step_20261201T194148_s104.json` |
| 800 | 777.8 | 144,000 | 6.7 | 0 | 9.1 / 14.1 / 14.6 | yes | `E4_step_20261201T194547_s105.json` |
| 1,600 | 1,592.7 | 288,000 | 6.6 | 0 | 10.3 / 15.1 / 16.1 | yes | `E4_step_20261201T194942_s201.json` |
| 3,200 | 3,305.7 | 576,000 | 8.6 | 0 | 10.6 / 14.7 / 16.4 | yes | `E4_step_20261201T195342_s202.json` |
| 6,400 | 8,272.3 | 1,152,000 | 17.2 | 20 | 18.5 / 33.8 / 34.4 | **no** | `E4_step_20261201T195747_s203.json` |

Rule: sustainable = p95 batch duration of every query < trigger AND consumer lag not growing. Note: with no offset cap the Kafka source's `maxOffsetsBehindLatest` is 0 after every batch, so the verdict rests on batch duration vs trigger.

### Top step repeated 3× (3,200 ev/s target, FRESH pipeline + checkpoint per repetition)

| Metric | median | min – max |
|---|---|---|
| achieved ev/s | 3,326.3 | 3,282.4 – 3,397.8 |
| worst-query batch p95 (s) | 9.1 | 9.0 – 10.4 |
| e2e p50 (s) | 12.0 | 12.0 – 12.1 |
| e2e p95 (s) | 18.0 | 16.5 – 19.7 |
| e2e p99 (s) | 20.9 | 18.1 – 22.1 |
| repetitions under the trigger | 2 of 3 | |

Files: `E4_top_rep_fresh_20261201T201605_s402.json`, `E4_top_rep_fresh_20261201T202205_s403.json`, `E4_top_rep_fresh_20261201T202823_s404.json`.

**Reading:** ~3,300 ev/s is the **edge** for 3-minute runs (2 of 3 repetitions below the 10 s trigger). A first repetition run in the same pipeline right after the 6,400 ev/s step was not sustainable (`E4_top_rep_20261201T200234_s301.json`): `dropDuplicatesWithinWatermark` still held ~1.1 M ids from the previous step, and batches took 25–32 s. **Dedup state ≈ rate × 1,200 s per query** (an id expires at event time + 10 min and is evicted when the watermark, max event time − 10 min, passes it: ~20 min later; corrected in G9, G8 said × 600), so runs longer than 10 minutes will sustain less than the 3-minute steps show. Not measured here.

### Sustained runs: 15 min, FRESH pipeline each, trigger 10 s, no offset cap (G9)

`dropDuplicatesWithinWatermark` evicts an id only ~20 min after its event time (expiry = event time + 10 min, evicted when the watermark = max event time − 10 min passes it), so its steady state is ~rate × 1,200 s. **A 15-min run never reaches it** (0 rows evicted, see `dedup_state` in the phase files). Each run is split into the first 600 s and the rest; the last column says whether batches stayed under the trigger in the second part, with the state still growing.

| Target ev/s | Achieved ev/s | Records | Worst-query batch p95, min 0–10 / after min 10 (s) | Batches > trigger, min 0–10 / after | Dedup state at end (rows, evicted) | e2e p50 / p95 / p99, whole run (s) | Under trigger after min 10 | Files |
|---|---|---|---|---|---|---|---|---|
| 800 | 831.2 | 720,000 | 7.2 / 6.7 | 5 / 0 | 720,000 (0 evicted) | 10.2 / 22.1 / 22.4 | yes | `S_sustained_20261201T230520_s701.json`, `S_phases_g9_sust800.json` |
| 1,600 | 1,681.4 | 1,440,000 | 9.0 / 25.4 | 7 / 37 | 1,252,877 (0 evicted) | 11.6 / 23.1 / 26.1 ¹ | **no** | `S_sustained_20261201T232333_s702.json`, `S_phases_g9_sust1600.json` |

¹ Latency covers 1,228,213 of 1,440,000 records: the pipeline was stopped by its own idle rule while a slow batch was still running (a batch > 60 s looked idle; fixed in G9, not re-run). The run had already fallen behind (batches 10–25 s).

## Trigger 10 s vs 2 s (~1,600 ev/s, about 50% of the edge)

| Trigger | Achieved ev/s | agg_product batch p50 / p95 (s) | Batches > trigger (agg_product) | e2e p50 / p95 / p99 (s) | File |
|---|---|---|---|---|---|
| 10 s | 1,592.7 | 4.8 / 6.5 | 0 of 19 | 10.3 / 15.1 / 16.1 | `E4_step_20261201T194942_s201.json` |
| 2 s | 1,693.4 | 6.6 / 8.5 | 26 of 26 | 10.5 / 21.6 / 26.6 | `T_trigger_2s_20261201T203510_s501.json` |

**Reading:** a 2 s trigger does not lower latency here. One micro-batch of 5 queries takes ~4–7 s (fixed per-batch cost), so with a 2 s trigger every batch overruns and Spark runs them back to back: the median stays ~10.5 s and the tail gets worse.

## E5: recovery on YARN (driver killed mid-run, restart on the same HDFS checkpoints)

200 ev/s with anomalies, `maxOffsetsPerTrigger` 2,000. **Downtime 92.9 s** (kill → first batch of the resubmitted application; 33 s planned outage + YARN resubmission). Batch ids continue (7 → 8). **Catch-up 213.0 s** (21 capped batches, 41,966 records). Reconciliation after recovery: **RESULT: PASS (69/69 checks equal); late-data test VALID** (`docs/evidence/reconcile_e5.txt`, `E5_recovery_20261201T204158_s601.json`).

**Reading:** the catch-up is limited by the offset cap, not by the cluster. The cap (rate × trigger-wait / 3 = rate × 10 s, the late-data validity rule) equals one trigger of new input, so the backlog only drains once the input slows; the capped batches themselves took 2–6 s.

## Known limitations and next steps

- **Per-batch fixed cost** (5 independent queries, each re-reading Kafka, re-parsing JSON, running its own dedup) sets a floor of ~4–7 s per micro-batch. Next step: one parse/validate/dedup stage writing a clean topic (or `foreachBatch` fan-out), so the 4 aggregates share the work.
- **Dedup state grows with rate × watermark** (4 copies). Next step: the shared stage above (1 copy), RocksDB state store, or a shorter watermark.
- **Python UDF** enrichment (country + UA) runs per view row; pandas UDFs or a broadcast lookup would cut it.
- Single host: 3 brokers, 1 NodeManager, 1 DataNode on one laptop. Numbers are for this setup only.

