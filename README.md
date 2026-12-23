# Real-time E-commerce Clickstream Analytics

A streaming pipeline that counts product views from real e-commerce tracking events (Kafka → Spark Structured Streaming
on YARN → PostgreSQL → Streamlit) and answers six business reports. On the full dataset of 67,808 events
its output matches an independently computed ground truth on 69 of 69 checks.

![Python](https://img.shields.io/badge/Python-3.10%20%7C%203.12-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark-3.5.7%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Kafka-3%20brokers-231F20?logo=apachekafka&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-YARN%20%2B%20HDFS-66CCFF?logo=apachehadoop&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-dashboard-FF4B4B?logo=streamlit&logoColor=white)

Spark reads user-behaviour events of the Glamira jewelry store from Kafka, validates, de-duplicates and enriches them
(country from IP, browser / OS / bot from the user agent, normalised referrer), aggregates **product views** into 1-hour
event-time windows and upserts the results into PostgreSQL. Every run is checked against a ground truth computed offline
from the same events.

## Highlights

| | Result |
|---|---|
| **Correctness** | Pipeline output equals the independent ground truth on **69/69 checks** (every report, country and product, with and without crawlers), on the full real dataset of **67,808 events** ([evidence](docs/evidence/reconcile_full.txt)) |
| **Fault tolerance** | Driver killed mid-run and resubmitted on the same HDFS checkpoints: **69/69** after recovery, downtime 92.9 s ([evidence](docs/evidence/reconcile_e5.txt)) |
| **Data quality** | Injected invalid, duplicate and late events are quarantined or dropped **before aggregation**, by event time (10-minute watermark + ID deduplication) |
| **Throughput** | **~800 events/s sustained for 15 min** on one laptop, every micro-batch within the 10 s trigger; 1,600 events/s falls behind ([benchmarks](bench/results/SUMMARY.md)) |
| **Latency** | Median end-to-end ~10–12 s **at a 10 s micro-batch trigger** (Kafka CreateTime → committed in PostgreSQL) |

![Dashboard on the full dataset: top products (humans only) and the pipeline-health strip](docs/images/dashboard_full_dataset.jpg)

## Tech stack

| Layer | Technology |
|---|---|
| Ingestion | Apache Kafka (3 brokers, RF 3, `min.insync.replicas` 2), idempotent `confluent-kafka` producer |
| Processing | Spark 3.5 Structured Streaming on YARN (client mode), checkpoints on HDFS, Python UDFs |
| Enrichment | IP2Location LITE DB5 (country), `user-agents` / `ua-parser` (browser, OS, bot) |
| Serving | PostgreSQL 16: hourly aggregate tables + report functions in SQL |
| Visualisation | Streamlit (auto-refresh every 10 s) |
| Testing | Unit tests, Spark fixture tests, UA parity test (2,642 real user agents, 0 differences), end-to-end reconciliation, benchmarks |

## Data provenance

| Part | Real or simulated |
|---|---|
| Event payloads (product, URL, IP, user agent, referrer, store id, collection) | **Real.** 67,808 Glamira tracking events that the Kafka-module project copied from the course's Kafka feed (2026-10-19, a 3 h 16 min window), frozen in `data/real/product_view.jsonl` (gitignored, contains PII; SHA-256 in `data/real/manifest.json`). |
| Event timestamps | **Shifted.** The replayer maps the original times onto "now" (`new_ts = run_start + (orig_ts − orig_min) / speedup`), keeping order and gaps. The original timestamps were assigned by the course feed (≤ 10 events/s), so they are not real shopper timing either. |
| Event ids | **Re-keyed** per replay loop (`uuid5`), so loops never collide and injected duplicates stay detectable. |
| Volume above 67,808 events | **Looped replay** of the same real events (benchmarks only). |
| Email addresses | **Removed** (`email = ""`). Real IPs are sent (reports 2 and 4 need them) and stay in Kafka for the topic's 7-day retention. Aggregates never store IPs. |
| Invalid / duplicate / late events | **Injected** by the replayer on purpose (tests only), counted exactly in each run's `run_summary.json`. |
| Product names | **Real** catalog (18,647 products crawled from Glamira) in `dim_product`. |

**Crawlers:** 40.9% of the real product views come from web crawlers (mostly FacebookBot). They are kept and marked
with `is_bot`. The dashboard shows **humans only** by default; **all traffic** (the course-literal answer) is one toggle away.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source (frozen real events)"]
        F[(data/real/product_view.jsonl<br/>67,808 real events)]
        R[replay.py<br/>time shift · re-key · email removed<br/>optional invalid / duplicate / late injection]
        F --> R
    end
    R -- "JSON, key = device_id<br/>acks=all, idempotent" --> K[(Kafka topic glamira.events.raw<br/>3 partitions · RF 3 · min ISR 2 · 7 days)]
    R --> GT[run_summary.json +<br/>expected_run_id.json<br/>independent ground truth]

    subgraph SPK["Spark Structured Streaming on YARN (checkpoints on HDFS)"]
        P[parse with explicit schema<br/>validate → reason codes]
        Q[quarantine query]
        D[watermark 10 min →<br/>dropDuplicatesWithinWatermark id]
        E[views only → enrich<br/>country IP2Location · browser / OS / is_bot · referrer]
        W[1-hour event-time windows<br/>update mode]
        P --> Q
        P --> D --> E --> W
    end
    K --> P
    Q -- "INSERT … ON CONFLICT DO NOTHING" --> PG
    W -- "foreachBatch upsert<br/>views = EXCLUDED.views" --> PG[(PostgreSQL<br/>4 hourly aggregate tables · dim_product<br/>quarantine · batch metrics · experiment)]
    PG --> SQL[sql/reports.sql<br/>6 report functions]
    SQL --> UI[Streamlit dashboard<br/>localhost:8501]
    SQL --> REC[clickstream/reconcile.py]
    GT --> REC
```

Five streaming queries run in one Spark application: the quarantine query, and one aggregation query per table
(`agg_product`, `agg_country_store`, `agg_referrer`, `agg_browser_os`), each with its own checkpoint directory.

## The six reports

"Today" is the Asia/Ho_Chi_Minh day. Ranking ties are broken by key ascending (`COLLATE "C"`). Every report is a SQL
function in [`sql/reports.sql`](sql/reports.sql) with a bot switch:

| # | Report (brief) | Function |
|---|---|---|
| 1 | Top 10 `product_id` by views today | `r1_top_products(day, include_bots, n)` |
| 2 | Top 10 countries by views today (country from IP) | `r2_top_countries(day, include_bots, n)` |
| 3 | Top 5 `referrer_url` by views today | `r3_top_referrers(day, include_bots, n)` |
| 4 | For one country: `store_id`s by views, descending | `r4_country_stores(country, day or NULL = all data, include_bots)` |
| 5 | Hourly views of one product during the day | `r5_product_hourly(product, day, include_bots)` |
| 6 | Hourly views per browser and per OS | `r6_browser_hourly(...)`, `r6_os_hourly(...)` (day or NULL = all data) |

Reports 4 and 6 name no day in the brief, so they accept `NULL` = all loaded data (the dashboard offers both).

Top 10 products on the full dataset, all traffic (run `20261201T234136_s801`, reconciled 69/69):

| # | product_id | name | views |
|---|---|---|---|
| 1 | 90736 | Verlobungsring Gratia | 298 |
| 2 | 90940 | Anillo de compromiso Bridal Rise 0.5crt | 216 |
| 3 | 99316 | Bague de Mariage Sense Muse 4 mm | 179 |
| 4 | 92790 | Bague de Mariage Classic Choice 3 mm | 141 |
| 5 | 98267 | Bague pour femme Linderoth | 136 |
| 6 | 103324 | Engagement Ring Zanyria | 114 |
| 7 | 85809 | Damen anhänger Maria | 89 |
| 8 | 98670 | Anillo de boda Pure Love 3 mm | 76 |
| 9 | 89607 | Pánsky prsteň Ramses | 71 |
| 10 | 98080 | Wedding Ring White Innocence 4 mm | 70 |

All six reports, for all traffic and for humans only: [`docs/results.md`](docs/results.md).

| | |
|---|---|
| ![Top countries](docs/images/dashboard_top_countries.jpg) | ![Hourly views of one product](docs/images/dashboard_product_hourly.jpg) |
| ![Browser and OS](docs/images/dashboard_browser_os.jpg) | ![Top products during a live replay](docs/images/dashboard_top_products.jpg) |

## Design decisions

| Decision | Why |
|---|---|
| **Replay real events** instead of a synthetic generator | Real IPs, user agents, referrers and store ids, plus real dirt (crawlers, array/object `option`, mixed types). The ground truth is computed independently from the same frozen file. |
| **Explicit schema**, everything a string except `time_stamp` (long), `option` kept as raw JSON text, `_corrupt_record` | Bad records can't crash the stream; they're quarantined with a reason code. A field-type mismatch counts as `INVALID_JSON` (Spark PERMISSIVE behaviour). |
| `event_ts` from `time_stamp`, never from `local_time` | `local_time` is wall time in UTC+7, not store-local; event time must be unambiguous. |
| **Watermark 10 min → `dropDuplicatesWithinWatermark(id)` → 1-hour windows, update mode** | Drops injected duplicates and too-late rows **by event time, before aggregation** (proved by `tests/spark/check_late_data_dedup.py`). Since Spark 3.4, late rows are compared with the *previous* batch's watermark, so a row is dropped only if its trigger was read at least two batches earlier. |
| **Overwrite upsert** `ON CONFLICT (pk) DO UPDATE SET views = EXCLUDED.views` | Update mode emits the current running count, so a re-executed batch writes the same number again: idempotent. The price: tables and checkpoints must always be reset **together** (`clickstream/reset_experiment.py` does both). |
| **`is_bot` is part of every aggregate key** | One table answers both "humans only" and the course's "all traffic"; nothing is silently filtered. |
| Validation relative to the **Kafka timestamp** (`TIME_STAMP_OUT_OF_RANGE`: older than 7 days or more than 5 min ahead) | Re-processing old offsets gives the same answer on any day. |
| One business rule, one definition | `clickstream/rules.py` is used by the ground truth *and* inside the Spark UDFs (country, referrer); the Spark-side checks are parity-tested on every fixture; user-agent parsing is parity-tested on all 2,642 real user agents (0 differences). |
| Reports as **SQL functions** | The dashboard and the reconciliation run exactly the same SQL; the dashboard has no SQL of its own. |
| Delivery guarantees | Producer → Kafka: at-least-once with idempotent producer. Kafka → Spark: replay from checkpointed offsets. Sink: idempotent overwrite. So the aggregate tables are effectively exactly-once **with respect to the input within the watermark**. This is **not** end-to-end exactly-once: duplicates arriving later than the watermark are not caught. |

## Database design

dbdiagram source: [`docs/db/schema.dbml`](docs/db/schema.dbml) · DDL: [`sql/ddl.sql`](sql/ddl.sql)

```mermaid
erDiagram
    dim_product ||..o{ agg_product_views_hourly : "product_id (logical)"
    dim_product {
        text product_id PK
        text name
        text sku
        text product_type
        text gender
    }
    agg_product_views_hourly {
        timestamptz window_start PK
        text product_id PK
        boolean is_bot PK
        bigint views
    }
    agg_country_store_views_hourly {
        timestamptz window_start PK
        text country_code PK
        text store_id PK
        boolean is_bot PK
        text country_name
        bigint views
    }
    agg_referrer_views_hourly {
        timestamptz window_start PK
        text referrer_url PK
        boolean is_bot PK
        bigint views
    }
    agg_browser_os_views_hourly {
        timestamptz window_start PK
        text browser PK
        text os PK
        boolean is_bot PK
        bigint views
    }
    events_quarantine {
        int kafka_partition PK
        bigint kafka_offset PK
        text reason
        text raw_value
    }
    pipeline_batch_metrics {
        text query_name PK
        bigint batch_id PK
        bigint input_rows
        bigint batch_duration_ms
        bigint e2e_p50_ms
        bigint e2e_p95_ms
    }
    experiment {
        text name PK
        text checkpoint_root
        text run_id
    }
```

Two layers, small on purpose. Postgres is the **serving layer**; the raw stream stays in Kafka.

- **Dimension:** `dim_product` (product_id → name, sku, type, gender), the real catalog (18,647 products).
  Loaded idempotently from `data/reference/products.csv`. There is no store dimension: `store_id` is a real id with no
  name source, so it lives in the facts as a degenerate dimension.
- **Facts (aggregates):** four hourly tables, one per report grain, written by Spark.
  - `agg_product_views_hourly` (window_start, product_id, is_bot): reports 1 and 5
  - `agg_country_store_views_hourly` (window_start, country_code, store_id, is_bot): reports 2 and 4 (`country_name` stored denormalised)
  - `agg_referrer_views_hourly` (window_start, referrer_url, is_bot): report 3
  - `agg_browser_os_views_hourly` (window_start, browser, os, is_bot): report 6

  The grain is one row per UTC hour and dimension values. Daily reports are `SUM`s over the 24 hourly rows of an
  Asia/Ho_Chi_Minh day: UTC+7 is a whole-hour offset, so hours roll up into local days exactly. There are no foreign
  keys from facts to `dim_product`, because ~2% of real views are on products missing from the crawled catalog (shown
  as "Not in catalog").
- **Operations:** `events_quarantine` (raw invalid record + reason; key = Kafka partition + offset, replay-safe; may
  contain a real IP), `pipeline_batch_metrics` (one row per real micro-batch: rows, duration, latency, offsets),
  `experiment` (which replay run the tables currently hold; reconciliation refuses a mismatch).

**Where the data lives:**

| Data | Location |
|---|---|
| Raw events (stream) | Kafka topic `glamira.events.raw`, 7-day retention |
| Frozen source file | `data/real/product_view.jsonl` (not in the repository: PII) + [`manifest.json`](data/real/manifest.json) |
| Spark offsets + state | `hdfs://namenode/user/spark/checkpoints/<experiment>/<query>` (YARN) or volume `spark_data` (local mode) |
| Aggregates, dimension, quarantine, metrics | PostgreSQL `postgres` database, `public` schema |
| Per-run ground truth | `runs/<run_id>/run_summary.json`, `expected_<run_id>.json` (generated locally) |
| Benchmark results | `bench/results/*.json`, `bench/results/SUMMARY.md` |

## Benchmarks

All numbers come from [`bench/results/SUMMARY.md`](bench/results/SUMMARY.md) and the JSON files next to it.

Hardware: one laptop (Intel i7-12700H, 20 logical CPUs, 15.7 GB RAM; Docker VM 10 GB). YARN client mode,
2 executors × 2 cores × 1 GB, 1 NodeManager, 3 Kafka brokers. **Every latency is at a 10 s micro-batch trigger.**

| What | Result | Source (`bench/results/` unless stated) |
|---|---|---|
| Correctness on YARN, live replay with injected bad data | `reconcile.py` **69/69**, late-data test VALID | `docs/evidence/reconcile_yarn_accept.txt` |
| Correctness, full real dataset (67,808 events) | **69/69**: 18,305 views, all 6 reports equal the ground truth | `docs/evidence/reconcile_full.txt` |
| Recovery: driver killed mid-run, resubmitted on the same HDFS checkpoints | **69/69** after recovery; downtime 92.9 s; catch-up 213 s (bounded by the test-only offset cap) | `E5_recovery_20261201T204158_s601.json` |
| **Sustained throughput, 15 min, fresh pipeline** | **800 ev/s: every batch under the 10 s trigger after minute 10** (worst p95 6.7 s). 1,600 ev/s: **fell behind** (37 batches over the trigger after minute 10) | `S_sustained_*.json`, `S_phases_g9_sust800.json`, `S_phases_g9_sust1600.json` |
| Short steps (3 min) | edge ~3,300 ev/s (2 of 3 fresh repetitions under the trigger); **not a sustained rate** | `E4_step_*.json`, `E4_top_rep_fresh_*.json` |
| End-to-end latency, pooled over every record, **at a 10 s trigger** | median p50 ~10–12 s; p95 ~15–22 s (e.g. 800 ev/s sustained: 10.2 / 22.1 / 22.4 s p50/p95/p99) | `S_sustained_20261201T230520_s701.json`, `E4_*` |
| Trigger 2 s instead of 10 s (~1,600 ev/s) | no gain: every 2 s batch overran; p50 10.5 s, p95 21.6 s (vs 10.3 / 15.1 s at 10 s) | `T_trigger_2s_20261201T203510_s501.json` |
| Producer ceiling (`replay.py`, no Spark) | 35,905 acked/s (median of 3) | `E2_producer_ceiling_20261201T192500.json` |

Latency is quoted only together with its trigger interval. The replayer's `--rate` is a target; tables show the **achieved** rate. The full tables with per-query batch durations, hardware and settings are in [`bench/results/SUMMARY.md`](bench/results/SUMMARY.md).

## Getting started

### Prerequisites

- Docker Desktop (WSL2 with ≥ 10 GB RAM) and the Docker stack of the UniGap Data Engineering course
  (Kafka × 3, PostgreSQL, Hadoop/YARN + HDFS, MongoDB; images `unigap/spark:3.5`, `unigap/hadoop:3.3.6`).
  `scripts/start_stack.ps1` and `scripts/spark/spark_yarn.ps1` expect the course lab two levels above this repository;
  set `LAB_DIR` otherwise. The unit tests below need none of this.
- Python 3.12 on the host. Commands below are PowerShell, run from the repository root.
- Input data (not in this repository, see [Data](#data-provenance)):
  - `data/real/product_view.jsonl`: the frozen event export (`python -m clickstream.ground_truth.export_events`);
  - `data/raw/IP2LOCATION-LITE-DB5.BIN`: free [IP2Location LITE DB5](https://lite.ip2location.com) database;
  - `data/raw/crawl-state.sqlite3`: product crawler state, extracted to `data/reference/*.csv` by
    `python -m clickstream.reference.extract_products` (checksums in [`data/raw/SOURCE.md`](data/raw/SOURCE.md)).

### Configuration

Credentials are read from environment variables. Copy the template and fill in your stack's values:

```powershell
Copy-Item .env.example .env
```

Host-side scripts load `.env` automatically; the Spark submit scripts pass it to the driver container
(`docker run --env-file`). `.env` is gitignored.

### Run

```powershell
# 1. host tools (once)
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 2. start Kafka, Postgres, Hadoop/YARN, MongoDB (+ dashboard); checks volume names, never starts unrelated containers
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Dashboard

# 3. topic, schema, report functions, product dimension (all idempotent)
.venv\Scripts\python.exe -m clickstream.kafka.create_topic
.venv\Scripts\python.exe -m clickstream.serving.apply_sql
.venv\Scripts\python.exe -m clickstream.serving.load_dim_product

# 4. Spark Python environment for executors (once; ~380 MB, gitignored)
docker run --rm -v "${PWD}:/project" unigap/spark:3.5 bash /project/scripts/spark/build_env.sh

# 5. new experiment: empty tables + fresh HDFS checkpoint (deletes the previous experiment's checkpoint)
.venv\Scripts\python.exe -m clickstream.reset_experiment <previous-experiment> --new demo --fs hdfs

# 6. start the pipeline on YARN (leave it running in its own window)
$env:SPARK_CONTAINER_NAME='spark-demo'
powershell -File .\scripts\spark\spark_yarn.ps1 spark_jobs/pipeline_job.py --checkpoint-root hdfs://namenode/user/spark/checkpoints/demo --progress-out /project/runs/demo/spark_progress.jsonl --starting-offsets latest --idle-stop-s 300

# 7. replay the real events (demo pace = original pace, 3 h 16 min; or e.g. --rate 50)
.venv\Scripts\python.exe -m clickstream.kafka.replay --speedup 1 --experiment demo
#    with injected anomalies:  --invalid-pct 1 --dup-pct 2 --late-within-pct 1 --late-beyond-pct 0.5

# 8. ground truth for that run, then reconcile pipeline output against it
.venv\Scripts\python.exe -m clickstream.ground_truth.expected_run runs\<run_id>\run_summary.json
.venv\Scripts\python.exe -m clickstream.reconcile runs\<run_id>\run_summary.json runs\demo\spark_progress.jsonl
```

Dashboard: http://localhost:8501 (`.venv\Scripts\streamlit.exe run dashboard\app.py --server.port 8501 --server.address localhost`).
Development mode without YARN: `scripts\spark\spark_local.ps1` (Spark `local[2]`, checkpoints on the `spark_data` volume, `--fs local` for resets).

Notes:
- The replayer refuses a run that crosses 00:00 Asia/Ho_Chi_Minh (the "today" reports would split); at `--speedup 1` start between 00:00 and ~20:40.
- **Too-late test rule:** an injected too-late row is dropped only if its trigger was read at least two batches earlier. During catch-up, keep `maxOffsetsPerTrigger ≤ avg_rate × 30 / 3`; otherwise reconcile reports the late-data test as NOT VALID. That cap is for tests only (it slows recovery, see E5).

### Tests

| What | Needs | Command (from the repository root) |
|---|---|---|
| Lint and unit tests (rules, replay plan, ground truth, batch metrics) | Python 3.12 | `pip install -r requirements-dev.txt`, then `ruff check .` and `pytest` |
| Validation fixtures: 27 hand-made records, Spark vs `clickstream/rules.py` | Spark container | `scripts\spark\spark_local.ps1 tests/spark/check_validation_fixtures.py` |
| Late data and deduplication in Spark, batch by batch | Spark container | `scripts\spark\spark_local.ps1 tests/spark/check_late_data_dedup.py` |
| User-agent parity, host vs Spark executors | Spark container, event export | `python -m tests.spark.build_ua_parity_baseline`, then `scripts\spark\spark_local.ps1 tests/spark/check_ua_parity.py` |
| Report SQL against the ground truth, rolled back afterwards | PostgreSQL, a replay run | `python -m clickstream.serving.check_reports_sql runs/<run_id>/run_summary.json` |
| End-to-end reconciliation (69 checks) | full stack | step 8 above |

## Limitations

- **Per-batch fixed cost.** 5 independent queries each re-read Kafka, re-parse JSON and keep their own dedup state. One micro-batch costs ~4–7 s, which sets a floor on latency (median ~10–12 s at a 10 s trigger). A 2 s trigger made the tail worse, not better.
- **Dedup state grows with rate × watermark:** an id is kept ~20 min of event time (expiry = event time + 10 min, evicted when the watermark = max event time − 10 min passes it), so ≈ rate × 1,200 ids per query, 4 copies. Load steps shorter than 20 minutes (including the 15-min sustained runs) never reach that steady state.
- **Python UDF** for country and user agent runs per view row.
- **Single host:** 3 brokers, 1 NodeManager and 1 DataNode on one laptop; numbers are for this setup only.
- The Kafka source's lag metric is uninformative without an offset cap; sustainability is judged by batch duration vs trigger.
- Not end-to-end exactly-once (see "Delivery guarantees" under [Design decisions](#design-decisions)).

## Next steps

1. **One shared parse/validate/dedup stage** feeding a clean topic (or one `foreachBatch` fan-out), so the four aggregations stop repeating the work: one dedup state instead of four, one Kafka read.
2. RocksDB state store for the dedup state, or a shorter watermark if the late-data requirement allows.
3. pandas UDFs or a broadcast lookup table for the country and user-agent enrichment.
4. A raw Parquet sink for history beyond Kafka's 7-day retention.

## Project structure

```
.
├── spark_jobs/            Spark job (pipeline_job.py), validation, enrichment, user-agent UDF, sinks, batch metrics
├── clickstream/           host-side Python tools, run with python -m
│   ├── rules.py           business rules shared by the ground truth and the Spark job
│   ├── settings.py, db.py .env loading, PostgreSQL connection
│   ├── reference/         product catalog extraction and its checks
│   ├── ground_truth/      event export, data profile, expected results computed without Spark
│   ├── kafka/             topic creation, replayer, offset / contract / dedup checks
│   ├── serving/           schema, report functions and product dimension loaders, report SQL check
│   ├── reconcile.py       pipeline output vs ground truth (69 checks)
│   └── reset_experiment.py  empty tables + fresh checkpoint, always together
├── sql/                   DDL, report functions (reports.sql), batch-metrics summary
├── dashboard/             Streamlit app and its data-access layer
├── scripts/
│   ├── start_stack.ps1    safe start of the Docker stack
│   └── spark/             Spark env build, local runner, YARN submit scripts
├── tests/
│   ├── unit/              pytest, no external services
│   └── spark/             checks that run inside the Spark container
├── bench/                 benchmark drivers, summariser and results (SUMMARY.md)
├── infra/                 Kafka compose override (retention, heap)
├── spark_env/             conda environment shipped to the YARN executors
├── data/                  manifests and checksums only (raw data is not committed)
└── docs/                  DB design, report answers, reconciliation evidence, dashboard screenshots
```

Folders were renamed after the benchmarks were recorded; [`docs/renamed-paths.md`](docs/renamed-paths.md) maps the old
names that still appear in the evidence.

## Acknowledgements

- Built as the Spark module project of the **UniGap Data Engineering** course; the Docker stack (Kafka, PostgreSQL,
  Hadoop/YARN, MongoDB) comes from the course.
- This product includes IP2Location LITE data available from [https://lite.ip2location.com](https://lite.ip2location.com).
