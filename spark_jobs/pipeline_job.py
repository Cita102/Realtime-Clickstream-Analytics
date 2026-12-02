"""G5 pipeline: Kafka -> validate -> (quarantine) and -> watermark -> dedup(id) -> views -> enrich -> 1 h windows
-> update mode -> overwrite-upsert into the 4 aggregate tables. One checkpoint dir per query (locked design).

  run_local.sh spark_jobs/pipeline_job.py --checkpoint-root /data/checkpoints/<experiment> \
      --progress-out /project/runs/<label>/spark_progress.jsonl [--starting-offsets latest] [--max-offsets 1000]
      [--idle-stop-s 90] [--max-runtime-s 1800]

startingOffsets only applies to a fresh checkpoint; on restart Spark resumes from the checkpoint's offsets.
"""
import argparse
import json
import threading
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.config import KAFKA_OPTIONS
from spark_jobs.enrich import enrich_udf
from spark_jobs.ingest_job import kafka_reader
from spark_jobs.metrics import is_real, latency_quantiles_ms
from spark_jobs.sinks import upsert_aggregate, write_batch_metric, write_quarantine
from spark_jobs.validate import VIEW, parse, with_reason

WATERMARK = "10 minutes"   # how late an event may be and still count; bounds the dedup and window state
WINDOW = "1 hour"

AGGREGATES = {   # query name -> (table, grouping columns besides the window)
    "agg_product": ("agg_product_views_hourly", ["product_id", "is_bot"]),
    "agg_country_store": ("agg_country_store_views_hourly", ["country_code", "country_name", "store_id", "is_bot"]),
    "agg_referrer": ("agg_referrer_views_hourly", ["referrer_url", "is_bot"]),
    "agg_browser_os": ("agg_browser_os_views_hourly", ["browser", "os", "is_bot"]),
}


def validated(spark, args):
    return with_reason(parse(kafka_reader(spark, True, args.starting_offsets, max_offsets=args.max_offsets)))


def enriched_views(spark, args):
    """Deduplicate ALL valid events by id within the watermark (that operator also drops too-late rows, G4 S2),
    then keep views and enrich them."""
    v = (validated(spark, args).where("reason IS NULL")
         .select(F.col("e.id").alias("id"), F.col("e.collection").alias("collection"),
                 F.col("e.product_id").alias("product_id"),
                 F.coalesce(F.col("e.store_id"), F.lit("(none)")).alias("store_id"),
                 F.col("e.ip").alias("ip"), F.col("e.user_agent").alias("user_agent"),
                 F.col("e.referrer_url").alias("referrer_url"), "event_ts")
         .withWatermark("event_ts", WATERMARK)
         .dropDuplicatesWithinWatermark(["id"])
         .where(F.col("collection") == VIEW))
    x = enrich_udf(F.col("ip"), F.col("user_agent"), F.col("referrer_url"))
    return v.select("event_ts", "product_id", "store_id", x["country_code"].alias("country_code"),
                    x["country_name"].alias("country_name"), x["browser"].alias("browser"), x["os"].alias("os"),
                    x["is_bot"].alias("is_bot"), x["referrer_url"].alias("referrer_url"))


OUTPUT_ROWS = {}    # (query, batch_id) -> rows written by foreachBatch (driver side)
COMMIT_TIME = {}    # batch_id -> wall time right after agg_product's upsert committed (e2e latency "C")


def _quarantine_sink(df, bid):
    OUTPUT_ROWS[("quarantine", bid)] = write_quarantine(df, bid)


def _aggregate_sink(name, table, keys):
    def sink(df, bid):
        OUTPUT_ROWS[(name, bid)] = upsert_aggregate(df, table, keys)
        if name == "agg_product":
            COMMIT_TIME[bid] = time.time()
    return sink


def start_queries(spark, args):
    queries = []
    q = (validated(spark, args).writeStream.queryName("quarantine")
         .foreachBatch(_quarantine_sink)
         .option("checkpointLocation", f"{args.checkpoint_root}/quarantine")
         .trigger(processingTime=f"{args.trigger_s} seconds").start())
    queries.append(q)
    for name, (table, keys) in AGGREGATES.items():
        agg = (enriched_views(spark, args)
               .groupBy(F.window("event_ts", WINDOW), *keys).count()
               .select(F.col("window.start").alias("window_start"), *keys, F.col("count").alias("views")))
        q = (agg.writeStream.queryName(name).outputMode("update")
             .foreachBatch(_aggregate_sink(name, table, keys))
             .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
             .trigger(processingTime=f"{args.trigger_s} seconds").start())
        queries.append(q)
    return queries


def compact(p):
    ops = [{"op": o.get("operatorName"), "late": o.get("numRowsDroppedByWatermark"),
            "dups": o.get("customMetrics", {}).get("numDroppedDuplicateRows"), "state": o.get("numRowsTotal")}
           for o in p.get("stateOperators", [])]
    return {"query": p["name"], "batch": p["batchId"], "ts": p["timestamp"], "input": p["numInputRows"],
            "dur_ms": p.get("durationMs", {}).get("triggerExecution"), "watermark": p.get("eventTime", {}).get("watermark"),
            "start": p["sources"][0].get("startOffset") if p.get("sources") else None,
            "end": p["sources"][0].get("endOffset") if p.get("sources") else None, "ops": ops,
            # Kafka source metric: how many offsets were still unread at the end of this batch (consumer lag)
            "behind": _int((p["sources"][0].get("metrics") or {}).get("maxOffsetsBehindLatest")) if p.get("sources") else None}


def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def batch_latency(spark, c):
    """e2e latency quantiles of one agg_product batch: read the batch's exact Kafka offset range for the records'
    CreateTime, subtract from the batch's commit time (recorded in foreachBatch). None if not computable."""
    commit = COMMIT_TIME.get(c["batch"])
    if commit is None or not c["start"] or not c["end"]:
        return None, None, None
    def as_json(o):
        return o if isinstance(o, str) else json.dumps(o)
    rows = (spark.read.format("kafka").options(**KAFKA_OPTIONS)
            .option("startingOffsets", as_json(c["start"])).option("endingOffsets", as_json(c["end"]))
            .load().select((F.col("timestamp").cast("double") * 1000).alias("ts_ms")).collect())
    return latency_quantiles_ms(commit, [r["ts_ms"] for r in rows])


LATENCY_EVERY = 1   # --latency-every: compute per-batch latency in the pipeline every Nth agg_product batch (0 = never)


def record_metric(spark, c):
    p50 = p95 = p99 = read_ms = commit = None
    if c["query"] == "agg_product":
        commit = COMMIT_TIME.get(c["batch"])
        if LATENCY_EVERY and c["batch"] % LATENCY_EVERY == 0:
            t = time.time()
            p50, p95, p99 = batch_latency(spark, c)
            read_ms = int((time.time() - t) * 1000)   # G6 Q3: the measurement's own cost
    as_json = (lambda o: None if o is None else (o if isinstance(o, str) else json.dumps(o)))
    write_batch_metric({"query": c["query"], "batch": c["batch"], "input": c["input"],
                        "output": OUTPUT_ROWS.get((c["query"], c["batch"])), "dur_ms": c["dur_ms"],
                        "p50": p50, "p95": p95, "p99": p99, "commit_s": commit,
                        "start": as_json(c["start"]), "end": as_json(c["end"]), "behind": c.get("behind"),
                        "read_ms": read_ms})


def monitor(spark, queries, out_path, idle_stop_s, max_runtime_s, stop_event):
    seen = set()
    t0 = last_input = time.time()
    got_data = False
    with open(out_path, "a", encoding="utf-8") as f:
        while not stop_event.is_set():
            for q in queries:
                for p in q.recentProgress:
                    # key includes the timestamp: idle "no data" events reuse the NEXT batch's id with 0 rows,
                    # so (name, batchId) alone would hide the real progress of that batch when it runs
                    k = (p["name"], p["batchId"], p["timestamp"])
                    if k in seen:
                        continue
                    seen.add(k)
                    c = compact(p)
                    f.write(json.dumps(c) + "\n")
                    f.flush()
                    if is_real(c):
                        got_data, last_input = True, time.time()
                        record_metric(spark, c)
                        print(f"PIPE|{c['query']}|batch={c['batch']} input={c['input']} dur_ms={c['dur_ms']} "
                              f"wm={c['watermark']} ops={c['ops']}", flush=True)
            now = time.time()
            # a batch still running is busy, not idle (G9: a slow batch > idle_stop_s stopped the 1,600 ev/s run)
            if any(q.isActive and q.status.get("isTriggerActive") for q in queries):
                last_input = now
            if (got_data and now - last_input > idle_stop_s) or now - t0 > max_runtime_s:
                print(f"PIPE|stop|idle={now - last_input:.0f}s runtime={now - t0:.0f}s", flush=True)
                break
            if any(q.exception() for q in queries if not q.isActive):
                print("PIPE|stop|a query failed", flush=True)
                break
            time.sleep(2)
    for q in queries:
        if q.isActive:
            q.stop()


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--checkpoint-root", required=True)
    a.add_argument("--progress-out", required=True)
    a.add_argument("--starting-offsets", default="latest")
    a.add_argument("--max-offsets", type=int, default=None)
    a.add_argument("--trigger-s", type=int, default=10)
    a.add_argument("--idle-stop-s", type=int, default=90)
    a.add_argument("--max-runtime-s", type=int, default=3600)
    a.add_argument("--latency-every", type=int, default=1,
                   help="per-batch latency read in the pipeline every Nth agg_product batch; 0 = off (benchmarks: "
                        "pooled latency is recomputed offline by bench/summarize.py from sink_commit_at + offsets)")
    args = a.parse_args()
    global LATENCY_EVERY
    LATENCY_EVERY = args.latency_every
    spark = (SparkSession.builder.appName("glamira_pipeline")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 4)   # small aggregates; the default 200 tasks per stateful step is overhead
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"PIPE|start|{json.dumps(vars(args))}", flush=True)
    queries = start_queries(spark, args)
    stop = threading.Event()
    monitor(spark, queries, args.progress_out, args.idle_stop_s, args.max_runtime_s, stop)
    for q in queries:
        print(f"PIPE|final|{q.name}|active={q.isActive} exception={q.exception()}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
