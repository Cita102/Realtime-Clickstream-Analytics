"""Ingest job: Kafka -> parse -> validate -> events_quarantine (streaming), or a batch read of an offset range.

Streaming:
  run_local.sh spark_jobs/ingest_job.py stream --checkpoint /data/checkpoints/<name> \
      --starting-offsets '{"glamira.events.raw":{"0":0,"1":0,"2":0}}' [--available-now] [--max-offsets 5000]
Batch (fixtures / reconciliation of one run's offset range):
  run_local.sh spark_jobs/ingest_job.py batch --starting-offsets '<json>' --ending-offsets '<json>'
The aggregates are in pipeline_job.py, which reuses kafka_reader() from here.
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.config import KAFKA_OPTIONS
from spark_jobs.sinks import write_quarantine
from spark_jobs.validate import parse, with_reason


def kafka_reader(spark, streaming, starting, ending=None, max_offsets=None):
    r = (spark.readStream if streaming else spark.read).format("kafka").options(**KAFKA_OPTIONS)
    r = r.option("startingOffsets", starting).option("failOnDataLoss", "true")
    if ending:
        r = r.option("endingOffsets", ending)
    if max_offsets:
        r = r.option("maxOffsetsPerTrigger", max_offsets)
    return r.load()


def batch_summary(spark, starting, ending):
    df = with_reason(parse(kafka_reader(spark, False, starting, ending))).cache()
    total = df.count()
    by_reason = {r["reason"] or "VALID": r["n"] for r in df.groupBy("reason").agg(F.count("*").alias("n")).collect()}
    valid = df.where("reason IS NULL")
    views = valid.where(F.col("e.collection") == "view_product_detail").count()
    distinct_ids = valid.select("e.id").distinct().count()
    out = {"messages": total, "by_reason": dict(sorted(by_reason.items())), "valid_views_incl_duplicates": views,
           "valid_distinct_ids": distinct_ids}
    print("INGEST|batch|" + json.dumps(out))
    return out


def stream_quarantine(spark, checkpoint, starting, available_now, max_offsets, trigger_s):
    totals = {"batches": 0, "rows": 0, "quarantined": 0}

    def sink(batch_df, batch_id):
        batch_df.persist()
        n = batch_df.count()
        q = write_quarantine(batch_df, batch_id)
        batch_df.unpersist()
        totals["batches"] += 1
        totals["rows"] += n
        totals["quarantined"] += q
        print(f"INGEST|stream|batch={batch_id} rows={n} quarantined={q}", flush=True)

    w = (with_reason(parse(kafka_reader(spark, True, starting, max_offsets=max_offsets)))
         .writeStream.queryName("quarantine").foreachBatch(sink).option("checkpointLocation", checkpoint))
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=f"{trigger_s} seconds")
    q = w.start()
    q.awaitTermination()
    print("INGEST|stream|totals=" + json.dumps(totals))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("mode", choices=["stream", "batch"])
    a.add_argument("--starting-offsets", default="earliest")
    a.add_argument("--ending-offsets", default=None)
    a.add_argument("--checkpoint", default="/data/checkpoints/quarantine")
    a.add_argument("--available-now", action="store_true")
    a.add_argument("--max-offsets", type=int, default=None)
    a.add_argument("--trigger-s", type=int, default=10)
    a.add_argument("--run", default=None, help="run_summary.json (path inside the container): its offset range "
                                               "sets --starting-offsets (and --ending-offsets in batch mode)")
    args = a.parse_args()
    if args.run:  # one run = its own offset range (avoids passing JSON through shells)
        s = json.load(open(args.run, encoding="utf-8"))
        topic = s["kafka"]["topic"]
        args.starting_offsets = json.dumps({topic: s["kafka"]["end_offsets_before"]})
        if args.mode == "batch":
            args.ending_offsets = json.dumps({topic: s["kafka"]["end_offsets_after"]})
        print(f"INGEST|offsets|start={args.starting_offsets} end={args.ending_offsets}")
    spark = SparkSession.builder.appName(f"glamira_ingest_{args.mode}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if args.mode == "batch":
        batch_summary(spark, args.starting_offsets, args.ending_offsets or "latest")
    else:
        stream_quarantine(spark, args.checkpoint, args.starting_offsets, args.available_now, args.max_offsets,
                          args.trigger_s)
    spark.stop()


if __name__ == "__main__":
    main()
