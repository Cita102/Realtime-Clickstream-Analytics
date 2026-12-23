"""Late-data and deduplication test: the behaviour of Spark that the pipeline design depends on.

Question 1: does Spark 3.5 accept withWatermark -> dropDuplicatesWithinWatermark(id) -> 1-hour window count
            in UPDATE output mode with foreachBatch?
Question 2: which operator drops a too-late row whose hourly window is still OPEN?

Deterministic micro-batches: JSON file source with maxFilesPerTrigger=1, so each fixture file is exactly one batch.
T0 = 2026-12-01 10:00:00 UTC. Spark >= 3.4 (SPARK-40925) uses TWO watermarks in batch k:
  eviction watermark   W(k)   = max event time of batches < k  - 10 min   (= progress.eventTime.watermark)
  late-row watermark   W(k-1) = the previous batch's eviction watermark  (rows with event time < W(k-1) are dropped)
So a row is "too late" only if it arrives at least one batch AFTER the batch whose watermark passed it.
(An earlier version of this test put f one batch earlier, and it was counted.)

  batch 0: a 10:05 p1, b 10:20 p1, c 10:30 p2                         W(1) = 10:20
  batch 1: c 10:30 p2 (duplicate id), d 10:25 p1 (late, within),
           e 11:00 p3                                                 W(2) = 10:50
  batch 2: g 10:55 p1  (>= any watermark; also proves [10:00,11:00) is open)   late-row wm = W(1) = 10:20
  batch 3: f 10:35 p1  (too late: 10:35 < W(2) = 10:50, but window [10:00,11:00) is still open, end 11:00 > 10:50)
  batch 4: h 09:30 p1  (too late AND its window [09:00,10:00) is closed)

Expected with dedup:    [10:00] p1 = a,b,d,g = 4 · p2 = 1 · [11:00] p3 = 1; f and h dropped by the DEDUP operator.
Negative control (no dedup, aggregation only): f is COUNTED (p1 = 5) and c counted twice (p2 = 2);
h is dropped by the AGGREGATION (its window has closed). A window aggregation drops late rows only per closed window.

Run: scripts/spark/run_local.sh tests/spark/check_late_data_dedup.py
"""
import json
import os
import shutil
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

T0 = 1796119200  # 2026-12-01 10:00:00 UTC
M = 60
BATCHES = [
    [("a", T0 + 5 * M, "p1"), ("b", T0 + 20 * M, "p1"), ("c", T0 + 30 * M, "p2")],
    [("c", T0 + 30 * M, "p2"), ("d", T0 + 25 * M, "p1"), ("e", T0 + 60 * M, "p3")],
    [("g", T0 + 55 * M, "p1")],
    [("f", T0 + 35 * M, "p1")],
    [("h", T0 - 30 * M, "p1")],
]
SCHEMA = StructType([StructField("id", StringType()), StructField("time_stamp", LongType()),
                     StructField("product_id", StringType())])
ROOT = "/tmp/late_data_dedup"


def write_fixtures():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(f"{ROOT}/in")
    for i, rows in enumerate(BATCHES):
        path = f"{ROOT}/in/batch_{i}.json"
        with open(path, "w") as f:
            for rid, ts, pid in rows:
                f.write(json.dumps({"id": rid, "time_stamp": ts, "product_id": pid}) + "\n")
        os.utime(path, (1_000_000 + i, 1_000_000 + i))  # file source orders by modification time


def run(spark, name, with_dedup):
    outputs = []

    def sink(df, batch_id):
        rows = sorted((r["window_start"], r["product_id"], r["views"]) for r in df.collect())
        outputs.append({"batch": batch_id, "rows": rows})

    s = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(f"{ROOT}/in")
         .withColumn("event_ts", F.col("time_stamp").cast("timestamp"))
         .withWatermark("event_ts", "10 minutes"))
    if with_dedup:
        s = s.dropDuplicatesWithinWatermark(["id"])
    agg = (s.groupBy(F.window("event_ts", "1 hour"), "product_id").count()
           .select(F.date_format("window.start", "HH:mm").alias("window_start"), "product_id",
                   F.col("count").alias("views")))
    q = (agg.writeStream.outputMode("update").foreachBatch(sink)
         .option("checkpointLocation", f"{ROOT}/ckpt_{name}").trigger(availableNow=True).start())
    q.awaitTermination()
    progress = []
    for p in q.recentProgress:
        progress.append({
            "batch": p["batchId"], "input": p["numInputRows"],
            "watermark": p.get("eventTime", {}).get("watermark"),
            "ops": [(o.get("operatorName"), o.get("numRowsDroppedByWatermark"), o.get("numRowsTotal"),
                     o.get("customMetrics", {}).get("numDroppedDuplicateRows"))
                    for o in p.get("stateOperators", [])]})
    return outputs, progress


def final_counts(outputs):
    last = {}
    for o in outputs:
        for w, pid, v in o["rows"]:
            last[(w, pid)] = v
    return dict(sorted(last.items()))


def main():
    spark = (SparkSession.builder.appName("late_data_dedup").config("spark.sql.shuffle.partitions", 2)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())   # the expected windows are in UTC
    spark.sparkContext.setLogLevel("WARN")
    print("LATE|spark_version|" + spark.version)
    write_fixtures()
    ok = True
    for name, dedup in (("dedup_then_window", True), ("window_only_control", False)):
        try:
            outputs, progress = run(spark, name, dedup)
        except Exception as e:  # noqa: BLE001 - an UnsupportedOperation here IS the test result
            print(f"LATE|{name}|EXCEPTION {type(e).__name__}: {str(e).splitlines()[0][:500]}")
            ok = False
            continue
        print(f"LATE|{name}|query ran in update mode")
        for o in outputs:
            print(f"LATE|{name}|foreachBatch batch={o['batch']} rows={o['rows']}")
        for p in progress:
            print(f"LATE|{name}|progress batch={p['batch']} input={p['input']} watermark={p['watermark']} "
                  f"ops(name, droppedByWatermark, rowsTotal, droppedDuplicates)={p['ops']}")
        final = final_counts(outputs)
        print(f"LATE|{name}|final={final}")
        if dedup:
            want = {("10:00", "p1"): 4, ("10:00", "p2"): 1, ("11:00", "p3"): 1}
            dedup_drops = sum((op[1] or 0) for p in progress for op in p["ops"] if "dedup" in (op[0] or "").lower())
            agg_drops = sum((op[1] or 0) for p in progress for op in p["ops"] if "dedup" not in (op[0] or "").lower())
            dup_drops = sum((op[3] or 0) for p in progress for op in p["ops"])
            print(f"LATE|{name}|dropped_by_watermark dedup_operator={dedup_drops} aggregation_operator={agg_drops} "
                  f"dropped_duplicates={dup_drops}")
            ok &= final == want and dedup_drops == 2 and agg_drops == 0 and dup_drops == 1
        else:
            want = {("10:00", "p1"): 5, ("10:00", "p2"): 2, ("11:00", "p3"): 1}
            agg_drops = sum((op[1] or 0) for p in progress for op in p["ops"])
            print(f"LATE|{name}|dropped_by_watermark aggregation_operator={agg_drops}")
            ok &= final == want and agg_drops == 1
        print(f"LATE|{name}|expected={want} -> {'MATCH' if final == want else 'MISMATCH'}")
    print("LATE|RESULT|" + ("PASS" if ok else "FAIL"))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    t = time.time()
    main()
    print(f"LATE|elapsed_s|{time.time() - t:.1f}")
