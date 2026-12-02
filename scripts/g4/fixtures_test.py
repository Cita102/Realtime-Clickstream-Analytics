"""G4 fixture test: parse + validate (spark_jobs.validate) on hand-made Kafka rows. Prints a results table.

Run: scripts/g4/run_local.sh scripts/g4/fixtures_test.py
"""
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import BinaryType, IntegerType, LongType, StructField, StructType, TimestampType

from spark_jobs.validate import parse, with_reason

sys.path.insert(0, "/project/scripts/g1")
from rules import reason_for_raw  # noqa: E402  (the ground truth's rules: parity check, G4 should-fix 6)

K = 1796119200  # Kafka timestamp of every fixture: 2026-12-01 10:00:00 UTC
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36"


def ev(**over):
    d = {"id": "f-ok", "api_version": "1.0", "collection": "view_product_detail",
         "current_url": "https://www.glamira.de/x.html", "device_id": "dev-1", "email": "", "ip": "8.8.8.8",
         "local_time": "2026-12-01 17:00:00", "option": [{"option_label": "alloy", "value_label": "white"}],
         "product_id": "104414", "referrer_url": "https://www.google.com/", "store_id": "6",
         "time_stamp": K, "user_agent": UA}
    for k, v in over.items():
        if v is _DROP:
            d.pop(k, None)
        else:
            d[k] = v
    return json.dumps(d)


_DROP = object()
FIXTURES = [  # (name, raw value or None, expected reason or None = valid)
    ("valid view", ev(), None),
    ("bad JSON (truncated)", ev()[:60], "INVALID_JSON"),
    ("JSON array, not an object", "[1, 2, 3]", "INVALID_JSON"),
    ("empty value", "", "INVALID_JSON"),
    ("null value", None, "INVALID_JSON"),
    ("no id", ev(id=_DROP), "MISSING_ID"),
    ("empty id", ev(id="  "), "MISSING_ID"),
    ("no time_stamp", ev(time_stamp=_DROP), "MISSING_TIME_STAMP"),
    ("time_stamp as JSON string", ev(time_stamp=str(K)), "INVALID_JSON"),   # schema mismatch
    ("time_stamp as float", ev(time_stamp=K + 0.5), "INVALID_JSON"),
    ("time_stamp as boolean", ev(time_stamp=True), "INVALID_JSON"),
    ("tab-only id (Spark trim strips spaces only)", ev(id="\t"), None),
    ("product_id in Arabic-Indic digits", ev(product_id="١٢٣"), "NON_NUMERIC_PRODUCT_ID"),
    ("future ts (+10 min vs Kafka ts)", ev(time_stamp=K + 600), "TIME_STAMP_OUT_OF_RANGE"),
    ("near-future ts (+4 min)", ev(time_stamp=K + 240), None),
    ("old ts (-8 days)", ev(time_stamp=K - 8 * 86400), "TIME_STAMP_OUT_OF_RANGE"),
    ("late but < 7 days (-30 min)", ev(time_stamp=K - 1800), None),
    ("view without product_id", ev(product_id=_DROP), "MISSING_PRODUCT_ID"),
    ("view with empty product_id", ev(product_id=""), "MISSING_PRODUCT_ID"),
    ("view with non-numeric product_id", ev(product_id="PID-104414"), "NON_NUMERIC_PRODUCT_ID"),
    ("view with product_id as JSON number", ev(product_id=104414), None),
    ("listing page without product_id", ev(collection="view_listing_page", product_id=_DROP), None),
    ("IPv6 ip (kept; country XX in G5)", ev(ip="2001:db8::1"), None),
    ("private ip 10.0.0.1 (kept; XX in G5)", ev(ip="10.0.0.1"), None),
    ("option as object", ev(option={"alloy": "", "diamond": ""}), None),
    ("extra unknown field", json.dumps({**json.loads(ev()), "user_id_db": "x"}), None),
    ("missing user_agent", ev(user_agent=_DROP), None),
]

KAFKA_SCHEMA = StructType([StructField("partition", IntegerType()), StructField("offset", LongType()),
                           StructField("timestamp", TimestampType()), StructField("key", BinaryType()),
                           StructField("value", BinaryType())])


def main():
    spark = SparkSession.builder.appName("g4_fixtures").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    kts = datetime.fromtimestamp(K, timezone.utc)
    rows = [(0, i, kts, b"dev-1", None if v is None else v.encode()) for i, (_, v, _) in enumerate(FIXTURES)]
    out = with_reason(parse(spark.createDataFrame(rows, KAFKA_SCHEMA))).orderBy("kafka_offset").collect()
    ok = True
    print("FIX|#|fixture|expected|spark|rules.py|parsed time_stamp|parsed product_id|option (raw text, 40 chars)|result")
    for r, (name, raw, want) in zip(out, FIXTURES):
        e = r["e"]
        got = r["reason"]
        ground = reason_for_raw(raw, K)
        res = "PASS" if got == want and ground == got else "FAIL"
        ok &= res == "PASS"
        opt = (e["option"] or "")[:40] if e is not None else ""
        print(f"FIX|{r['kafka_offset']}|{name}|{want or 'valid'}|{got or 'valid'}|{ground or 'valid'}|"
              f"{e['time_stamp'] if e is not None else None}|{e['product_id'] if e is not None else None}|{opt}|{res}")
    print("FIX|RESULT|" + ("PASS" if ok else "FAIL"))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
