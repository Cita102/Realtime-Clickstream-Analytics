"""Spark side of the UA parity test: the pipeline UDF (spark_jobs/user_agent.py parse_ua_udf) runs on
executors in the project conda env (Linux, Python 3.10) over every distinct UA, and must equal the host ground truth
(data/real/ua_parity_host.json) for browser, os and is_bot. Acceptance: zero differences.

Run: scripts/spark/run_local.sh tests/spark/check_ua_parity.py
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.user_agent import parse_ua_udf


def main():
    host = json.load(open("/project/data/real/ua_parity_host.json", encoding="utf-8"))
    spark = SparkSession.builder.appName("g4_ua_parity").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = spark.createDataFrame([(ua,) for ua in host], "ua string").repartition(4)
    got = {r["ua"]: [r["p"]["browser"], r["p"]["os"], r["p"]["is_bot"]]
           for r in df.select("ua", parse_ua_udf(F.when(F.col("ua") != "", F.col("ua"))).alias("p")).collect()}
    import platform

    def worker_env(_):
        import importlib.metadata as m
        import platform as pf
        import sys as s
        yield (pf.python_version(), pf.system(), s.executable,
               m.version("user-agents"), m.version("ua-parser"), m.version("ua-parser-builtins"))

    workers = sorted(set(df.rdd.mapPartitions(worker_env).collect()))
    print(f"UA|driver_python|{platform.python_version()}")
    print(f"UA|worker_env (python, os, executable, user-agents, ua-parser, ua-parser-builtins)|{workers}")
    diffs = {"browser": 0, "os": 0, "is_bot": 0}
    examples = []
    for ua, want in host.items():
        g = got[ua]
        for i, k in enumerate(("browser", "os", "is_bot")):
            if g[i] != want[i]:
                diffs[k] += 1
                if len(examples) < 5:
                    examples.append({"ua": ua[:80], "field": k, "host": want[i], "spark": g[i]})
    print(f"UA|distinct_uas|host={len(host)} spark={len(got)}")
    print(f"UA|bots|host={sum(v[2] for v in host.values())} spark={sum(v[2] for v in got.values())}")
    print("UA|differences|" + json.dumps(diffs))
    for ex in examples:
        print("UA|example|" + json.dumps(ex))
    ok = len(got) == len(host) and sum(diffs.values()) == 0
    print("UA|RESULT|" + ("PASS" if ok else "FAIL"))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
