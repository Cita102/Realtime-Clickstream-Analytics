"""Enrichment UDF: country (IP2Location BIN), browser / os / is_bot (user agent), normalized referrer.

One business rule, one definition: country and referrer come from clickstream/rules.py (shipped in --py-files as
module `rules`), the UA from spark_jobs/user_agent.py (parity-tested against rules.py in G4: 0 / 2,642 differences).
One Python UDF call per row returns all six values (fewer Python round trips than six UDFs).
"""
from pyspark import SparkFiles
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

BIN_NAME = "IP2LOCATION-LITE-DB5.BIN"   # shipped with spark-submit --files

ENRICH_STRUCT = StructType([
    StructField("country_code", StringType(), False), StructField("country_name", StringType(), False),
    StructField("browser", StringType(), False), StructField("os", StringType(), False),
    StructField("is_bot", BooleanType(), False), StructField("referrer_url", StringType(), False),
])

_ready = False


def _enrich(ip, ua, referrer):
    global _ready
    from clickstream import rules      # imported on the worker
    from spark_jobs.user_agent import parse_ua
    if not _ready:                    # once per Python worker: point rules at the local copy of the BIN
        rules.set_bin_path(SparkFiles.get(BIN_NAME))
        _ready = True
    code, name = rules.country(ip)
    b, o, bot = parse_ua(ua)
    return code, name, b, o, bot, rules.normalize_referrer(referrer)


enrich_udf = udf(_enrich, ENRICH_STRUCT)
