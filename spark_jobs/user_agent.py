"""User-agent UDFs (course template, extended in G4).

Same semantics as clickstream/rules.py parse_ua (the ground truth): user_agents 2.2.0 / ua-parser 1.0.2 family
names; a missing or empty UA gives ('Unknown', 'Unknown', is_bot=False). lru_cache because the real data has only
~2,600 distinct UAs, so most rows are a cache hit on each Python worker.
"""
from functools import lru_cache

from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType, StringType, StructField, StructType
from user_agents import parse


@lru_cache(maxsize=10000)
def parse_ua(ua):
    """(browser_family, os_family, is_bot) for one user-agent string."""
    if not ua:
        return "Unknown", "Unknown", False
    u = parse(ua)
    return u.browser.family, u.os.family, bool(u.is_bot)


def parse_browser(ua):
    return parse_ua(ua)[0]


def parse_os(ua):
    return parse_ua(ua)[1]


def parse_is_bot(ua):
    return parse_ua(ua)[2]


UA_STRUCT = StructType([StructField("browser", StringType(), False), StructField("os", StringType(), False),
                        StructField("is_bot", BooleanType(), False)])

parse_browser_udf = udf(parse_browser, returnType=StringType())   # kept: used by the course test.py
parse_ua_udf = udf(parse_ua, returnType=UA_STRUCT)                # one call per row for browser, os and is_bot
