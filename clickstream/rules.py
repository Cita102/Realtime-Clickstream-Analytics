"""Business rules shared by the data profile, the offline ground truth and the Spark job.

Written in plain Python so the expected results can be computed without Spark. Country and referrer rules run
inside the Spark UDF as they are; validation is re-implemented in spark_jobs/validate.py. Spark-specific behaviour
that matters for equality is mirrored on purpose and confirmed by tests/spark/check_validation_fixtures.py:
  - `from_json` with an explicit schema: a StringType field holding a JSON number yields its
    text ("104414"); a LongType field holding a JSON string or float yields NULL.

Ranking tie-break everywhere (offline, SQL, dashboard): ORDER BY views DESC, <key> ASC.
It matters on the real data (report 2: GB = IT = 547).
"""
import json
import re
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

PROJECT = Path(__file__).resolve().parents[1]
EXPORT = PROJECT / "data" / "real" / "product_view.jsonl"
BIN_PATH = PROJECT / "data" / "raw" / "IP2LOCATION-LITE-DB5.BIN"
PRODUCTS_CSV = PROJECT / "data" / "reference" / "products.csv"

VIEW = "view_product_detail"
VN_TZ = timezone(timedelta(hours=7))  # Asia/Ho_Chi_Minh, no DST
IP_SENTINELS = {"-", "INVALID IP ADDRESS", "IPV6 ADDRESS MISSING IN IPV4 BIN"}
UNKNOWN_COUNTRY = ("XX", "Unknown")

# The 14 fields of the course schema. The real data names `email` as `email_address`.
COURSE_FIELDS = ["id", "api_version", "collection", "current_url", "device_id", "email", "ip",
                 "local_time", "option", "product_id", "referrer_url", "store_id", "time_stamp",
                 "user_agent"]
REAL_NAME = {"email": "email_address"}


def read_events(path=EXPORT):
    with open(path, encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def as_spark_string(v):
    """Value Spark's from_json gives for a StringType field."""
    if v is None:
        return None
    if isinstance(v, str):
        return v
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)  # 104414 -> "104414", true -> "true"


def as_spark_long(v):
    """Value Spark's from_json gives for a LongType field: only JSON integers survive."""
    return v if isinstance(v, int) and not isinstance(v, bool) else None


MAX_AGE_S = 7 * 24 * 3600   # TIME_STAMP_OUT_OF_RANGE, relative to the Kafka timestamp
MAX_FUTURE_S = 5 * 60


def reject_reason(e, kafka_ts=None):
    """Quarantine reason code, or None if valid. Same checks and order as spark_jobs/validate.py
    (one business rule, one definition; parity-tested in tests/spark/check_validation_fixtures.py)."""
    ts_raw = e.get("time_stamp")
    if ts_raw is not None and as_spark_long(ts_raw) is None:
        return "INVALID_JSON"        # schema mismatch: Spark's PERMISSIVE from_json marks the whole record corrupt
    rid = as_spark_string(e.get("id"))
    if rid is None or rid.strip(" ") == "":   # Spark trim() strips spaces only
        return "MISSING_ID"
    if ts_raw is None:
        return "MISSING_TIME_STAMP"
    if kafka_ts is not None and (ts_raw < kafka_ts - MAX_AGE_S or ts_raw > kafka_ts + MAX_FUTURE_S):
        return "TIME_STAMP_OUT_OF_RANGE"
    if e.get("collection") == VIEW:
        pid = as_spark_string(e.get("product_id"))
        if not pid:
            return "MISSING_PRODUCT_ID"
        if not re.fullmatch(r"[0-9]+", pid):  # ASCII digits only, like Spark's ^[0-9]+$ (str.isdigit accepts '١٢٣')
            return "NON_NUMERIC_PRODUCT_ID"
    return None


def reason_for_raw(raw, kafka_ts=None):
    """Reason for a raw Kafka value (text): INVALID_JSON if it is not a JSON object, else reject_reason."""
    try:
        e = json.loads(raw) if raw else None
    except ValueError:
        return "INVALID_JSON"
    if not isinstance(e, dict):
        return "INVALID_JSON"
    return reject_reason(e, kafka_ts)


def normalize_referrer(url):
    """Drop query string and fragment (they carry click ids); empty or missing = '(direct)'."""
    s = as_spark_string(url)
    if not s or not s.strip():
        return "(direct)"
    p = urlsplit(s.strip())
    return urlunsplit((p.scheme, p.netloc, p.path, "", ""))


_ip_db = None
_bin_path = BIN_PATH


def set_bin_path(path):
    """Spark workers point this at SparkFiles.get(<BIN>) before the first lookup (the BIN ships via --files)."""
    global _bin_path
    _bin_path = path


def country(ip):
    """(country_code, country_name) from the IP2Location BIN; sentinels and errors -> XX/Unknown.
    The BIN is opened lazily, once per process (one Python worker on Spark)."""
    global _ip_db
    if _ip_db is None:
        import IP2Location
        _ip_db = IP2Location.IP2Location(str(_bin_path))
    s = as_spark_string(ip)
    if not s:
        return UNKNOWN_COUNTRY
    return _country_cached(s)


@cache
def _country_cached(ip):
    try:
        rec = _ip_db.get_all(ip)
    except Exception:  # malformed input can raise inside the library
        return UNKNOWN_COUNTRY
    code, name = rec.country_short, rec.country_long
    if code is None or code in IP_SENTINELS or name in IP_SENTINELS:
        return UNKNOWN_COUNTRY
    return code, name


@cache
def parse_ua(ua):
    """(browser_family, os_family, is_bot). Missing or empty UA -> ('Unknown', 'Unknown', False)."""
    if not ua:
        return "Unknown", "Unknown", False
    from user_agents import parse
    u = parse(ua)
    return u.browser.family, u.os.family, bool(u.is_bot)


def hour_start_utc(ts):
    """Start of the 1-hour tumbling window (UTC) that contains unix-seconds `ts`."""
    return datetime.fromtimestamp(ts - ts % 3600, tz=timezone.utc)


def iso_local(dt):
    return dt.astimezone(VN_TZ).isoformat()
