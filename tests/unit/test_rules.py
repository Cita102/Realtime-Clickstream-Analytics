"""Business rules shared by the ground truth and the Spark job."""
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from clickstream import rules

KAFKA_TS = 1796119200  # 2026-12-01 10:00:00 UTC


def event(**changes):
    e = {"id": "e1", "collection": rules.VIEW, "product_id": "104414", "time_stamp": KAFKA_TS, **changes}
    return {k: v for k, v in e.items() if v is not ...}


@pytest.mark.parametrize("changes, reason", [
    ({}, None),
    ({"id": ...}, "MISSING_ID"),
    ({"id": "  "}, "MISSING_ID"),
    ({"id": "\t"}, None),                              # Spark's trim() strips spaces only
    ({"time_stamp": ...}, "MISSING_TIME_STAMP"),
    ({"time_stamp": str(KAFKA_TS)}, "INVALID_JSON"),   # wrong JSON type: Spark marks the record corrupt
    ({"time_stamp": True}, "INVALID_JSON"),
    ({"product_id": ...}, "MISSING_PRODUCT_ID"),
    ({"product_id": "PID-1"}, "NON_NUMERIC_PRODUCT_ID"),
    ({"product_id": "١٢٣"}, "NON_NUMERIC_PRODUCT_ID"),
    ({"product_id": 104414}, None),
    ({"collection": "view_listing_page", "product_id": ...}, None),
])
def test_reject_reason(changes, reason):
    assert rules.reject_reason(event(**changes)) == reason


@pytest.mark.parametrize("offset_s, reason", [
    (5 * 60, None),
    (5 * 60 + 1, "TIME_STAMP_OUT_OF_RANGE"),
    (-7 * 86400, None),
    (-7 * 86400 - 1, "TIME_STAMP_OUT_OF_RANGE"),
])
def test_event_time_is_checked_against_the_kafka_timestamp(offset_s, reason):
    assert rules.reject_reason(event(time_stamp=KAFKA_TS + offset_s), kafka_ts=KAFKA_TS) == reason


@pytest.mark.parametrize("raw", [None, "", "{\"id\": ", "[1, 2]", "3"])
def test_values_that_are_not_json_objects(raw):
    assert rules.reason_for_raw(raw) == "INVALID_JSON"


def test_valid_raw_value():
    assert rules.reason_for_raw(json.dumps(event()), KAFKA_TS) is None


@pytest.mark.parametrize("url, expected", [
    ("https://www.google.com/search?q=ring#top", "https://www.google.com/search"),
    ("https://www.facebook.com/?fbclid=abc", "https://www.facebook.com/"),
    ("", "(direct)"),
    ("   ", "(direct)"),
    (None, "(direct)"),
])
def test_normalize_referrer(url, expected):
    assert rules.normalize_referrer(url) == expected


@pytest.mark.parametrize("ua, expected", [
    (None, ("Unknown", "Unknown", False)),
    ("", ("Unknown", "Unknown", False)),
    ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
     ("Chrome", "Windows", False)),
])
def test_parse_ua(ua, expected):
    assert rules.parse_ua(ua) == expected


def test_crawlers_are_flagged():
    assert rules.parse_ua("Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)")[2] is True


def test_country_maps_library_sentinels_and_errors_to_unknown(monkeypatch):
    records = {"192.0.2.1": ("DE", "Germany"), "192.0.2.2": ("-", "-"), "x": ("INVALID IP ADDRESS",) * 2}

    def get_all(ip):
        code, name = records[ip]   # KeyError stands for an exception inside the library
        return SimpleNamespace(country_short=code, country_long=name)

    monkeypatch.setattr(rules, "_ip_db", SimpleNamespace(get_all=get_all))
    rules._country_cached.cache_clear()
    assert rules.country("192.0.2.1") == ("DE", "Germany")
    assert [rules.country(ip) for ip in ("192.0.2.2", "x", "raises", "", None)] == [rules.UNKNOWN_COUNTRY] * 5
    rules._country_cached.cache_clear()


def test_hour_start_is_the_utc_window_and_iso_local_is_utc_plus_7():
    start = rules.hour_start_utc(KAFKA_TS + 3599)
    assert start == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    assert rules.iso_local(start) == "2026-12-01T17:00:00+07:00"
