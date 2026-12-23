"""The replay plan is deterministic and injects exactly the anomalies the ground truth expects."""
import json
from collections import Counter

import pytest

from clickstream.kafka.replay_plan import INVALID_KINDS, Params, plan, summarize
from clickstream.rules import COURSE_FIELDS, VIEW

RUN_START = 1796119200
EVENTS = [
    {"id": f"id-{i}", "collection": VIEW if i % 2 == 0 else "view_listing_page", "product_id": str(1000 + i),
     "email_address": "person@example.com", "ip": "192.0.2.1", "device_id": f"dev-{i % 7}",
     "time_stamp": 1792379021 + 10 * i, "user_id_db": "42"}
    for i in range(400)
]
WITH_ANOMALIES = Params(run_start=RUN_START, invalid_pct=1.5, dup_pct=2, late_within_pct=1, late_beyond_pct=0.5)


@pytest.fixture(scope="module")
def records():
    return list(plan(EVENTS, WITH_ANOMALIES))


def test_same_parameters_give_the_same_plan_and_the_seed_changes_it():
    first = summarize(EVENTS, WITH_ANOMALIES)
    assert first == summarize(EVENTS, WITH_ANOMALIES)
    other_seed = Params(**{**first["params"], "seed": 7})
    assert summarize(EVENTS, other_seed)["plan_sha256"] != first["plan_sha256"]


def test_requested_share_of_each_anomaly(records):
    assert Counter(r["kind"] for r in records) == {
        "base": 394, "late_within": 4, "late_beyond": 2, "duplicate": 8,
        **{f"invalid:{kind}": 2 for kind in INVALID_KINDS}}


def test_records_are_sent_in_order(records):
    assert [r["send_at"] for r in records] == sorted(r["send_at"] for r in records)


def test_personal_data_is_removed(records):
    for r in records:
        assert b"person@example.com" not in r["value"]
        if r["kind"] != "invalid:INVALID_JSON":
            value = json.loads(r["value"])
            assert value["email"] == ""
            assert set(value) <= set(COURSE_FIELDS)


def test_duplicates_repeat_an_earlier_record(records):
    sent = {}
    for r in records:
        if r["kind"] == "duplicate":
            assert sent[r["id"]] == r["value"]
        elif r["id"]:
            sent[r["id"]] = r["value"]


def test_too_late_records_wait_until_the_watermark_has_passed_them(records):
    p = WITH_ANOMALIES
    late = [r for r in records if r["kind"] == "late_beyond"]
    assert late
    for r in late:
        assert r["trigger_ts"] >= r["event_ts"] + p.watermark_s + p.margin_s
        assert r["send_at"] >= r["trigger_ts"] + p.trigger_wait_s


def test_speedup_compresses_time_and_loops_get_new_ids():
    p = Params(run_start=RUN_START, speedup=10, loops=2)
    records = list(plan(EVENTS, p))
    assert len(records) == len({r["id"] for r in records}) == 2 * len(EVENTS)
    first_loop = [r for r in records if r["loop"] == 0]
    assert first_loop[0]["event_ts"] == RUN_START
    assert first_loop[-1]["event_ts"] == RUN_START + 10 * 399 // 10


def test_count_limits_the_number_of_base_events():
    assert summarize(EVENTS, Params(run_start=RUN_START, count=150))["by_kind"] == {"base": 150}
