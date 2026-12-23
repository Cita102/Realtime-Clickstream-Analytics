"""Offline ground truth: ranking and report totals."""
from collections import Counter
from datetime import datetime, timezone

from clickstream.ground_truth.expected_reports import build, top

HOUR = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)


def row(product_id, country=("DE", "Germany"), store="6", bot=False):
    return {"product_id": product_id, "country": country, "store_id": store, "referrer": "(direct)",
            "browser": "Chrome", "os": "Windows", "bot": bot, "hour": HOUR}


def test_top_breaks_ties_by_key_and_reports_ties_at_the_cutoff():
    head, ties = top(Counter({"b": 2, "a": 2, "c": 5, "d": 2}), 2)
    assert head == [("c", 5), ("a", 2)]
    assert ties == ["b", "d"]


def test_build_counts_every_row_once_in_every_report():
    rows = [row("1"), row("1"), row("2", country=("SE", "Sweden"), store="4")]
    out = build(rows, names={"1": "Ring"})
    assert out["total_views"] == 3
    assert set(out["checks"].values()) == {3}
    assert out["r1_top10_products_today"]["rows"] == [
        {"product_id": "1", "name": "Ring", "views": 2}, {"product_id": "2", "name": "Not in catalog", "views": 1}]
    assert out["r4_stores_by_country_today"] == {
        "DE": [{"store_id": "6", "views": 2}], "SE": [{"store_id": "4", "views": 1}]}
    assert out["r5_hourly_views_per_product"]["1"] == {"2026-12-01T17:00:00+07:00": 2}
