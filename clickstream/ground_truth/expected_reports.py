"""Offline ground truth for the 6 course reports over the ORIGINAL real window -> data/real/expected_reports.json.

Plain Python, no Spark. The Spark output for an unshifted replay of the export must equal these numbers
(G5/G7 reconciliation). Two variants are written because the bot policy is an owner decision (G1):
  all_traffic  - every valid view_product_detail event (course definition of a view)
  humans_only  - same, minus user agents that user_agents/ua-parser flag as bots
"Today" = the Asia/Ho_Chi_Minh day; the whole real window falls on 2026-10-19 (+07).
Ranking: views desc, then key asc. `cutoff_ties` = items beyond N with the same views as item N.

Usage (from the repository root):  python -m clickstream.ground_truth.expected_reports
"""
import csv
import hashlib
import json
from collections import Counter, defaultdict

from clickstream.rules import (EXPORT, PRODUCTS_CSV, VIEW, as_spark_long, as_spark_string, country, hour_start_utc,
                               iso_local, normalize_referrer, parse_ua, read_events, reject_reason)


def top(counter, n):
    ranked = sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))
    head = ranked[:n]
    ties = [k for k, v in ranked[n:] if head and v == head[-1][1]]
    return head, ties


def hourly(nested):
    """{key: Counter(hour_dt)} -> {key: {hour_local_iso: views}} with sorted keys."""
    return {k: {iso_local(h): c for h, c in sorted(v.items())} for k, v in sorted(nested.items())}


def build(rows, names):
    product, country_c, ref = Counter(), Counter(), Counter()
    country_store = defaultdict(Counter)
    product_hour, browser_hour, os_hour = defaultdict(Counter), defaultdict(Counter), defaultdict(Counter)
    days = Counter()
    for r in rows:
        h = r["hour"]
        days[iso_local(h)[:10]] += 1
        product[r["product_id"]] += 1
        country_c[r["country"]] += 1
        country_store[r["country"][0]][r["store_id"]] += 1
        ref[r["referrer"]] += 1
        product_hour[r["product_id"]][h] += 1
        browser_hour[r["browser"]][h] += 1
        os_hour[r["os"]][h] += 1

    p_top, p_ties = top(product, 10)
    c_top, c_ties = top(Counter({f"{c}|{n}": v for (c, n), v in country_c.items()}), 10)
    r_top, r_ties = top(ref, 5)
    return {
        "total_views": len(rows),
        "local_days": dict(days),
        "r1_top10_products_today": {
            "rows": [{"product_id": p, "name": names.get(p, "Not in catalog"), "views": v} for p, v in p_top],
            "cutoff_ties": p_ties},
        "r2_top10_countries_today": {
            "rows": [{"country_code": k.split("|")[0], "country_name": k.split("|")[1], "views": v} for k, v in c_top],
            "cutoff_ties": c_ties},
        "r3_top5_referrers_today": {"rows": [{"referrer_url": k, "views": v} for k, v in r_top], "cutoff_ties": r_ties},
        "r4_stores_by_country_today": {
            c: [{"store_id": s, "views": v} for s, v in sorted(st.items(), key=lambda kv: (-kv[1], kv[0]))]
            for c, st in sorted(country_store.items())},
        "r5_hourly_views_per_product": hourly(product_hour),
        "r6_hourly_views_per_browser": hourly(browser_hour),
        "r6_hourly_views_per_os": hourly(os_hour),
        "checks": {
            "sum_r1_all_products": sum(product.values()),
            "sum_r2_all_countries": sum(country_c.values()),
            "sum_r3_all_referrers": sum(ref.values()),
            "sum_r4_all_country_stores": sum(sum(s.values()) for s in country_store.values()),
            "sum_r5": sum(sum(v.values()) for v in product_hour.values()),
            "sum_r6_browser": sum(sum(v.values()) for v in browser_hour.values()),
            "sum_r6_os": sum(sum(v.values()) for v in os_hour.values()),
        },
    }


def product_names():
    with open(PRODUCTS_CSV, encoding="utf-8", newline="") as f:
        return {r["product_id"]: r["name"] for r in csv.DictReader(f)}


def view_rows(events):
    """Valid view events -> enriched rows (the unit every report counts), plus reject counts."""
    rows, rejected = [], Counter()
    for e in events:
        if e.get("collection") != VIEW:
            continue
        reason = reject_reason(e)
        if reason:
            rejected[reason] += 1
            continue
        b, o, bot = parse_ua(as_spark_string(e.get("user_agent")))
        rows.append({"product_id": as_spark_string(e["product_id"]), "country": country(e.get("ip")),
                     "store_id": as_spark_string(e.get("store_id")) or "(none)",
                     "referrer": normalize_referrer(e.get("referrer_url")),
                     "browser": b, "os": o, "bot": bot, "hour": hour_start_utc(as_spark_long(e["time_stamp"]))})
    return rows, rejected


RULES = {
            "view": "collection == 'view_product_detail' AND valid (id, integer time_stamp, numeric product_id)",
            "today": "Asia/Ho_Chi_Minh (+07:00) calendar day; hours are 1-hour tumbling windows on time_stamp (UTC), "
                     "labelled in +07",
            "country": "IP2Location LITE DB5; '-', 'INVALID IP ADDRESS', 'IPV6 ADDRESS MISSING IN IPV4 BIN' -> XX/Unknown",
            "referrer": "query string and fragment removed; empty -> '(direct)'",
            "browser_os": "user_agents 2.2.0 / ua-parser 1.0.2 family names; empty UA -> 'Unknown'",
            "bots": "user_agents is_bot (ua-parser device family 'Spider')",
            "dedup": "by id (no duplicate ids exist in the export)",
            "ranking": "views DESC, key ASC",
}


def main():
    names = product_names()
    rows, rejected = view_rows(read_events())

    out = {
        "source": {"file": "data/real/product_view.jsonl",
                   "sha256": hashlib.sha256(EXPORT.read_bytes()).hexdigest()},
        "rules": {
            "view": "collection == 'view_product_detail' AND valid (id, integer time_stamp, numeric product_id)",
            "today": "Asia/Ho_Chi_Minh (+07:00) calendar day; hours are 1-hour tumbling windows on time_stamp (UTC), "
                     "labelled in +07",
            "country": "IP2Location LITE DB5; '-', 'INVALID IP ADDRESS', 'IPV6 ADDRESS MISSING IN IPV4 BIN' -> XX/Unknown",
            "referrer": "query string and fragment removed; empty -> '(direct)'",
            "browser_os": "user_agents 2.2.0 / ua-parser 1.0.2 family names; empty UA -> 'Unknown'",
            "bots": "user_agents is_bot (ua-parser device family 'Spider')",
            "dedup": "by id (no duplicate ids exist in the export)",
        },
        "rejected_views": dict(rejected),
        "all_traffic": build(rows, names),
        "humans_only": build([r for r in rows if not r["bot"]], names),
    }
    path = EXPORT.parent / "expected_reports.json"
    path.write_text(json.dumps(out, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")

    for variant in ("all_traffic", "humans_only"):
        v = out[variant]
        print(f"\n===== {variant}: total_views={v['total_views']} days={v['local_days']}")
        print("checks:", v["checks"])
        print("R1 top10 products:", [(r["product_id"], r["views"]) for r in v["r1_top10_products_today"]["rows"]],
              "ties:", v["r1_top10_products_today"]["cutoff_ties"])
        print("R2 top10 countries:", [(r["country_code"], r["views"]) for r in v["r2_top10_countries_today"]["rows"]],
              "ties:", v["r2_top10_countries_today"]["cutoff_ties"])
        print("R3 top5 referrers:", [(r["referrer_url"], r["views"]) for r in v["r3_top5_referrers_today"]["rows"]],
              "ties:", v["r3_top5_referrers_today"]["cutoff_ties"])
        r4 = v["r4_stores_by_country_today"]
        print(f"R4 countries={len(r4)}; e.g. DE:", r4.get("DE", [])[:5], " VN:", r4.get("VN", [])[:5])
        top_p = v["r1_top10_products_today"]["rows"][0]["product_id"]
        print(f"R5 products={len(v['r5_hourly_views_per_product'])}; top product {top_p}:",
              v["r5_hourly_views_per_product"][top_p])
        print("R6 browsers:", {k: sum(h.values()) for k, h in sorted(v["r6_hourly_views_per_browser"].items(),
                                                                   key=lambda kv: -sum(kv[1].values()))[:6]})
        print("R6 os:", {k: sum(h.values()) for k, h in sorted(v["r6_hourly_views_per_os"].items(),
                                                              key=lambda kv: -sum(kv[1].values()))[:6]})
    print("\nrejected_views:", out["rejected_views"], "->", path.relative_to(EXPORT.parents[2]))


if __name__ == "__main__":
    main()
