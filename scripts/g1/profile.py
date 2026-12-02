"""G1 profile of the frozen real export -> data/real/profile.json (+ a readable summary on stdout).

PII: IPs and email addresses are only ever counted, never printed or written.
Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g1\\profile.py
"""
import csv
import json
import re
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone

from rules import (COURSE_FIELDS, EXPORT, PRODUCTS_CSV, REAL_NAME, VIEW, as_spark_string, country,
                   normalize_referrer, parse_ua, read_events, reject_reason)

PII = {"ip", "email_address", "user_id_db"}


def json_type(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "string"
    if isinstance(v, list):
        return "array"
    if isinstance(v, dict):
        return "object:" + ",".join(sorted(v)) if any(k.startswith("$") for k in v) else "object"
    return type(v).__name__


def pct(a, b):
    return round(100.0 * a / b, 2) if b else 0.0


def quantile(sorted_vals, q):
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def main():
    events = list(read_events())
    n = len(events)
    views = [e for e in events if e.get("collection") == VIEW]
    out = {"events": n, "views_view_product_detail": len(views)}

    # --- per-field profile: the 14 course fields first, then every extra field in the data
    all_keys = Counter(k for e in events for k in e)
    course_real = [REAL_NAME.get(f, f) for f in COURSE_FIELDS]
    extra = sorted(k for k in all_keys if k not in course_real)
    fields = {}
    for key in course_real + extra:
        present = [e[key] for e in events if key in e]
        types = Counter(json_type(v) for v in present)
        distinct = len({json.dumps(v, sort_keys=True) for v in present})
        fields[key] = {
            "course_field": next((f for f in COURSE_FIELDS if REAL_NAME.get(f, f) == key), None),
            "present": len(present), "missing": n - len(present),
            "null": types.get("null", 0),
            "empty_string": sum(1 for v in present if v == ""),
            "types": dict(types.most_common()),
            "distinct": distinct,
        }
    out["fields"] = fields

    # --- option shapes
    opt = Counter()
    for e in events:
        v = e.get("option")
        if isinstance(v, list):
            opt["array_empty" if not v else "array_of_" + ",".join(sorted({json_type(x) for x in v}))] += 1
        else:
            opt[json_type(v)] += 1
    out["option_shapes"] = dict(opt.most_common())

    # --- local_time format and offset vs time_stamp
    shape = Counter(re.sub(r"\d", "d", e["local_time"]) if isinstance(e.get("local_time"), str)
                    else json_type(e.get("local_time")) for e in events)
    offsets, store_offsets = Counter(), defaultdict(set)
    for e in events:
        lt, ts = e.get("local_time"), e.get("time_stamp")
        if isinstance(lt, str) and isinstance(ts, int):
            try:
                local = datetime.strptime(lt, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            except ValueError:
                offsets["unparseable"] += 1
                continue
            off_min = round((local.timestamp() - ts) / 60)
            offsets[f"{off_min / 60:+g}h"] += 1
            store_offsets[e.get("store_id")].add(off_min)
    out["local_time"] = {"shapes": dict(shape.most_common()),
                         "offset_local_minus_utc": dict(offsets.most_common()),
                         "stores_with_more_than_one_offset": sum(1 for s in store_offsets.values() if len(s) > 1)}

    # --- ids
    ids = Counter(as_spark_string(e.get("id")) for e in events)
    out["ids"] = {"distinct": len(ids), "duplicated_ids": sum(1 for c in ids.values() if c > 1),
                  "_id_equals_id": sum(1 for e in events if e.get("_id") == e.get("id"))}

    # --- arrival rate over the real window (1-second buckets, zeros included)
    ts = sorted(e["time_stamp"] for e in events if isinstance(e.get("time_stamp"), int))
    per_sec = Counter(ts)
    series = sorted(per_sec.get(t, 0) for t in range(ts[0], ts[-1] + 1))
    span = ts[-1] - ts[0] + 1
    per_min = sorted(Counter(t // 60 for t in ts).values())
    out["rate"] = {"window_seconds": span,
                   "window_utc": [datetime.fromtimestamp(ts[0], timezone.utc).isoformat(),
                                  datetime.fromtimestamp(ts[-1], timezone.utc).isoformat()],
                   "events_per_sec_avg": round(len(ts) / span, 3),
                   "events_per_sec_p50": quantile(series, 0.50), "events_per_sec_p95": quantile(series, 0.95),
                   "events_per_sec_p99": quantile(series, 0.99), "events_per_sec_max": series[-1],
                   "seconds_with_zero_events": series.count(0),
                   "events_per_min_min": per_min[0], "events_per_min_max": per_min[-1],
                   "out_of_order_pairs_in_mongo_order": "n/a (export is sorted by time_stamp)"}

    # --- view validity (the quarantine rules), product overlap with the catalog
    reasons = Counter(reject_reason(e) or "VALID" for e in views)
    valid = [e for e in views if reject_reason(e) is None]
    with open(PRODUCTS_CSV, encoding="utf-8", newline="") as f:
        catalog = {r["product_id"] for r in csv.DictReader(f)}
    pids = Counter(as_spark_string(e["product_id"]) for e in valid)
    in_cat = {p for p in pids if p in catalog}
    out["views_validity"] = dict(reasons.most_common())
    out["product_id"] = {"distinct_in_valid_views": len(pids), "distinct_in_catalog": len(in_cat),
                         "distinct_pct_in_catalog": pct(len(in_cat), len(pids)),
                         "views_in_catalog": sum(pids[p] for p in in_cat),
                         "views_pct_in_catalog": pct(sum(pids[p] for p in in_cat), len(valid)),
                         "product_id_json_types_all_events": fields["product_id"]["types"]}

    # --- IP resolvability (all events and views); sentinel shares from the raw library answer
    import IP2Location
    from rules import BIN_PATH
    db = IP2Location.IP2Location(str(BIN_PATH))
    raw_code = Counter()
    for e in events:
        ip = as_spark_string(e.get("ip"))
        if not ip:
            raw_code["<missing/empty>"] += 1
            continue
        try:
            c = db.get_country_short(ip)
        except Exception as ex:  # noqa: BLE001
            c = f"<exception {type(ex).__name__}>"
        raw_code[c if c in {"-", "INVALID IP ADDRESS", "IPV6 ADDRESS MISSING IN IPV4 BIN"} or c.startswith("<")
                 else "resolved"] += 1
    v_country = Counter(country(e.get("ip")) for e in valid)
    out["ip"] = {"all_events": {k: {"n": v, "pct": pct(v, n)} for k, v in raw_code.most_common()},
                 "valid_views_unknown_XX": v_country.get(("XX", "Unknown"), 0),
                 "valid_views_distinct_countries": len(v_country),
                 "ipv6_share_all_events": pct(sum(1 for e in events if ":" in str(e.get("ip") or "")), n)}

    # --- user agents
    ua_all = Counter(as_spark_string(e.get("user_agent")) for e in events)
    parsed = {ua: parse_ua(ua) for ua in ua_all}
    br, os_, bots_all = Counter(), Counter(), 0
    for ua, c in ua_all.items():
        b, o, bot = parsed[ua]
        br[b] += c
        os_[o] += c
        bots_all += c if bot else 0
    vb = Counter(parse_ua(as_spark_string(e.get("user_agent")))[0] for e in valid)
    v_bots = Counter(parse_ua(as_spark_string(e.get("user_agent")))[0] for e in valid
                     if parse_ua(as_spark_string(e.get("user_agent")))[2])
    out["user_agent"] = {"distinct": len(ua_all),
                         "browser_other_pct_all": pct(br.get("Other", 0), n),
                         "os_other_pct_all": pct(os_.get("Other", 0), n),
                         "browser_top15_all": br.most_common(15), "os_top10_all": os_.most_common(10),
                         "bots_all_events": {"n": bots_all, "pct": pct(bots_all, n)},
                         "bots_valid_views": {"n": sum(v_bots.values()), "pct": pct(sum(v_bots.values()), len(valid))},
                         "bot_families_valid_views": v_bots.most_common(10),
                         "browser_top10_valid_views": vb.most_common(10)}

    # --- referrer
    raw_ref = Counter(as_spark_string(e.get("referrer_url")) for e in valid)
    norm_ref = Counter(normalize_referrer(e.get("referrer_url")) for e in valid)
    out["referrer_url"] = {"distinct_raw_valid_views": len(raw_ref), "distinct_normalized_valid_views": len(norm_ref),
                           "top10_normalized_valid_views": norm_ref.most_common(10)}

    # --- store and country x store
    stores_all = Counter(as_spark_string(e.get("store_id")) for e in events)
    pairs = Counter((country(e.get("ip"))[0], as_spark_string(e.get("store_id"))) for e in valid)
    out["store_id"] = {"distinct_all_events": len(stores_all),
                       "distinct_valid_views": len({s for _, s in pairs}),
                       "store_id_json_types": fields["store_id"]["types"],
                       "country_store_pairs_valid_views": len(pairs),
                       "top10_country_store_pairs": [[c, s, k] for (c, s), k in pairs.most_common(10)]}

    out_path = EXPORT.parent / "profile.json"
    out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    # --- readable summary (no PII)
    print(f"events={n} views={len(views)} valid_views={len(valid)} -> {out_path.relative_to(EXPORT.parents[2])}")
    print("\nFIELD                         course?  present  missing   null  empty  distinct  types")
    for k, v in fields.items():
        if k == "_id":
            continue
        print(f"{k:<29} {('yes' if v['course_field'] else '-'):<7} {v['present']:>8} {v['missing']:>8} {v['null']:>6} "
              f"{v['empty_string']:>6} {v['distinct']:>9}  {v['types']}")
    for key in ("option_shapes", "local_time", "ids", "rate", "views_validity", "product_id", "ip",
                "user_agent", "referrer_url", "store_id"):
        print(f"\n[{key}] {json.dumps(out[key], ensure_ascii=False)}")


if __name__ == "__main__":
    main()
