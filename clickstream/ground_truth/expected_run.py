"""Per-run ground truth: runs/<run_id>/run_summary.json -> runs/<run_id>/expected_<run_id>.json

Regenerates the replay plan from the summary's params, checks the plan SHA-256 against the summary, then
applies the rules (clickstream/rules.py + expected_reports.build) to the records Spark should count:
  counted:  base, late_within (at its moved-back event time)
  excluded: invalid:* (quarantine), duplicate (dedup), late_beyond (watermark)
Also writes the expected operational counts (quarantine by reason, dedup drops, watermark drops).

Usage (from the repository root):
  python -m clickstream.ground_truth.expected_run runs/<run_id>/run_summary.json
  python -m clickstream.ground_truth.expected_run --self-test
"""
import argparse
import json
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from clickstream.ground_truth.expected_reports import RULES, build, product_names, view_rows
from clickstream.kafka.replay_plan import Params, load_source, plan, summarize
from clickstream.rules import EXPORT


def counted_events(events, p):
    for r in plan(events, p):
        if r["kind"] in ("base", "late_within"):
            yield json.loads(r["value"])


def expected(events, p, names):
    rows, rejected = view_rows(counted_events(events, p))
    ops = Counter()
    for r in plan(events, p):
        if r["kind"].startswith("invalid:"):
            ops["quarantine_" + r["kind"].split(":")[1]] += 1
        elif r["kind"] == "duplicate":
            ops["dedup_dropped"] += 1
            ops["dedup_dropped_views"] += r["is_view"]
        elif r["kind"] == "late_beyond":
            ops["watermark_dropped"] += 1
            ops["watermark_dropped_views"] += r["is_view"]
    bots = sum(1 for r in rows if r["bot"])
    return {"rules": {**RULES, "ranking": "views DESC, key ASC"}, "rejected_views": dict(rejected), "operations": dict(ops),
            "views": {"all_traffic": len(rows), "is_bot_true": bots, "is_bot_false": len(rows) - bots},
            "all_traffic": build(rows, names), "humans_only": build([r for r in rows if not r["bot"]], names)}


def relabel(obj, delta):
    """Shift every '+07:00' hour key of the r5/r6 dicts by delta (for the self-test)."""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if isinstance(k, str) and k.endswith("+07:00") and "T" in k:
                k = (datetime.fromisoformat(k) + delta).isoformat()
            out[k] = relabel(v, delta)
        return out
    return obj


def self_test(events, names):
    """speedup=1, run_start = orig_min + whole hours, no anomalies: must equal the original-window truth
    (expected_reports.json) with its hours relabelled."""
    original = json.loads((EXPORT.parent / "expected_reports.json").read_text(encoding="utf-8"))
    delta_h = 1000
    p = Params(run_start=events[0]["time_stamp"] + delta_h * 3600, speedup=1.0)
    exp = expected(events, p, names)
    ok = True
    for variant in ("all_traffic", "humans_only"):
        for key in ("total_views", "r1_top10_products_today", "r2_top10_countries_today", "r3_top5_referrers_today",
                    "r4_stores_by_country_today", "r5_hourly_views_per_product", "r6_hourly_views_per_browser",
                    "r6_hourly_views_per_os", "checks"):
            same = exp[variant][key] == relabel(original[variant][key], timedelta(hours=delta_h))
            ok &= same
            print(f"self-test {variant:<11} {key:<30} {'EQUAL' if same else 'DIFFERENT'}")
    print("SELF-TEST:", "PASS" if ok else "FAIL")
    return ok


def main():
    a = argparse.ArgumentParser()
    a.add_argument("summary", nargs="?")
    a.add_argument("--self-test", action="store_true")
    args = a.parse_args()
    events, sha = load_source()
    names = product_names()
    if args.self_test:
        sys.exit(0 if self_test(events, names) else 1)

    path = Path(args.summary)
    s = json.loads(path.read_text(encoding="utf-8"))
    if s["source_sha256"] != sha:
        sys.exit("source file differs from the one the run used")
    p = Params(**s["params"])
    again = summarize(events, p, version=s.get("plan_version", "v1"))  # the first runs predate the version field
    if again["plan_sha256"] != s["plan_sha256"]:
        sys.exit(f"plan SHA-256 mismatch: {again['plan_sha256']} vs summary {s['plan_sha256']}")
    if s.get("acked") is not None and s["acked"] != s["records"]:
        print(f"WARNING: acked {s['acked']} != planned records {s['records']}: Kafka does not hold the full plan")

    exp = {"run_id": s["run_id"], "plan_sha256": s["plan_sha256"], "local_dates": s["local_dates"],
           **expected(events, p, names)}
    out = path.parent / f"expected_{s['run_id']}.json"
    out.write_text(json.dumps(exp, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print("plan SHA-256 verified:", s["plan_sha256"])
    print("views:", exp["views"], "| operations:", exp["operations"], "| rejected_views:", exp["rejected_views"])
    for v in ("all_traffic", "humans_only"):
        e = exp[v]
        print(f"{v}: total={e['total_views']} days={e['local_days']} checks_all_equal="
              f"{len(set(e['checks'].values())) == 1 and e['total_views'] in e['checks'].values()}")
        print("  R1:", [(r["product_id"], r["views"]) for r in e["r1_top10_products_today"]["rows"][:5]], "...")
    print("->", out)


if __name__ == "__main__":
    main()
