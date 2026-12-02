"""Check sql/reports.sql against a run's ground truth, without Spark.

1. Rebuild the run's counted view rows (same plan + G1 rules as expected_run.py).
2. Aggregate them into the 4 hourly tables exactly as Spark should (window_start, dims, is_bot -> views).
3. INSERT them inside a transaction, call every report function for the run's local day (both bot
   variants, all countries for r4, all products for r5), compare with runs/<id>/expected_<id>.json.
4. ROLLBACK: the tables are left as they were.

Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g3\\check_reports_sql.py runs\\<run_id>\\run_summary.json
"""
import json
import sys
from collections import Counter
from pathlib import Path

from psycopg2.extras import execute_values

from db import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g2"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g1"))
from expected_reports import view_rows  # noqa: E402
from expected_run import counted_events  # noqa: E402
from replay_plan import Params, load_source  # noqa: E402
from rules import iso_local  # noqa: E402


def aggregates(rows):
    prod, cs, ref, bo = Counter(), Counter(), Counter(), Counter()
    names = {}
    for r in rows:
        prod[(r["hour"], r["product_id"], r["bot"])] += 1
        cs[(r["hour"], r["country"][0], r["store_id"], r["bot"])] += 1
        names[r["country"][0]] = r["country"][1]
        ref[(r["hour"], r["referrer"], r["bot"])] += 1
        bo[(r["hour"], r["browser"], r["os"], r["bot"])] += 1
    return {
        "agg_product_views_hourly (window_start, product_id, is_bot, views)": [k + (v,) for k, v in prod.items()],
        "agg_country_store_views_hourly (window_start, country_code, country_name, store_id, is_bot, views)":
            [(h, c, names[c], s, b, v) for (h, c, s, b), v in cs.items()],
        "agg_referrer_views_hourly (window_start, referrer_url, is_bot, views)": [k + (v,) for k, v in ref.items()],
        "agg_browser_os_views_hourly (window_start, browser, os, is_bot, views)": [k + (v,) for k, v in bo.items()],
    }


def hourly(rows3):
    """[(hour_local naive, key, views)] -> {key: {hour '+07:00' iso: views}} like expected_*.json"""
    out = {}
    for h, k, v in rows3:
        out.setdefault(k, {})[h.isoformat() + "+07:00"] = v
    return {k: dict(sorted(d.items())) for k, d in sorted(out.items())}


def main():
    summary_path = Path(sys.argv[1])
    s = json.loads(summary_path.read_text(encoding="utf-8"))
    exp = json.loads((summary_path.parent / f"expected_{s['run_id']}.json").read_text(encoding="utf-8"))
    if len(exp["local_dates"]) != 1:
        sys.exit("run spans more than one local day; this check compares one day")
    day = exp["local_dates"][0]
    events, _ = load_source()
    rows, _ = view_rows(counted_events(events, Params(**s["params"])))
    tables = aggregates(rows)

    conn = connect()
    results = []
    try:
        with conn.cursor() as cur:
            for t, data in tables.items():
                execute_values(cur, f"INSERT INTO {t} VALUES %s", data, page_size=5000)
                print(f"inserted {len(data):>6} rows into {t.split(' ')[0]} (inside the transaction)")

            def q(sql, *args):
                cur.execute(sql, args)
                return cur.fetchall()

            def check(name, got, want):
                results.append(got == want)
                print(f"  {name:<44} {'EQUAL' if got == want else 'DIFFERENT'}")
                if got != want:
                    print("    got: ", str(got)[:300])
                    print("    want:", str(want)[:300])

            t0 = q("SELECT * FROM r0_view_totals(%s)", day)[0]
            check("r0 totals (all, bots, humans)", t0,
                  (exp["views"]["all_traffic"], exp["views"]["is_bot_true"], exp["views"]["is_bot_false"]))
            for variant, bots in (("humans_only", False), ("all_traffic", True)):
                e = exp[variant]
                print(f"[{variant}] day={day}")
                check("r1 top 10 products",
                      [list(r) for r in q("SELECT * FROM r1_top_products(%s, %s)", day, bots)],
                      [[r["product_id"], r["name"], r["views"]] for r in e["r1_top10_products_today"]["rows"]])
                check("r2 top 10 countries",
                      [list(r) for r in q("SELECT * FROM r2_top_countries(%s, %s)", day, bots)],
                      [[r["country_code"], r["country_name"], r["views"]] for r in e["r2_top10_countries_today"]["rows"]])
                check("r3 top 5 referrers",
                      [list(r) for r in q("SELECT * FROM r3_top_referrers(%s, %s)", day, bots)],
                      [[r["referrer_url"], r["views"]] for r in e["r3_top5_referrers_today"]["rows"]])
                r4 = {c: [{"store_id": st, "views": v} for st, v in q("SELECT * FROM r4_country_stores(%s, %s, %s)",
                                                                       c, day, bots)]
                      for c in e["r4_stores_by_country_today"]}
                check(f"r4 stores, all {len(r4)} countries", r4, e["r4_stores_by_country_today"])
                r5 = {}
                for pid in e["r5_hourly_views_per_product"]:
                    hrs = {h.isoformat() + "+07:00": v for h, v in q("SELECT * FROM r5_product_hourly(%s, %s, %s)",
                                                                     pid, day, bots) if v}
                    r5[pid] = dict(sorted(hrs.items()))
                check(f"r5 hourly, all {len(r5)} products (non-zero hours)", r5, e["r5_hourly_views_per_product"])
                zero_filled = len(q("SELECT * FROM r5_product_hourly(%s, %s, %s)", next(iter(r5)), day, bots))
                check("r5 zero-fill: 24 rows per product", zero_filled, 24)
                check("r6 hourly per browser",
                      hourly(q("SELECT * FROM r6_browser_hourly(%s, %s)", day, bots)), e["r6_hourly_views_per_browser"])
                check("r6 hourly per os",
                      hourly(q("SELECT * FROM r6_os_hourly(%s, %s)", day, bots)), e["r6_hourly_views_per_os"])
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("SELECT (SELECT count(*) FROM agg_product_views_hourly) + (SELECT count(*) FROM agg_country_store_views_hourly)"
                        " + (SELECT count(*) FROM agg_referrer_views_hourly) + (SELECT count(*) FROM agg_browser_os_views_hourly)")
            print("after ROLLBACK, rows in the 4 aggregate tables:", cur.fetchone()[0])
        conn.close()
    print(f"RESULT: {'PASS' if all(results) else 'FAIL'} ({sum(results)}/{len(results)} checks equal)")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
