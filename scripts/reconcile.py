"""Reconcile the pipeline's Postgres output for one replay run against that run's ground truth.

Checks (G5 acceptance):
  1. every report function in sql/reports.sql (both bot variants, all countries, all products) == expected_<run>.json
  2. rows per aggregate table == the offline aggregation of the same plan (scripts/g3/check_reports_sql.aggregates)
  3. events_quarantine by reason == injected invalid records
  4. per aggregate query: dedup-operator dropped duplicates == injected duplicates,
     dedup-operator dropped-by-watermark == injected too-late, aggregation-operator dropped-by-watermark == 0
  5. country_name consistency (G3 should-fix 3): 0 country codes with more than one name
  6. Spark started at the run's first offsets
Late-test validity: the too-late result is VALID only if the dedup counts
match or, if they don't, the progress log shows no batch exceeded the trigger interval; otherwise NOT VALID.

Usage (from 99-project):
  .venv\\Scripts\\python.exe scripts\\reconcile.py runs\\<run_id>\\run_summary.json runs\\<label>\\spark_progress.jsonl
"""
import datetime
import json
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path

HERE = Path(__file__).resolve().parent
for sub in ("g3", "g2", "g1"):
    sys.path.insert(0, str(HERE / sub))
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / "dashboard"))
import data as dash  # noqa: E402  (the dashboard's data-access layer, G7)
from spark_jobs.metrics import real_batches  # noqa: E402  (pure Python, no Spark needed)
from check_reports_sql import aggregates, hourly  # noqa: E402
from db import connect  # noqa: E402
from expected_reports import view_rows  # noqa: E402
from expected_run import counted_events  # noqa: E402
from replay_plan import Params, load_source  # noqa: E402

TABLE_OF = {"agg_product": "agg_product_views_hourly", "agg_country_store": "agg_country_store_views_hourly",
            "agg_referrer": "agg_referrer_views_hourly", "agg_browser_os": "agg_browser_os_views_hourly"}
TRIGGER_MS = 10_000
results = []


def check(name, got, want, show=True):
    ok = got == want
    results.append(ok)
    print(f"  {name:<58} {'EQUAL' if ok else 'DIFFERENT'}" + (f"  ({got})" if show and ok else ""))
    if not ok:
        print("    got: ", str(got)[:400])
        print("    want:", str(want)[:400])
    return ok


def compare_reports(cur, exp, day):
    def q(sql, *args):
        cur.execute(sql, args)
        return cur.fetchall()

    t0 = q("SELECT * FROM r0_view_totals(%s)", day)[0]
    check("r0 totals (all, bots, humans)", t0,
          (exp["views"]["all_traffic"], exp["views"]["is_bot_true"], exp["views"]["is_bot_false"]))
    for variant, bots in (("humans_only", False), ("all_traffic", True)):
        e = exp[variant]
        print(f" [{variant}] day={day}")
        check("r1 top 10 products", [list(r) for r in q("SELECT * FROM r1_top_products(%s, %s)", day, bots)],
              [[r["product_id"], r["name"], r["views"]] for r in e["r1_top10_products_today"]["rows"]], show=False)
        check("r2 top 10 countries", [list(r) for r in q("SELECT * FROM r2_top_countries(%s, %s)", day, bots)],
              [[r["country_code"], r["country_name"], r["views"]] for r in e["r2_top10_countries_today"]["rows"]],
              show=False)
        check("r3 top 5 referrers", [list(r) for r in q("SELECT * FROM r3_top_referrers(%s, %s)", day, bots)],
              [[r["referrer_url"], r["views"]] for r in e["r3_top5_referrers_today"]["rows"]], show=False)
        r4 = {c: [{"store_id": s, "views": v} for s, v in q("SELECT * FROM r4_country_stores(%s, %s, %s)", c, day, bots)]
              for c in e["r4_stores_by_country_today"]}
        check(f"r4 stores, all {len(r4)} countries", r4, e["r4_stores_by_country_today"], show=False)
        r5 = {pid: dict(sorted({h.isoformat() + "+07:00": v for h, v in
                                q("SELECT * FROM r5_product_hourly(%s, %s, %s)", pid, day, bots) if v}.items()))
              for pid in e["r5_hourly_views_per_product"]}
        check(f"r5 hourly, all {len(r5)} products", r5, e["r5_hourly_views_per_product"], show=False)
        check("r6 hourly per browser", hourly(q("SELECT * FROM r6_browser_hourly(%s, %s)", day, bots)),
              e["r6_hourly_views_per_browser"], show=False)
        check("r6 hourly per os", hourly(q("SELECT * FROM r6_os_hourly(%s, %s)", day, bots)),
              e["r6_hourly_views_per_os"], show=False)


def compare_dashboard(exp, day):
    """The exact functions the Streamlit widgets call, for both bot variants, against the run's ground truth.
    'All data' (day=None) must equal the day result while an experiment holds a single local day."""
    single_day = len(exp["local_dates"]) == 1
    with closing(dash.connect()) as conn:
        d = datetime.date.fromisoformat(day)
        check("dash.totals", tuple(dash.totals(conn, d)),
              (exp["views"]["all_traffic"], exp["views"]["is_bot_true"], exp["views"]["is_bot_false"]))
        for variant, bots in (("humans_only", False), ("all_traffic", True)):
            e = exp[variant]
            print(f" [{variant}]")
            r1 = [[r["product_id"], r["name"], r["views"]] for r in e["r1_top10_products_today"]["rows"]]
            r2 = [[r["country_code"], r["country_name"], r["views"]] for r in e["r2_top10_countries_today"]["rows"]]
            r3 = [[r["referrer_url"], r["views"]] for r in e["r3_top5_referrers_today"]["rows"]]
            check("dash.top_products (R1)", [list(r) for r in dash.top_products(conn, d, bots)], r1, show=False)
            check("dash.top_countries (R2)", [list(r) for r in dash.top_countries(conn, d, bots)], r2, show=False)
            check("dash.top_referrers (R3, N=5)", [list(r) for r in dash.top_referrers(conn, d, bots)], r3, show=False)
            check("dash.countries_with_views == R4 countries",
                  sorted(c for c, _ in dash.countries_with_views(conn, d, bots)), sorted(e["r4_stores_by_country_today"]),
                  show=False)
            check("dash.products_with_views == R5 products",
                  sorted(p for p, _ in dash.products_with_views(conn, d, bots)), sorted(e["r5_hourly_views_per_product"]),
                  show=False)
            for scope in ([d, None] if single_day else [d]):
                label = "day" if scope else "ALL DATA"
                r4 = {c: [{"store_id": s, "views": v} for s, v in dash.country_stores(conn, c, scope, bots)]
                      for c in e["r4_stores_by_country_today"]}
                check(f"dash.country_stores (R4), {label}, all {len(r4)} countries", r4,
                      e["r4_stores_by_country_today"], show=False)
                check(f"dash.browser_hourly (R6), {label}", hourly(dash.browser_hourly(conn, scope, bots)),
                      e["r6_hourly_views_per_browser"], show=False)
                check(f"dash.os_hourly (R6), {label}", hourly(dash.os_hourly(conn, scope, bots)),
                      e["r6_hourly_views_per_os"], show=False)
            if single_day:
                check("dash.top_countries (R2), ALL DATA", [list(r) for r in dash.top_countries(conn, None, bots)], r2,
                      show=False)
            r5 = {p: dict(sorted({h.isoformat() + "+07:00": v for h, v in dash.product_hourly(conn, p, d, bots) if v}.items()))
                  for p in e["r5_hourly_views_per_product"]}
            check(f"dash.product_hourly (R5), all {len(r5)} products", r5, e["r5_hourly_views_per_product"], show=False)


def load_progress(path):
    """Real batches only, one record per (query, batch): the same rule the pipeline uses for pipeline_batch_metrics
    (spark_jobs/metrics.py real_batches)."""
    return real_batches(json.loads(line) for line in open(path, encoding="utf-8"))


def main():
    summary_path, progress_path = Path(sys.argv[1]), Path(sys.argv[2])
    s = json.loads(summary_path.read_text(encoding="utf-8"))
    exp = json.loads((summary_path.parent / f"expected_{s['run_id']}.json").read_text(encoding="utf-8"))
    day = exp["local_dates"][0]
    ops = exp["operations"]
    print(f"run {s['run_id']}  plan {s['plan_sha256'][:12]}…  acked={s['acked']}  local day={day}")

    conn = connect()
    with conn.cursor() as cur:
        # the tables hold one experiment at a time; refuse to compare another run against them
        cur.execute("SELECT name, run_id FROM experiment ORDER BY started_at DESC LIMIT 1")
        latest = cur.fetchone()
        if not latest or latest[1] != s["run_id"]:
            sys.exit(f"REFUSED: the tables hold experiment {latest} but this summary is run {s['run_id']}")
        print(f"0. tables hold experiment {latest[0]!r}, run {latest[1]}: matches")

        print("1. reports vs expected")
        compare_reports(cur, exp, day)

        print("2. rows per aggregate table vs offline aggregation")
        events, _ = load_source()
        rows, _ = view_rows(counted_events(events, Params(**s["params"])))
        for spec, data in aggregates(rows).items():
            t = spec.split(" ")[0]
            cur.execute(f"SELECT count(*), coalesce(sum(views), 0) FROM {t}")
            n, v = cur.fetchone()
            check(f"{t} rows / sum(views)", (n, int(v)), (len(data), sum(r[-1] for r in data)))

        print("3. quarantine by reason")
        cur.execute("SELECT reason, count(*) FROM events_quarantine GROUP BY 1 ORDER BY 1")
        check("events_quarantine", dict(cur.fetchall()),
              {k.replace("quarantine_", ""): v for k, v in sorted(ops.items()) if k.startswith("quarantine_")})

        print("5. country_name consistency")
        cur.execute("SELECT country_code FROM agg_country_store_views_hourly GROUP BY 1 HAVING count(DISTINCT country_name) > 1")
        check("country codes with more than one name", cur.fetchall(), [])
    conn.close()

    print("4. dedup / watermark drops per query (from the Spark progress log)")
    prog = load_progress(progress_path)
    for qname in ["quarantine", *TABLE_OF]:
        check(f"{qname}: progress log covers all Kafka records (sum of numInputRows)",
              sum(p["input"] for (qn, _), p in prog.items() if qn == qname), s["acked"])
    late_ok = True
    for qname in TABLE_OF:
        # only batches that read rows: Spark's idle progress events carry the NEXT batch id with 0 input rows but
        # repeat the previous batch's operator metrics, so including them double-counts that batch's drops
        batches = [p for (qn, _), p in prog.items() if qn == qname]
        dups = sum((o["dups"] or 0) for p in batches for o in p["ops"] if o["op"] == "dedupeWithinWatermark")
        late_dedup = sum((o["late"] or 0) for p in batches for o in p["ops"] if o["op"] == "dedupeWithinWatermark")
        late_agg = sum((o["late"] or 0) for p in batches for o in p["ops"] if o["op"] != "dedupeWithinWatermark")
        check(f"{qname}: dropped duplicates (dedup operator)", dups, ops.get("dedup_dropped", 0))
        late_ok &= check(f"{qname}: dropped by watermark (dedup operator)", late_dedup, ops.get("watermark_dropped", 0))
        check(f"{qname}: dropped by watermark (aggregation operator)", late_agg, 0)

    data_batches = [p for p in prog.values() if p["input"]]
    slow = [p for p in data_batches if (p["dur_ms"] or 0) > TRIGGER_MS]
    max_rows = Counter()
    for p in data_batches:
        max_rows[p["query"]] = max(max_rows[p["query"]], p["input"])
    print(f"   batches with data: {len(data_batches)}; max batch duration ms: "
          f"{max((p['dur_ms'] or 0) for p in data_batches) if data_batches else None}; "
          f"batches over the {TRIGGER_MS} ms trigger: {len(slow)}; max rows per batch: {dict(max_rows)}")
    validity = "VALID" if late_ok or not slow else "NOT VALID (Spark lagged: a trigger and its late row may share a batch)"
    print(f"   late-data test: {validity}")

    print("6. Spark start offsets vs the run's first offsets")
    firsts = sorted((p for (qn, _), p in prog.items() if qn == "quarantine"), key=lambda p: p["batch"])
    # with startingOffsets=latest, batch 0 has startOffset null and endOffset = the offsets the stream starts from
    start = (firsts[0]["start"] or firsts[0]["end"]) if firsts else None
    if isinstance(start, str):
        start = json.loads(start)
    want = {s["kafka"]["topic"]: dict(sorted(s["kafka"]["end_offsets_before"].items()))}
    if start:
        start = {t: dict(sorted(m.items())) for t, m in start.items()}
    check("Spark's first offsets == run end_offsets_before", start, want)

    print("7. pipeline_batch_metrics: one row per real batch (G6)")
    conn = connect()
    with conn.cursor() as cur:
        cur.execute("SELECT query_name, batch_id, input_rows, e2e_p50_ms FROM pipeline_batch_metrics")
        table = {(q, b): (n, p50) for q, b, n, p50 in cur.fetchall()}
    conn.close()
    check(f"rows == real batches in the progress log (same {len(prog)} keys)", sorted(table), sorted(prog), show=False)
    check("input_rows per batch == progress numInputRows",
          {k: v[0] for k, v in table.items()}, {k: p["input"] for k, p in prog.items()}, show=False)
    missing = [k for k, v in table.items() if k[0] == "agg_product" and v[1] is None]
    check("agg_product rows without e2e latency", missing, [])

    print("8. dashboard data functions (dashboard/data.py) vs expected (G7)")
    compare_dashboard(exp, day)

    print(f"RESULT: {'PASS' if all(results) else 'FAIL'} ({sum(results)}/{len(results)} checks equal); late-data test {validity}")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
