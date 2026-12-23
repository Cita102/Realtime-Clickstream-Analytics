"""Run every report function for one day and both bot variants; print row counts and the first rows.

Usage (from the repository root):  python -m clickstream.serving.run_reports [YYYY-MM-DD] [country] [product_id]
Defaults: today in Asia/Ho_Chi_Minh, DE, 90736.
"""
import sys

from clickstream.db import connect


def main():
    day = sys.argv[1] if len(sys.argv) > 1 else None
    country = sys.argv[2] if len(sys.argv) > 2 else "DE"
    product = sys.argv[3] if len(sys.argv) > 3 else "90736"
    conn = connect()
    with conn.cursor() as cur:
        cur.execute("SELECT vn_today(), now()")
        print("vn_today, now:", cur.fetchone())
        calls = [("r0_view_totals", f"r0_view_totals({_d(day)})")]
        for bots in ("false", "true"):
            calls += [
                (f"r1 bots={bots}", f"r1_top_products({_d(day)}, {bots})"),
                (f"r2 bots={bots}", f"r2_top_countries({_d(day)}, {bots})"),
                (f"r3 bots={bots}", f"r3_top_referrers({_d(day)}, {bots})"),
                (f"r4 {country} bots={bots}", f"r4_country_stores(%(c)s, {_d(day)}, {bots})"),
                (f"r5 {product} bots={bots}", f"r5_product_hourly(%(p)s, {_d(day)}, {bots})"),
                (f"r6 browser bots={bots}", f"r6_browser_hourly({_d(day)}, {bots})"),
                (f"r6 os bots={bots}", f"r6_os_hourly({_d(day)}, {bots})"),
            ]
        for label, call in calls:
            cur.execute(f"SELECT * FROM {call}", {"c": country, "p": product})
            rows = cur.fetchall()
            print(f"{label:<26} rows={len(rows):<3} first={rows[:3]}")
    conn.close()


def _d(day):
    return f"DATE '{day}'" if day else "vn_today()"


if __name__ == "__main__":
    main()
