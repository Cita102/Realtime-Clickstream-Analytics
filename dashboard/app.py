"""Glamira streaming dashboard (G7). Every report widget reads through dashboard/data.py -> sql/reports.sql.

Start (from the repository root):  .venv\\Scripts\\streamlit.exe run dashboard\\app.py --server.port 8501
"""
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # `streamlit run` puts only dashboard/ on the path
from dashboard import data  # noqa: E402

st.set_page_config(page_title="Glamira streaming", layout="wide")
st.title("Glamira product views: real-time reports")

# ---------------------------------------------------------------- controls (outside the auto-refresh fragment)
with closing(data.connect()) as c:
    today = data.vn_today(c)
    days = data.data_days(c)

st.sidebar.header("Controls")
day = st.sidebar.date_input("Day (Asia/Ho_Chi_Minh)", value=today, help="Reports 1, 2, 3, 5 always use this day.")
include_bots = st.sidebar.toggle("Include crawlers (bots)", value=False,
                                 help="Off = humans only (default). On = all traffic, the course-literal answer.")
scope = st.sidebar.radio("Reports 4 and 6 cover", ["Selected day", "All data"],
                         help="The course brief names no day for reports 4 and 6, so both views are offered.")
top_n = st.sidebar.slider("Report 3: Top-N referrers", min_value=3, max_value=20, value=5)
st.sidebar.caption("Days with data: " + (", ".join(f"{d} ({v} views)" for d, v in days) if days else "none"))
st.sidebar.caption("Refreshes every 10 s.")
day46 = None if scope == "All data" else day


def bar(df, x, y, horizontal=True):
    st.bar_chart(df, x=x, y=y, horizontal=horizontal, sort=False)


@st.fragment(run_every=10)
def dashboard():
    with closing(data.connect()) as conn:
        render(conn)


TRIGGER_S = 10
VN = timezone(timedelta(hours=7))


def health_line(exp, run_id, last_at, rows_1m, p50, p95, dur):
    """One status line. Idle (last batch older than 3 x trigger): say so instead of showing a stale latency,
    which would otherwise read as the system's latency."""
    head = f"**Pipeline** · experiment `{exp or '-'}` (run `{run_id or '-'}`)"
    if last_at is None:
        return f"{head} · no batch metrics yet"
    age = (datetime.now(timezone.utc) - last_at).total_seconds()
    if age > 3 * TRIGGER_S:
        return (f"{head} · **pipeline idle since {last_at.astimezone(VN):%H:%M} (+07)** "
                f"(last batch {age / 60:.0f} min ago; latency is only shown while data flows)")
    lat = (f"e2e latency **p50 {p50 / 1000:.1f} s / p95 {p95 / 1000:.1f} s** at a {TRIGGER_S} s trigger"
           if p50 is not None else "e2e latency not measured in this run")
    return (f"{head} · last batch **{age:.0f} s ago** · Kafka rows in the last minute **{rows_1m:,}** · "
            f"last agg_product batch: {lat}, duration **{(dur or 0) / 1000:.1f} s**")


def render(conn):
    views_all, views_bots, views_humans = data.totals(conn, day)
    share = f"{100.0 * views_bots / views_all:.1f}%" if views_all else "n/a"
    st.info(
        "**Data provenance:** real Glamira tracking events (67,808 events collected from the course's Kafka feed on "
        "2026-10-19, 3 h 16 min), **replayed** with re-keyed ids and timestamps shifted to now; email addresses removed. "
        "A view = `collection = view_product_detail`.  \n"
        f"**Showing {'all traffic (humans + crawlers)' if include_bots else 'humans only'}.** "
        f"Crawler share of views on {day}: **{share}** ({views_bots:,} of {views_all:,}; humans {views_humans:,})."
    )
    if not views_all:
        st.warning(f"No views on {day}. Days with data: " + (", ".join(str(d) for d, _ in data.data_days(conn)) or "none"))

    exp, run_id, last_at, rows_1m, p50, p95, dur = data.health(conn)
    # Pipeline-health strip: one plain line, readable at any width (metric tiles truncate on narrow screens)
    st.markdown(health_line(exp, run_id, last_at, rows_1m, p50, p95, dur))

    t1, t2, t3, t4, t5, t6 = st.tabs(["1 · Top products", "2 · Top countries", "3 · Top referrers",
                                      "4 · Stores by country", "5 · Product by hour", "6 · Browser / OS by hour"])
    with t1:
        df = pd.DataFrame(data.top_products(conn, day, include_bots), columns=["product_id", "name", "views"])
        st.subheader(f"Top 10 products by views, {day}")
        if len(df):
            bar(df.assign(label=df.product_id + " · " + df.name.str.slice(0, 40)), "label", "views")
        # st.table wraps text, so full product names stay readable under the (truncated) chart labels
        st.table(df.assign(rank=range(1, len(df) + 1)).set_index("rank"))
    with t2:
        df = pd.DataFrame(data.top_countries(conn, day, include_bots), columns=["country_code", "country", "views"])
        st.subheader(f"Top 10 countries by views, {day}")
        if len(df):
            bar(df, "country", "views")
        st.dataframe(df, hide_index=True, width="stretch")
    with t3:
        df = pd.DataFrame(data.top_referrers(conn, day, include_bots, top_n), columns=["referrer_url", "views"])
        st.subheader(f"Top {top_n} referrers by views, {day}")
        if len(df):
            bar(df, "referrer_url", "views")
        st.dataframe(df, hide_index=True, width="stretch")
    with t4:
        countries = data.countries_with_views(conn, day46, include_bots)
        st.subheader(f"Stores by views for one country, {day46 or 'all data'}")
        if countries:
            pick = st.selectbox("Country", countries, format_func=lambda c: f"{c[0]} · {c[1]}", key="r4_country")
            df = pd.DataFrame(data.country_stores(conn, pick[0], day46, include_bots), columns=["store_id", "views"])
            bar(df.assign(store=("store " + df.store_id)), "store", "views")
            st.dataframe(df, hide_index=True, width="stretch")
    with t5:
        products = data.products_with_views(conn, day, include_bots)
        st.subheader(f"Hourly views of one product, {day} (local hours)")
        if products:
            pick = st.selectbox("Product (products with views on this day, most viewed first)", products,
                                format_func=lambda p: f"{p[0]} · {p[1][:60]}", key="r5_product")
            df = pd.DataFrame(data.product_hourly(conn, pick[0], day, include_bots), columns=["hour", "views"])
            st.bar_chart(df, x="hour", y="views")
            st.dataframe(df[df.views > 0], hide_index=True, width="stretch")
    with t6:
        st.subheader(f"Hourly views per browser and per OS, {day46 or 'all data'} (local hours)")
        for label, rows, key in (("browser", data.browser_hourly(conn, day46, include_bots), "browser"),
                                 ("os", data.os_hourly(conn, day46, include_bots), "os")):
            df = pd.DataFrame(rows, columns=["hour", key, "views"])
            st.markdown(f"**Per {label}**")
            if len(df):
                wide = df.pivot_table(index="hour", columns=key, values="views", aggfunc="sum", fill_value=0)
                st.bar_chart(wide)
            st.dataframe(df, hide_index=True, width="stretch")


dashboard()
