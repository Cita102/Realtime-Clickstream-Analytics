"""Dashboard data access: one function per widget, each ONE call to a function in sql/reports.sql (no SQL of its own).

`day=None` means "all loaded data" (only for R2/R4/R6, where reports.sql accepts p_day => NULL).
`bots=False` = humans only (dashboard default), `bots=True` = all traffic (the course-literal answer).
Every function returns a list of tuples in the order reports.sql returns them, so clickstream/reconcile.py can compare
these exact functions with the ground truth.
"""
from clickstream.db import connect  # noqa: F401  (re-exported: app.py and reconcile.py use data.connect)


def _rows(conn, sql, args=()):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def vn_today(conn):
    return _rows(conn, "SELECT vn_today()")[0][0]


def data_days(conn):
    return _rows(conn, "SELECT * FROM data_days()")


def health(conn):
    return _rows(conn, "SELECT * FROM pipeline_health()")[0]


def totals(conn, day):
    """(views_all, views_bots, views_humans) for the day."""
    return _rows(conn, "SELECT * FROM r0_view_totals(%s)", (day,))[0]


def top_products(conn, day, bots, n=10):          # R1
    return _rows(conn, "SELECT * FROM r1_top_products(%s, %s, %s)", (day, bots, n))


def top_countries(conn, day, bots, n=10):         # R2 (day=None: all data)
    return _rows(conn, "SELECT * FROM r2_top_countries(%s, %s, %s)", (day, bots, n))


def top_referrers(conn, day, bots, n=5):          # R3
    return _rows(conn, "SELECT * FROM r3_top_referrers(%s, %s, %s)", (day, bots, n))


def country_stores(conn, country_code, day, bots):  # R4 (day=None: all data)
    return _rows(conn, "SELECT * FROM r4_country_stores(%s, %s, %s)", (country_code, day, bots))


def product_hourly(conn, product_id, day, bots):  # R5: 24 local hours, zero-filled
    return _rows(conn, "SELECT * FROM r5_product_hourly(%s, %s, %s)", (product_id, day, bots))


def browser_hourly(conn, day, bots):              # R6a (day=None: all data)
    return _rows(conn, "SELECT * FROM r6_browser_hourly(%s, %s)", (day, bots))


def os_hourly(conn, day, bots):                   # R6b (day=None: all data)
    return _rows(conn, "SELECT * FROM r6_os_hourly(%s, %s)", (day, bots))


# selector lists: also report functions, just with a large N
def countries_with_views(conn, day, bots):
    return [(c, name) for c, name, _ in top_countries(conn, day, bots, 1000)]


def products_with_views(conn, day, bots):
    return [(p, name) for p, name, _ in top_products(conn, day, bots, 100000)]
