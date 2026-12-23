"""Idempotent load of dim_product from data/reference/products.csv (output of
clickstream.reference.extract_products, never edited by hand).

Upsert by product_id (ON CONFLICT DO UPDATE) and delete products no longer in the CSV, in ONE transaction,
so the table always equals the CSV after a run and a re-run changes nothing. Cleaning at load time (the CSV
keeps the values exactly as crawled): product_type '-1' -> NULL, gender 'false' -> NULL, empty strings -> NULL.

Usage (from the repository root):  python -m clickstream.serving.load_dim_product
"""
import csv
import hashlib

from psycopg2.extras import execute_values

from clickstream.db import connect
from clickstream.rules import PRODUCTS_CSV


def clean(v, null_values=("",)):
    return None if v is None or v in null_values else v


def rows():
    with open(PRODUCTS_CSV, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            yield (r["product_id"], r["name"], clean(r["sku"]), clean(r["product_type"], ("", "-1")),
                   clean(r["gender"], ("", "false", "False")))


def table_fingerprint(cur):
    cur.execute("""SELECT count(*), md5(coalesce(string_agg(concat_ws('|', product_id, name, sku, product_type, gender),
                                                             E'\\n' ORDER BY product_id), ''))
                   FROM dim_product""")
    return cur.fetchone()


def main():
    data = list(rows())
    print(f"csv rows: {len(data)}  csv sha256: {hashlib.sha256(PRODUCTS_CSV.read_bytes()).hexdigest()}")
    conn = connect()
    with conn, conn.cursor() as cur:
        print("before:", table_fingerprint(cur))
        execute_values(cur, """
            INSERT INTO dim_product (product_id, name, sku, product_type, gender) VALUES %s
            ON CONFLICT (product_id) DO UPDATE
               SET name = EXCLUDED.name, sku = EXCLUDED.sku,
                   product_type = EXCLUDED.product_type, gender = EXCLUDED.gender
             WHERE (dim_product.name, dim_product.sku, dim_product.product_type, dim_product.gender)
                   IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.sku, EXCLUDED.product_type, EXCLUDED.gender)""",
                       data, page_size=2000)
        cur.execute("CREATE TEMP TABLE csv_ids (product_id text PRIMARY KEY) ON COMMIT DROP")
        execute_values(cur, "INSERT INTO csv_ids VALUES %s", [(r[0],) for r in data], page_size=5000)
        cur.execute("DELETE FROM dim_product d WHERE NOT EXISTS (SELECT 1 FROM csv_ids c WHERE c.product_id = d.product_id)")
        deleted = cur.rowcount
        after = table_fingerprint(cur)
        cur.execute("""SELECT count(*) FILTER (WHERE product_type IS NULL), count(*) FILTER (WHERE gender IS NULL),
                              count(*) FILTER (WHERE sku IS NULL) FROM dim_product""")
        nulls = cur.fetchone()
    conn.close()
    print("after: ", after)
    print(f"deleted (not in csv): {deleted}; NULLs product_type/gender/sku: {nulls}")
    if after[0] != len(data):
        raise SystemExit("row count != csv rows")


if __name__ == "__main__":
    main()
