"""T1: extract the product catalog and real product URLs from the crawler's SQLite DB into CSV.

Read-only on the source: the database is opened with mode=ro&immutable=1, so SQLite cannot
write to it (no journal, no WAL, no lock files). Standard library only.

Usage (from the repository root):
    python -m clickstream.reference.extract_products
    python -m clickstream.reference.extract_products --db data/raw/crawl-state.sqlite3 --out data/reference

Outputs (UTF-8, comma-separated, RFC-4180 quoting, header row, LF line endings):
    products.csv           one row per crawled product (the catalog), all 30 payload fields kept
    product_urls.csv       one row per (product_id, url) observed in real events
    product_crawl_status.csv  one row per product_id the crawler attempted (incl. failed ones)
    manifest.json          row counts, column lists, source + output SHA-256
"""
import argparse
import csv
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]

# The 30 keys present in every payload (verified during the assessment), in their original order.
PAYLOAD_FIELDS = [
    "product_id", "name", "sku", "attribute_set_id", "attribute_set", "type_id", "price",
    "min_price", "max_price", "min_price_format", "max_price_format", "gold_weight",
    "none_metal_weight", "fixed_silver_weight", "material_design", "qty", "collection",
    "collection_id", "product_type", "product_type_value", "category", "category_name",
    "store_code", "platinum_palladium_info_in_alloy", "bracelet_without_chain",
    "show_popup_quantity_eternity", "visible_contents", "gender", "configure_mode",
    "included_chain_weight",
]
PRODUCT_COLUMNS = PAYLOAD_FIELDS + ["source_url", "react_data_url", "crawled_at"]
URL_COLUMNS = ["product_id", "url", "host", "event_collection", "priority",
               "is_non_production_host", "in_catalog"]
STATUS_COLUMNS = ["product_id", "status", "attempts", "last_error", "updated_at"]

# Hosts seen in real events that are Glamira's own test/dev sites, not storefronts.
NON_PRODUCTION_HOST_PREFIXES = ("test.", "dev", "staging.")


def to_cell(value):
    """Serialize one JSON scalar/structure to a CSV cell without losing information.

    None -> "" (empty = NULL), bool -> "true"/"false", list/dict -> compact JSON text,
    everything else -> str(). Values are otherwise kept exactly as crawled (no trimming,
    no type coercion) so this file stays a faithful copy of the source.
    """
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return str(value)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def open_readonly(db_path):
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro&immutable=1"
    return sqlite3.connect(uri, uri=True)


def write_csv(path, columns, rows):
    n = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        w.writerow(columns)
        for row in rows:
            w.writerow(row)
            n += 1
    return n


def extract(db_path, out_dir):
    out_dir.mkdir(parents=True, exist_ok=True)
    src_hash_before = sha256(db_path)
    con = open_readonly(db_path)

    catalog_ids = {pid for (pid,) in con.execute("SELECT product_id FROM results")}

    # --- products.csv ------------------------------------------------------------------
    problems = []

    def product_rows():
        q = ("SELECT product_id, payload, source_url, react_data_url, crawled_at "
             "FROM results ORDER BY CAST(product_id AS INTEGER), product_id")
        for pid, payload, source_url, react_url, crawled_at in con.execute(q):
            d = json.loads(payload)  # fail loudly on bad JSON: assessment found none
            missing = [k for k in PAYLOAD_FIELDS if k not in d]
            extra = [k for k in d if k not in PAYLOAD_FIELDS]
            if missing or extra:
                problems.append(f"product {pid}: missing={missing} extra={extra}")
            if to_cell(d.get("product_id")) != pid:
                problems.append(f"product {pid}: payload product_id={d.get('product_id')!r}")
            yield [to_cell(d.get(k)) for k in PAYLOAD_FIELDS] + [source_url, react_url, crawled_at]

    n_products = write_csv(out_dir / "products.csv", PRODUCT_COLUMNS, product_rows())

    # --- product_urls.csv --------------------------------------------------------------
    def url_rows():
        q = ("SELECT product_id, url, source, priority FROM candidate_urls "
             "ORDER BY CAST(product_id AS INTEGER), product_id, priority, url")
        for pid, url, source, priority in con.execute(q):
            host = urlsplit(url).hostname or ""
            non_prod = host.startswith(NON_PRODUCTION_HOST_PREFIXES)
            yield [pid, url, host, source, priority,
                   "true" if non_prod else "false", "true" if pid in catalog_ids else "false"]

    n_urls = write_csv(out_dir / "product_urls.csv", URL_COLUMNS, url_rows())

    # --- product_crawl_status.csv ------------------------------------------------------
    def status_rows():
        q = ("SELECT product_id, status, attempts, last_error, updated_at FROM products "
             "ORDER BY CAST(product_id AS INTEGER), product_id")
        for pid, status, attempts, last_error, updated_at in con.execute(q):
            yield [pid, status, attempts, last_error or "", updated_at]

    n_status = write_csv(out_dir / "product_crawl_status.csv", STATUS_COLUMNS, status_rows())

    source_counts = {t: con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
                     for t in ("results", "candidate_urls", "products")}
    con.close()
    src_hash_after = sha256(db_path)

    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "generator": "clickstream/reference/extract_products.py",
        "source": {
            "path": db_path.relative_to(ROOT).as_posix() if db_path.is_relative_to(ROOT) else str(db_path),
            "sha256_before": src_hash_before,
            "sha256_after": src_hash_after,
            "row_counts": source_counts,
        },
        "outputs": {
            "products.csv": {"rows": n_products, "source_table": "results", "columns": PRODUCT_COLUMNS,
                             "sha256": sha256(out_dir / "products.csv")},
            "product_urls.csv": {"rows": n_urls, "source_table": "candidate_urls", "columns": URL_COLUMNS,
                                 "sha256": sha256(out_dir / "product_urls.csv")},
            "product_crawl_status.csv": {"rows": n_status, "source_table": "products",
                                         "columns": STATUS_COLUMNS,
                                         "sha256": sha256(out_dir / "product_crawl_status.csv")},
        },
        "payload_problems": problems,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print(f"products.csv             {n_products:>7,} rows  (source results: {source_counts['results']:,})")
    print(f"product_urls.csv         {n_urls:>7,} rows  (source candidate_urls: {source_counts['candidate_urls']:,})")
    print(f"product_crawl_status.csv {n_status:>7,} rows  (source products: {source_counts['products']:,})")
    print(f"payload problems: {len(problems)}")
    print(f"source sha256 unchanged: {src_hash_before == src_hash_after}")
    return 0 if (src_hash_before == src_hash_after and not problems) else 1


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", type=Path, default=ROOT / "data/raw/crawl-state.sqlite3")
    p.add_argument("--out", type=Path, default=ROOT / "data/reference")
    a = p.parse_args()
    if not a.db.exists():
        sys.exit(f"SQLite file not found: {a.db}")
    sys.exit(extract(a.db, a.out))


if __name__ == "__main__":
    main()
