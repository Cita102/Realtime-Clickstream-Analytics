"""Acceptance checks for the extracted reference data: re-read the CSVs independently and compare them with the SQLite source.

Usage (from the repository root):
    python -m clickstream.reference.validate_products            # prints a report, exit code 1 if any check fails
    python -m clickstream.reference.validate_products --stats    # also prints null rates and distributions
"""
import argparse
import collections
import csv
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EXPECTED_SHA256 = {
    "crawl-state.sqlite3": "0312912e312c73c8991a3e576f123afebdf7535b0a2112674edc1d39c2be8b67",
    "IP2LOCATION-LITE-DB5.BIN": "265532d337ae97813a866257adb6303263d25b26467a8ebcae3bc3d4b598d36f",
}

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_csv(path):
    with open(path, encoding="utf-8", newline="") as f:
        r = csv.reader(f)
        header = next(r)
        rows = list(r)
    return header, rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", type=Path, default=ROOT / "data/raw")
    ap.add_argument("--ref", type=Path, default=ROOT / "data/reference")
    ap.add_argument("--stats", action="store_true")
    a = ap.parse_args()

    # 1. Source files untouched
    for fname, expected in EXPECTED_SHA256.items():
        p = a.raw / fname
        check(f"source checksum {fname}", p.exists() and sha256(p) == expected)

    con = sqlite3.connect(f"file:{(a.raw / 'crawl-state.sqlite3').resolve().as_posix()}?mode=ro&immutable=1", uri=True)
    src = {t: con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
           for t in ("results", "candidate_urls", "products")}

    manifest = json.loads((a.ref / "manifest.json").read_text(encoding="utf-8"))

    # 2. products.csv
    ph, prows = read_csv(a.ref / "products.csv")
    check("products: header matches manifest", ph == manifest["outputs"]["products.csv"]["columns"])
    check("products: every row has header width", all(len(r) == len(ph) for r in prows))
    check("products: row count == SQLite results", len(prows) == src["results"], f"{len(prows):,} vs {src['results']:,}")
    pids = [r[0] for r in prows]
    check("products: product_id non-empty", all(pids))
    check("products: product_id numeric", all(p.isdigit() for p in pids))
    check("products: product_id unique", len(set(pids)) == len(pids), f"{len(pids) - len(set(pids))} duplicates")
    ni = ph.index("name")
    check("products: name non-empty", all(r[ni] for r in prows))
    # Spot-check: payload JSON in SQLite round-trips to the CSV row for 200 products
    sample = dict(con.execute("SELECT product_id, payload FROM results ORDER BY random() LIMIT 200").fetchall())
    by_id = {r[0]: r for r in prows}
    mismatches = 0
    for pid, payload in sample.items():
        d = json.loads(payload)
        for col in ("name", "sku", "product_type", "store_code"):
            if str(d.get(col) if d.get(col) is not None else "") != by_id[pid][ph.index(col)]:
                mismatches += 1
    check("products: 200-row random round-trip vs SQLite payload", mismatches == 0, f"{mismatches} cell mismatches")

    # 3. product_urls.csv
    uh, urows = read_csv(a.ref / "product_urls.csv")
    check("urls: every row has header width", all(len(r) == len(uh) for r in urows))
    check("urls: row count == SQLite candidate_urls", len(urows) == src["candidate_urls"], f"{len(urows):,} vs {src['candidate_urls']:,}")
    keys = [(r[0], r[1]) for r in urows]
    check("urls: (product_id, url) unique", len(set(keys)) == len(keys))
    check("urls: url starts with http(s)://", all(r[1].startswith(("http://", "https://")) for r in urows))
    status_ids = {pid for (pid,) in con.execute("SELECT product_id FROM products")}
    check("urls: every product_id exists in crawl status", all(r[0] in status_ids for r in urows))
    catalog = set(pids)
    ic = uh.index("in_catalog")
    check("urls: in_catalog flag consistent with products.csv",
          all((r[ic] == "true") == (r[0] in catalog) for r in urows))

    # 4. product_crawl_status.csv
    sh, srows = read_csv(a.ref / "product_crawl_status.csv")
    check("status: row count == SQLite products", len(srows) == src["products"], f"{len(srows):,} vs {src['products']:,}")
    check("status: product_id unique", len({r[0] for r in srows}) == len(srows))
    done = {r[0] for r in srows if r[1] == "done"}
    check("status: 'done' ids == catalog ids", done == catalog, f"{len(done ^ catalog)} differ")

    # 5. Output checksums match manifest (files not edited after extraction)
    for fname, meta in manifest["outputs"].items():
        check(f"manifest checksum {fname}", sha256(a.ref / fname) == meta["sha256"])

    if a.stats:
        print("\n--- products.csv: empty-value rate per column (empty = NULL in source)")
        for i, col in enumerate(ph):
            empty = sum(1 for r in prows if r[i] == "")
            print(f"  {col:<34} {empty:>6,}  {100 * empty / len(prows):6.2f}%")
        for col in ("product_type", "gender", "type_id", "attribute_set"):
            c = collections.Counter(r[ph.index(col)] for r in prows)
            print(f"\n--- {col} ({len(c)} distinct): {c.most_common(12)}")
        c = collections.Counter(r[ph.index("store_code")] for r in prows)
        print(f"\n--- store_code: {len(c)} distinct; top: {c.most_common(10)}")
        print("\n--- product_urls.csv")
        print("  by event_collection:", collections.Counter(r[uh.index('event_collection')] for r in urows).most_common())
        hosts = collections.Counter(r[uh.index("host")] for r in urows)
        print(f"  distinct hosts: {len(hosts)}; top 10: {hosts.most_common(10)}")
        nonprod = collections.Counter(r[uh.index("host")] for r in urows if r[uh.index('is_non_production_host')] == "true")
        print(f"  non-production hosts: {dict(nonprod)}")
        print(f"  rows in_catalog=false: {sum(1 for r in urows if r[ic] == 'false'):,} "
              f"({len({r[0] for r in urows if r[ic] == 'false'}):,} distinct products)")
        per = collections.Counter(r[0] for r in urows if r[uh.index('event_collection')] == "view_product_detail")
        dist = collections.Counter(per.values())
        print(f"  view_product_detail URLs per product (n_urls: n_products): {sorted(dist.items())}")
        print("\n--- product_crawl_status.csv:", collections.Counter(r[1] for r in srows).most_common())

    con.close()
    failed = results.count(False)
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
