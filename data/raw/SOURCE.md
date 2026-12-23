# Raw source files — DO NOT EDIT

These files are read-only inputs. Scripts open the SQLite database with `mode=ro&immutable=1`
and `clickstream/reference/validate_products.py` re-checks the checksums below on every run.

| File | Bytes | SHA-256 |
|---|---|---|
| `crawl-state.sqlite3` | 56,713,216 | `0312912e312c73c8991a3e576f123afebdf7535b0a2112674edc1d39c2be8b67` |
| `IP2LOCATION-LITE-DB5.BIN` | 72,231,312 | `265532d337ae97813a866257adb6303263d25b26467a8ebcae3bc3d4b598d36f` |

**Origin:** `https://github.com/thanhklt/glamira-pipeline-python-mongodb-gcs-bigquery-dbt-looker`,
directory `data/`, commit `9bdd6849ed99de350413a924341ec0c972bdf03b` (2026-09-12). Shared by a colleague.

**What they are:**
- `crawl-state.sqlite3`: state database of the colleague's Playwright product crawler. Contains the
  crawled **product catalog** (JSON payloads) and **real product URLs observed in Glamira events**.
  It contains **no clickstream events** (no ip, user_agent, referrer, time_stamp, device_id, store_id).
- `IP2LOCATION-LITE-DB5.BIN`: IP2Location LITE DB5 (country, region, city, lat/long), **IPv4 only**.
  Lookups that fail return the strings `-`, `INVALID IP ADDRESS` or
  `IPV6 ADDRESS MISSING IN IPV4 BIN` instead of raising. Downstream code must map these to NULL.
  IP2Location LITE data is licensed CC BY-SA 4.0 and requires attribution
  ("This site or product includes IP2Location LITE data available from https://lite.ip2location.com").
