"""Read-only export of MongoDB project_01.product_view -> data/real/product_view.jsonl + manifest.json.

The pipeline and the tests depend on this frozen file, not on a running MongoDB.
Lines are mongoexport's relaxed Extended JSON, unchanged, sorted by (time_stamp, _id) so that
two exports of the same collection are byte-identical (checked via SHA-256).
The file holds real IPs and email addresses (PII): it is gitignored and must never be committed.

Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g1\\export_mongo.py
"""
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

from pathlib import Path

from rules import EXPORT


def _load_dotenv(path=Path(__file__).resolve().parents[2] / ".env"):
    """Load KEY=VALUE lines from the repository's .env into os.environ (existing variables win)."""
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()

CONTAINER = "mongodb"
TMP = "/tmp/g1_product_view.jsonl"
AUTH = ["-u", os.environ.get("MONGO_USER", "root"), "-p", os.environ.get("MONGO_PASSWORD", ""),
        "--authenticationDatabase", "admin"]  # from the environment / .env


def run(cmd):
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")
    if r.returncode != 0:
        sys.exit(f"FAILED: {' '.join(cmd[:4])} ...\n{r.stderr}")
    return r


def main():
    version = run(["docker", "exec", CONTAINER, "mongoexport", "--version"]).stdout.splitlines()[0]
    count = int(run(["docker", "exec", CONTAINER, "mongosh", *AUTH, "--quiet", "--eval",
                     "db.getSiblingDB('project_01').product_view.countDocuments({})"]).stdout.strip())
    r = run(["docker", "exec", CONTAINER, "mongoexport", *AUTH, "--db", "project_01",
             "--collection", "product_view", "--jsonFormat", "relaxed", "--out", TMP])
    print(r.stderr.strip().splitlines()[-1])  # "exported N records"

    EXPORT.parent.mkdir(parents=True, exist_ok=True)
    raw = EXPORT.with_suffix(".unsorted.tmp")
    run(["docker", "cp", f"{CONTAINER}:{TMP}", str(raw)])
    run(["docker", "exec", CONTAINER, "rm", "-f", TMP])

    with open(raw, encoding="utf-8") as f:
        rows = [(json.loads(line), line.rstrip("\n")) for line in f if line.strip()]
    raw.unlink()
    rows.sort(key=lambda r: (r[0].get("time_stamp"), str(r[0].get("_id"))))
    with open(EXPORT, "w", encoding="utf-8", newline="\n") as f:
        for _, line in rows:
            f.write(line + "\n")

    ts = [d["time_stamp"] for d, _ in rows if isinstance(d.get("time_stamp"), int)]
    sha = hashlib.sha256(EXPORT.read_bytes()).hexdigest()
    manifest = {
        "file": "data/real/product_view.jsonl",
        "source": "MongoDB project_01.product_view (container mongodb, volume project_01_mongo_data); "
                  "written by kafka/project_01/consumer.py from the course topic product_view",
        "export_tool": f"{version}, --jsonFormat relaxed, read-only",
        "exported_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sort_order": "time_stamp asc, _id asc",
        "mongo_countDocuments": count,
        "lines": len(rows),
        "distinct_id": len({d.get("id") for d, _ in rows}),
        "time_stamp_min": min(ts), "time_stamp_max": max(ts),
        "time_stamp_min_utc": datetime.fromtimestamp(min(ts), timezone.utc).isoformat(),
        "time_stamp_max_utc": datetime.fromtimestamp(max(ts), timezone.utc).isoformat(),
        "sha256": sha,
        "pii": "Contains real IP addresses and email addresses. Gitignored; never commit, print or share.",
    }
    (EXPORT.parent / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ("mongo_countDocuments", "lines", "distinct_id",
                                               "time_stamp_min_utc", "time_stamp_max_utc", "sha256")}, indent=2))
    if len(rows) != count:
        sys.exit("FAILED: exported line count != countDocuments")


if __name__ == "__main__":
    main()
