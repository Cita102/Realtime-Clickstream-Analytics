"""Reset one experiment: truncate the pipeline tables AND delete its checkpoint dirs, together.

Why together: the sink overwrites `views` with Spark's running count from the state store.
  - checkpoint deleted, tables kept  -> the next run overwrites earlier counts with partial ones (silently wrong)
  - tables truncated, checkpoint kept -> rows only come back when their window gets a new event
Tables: the 4 aggregates, events_quarantine, pipeline_batch_metrics (dim_product and experiment are left alone).
Checkpoints:
  --fs local (default): /data/checkpoints/<name> on Docker volume spark_data (local[*] mode)
  --fs hdfs           : hdfs://namenode/user/spark/checkpoints/<name> (YARN mode, G8)
Guards, all checked BEFORE anything is changed: the name matches a strict regex, and the target is a direct child of
the checkpoint root (local: resolved with realpath, catches symlinks; HDFS: normalised path + must be a directory).

Usage (from 99-project):
  .venv\\Scripts\\python.exe scripts\\reset_experiment.py [<name> ...] [--new <name>] [--fs local|hdfs] [--dry-run]
"""
import argparse
import posixpath
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "g3"))
from db import connect  # noqa: E402

TABLES = ["agg_product_views_hourly", "agg_country_store_views_hourly", "agg_referrer_views_hourly",
          "agg_browser_os_views_hourly", "events_quarantine", "pipeline_batch_metrics"]
# Must start with a letter or digit and contain no dots or slashes, so '.', '..', '...', 'a/../b' are impossible.
NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
LOCAL_ROOT = "/data/checkpoints"
HDFS_ROOT = "/user/spark/checkpoints"
HDFS_URI = "hdfs://namenode"
NAMENODE = "hadoop-namenode-1"


def sh(args):
    r = subprocess.run(args, capture_output=True, text=True)
    return r.returncode, r.stdout.strip(), r.stderr.strip()


def in_volume(cmd):
    """Shell command in a throwaway container with spark_data mounted at /data."""
    return sh(["docker", "run", "--rm", "-v", "spark_data:/data", "--entrypoint", "sh", "unigap/spark:3.5", "-c", cmd])


def in_hdfs(cmd):
    """Shell command inside the namenode container (names are regex-checked before they reach here)."""
    return sh(["docker", "exec", NAMENODE, "bash", "-c", cmd])


class Local:
    root = LOCAL_ROOT

    def uri(self, name):
        return f"{LOCAL_ROOT}/{name}"

    def resolve(self, name):
        rc, real, _ = in_volume(f"realpath -m {LOCAL_ROOT}/{name}")
        if rc != 0 or real.rsplit("/", 1)[0] != LOCAL_ROOT or real == LOCAL_ROOT:
            sys.exit(f"refusing {LOCAL_ROOT}/{name}: resolves to {real!r}, not a direct child of {LOCAL_ROOT}")
        return real

    def exists(self, path):
        return in_volume(f"[ -e {path} ] && echo yes || echo no")[1] == "yes"

    def describe(self, path):
        return in_volume(f"find {path} -mindepth 1 -maxdepth 1 && du -sh {path}")[1]

    def delete(self, path):
        rc, out, err = in_volume(f"rm -rf {path} && echo deleted")
        return f"{out or err} (exit {rc})"


class Hdfs:
    root = HDFS_ROOT

    def uri(self, name):
        return f"{HDFS_URI}{HDFS_ROOT}/{name}"

    def resolve(self, name):
        path = posixpath.normpath(f"{HDFS_ROOT}/{name}")
        if posixpath.dirname(path) != HDFS_ROOT or path == HDFS_ROOT:
            sys.exit(f"refusing {path}: not a direct child of {HDFS_ROOT}")
        if self.exists(path):
            rc, kind, err = in_hdfs(f"hdfs dfs -stat %F {path}")
            if rc != 0 or kind != "directory":   # anything but a plain directory (file, symlink) is refused
                sys.exit(f"refusing {path}: HDFS entry type is {kind or err!r}, expected 'directory'")
        return path

    def exists(self, path):
        return in_hdfs(f"hdfs dfs -test -e {path} && echo yes || echo no")[1].endswith("yes")

    def describe(self, path):
        return in_hdfs(f"hdfs dfs -ls {path} | tail -n +2 | awk '{{print $NF}}'; hdfs dfs -du -s -h {path}")[1]

    def delete(self, path):
        rc, out, err = in_hdfs(f"hdfs dfs -rm -r -skipTrash {path}")
        return f"{out or err} (exit {rc})"


def main():
    a = argparse.ArgumentParser()
    a.add_argument("names", nargs="*", help="checkpoint dir names under the checkpoint root to delete")
    a.add_argument("--new", help="register the next experiment (table `experiment`); its checkpoint dir must not exist")
    a.add_argument("--fs", choices=["local", "hdfs"], default="local")
    a.add_argument("--dry-run", action="store_true")
    args = a.parse_args()
    fs = Hdfs() if args.fs == "hdfs" else Local()

    for n in args.names + ([args.new] if args.new else []):
        if not NAME.match(n):
            sys.exit(f"refusing checkpoint name {n!r}: must match {NAME.pattern}")
    # every filesystem check before any change: a refusal must not leave tables truncated and checkpoints alive
    reals = [fs.resolve(n) for n in args.names]
    if args.new and fs.exists(fs.resolve(args.new)):
        sys.exit(f"refusing --new {args.new}: {fs.uri(args.new)} already exists")

    conn = connect()
    with conn, conn.cursor() as cur:
        if args.new:
            cur.execute("SELECT 1 FROM experiment WHERE name = %s", (args.new,))
            if cur.fetchone():
                sys.exit(f"experiment {args.new!r} already exists: pick a new name")
        for t in TABLES:
            cur.execute(f"SELECT count(*) FROM {t}")
            print(f"table {t:<32} rows before: {cur.fetchone()[0]}")
        if not args.dry_run:
            cur.execute("TRUNCATE " + ", ".join(TABLES))
            print("TRUNCATE " + ", ".join(TABLES))
            if args.new:
                cur.execute("INSERT INTO experiment (name, checkpoint_root) VALUES (%s, %s)", (args.new, fs.uri(args.new)))
                print(f"experiment registered: {args.new} (checkpoint root {fs.uri(args.new)})")
    conn.close()

    for real in reals:
        if not fs.exists(real):
            print(f"checkpoint {real}: absent")
            continue
        print(f"checkpoint {real}:\n  " + fs.describe(real).replace("\n", "\n  "))
        if not args.dry_run:
            print("  -> " + fs.delete(real))
    print("DRY RUN: nothing changed" if args.dry_run else "reset done")


if __name__ == "__main__":
    main()
