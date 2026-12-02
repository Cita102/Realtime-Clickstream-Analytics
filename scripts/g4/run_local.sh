#!/usr/bin/env bash
# Runs INSIDE a throwaway unigap/spark:3.5 container (see scripts/g4/spark_local.ps1):
#   99-project at /project, IP2Location BIN under /project/data/raw, ivy cache volume at /home/spark/.ivy2.
# Usage: run_local.sh <script.py> [args...]   -- Spark local[*] with the project conda pack.
set -euo pipefail
PACK=/project/spark_env/pyspark_env.tar.gz
[ -f "$PACK" ] || { echo "missing $PACK: build it with scripts/g4/build_spark_env.sh"; exit 1; }
mkdir -p /tmp/env && tar -xzf "$PACK" -C /tmp/env
export PYSPARK_PYTHON=/tmp/env/bin/python PYSPARK_DRIVER_PYTHON=/tmp/env/bin/python
(cd /project && rm -f /tmp/pyfiles.zip && zip -qr /tmp/pyfiles.zip $(ls -d browser spark_jobs 2>/dev/null) -x '*__pycache__*')
(cd /project/scripts/g1 && zip -q /tmp/pyfiles.zip rules.py)   # the shared business rules, importable as `rules`
SCRIPT=$1; shift
exec spark-submit \
  --master "${SPARK_MASTER:-local[2]}" --driver-memory 2g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  --conf spark.ui.showConsoleProgress=false \
  --py-files /tmp/pyfiles.zip \
  --files /project/data/raw/IP2LOCATION-LITE-DB5.BIN \
  "/project/$SCRIPT" "$@"
