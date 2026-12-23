#!/usr/bin/env bash
# Runs INSIDE a throwaway unigap/spark:3.5 container (see scripts/spark/spark_local.ps1):
#   the repository at /project, IP2Location BIN under /project/data/raw, ivy cache volume at /home/spark/.ivy2.
# Usage: run_local.sh <script.py> [args...]   -- Spark local[*] with the project conda pack.
set -euo pipefail
PACK=/project/spark_env/pyspark_env.tar.gz
[ -f "$PACK" ] || { echo "missing $PACK: build it with scripts/spark/build_env.sh"; exit 1; }
mkdir -p /tmp/env && tar -xzf "$PACK" -C /tmp/env
export PYSPARK_PYTHON=/tmp/env/bin/python PYSPARK_DRIVER_PYTHON=/tmp/env/bin/python
# executors need the Spark package and the business rules shared with the ground truth (clickstream.rules)
(cd /project && rm -f /tmp/pyfiles.zip && zip -qr /tmp/pyfiles.zip spark_jobs clickstream/__init__.py clickstream/rules.py -x '*__pycache__*')
SCRIPT=$1; shift
exec spark-submit \
  --master "${SPARK_MASTER:-local[2]}" --driver-memory 2g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  --conf spark.ui.showConsoleProgress=false \
  --py-files /tmp/pyfiles.zip \
  --files /project/data/raw/IP2LOCATION-LITE-DB5.BIN \
  "/project/$SCRIPT" "$@"
