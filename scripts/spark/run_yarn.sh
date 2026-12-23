#!/usr/bin/env bash
# Runs INSIDE a throwaway unigap/spark:3.5 container (see scripts/spark/spark_yarn.ps1): the repository at /project,
# the course spark/ folder at /spark (read-only, for hadoop-conf), ivy cache volume at /home/spark/.ivy2.
# Submits <script.py> to YARN in client mode (driver here, executors in the NodeManager) with the project conda pack.
# Usage: run_yarn.sh <script.py> [args...]
set -euo pipefail
PACK=/project/spark_env/pyspark_env.tar.gz
[ -f "$PACK" ] || { echo "missing $PACK: build it with scripts/spark/build_env.sh"; exit 1; }
mkdir -p /tmp/env && tar -xzf "$PACK" -C /tmp/env          # driver Python = same env as the executors
export HADOOP_CONF_DIR=/spark/hadoop-conf
export PYSPARK_DRIVER_PYTHON=/tmp/env/bin/python
export PYSPARK_PYTHON=./environment/bin/python               # executors: the archive unpacked by YARN as ./environment
# executors need the Spark package and the business rules shared with the ground truth (clickstream.rules)
(cd /project && rm -f /tmp/pyfiles.zip && zip -qr /tmp/pyfiles.zip spark_jobs clickstream/__init__.py clickstream/rules.py -x '*__pycache__*')
SCRIPT=$1; shift
echo "YARN|submit|executors=${EXECUTORS:-2} cores=${EXEC_CORES:-2} memory=${EXEC_MEM:-1g} script=$SCRIPT"
exec spark-submit \
  --master yarn --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  --conf spark.yarn.dist.archives="$PACK#environment" \
  --num-executors "${EXECUTORS:-2}" --executor-cores "${EXEC_CORES:-2}" --executor-memory "${EXEC_MEM:-1g}" \
  --driver-memory 1g \
  --conf spark.ui.showConsoleProgress=false \
  --py-files /tmp/pyfiles.zip \
  --files /project/data/raw/IP2LOCATION-LITE-DB5.BIN \
  "/project/$SCRIPT" "$@"
