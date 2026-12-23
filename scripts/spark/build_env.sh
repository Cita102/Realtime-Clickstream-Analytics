#!/usr/bin/env bash
# Runs INSIDE a throwaway unigap/spark:3.5 container with the repository mounted at /project.
# Builds /project/spark_env/pyspark_env.tar.gz (gitignored) from /project/spark_env/environment.yml.
set -euo pipefail
source ~/miniconda3/bin/activate
cd /tmp
conda env create --quiet --file /project/spark_env/environment.yml
conda activate glamira_spark_env
python - <<'EOF'
import importlib.metadata as m, sys
print("python", sys.version.split()[0])
for p in ("pyspark", "IP2Location", "psycopg2-binary", "user-agents", "ua-parser", "ua-parser-builtins"):
    print(p, m.version(p))
EOF
conda pack -q -f -o /tmp/pyspark_env.tar.gz
cp /tmp/pyspark_env.tar.gz /project/spark_env/pyspark_env.tar.gz
ls -l /project/spark_env/pyspark_env.tar.gz
sha256sum /project/spark_env/pyspark_env.tar.gz
