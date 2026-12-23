# Renamed paths

The project was built in milestones G0 to G9, and early folders carried those numbers. They were later renamed by
purpose. Recorded evidence (`docs/evidence/`, `bench/results/`, `data/*/manifest.json`) was left as it was produced, so it
can still mention a milestone (G8, G9), an experiment name such as `g9_full`, or an old path:

| Old path | Now |
|---|---|
| `scripts/t1_extract_reference.py`, `scripts/t1_validate_reference.py` | `clickstream/reference/extract_products.py`, `validate_products.py` |
| `scripts/g1/rules.py` | `clickstream/rules.py` |
| `scripts/g1/export_mongo.py`, `profile.py`, `expected_reports.py` | `clickstream/ground_truth/export_events.py`, `profile_events.py`, `expected_reports.py` |
| `scripts/g2/expected_run.py` | `clickstream/ground_truth/expected_run.py` |
| `scripts/g2/kafka_config.py` | `clickstream/kafka/config.py` |
| other `scripts/g2/*.py` | `clickstream/kafka/` (same file names) |
| `scripts/g3/db.py` | `clickstream/db.py`, settings in `clickstream/settings.py` |
| other `scripts/g3/*.py` | `clickstream/serving/` (same file names) |
| `scripts/g4/build_spark_env.sh`, `run_local.sh`, `spark_local.ps1` | `scripts/spark/build_env.sh`, `run_local.sh`, `spark_local.ps1` |
| `scripts/g4/fixtures_test.py`, `s2_gate_test.py` | `tests/spark/check_validation_fixtures.py`, `check_late_data_dedup.py` |
| `scripts/g4/ua_parity_host.py`, `ua_parity_spark.py` | `tests/spark/build_ua_parity_baseline.py`, `check_ua_parity.py` |
| `scripts/g5/dup_per_batch.py` | `clickstream/kafka/check_dedup_per_batch.py` |
| `scripts/g8/run_yarn.sh`, `spark_yarn.ps1` | `scripts/spark/` (same file names) |
| `scripts/reconcile.py`, `scripts/reset_experiment.py` | `clickstream/` (same file names) |
| `browser/browser.py` | `spark_jobs/user_agent.py` |
| `bench/e5_recovery.ps1`, `bench/e5_metrics.py` | `bench/recovery_test.ps1`, `bench/recovery_metrics.py` |

Python tools now run as modules from the repository root: `python scripts/reconcile.py …` became
`python -m clickstream.reconcile …`.
