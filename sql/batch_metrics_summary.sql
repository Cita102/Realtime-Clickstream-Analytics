-- G6: summary of pipeline_batch_metrics for the current experiment (one row per real batch).
-- Batch duration per query, and e2e latency of agg_product batches (each batch row holds its p50/p95/p99).
SELECT query_name,
       count(*)                                                        AS batches,
       sum(input_rows)                                                 AS input_rows,
       percentile_disc(0.5)  WITHIN GROUP (ORDER BY batch_duration_ms) AS dur_p50_ms,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY batch_duration_ms) AS dur_p95_ms,
       max(batch_duration_ms)                                          AS dur_max_ms,
       count(*) FILTER (WHERE batch_duration_ms > 10000)               AS over_trigger,
       percentile_disc(0.5)  WITHIN GROUP (ORDER BY e2e_p50_ms)        AS median_of_batch_p50_ms,
       percentile_disc(0.5)  WITHIN GROUP (ORDER BY e2e_p95_ms)        AS median_of_batch_p95_ms,
       max(e2e_p99_ms)                                                 AS max_batch_p99_ms
FROM pipeline_batch_metrics
GROUP BY query_name
ORDER BY query_name;
