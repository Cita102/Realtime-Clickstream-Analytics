"""Postgres sinks used inside foreachBatch (driver side)."""
from datetime import timezone

import psycopg2
from psycopg2.extras import execute_values

from spark_jobs.config import PG_DSN


def write_quarantine(batch_df, batch_id):
    """Insert this batch's invalid rows. ON CONFLICT DO NOTHING on (partition, offset): a re-executed batch
    (restart after a crash) inserts nothing twice. Rows are collected to the driver: fine while invalid
    traffic is small (a few % of the stream); a flood of bad data would need a partition-wise writer."""
    rows = (batch_df.where("reason IS NOT NULL")
            .select("kafka_partition", "kafka_offset", "reason", "raw_value", "kafka_ts").collect())
    if not rows:
        return 0
    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
        execute_values(cur, """INSERT INTO events_quarantine (kafka_partition, kafka_offset, reason, raw_value, kafka_ts)
                               VALUES %s ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING""",
                       [tuple(r) for r in rows])
    conn.close()
    return len(rows)


def write_batch_metric(row):
    """One pipeline_batch_metrics row per real batch. A re-executed batch (restart) or a later record of the same
    batch only replaces the row if it read at least as many rows (spark_jobs.metrics rule)."""
    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO pipeline_batch_metrics (query_name, batch_id, input_rows, output_rows, batch_duration_ms,
                                                e2e_p50_ms, e2e_p95_ms, e2e_p99_ms, sink_commit_at, start_offsets,
                                                end_offsets, offsets_behind_max, latency_read_ms)
            VALUES (%(query)s, %(batch)s, %(input)s, %(output)s, %(dur_ms)s, %(p50)s, %(p95)s, %(p99)s,
                    to_timestamp(%(commit_s)s), %(start)s, %(end)s, %(behind)s, %(read_ms)s)
            ON CONFLICT (query_name, batch_id) DO UPDATE SET
                input_rows = EXCLUDED.input_rows, output_rows = EXCLUDED.output_rows,
                batch_duration_ms = EXCLUDED.batch_duration_ms, e2e_p50_ms = EXCLUDED.e2e_p50_ms,
                e2e_p95_ms = EXCLUDED.e2e_p95_ms, e2e_p99_ms = EXCLUDED.e2e_p99_ms, committed_at = now(),
                sink_commit_at = EXCLUDED.sink_commit_at, start_offsets = EXCLUDED.start_offsets,
                end_offsets = EXCLUDED.end_offsets, offsets_behind_max = EXCLUDED.offsets_behind_max,
                latency_read_ms = EXCLUDED.latency_read_ms
            WHERE EXCLUDED.input_rows >= pipeline_batch_metrics.input_rows""", row)
    conn.close()


def upsert_aggregate(batch_df, table, key_cols):
    """Overwrite-upsert of an update-mode aggregate batch.

    In update mode Spark emits, for every (window, key) touched in this batch, its CURRENT running count from the
    state store. So the sink sets views = EXCLUDED.views (overwrite, not views + EXCLUDED.views): if a batch is
    re-executed after a crash, it writes the same numbers again instead of adding them twice.
    Aggregated rows are few (hours x keys), so collecting them to the driver is fine at this scale.
    """
    cols = ["window_start", *key_cols, "views"]
    rows = []
    for r in batch_df.select(*cols).collect():
        t = list(r)
        t[0] = t[0].replace(tzinfo=timezone.utc)   # session time zone is UTC; make it explicit for timestamptz
        rows.append(tuple(t))
    if not rows:
        return 0
    pk = ["window_start", *[c for c in key_cols if c != "country_name"]]
    sql = (f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
           f"ON CONFLICT ({', '.join(pk)}) DO UPDATE SET views = EXCLUDED.views, updated_at = now()"
           + (", country_name = EXCLUDED.country_name" if "country_name" in key_cols else ""))
    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=2000)
    conn.close()
    return len(rows)
