-- Glamira streaming project: PostgreSQL schema (G3). Idempotent: safe to run again.
-- is_bot is part of every aggregate primary key.
-- All times are timestamptz (stored as UTC). "Today" is computed in sql/reports.sql in Asia/Ho_Chi_Minh.

-- ---------------------------------------------------------------- dimensions (batch-loaded)
CREATE TABLE IF NOT EXISTS dim_product (
  product_id   TEXT PRIMARY KEY,
  name         TEXT NOT NULL,
  sku          TEXT,
  product_type TEXT,                 -- crawler's '-1' loaded as NULL
  gender       TEXT                  -- crawler's 'false' loaded as NULL
);
COMMENT ON TABLE dim_product IS 'Real Glamira catalog (18,647 crawled products, data/reference/products.csv). Not every viewed product is here: reports show "Not in catalog".';

-- ---------------------------------------------------------------- aggregates (written by Spark foreachBatch)
-- One row per 1-hour event-time window and dimension values. Spark upserts the CURRENT running count
-- (update output mode), so the sink overwrites: views = EXCLUDED.views. Replaying a batch is idempotent.
-- No foreign keys on purpose: aggregates must accept product_ids missing from dim_product.
CREATE TABLE IF NOT EXISTS agg_product_views_hourly (
  window_start TIMESTAMPTZ NOT NULL,
  product_id   TEXT        NOT NULL,
  is_bot       BOOLEAN     NOT NULL,
  views        BIGINT      NOT NULL CHECK (views >= 0),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, product_id, is_bot)
);
CREATE INDEX IF NOT EXISTS agg_product_views_hourly_product_idx
  ON agg_product_views_hourly (product_id, window_start);          -- report 5 (one product, one day)

CREATE TABLE IF NOT EXISTS agg_country_store_views_hourly (          -- reports 2 and 4
  window_start TIMESTAMPTZ NOT NULL,
  country_code TEXT        NOT NULL,                                 -- 'XX' = unresolvable IP
  country_name TEXT        NOT NULL,                                 -- 'Unknown' for XX; functionally depends on country_code
  store_id     TEXT        NOT NULL,
  is_bot       BOOLEAN     NOT NULL,
  views        BIGINT      NOT NULL CHECK (views >= 0),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, country_code, store_id, is_bot)
);

CREATE TABLE IF NOT EXISTS agg_referrer_views_hourly (               -- report 3
  window_start TIMESTAMPTZ NOT NULL,
  referrer_url TEXT        NOT NULL,                                 -- query/fragment removed; '(direct)' for empty
  is_bot       BOOLEAN     NOT NULL,
  views        BIGINT      NOT NULL CHECK (views >= 0),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, referrer_url, is_bot)
);

CREATE TABLE IF NOT EXISTS agg_browser_os_views_hourly (             -- report 6 (browser and os)
  window_start TIMESTAMPTZ NOT NULL,
  browser      TEXT        NOT NULL,
  os           TEXT        NOT NULL,
  is_bot       BOOLEAN     NOT NULL,
  views        BIGINT      NOT NULL CHECK (views >= 0),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, browser, os, is_bot)
);

-- ---------------------------------------------------------------- operations
CREATE TABLE IF NOT EXISTS events_quarantine (
  kafka_partition INT         NOT NULL,
  kafka_offset    BIGINT      NOT NULL,
  reason          TEXT        NOT NULL,     -- INVALID_JSON, MISSING_ID, MISSING_TIME_STAMP, TIME_STAMP_OUT_OF_RANGE, MISSING_PRODUCT_ID, NON_NUMERIC_PRODUCT_ID
  raw_value       TEXT,
  kafka_ts        TIMESTAMPTZ,
  ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (kafka_partition, kafka_offset)                       -- replay-safe: a re-run batch cannot insert twice
);
COMMENT ON COLUMN events_quarantine.raw_value IS 'Raw Kafka value as received. May contain a real IP address (PII); never export or log it.';

-- Which experiment the pipeline tables currently hold. One row per experiment, never truncated.
-- reset_experiment.py --new <name> inserts it; replay.py --experiment <name> sets run_id; reconcile.py refuses
-- to compare a run whose run_id is not the latest experiment's.
CREATE TABLE IF NOT EXISTS experiment (
  name            TEXT PRIMARY KEY,
  checkpoint_root TEXT        NOT NULL,
  run_id          TEXT,
  started_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pipeline_batch_metrics (
  query_name        TEXT   NOT NULL,
  batch_id          BIGINT NOT NULL,
  input_rows        BIGINT,
  output_rows       BIGINT,
  batch_duration_ms BIGINT,
  e2e_p50_ms        BIGINT,
  e2e_p95_ms        BIGINT,
  e2e_p99_ms        BIGINT,
  committed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (query_name, batch_id)
);
-- G8: what the benchmark summariser needs to pool record-level latency per run
ALTER TABLE pipeline_batch_metrics ADD COLUMN IF NOT EXISTS sink_commit_at     TIMESTAMPTZ; -- agg_product: right after the upsert committed
ALTER TABLE pipeline_batch_metrics ADD COLUMN IF NOT EXISTS start_offsets      TEXT;        -- the batch's Kafka offset range (JSON)
ALTER TABLE pipeline_batch_metrics ADD COLUMN IF NOT EXISTS end_offsets        TEXT;
ALTER TABLE pipeline_batch_metrics ADD COLUMN IF NOT EXISTS offsets_behind_max BIGINT;      -- consumer lag reported by the Kafka source
ALTER TABLE pipeline_batch_metrics ADD COLUMN IF NOT EXISTS latency_read_ms    BIGINT;      -- cost of the in-pipeline latency read (G6 Q3)
