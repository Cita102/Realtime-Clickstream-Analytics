-- The 6 course reports as SQL functions (G3). Idempotent (CREATE OR REPLACE).
-- One definition used by the dashboard, the reconciliation script and psql.
--
-- Common rules
--   * a "view" = collection 'view_product_detail' (Spark only writes views into the aggregate tables)
--   * p_day: calendar day in Asia/Ho_Chi_Minh; default = today there. The day is
--     [p_day 00:00 +07, p_day+1 00:00 +07). UTC+7 is a whole-hour offset, so UTC hourly windows roll up exactly.
--   * p_include_bots: false = humans only (dashboard default), true = all traffic (course-literal answer)
--   * ranking tie-break everywhere: views DESC, key ASC. Keys are compared with COLLATE "C" (code-point
--     order, like Python); the database default en_US.utf8 would sort '(direct)' after letters.
--
-- Examples
--   SELECT * FROM r1_top_products();                                    -- today, humans, top 10
--   SELECT * FROM r1_top_products('2026-12-01', true);                  -- that day, all traffic
--   SELECT * FROM r4_country_stores('DE');
--   SELECT * FROM r5_product_hourly('90736', '2026-12-01');

CREATE OR REPLACE FUNCTION vn_today() RETURNS date
LANGUAGE sql STABLE AS $$ SELECT (now() AT TIME ZONE 'Asia/Ho_Chi_Minh')::date $$;

CREATE OR REPLACE FUNCTION vn_day_start(p_day date) RETURNS timestamptz
LANGUAGE sql STABLE AS $$ SELECT p_day::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh' $$;  -- STABLE: depends on the server tz database

-- Totals for the dashboard banner (bot share) and reconciliation
CREATE OR REPLACE FUNCTION r0_view_totals(p_day date DEFAULT vn_today())
RETURNS TABLE (views_all bigint, views_bots bigint, views_humans bigint)
LANGUAGE sql STABLE AS $$
  SELECT coalesce(sum(views), 0)::bigint,
         coalesce(sum(views) FILTER (WHERE is_bot), 0)::bigint,
         coalesce(sum(views) FILTER (WHERE NOT is_bot), 0)::bigint
  FROM agg_product_views_hourly
  WHERE window_start >= vn_day_start(p_day) AND window_start < vn_day_start(p_day) + interval '1 day'
$$;

-- 1. Top N products by views today
CREATE OR REPLACE FUNCTION r1_top_products(p_day date DEFAULT vn_today(), p_include_bots boolean DEFAULT false,
                                           p_n int DEFAULT 10)
RETURNS TABLE (product_id text, product_name text, views bigint)
LANGUAGE sql STABLE AS $$
  WITH agg AS (
    SELECT a.product_id, sum(a.views)::bigint AS views
    FROM agg_product_views_hourly a
    WHERE a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'
      AND (p_include_bots OR NOT a.is_bot)
    GROUP BY a.product_id
  )
  SELECT agg.product_id, coalesce(d.name, 'Not in catalog'), agg.views
  FROM agg LEFT JOIN dim_product d ON d.product_id = agg.product_id
  ORDER BY agg.views DESC, agg.product_id COLLATE "C" ASC
  LIMIT p_n
$$;

-- 2. Top N countries by views today (country from IP; 'XX' = unresolvable).
--    p_day => NULL = all loaded data (used by the dashboard's R4 country selector in 'All data' mode)
CREATE OR REPLACE FUNCTION r2_top_countries(p_day date DEFAULT vn_today(), p_include_bots boolean DEFAULT false,
                                            p_n int DEFAULT 10)
RETURNS TABLE (country_code text, country_name text, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT a.country_code, max(a.country_name), sum(a.views)::bigint AS views
  FROM agg_country_store_views_hourly a
  WHERE (p_day IS NULL OR (a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'))
    AND (p_include_bots OR NOT a.is_bot)
  GROUP BY a.country_code
  ORDER BY views DESC, a.country_code COLLATE "C" ASC
  LIMIT p_n
$$;

-- 3. Top N referrer URLs by views today (course: Top 5)
CREATE OR REPLACE FUNCTION r3_top_referrers(p_day date DEFAULT vn_today(), p_include_bots boolean DEFAULT false,
                                            p_n int DEFAULT 5)
RETURNS TABLE (referrer_url text, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT a.referrer_url, sum(a.views)::bigint AS views
  FROM agg_referrer_views_hourly a
  WHERE a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'
    AND (p_include_bots OR NOT a.is_bot)
  GROUP BY a.referrer_url
  ORDER BY views DESC, a.referrer_url COLLATE "C" ASC
  LIMIT p_n
$$;

-- 4. For one country: every store_id with views today, most viewed first.
--    p_day => NULL = all loaded data (the brief names no day for R4)
CREATE OR REPLACE FUNCTION r4_country_stores(p_country_code text, p_day date DEFAULT vn_today(),
                                             p_include_bots boolean DEFAULT false)
RETURNS TABLE (store_id text, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT a.store_id, sum(a.views)::bigint AS views
  FROM agg_country_store_views_hourly a
  WHERE (p_day IS NULL OR (a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'))
    AND a.country_code = p_country_code
    AND (p_include_bots OR NOT a.is_bot)
  GROUP BY a.store_id
  ORDER BY views DESC, a.store_id COLLATE "C" ASC
$$;

-- 5. Hourly views of one product on a day: all 24 local hours, zero-filled
CREATE OR REPLACE FUNCTION r5_product_hourly(p_product_id text, p_day date DEFAULT vn_today(),
                                             p_include_bots boolean DEFAULT false)
RETURNS TABLE (hour_local timestamp, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT h AT TIME ZONE 'Asia/Ho_Chi_Minh', coalesce(sum(a.views), 0)::bigint
  FROM generate_series(vn_day_start(p_day), vn_day_start(p_day) + interval '23 hours', interval '1 hour') AS h
  LEFT JOIN agg_product_views_hourly a
         ON a.window_start = h AND a.product_id = p_product_id AND (p_include_bots OR NOT a.is_bot)
  GROUP BY h
  ORDER BY h
$$;

-- 6a. Hourly views per browser on a day (only hours/browsers with views).
--     p_day => NULL = all loaded data (the brief names no day for R6)
CREATE OR REPLACE FUNCTION r6_browser_hourly(p_day date DEFAULT vn_today(), p_include_bots boolean DEFAULT false)
RETURNS TABLE (hour_local timestamp, browser text, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT a.window_start AT TIME ZONE 'Asia/Ho_Chi_Minh' AS hour_local, a.browser, sum(a.views)::bigint AS views
  FROM agg_browser_os_views_hourly a
  WHERE (p_day IS NULL OR (a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'))
    AND (p_include_bots OR NOT a.is_bot)
  GROUP BY a.window_start, a.browser
  ORDER BY hour_local, views DESC, a.browser COLLATE "C" ASC
$$;

-- 6b. Hourly views per OS on a day
CREATE OR REPLACE FUNCTION r6_os_hourly(p_day date DEFAULT vn_today(), p_include_bots boolean DEFAULT false)
RETURNS TABLE (hour_local timestamp, os text, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT a.window_start AT TIME ZONE 'Asia/Ho_Chi_Minh' AS hour_local, a.os, sum(a.views)::bigint AS views
  FROM agg_browser_os_views_hourly a
  WHERE (p_day IS NULL OR (a.window_start >= vn_day_start(p_day) AND a.window_start < vn_day_start(p_day) + interval '1 day'))
    AND (p_include_bots OR NOT a.is_bot)
  GROUP BY a.window_start, a.os
  ORDER BY hour_local, views DESC, a.os COLLATE "C" ASC
$$;

-- ---------------------------------------------------------------- dashboard helpers (G7; not course reports)
-- Local days (Asia/Ho_Chi_Minh) that have views, newest first: the dashboard hints at them when "today" is empty.
CREATE OR REPLACE FUNCTION data_days()
RETURNS TABLE (day date, views bigint)
LANGUAGE sql STABLE AS $$
  SELECT (window_start AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS day, sum(views)::bigint
  FROM agg_product_views_hourly
  GROUP BY 1
  ORDER BY 1 DESC
$$;

-- One row for the dashboard's pipeline-health strip (pipeline_batch_metrics + experiment).
-- rows_last_minute counts Kafka records read by the quarantine query, which reads every record once.
CREATE OR REPLACE FUNCTION pipeline_health()
RETURNS TABLE (experiment text, run_id text, last_batch_at timestamptz, rows_last_minute bigint,
               last_p50_ms bigint, last_p95_ms bigint, last_batch_duration_ms bigint)
LANGUAGE sql STABLE AS $$
  SELECT (SELECT name   FROM experiment ORDER BY started_at DESC LIMIT 1),
         (SELECT run_id FROM experiment ORDER BY started_at DESC LIMIT 1),
         (SELECT max(committed_at) FROM pipeline_batch_metrics),
         (SELECT coalesce(sum(input_rows), 0)::bigint FROM pipeline_batch_metrics
           WHERE query_name = 'quarantine' AND committed_at > now() - interval '1 minute'),
         p.e2e_p50_ms, p.e2e_p95_ms, p.batch_duration_ms
  FROM (SELECT 1) one
  LEFT JOIN LATERAL (SELECT e2e_p50_ms, e2e_p95_ms, batch_duration_ms FROM pipeline_batch_metrics
                     WHERE query_name = 'agg_product' ORDER BY batch_id DESC LIMIT 1) p ON true
$$;
