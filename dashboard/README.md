# Dashboard (Streamlit)

## Start

From the repository root, with the stack running (`scripts\start_stack.ps1`) and data in Postgres:

```powershell
.venv\Scripts\streamlit.exe run dashboard\app.py --server.port 8501 --server.address localhost
```

Open http://localhost:8501. It is bound to `localhost` only, so it isn't reachable from the network.

## What it shows

- **Every report widget** calls `dashboard/data.py`, which calls one function of `sql/reports.sql` and nothing else. `clickstream/reconcile.py` (section 8) tests those exact functions against each run's ground truth.
- **Provenance banner:** real Glamira tracking events, replayed with re-keyed ids and timestamps shifted to now; emails removed. It also shows the **crawler share** of the day's views (`r0_view_totals`).
- **Pipeline-health strip** (`pipeline_health()`):
  - current experiment;
  - age of the last batch;
  - Kafka rows read in the last minute;
  - the last `agg_product` batch's e2e latency p50/p95 (at a 10 s trigger);
  - the last batch duration.
- **Auto-refresh** every 10 s (`st.fragment(run_every=10)`). The sidebar controls keep their values.

## Controls and interpretation

| Control | Default | Meaning |
|---|---|---|
| Day | today in Asia/Ho_Chi_Minh (`vn_today()`) | Reports 1, 2, 3, 5 ("today" in the course brief) |
| Include crawlers | **off** (humans only) | On = all traffic, the course-literal answer (sum over both `is_bot` values) |
| Reports 4 and 6 cover | Selected day | **All data** = everything loaded (`p_day => NULL`). The brief names "today" for reports 1–3 (and "the day" for 5) but **no day for reports 4 and 6**, so both readings are offered. |
| Top-N referrers | 5 | Report 3 is "Top 5" in the brief; N is adjustable |

The sidebar lists the days that have data. Replayed runs carry the day they were replayed on, so open that day (or "All data") when viewing an older experiment.

Ranking tie-break everywhere: `views DESC, key ASC` (code-point order, `COLLATE "C"`).
