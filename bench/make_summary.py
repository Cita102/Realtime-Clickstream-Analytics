"""Build bench/results/SUMMARY.md from the result JSON files (every number in it comes from a file listed next to it).

"G8" / "G9" in the generated text are the milestones in which the runs were made (docs/renamed-paths.md). The text is
kept as it was so that re-running this script reproduces the committed SUMMARY.md byte for byte.

Usage (from the repository root):  python -m bench.make_summary
"""
import glob
import json
import statistics
from pathlib import Path

R = Path(__file__).resolve().parent / "results"


def load(pattern):
    return [(Path(f).name, json.loads(Path(f).read_text(encoding="utf-8"))) for f in sorted(glob.glob(str(R / pattern)))]


def s(ms):
    return "-" if ms is None else f"{ms / 1000:.1f}"


def main():
    out = []
    any_file = load("E4_step_*.json")[0][1]
    hw = any_file["hardware"]
    out += ["# Benchmark results (G8)", "",
            f"**Hardware:** {hw['host_cpu']}, {hw['host_logical_cpus']} logical CPUs, {hw['host_ram_gb']} GB RAM; "
            f"Docker VM {hw['docker_vm']}; {hw['os']}.  ",
            f"**Software:** {hw['versions']}.  ",
            "**Cluster settings (unless stated):** YARN client mode, 2 executors × 2 cores × 1 GB, HDFS checkpoints, "
            "5 streaming queries (quarantine + 4 aggregates), Python UDF enrichment, trigger **10 s**.  ",
            "**Data:** real Glamira events replayed with re-keyed ids and timestamps shifted to now (looped for volume).  ",
            "**Latency** = pooled over ALL records of a run: sink commit time of the record's `agg_product` batch − its "
            "Kafka CreateTime (nearest-index quantiles). **Always quoted with its trigger interval.**", ""]

    e1 = load("E1_yarn_acceptance_*.json")
    if e1:
        f, r = e1[0]
        L = r["e2e_latency_ms_pooled"]
        out += ["## E1: correctness on YARN (acceptance run)", "",
                f"Live anomaly replay, {r['input']['records']:,} records at ~50 ev/s, `maxOffsetsPerTrigger` 500: "
                "`reconcile.py` **PASS 69/69**, late-data test VALID (`docs/evidence/reconcile_yarn_accept.txt`). "
                f"Pooled e2e latency p50 / p95 / p99 = {s(L['p50'])} / {s(L['p95'])} / {s(L['p99'])} s at a 10 s trigger "
                f"(`{f}`).", ""]

    e2 = load("E2_producer_ceiling_*.json")
    if e2:
        f, r = e2[0]
        a = r["acked_per_s"]
        out += ["## E2: producer ceiling (no Spark)", "",
                f"`replay.py` flat out, 3 × 150,000 records, acks=all + idempotence: **median {a['median']:,.0f} acked/s** "
                f"(min {a['min']:,.0f}, max {a['max']:,.0f}) (`{f}`). Far above anything Spark sustains here, "
                "so the producer is never the bottleneck.", ""]

    out += ["## E4: step load (one pipeline, steps of ~3 min, trigger 10 s, no offset cap, no anomalies)", "",
            "| Target ev/s | Achieved ev/s | Records | Batch p95 worst query (s) | Batches > trigger (all queries) | "
            "e2e p50 / p95 / p99 (s) | Sustainable | File |", "|---|---|---|---|---|---|---|---|"]
    for f, r in sorted(load("E4_step_*.json"), key=lambda x: x[1]["input"]["target_rate_ev_s"]):
        L, v = r["e2e_latency_ms_pooled"], r["verdict"]
        over = sum(q["over_trigger"] for q in r["batch_duration_ms"].values())
        out.append(f"| {r['input']['target_rate_ev_s']:,.0f} | {r['input']['achieved_rate_ev_s']:,.1f} | "
                   f"{r['input']['records']:,} | {s(v['worst_query_batch_p95_ms'])} | {over} | "
                   f"{s(L['p50'])} / {s(L['p95'])} / {s(L['p99'])} | {'yes' if v['sustainable'] else '**no**'} | `{f}` |")
    out += ["", "Rule: sustainable = p95 batch duration of every query < trigger AND consumer lag not growing. "
            "Note: with no offset cap the Kafka source's `maxOffsetsBehindLatest` is 0 after every batch, so the "
            "verdict rests on batch duration vs trigger.", ""]

    reps = load("E4_top_rep_fresh_*.json")
    if reps:
        w = [r["verdict"]["worst_query_batch_p95_ms"] for _, r in reps]
        p50 = [r["e2e_latency_ms_pooled"]["p50"] for _, r in reps]
        p95 = [r["e2e_latency_ms_pooled"]["p95"] for _, r in reps]
        p99 = [r["e2e_latency_ms_pooled"]["p99"] for _, r in reps]
        ach = [r["input"]["achieved_rate_ev_s"] for _, r in reps]
        sus = sum(1 for _, r in reps if r["verdict"]["sustainable"])
        out += ["### Top step repeated 3× (3,200 ev/s target, FRESH pipeline + checkpoint per repetition)", "",
                "| Metric | median | min – max |", "|---|---|---|",
                f"| achieved ev/s | {statistics.median(ach):,.1f} | {min(ach):,.1f} – {max(ach):,.1f} |",
                f"| worst-query batch p95 (s) | {s(statistics.median(w))} | {s(min(w))} – {s(max(w))} |",
                f"| e2e p50 (s) | {s(statistics.median(p50))} | {s(min(p50))} – {s(max(p50))} |",
                f"| e2e p95 (s) | {s(statistics.median(p95))} | {s(min(p95))} – {s(max(p95))} |",
                f"| e2e p99 (s) | {s(statistics.median(p99))} | {s(min(p99))} – {s(max(p99))} |",
                f"| repetitions under the trigger | {sus} of {len(reps)} | |", "",
                "Files: " + ", ".join(f"`{f}`" for f, _ in reps) + ".", "",
                "**Reading:** ~3,300 ev/s is the **edge** for 3-minute runs (2 of 3 repetitions below the 10 s trigger). "
                "A first repetition run in the same pipeline right after the 6,400 ev/s step was not sustainable "
                "(`E4_top_rep_20261201T200234_s301.json`): `dropDuplicatesWithinWatermark` still held ~1.1 M ids from the "
                "previous step, and batches took 25–32 s. **Dedup state ≈ rate × 1,200 s per query** (an id expires at event time + 10 min and is evicted when the watermark, max event time − 10 min, passes it: ~20 min later; corrected in G9, G8 said × 600), "
                "so runs longer than 10 minutes will sustain less than the 3-minute steps show. Not measured here.", ""]

    sus = load("S_sustained_*.json")
    if sus:
        out += ["### Sustained runs: 15 min, FRESH pipeline each, trigger 10 s, no offset cap (G9)", "",
                "`dropDuplicatesWithinWatermark` evicts an id only ~20 min after its event time (expiry = event time + 10 min, "
                "evicted when the watermark = max event time − 10 min passes it), so its steady state is ~rate × 1,200 s. "
                "**A 15-min run never reaches it** (0 rows evicted, see `dedup_state` in the phase files). Each run is "
                "split into the first 600 s and the rest; the last column says whether batches stayed under the trigger "
                "in the second part, with the state still growing.", "",
                "| Target ev/s | Achieved ev/s | Records | Worst-query batch p95, min 0–10 / after min 10 (s) | Batches > trigger, min 0–10 / after | "
                "Dedup state at end (rows, evicted) | e2e p50 / p95 / p99, whole run (s) | Under trigger after min 10 | Files |",
                "|---|---|---|---|---|---|---|---|---|"]
        notes = []
        for f, r in sorted(sus, key=lambda x: x[1]["input"]["target_rate_ev_s"]):
            exp = next((p for p in sorted(R.glob("S_phases_*.json"))
                        if json.loads(p.read_text(encoding="utf-8"))["experiment"] == r.get("experiment")), None)
            ph = json.loads(exp.read_text(encoding="utf-8")) if exp else None
            if ph:
                qs = ph["queries"].values()
                fill95 = max((q["filling_0_600s"]["dur_p95_ms"] or 0) for q in qs)
                full95 = ph["full_phase_worst_p95_ms"]
                over_f = sum(q["filling_0_600s"]["over_trigger"] for q in qs)
                over_u = ph["full_phase_over_trigger"]
                dmax = max((q["full_after_600s"]["dedup_state_rows_max"] or 0) for q in qs)
                ev = ph.get("dedup_state", {}).get("evicted_rows")
                verdict = "yes" if ph["sustained_under_trigger"] else "**no**"
                cols = f"{s(fill95)} / {s(full95)} | {over_f} / {over_u} | {dmax:,} ({ev:,} evicted) | "
            else:
                cols, verdict = "- | - | - | ", "-"
            L = r["e2e_latency_ms_pooled"]
            star = "" if r.get("latency_records_complete", True) else " ¹"
            out.append(f"| {r['input']['target_rate_ev_s']:,.0f} | {r['input']['achieved_rate_ev_s']:,.1f} | {r['input']['records']:,} | "
                       f"{cols}{s(L['p50'])} / {s(L['p95'])} / {s(L['p99'])}{star} | {verdict} | `{f}`" + (f", `{exp.name}`" if exp else "") + " |")
            if star:
                notes.append(f"¹ Latency covers {L['n']:,} of {r['input']['records']:,} records: the pipeline was stopped by its own "
                             "idle rule while a slow batch was still running (a batch > 60 s looked idle; fixed in G9, not re-run). "
                             "The run had already fallen behind (batches 10–25 s).")
        out += [""] + notes + ([""] if notes else [])

    t2 = load("T_trigger_2s_*.json")
    t10 = [x for x in load("E4_step_*.json") if x[1]["input"]["target_rate_ev_s"] == 1600]
    if t2 and t10:
        out += ["## Trigger 10 s vs 2 s (~1,600 ev/s, about 50% of the edge)", "",
                "| Trigger | Achieved ev/s | agg_product batch p50 / p95 (s) | Batches > trigger (agg_product) | "
                "e2e p50 / p95 / p99 (s) | File |", "|---|---|---|---|---|---|"]
        for f, r in (t10[0], t2[0]):
            b, L = r["batch_duration_ms"]["agg_product"], r["e2e_latency_ms_pooled"]
            out.append(f"| {r['settings']['trigger_s']} s | {r['input']['achieved_rate_ev_s']:,.1f} | "
                       f"{s(b['p50'])} / {s(b['p95'])} | {b['over_trigger']} of {b['n']} | "
                       f"{s(L['p50'])} / {s(L['p95'])} / {s(L['p99'])} | `{f}` |")
        out += ["", "**Reading:** a 2 s trigger does not lower latency here. One micro-batch of 5 queries takes ~4–7 s "
                "(fixed per-batch cost), so with a 2 s trigger every batch overruns and Spark runs them back to back: "
                "the median stays ~10.5 s and the tail gets worse.", ""]

    e5 = load("E5_recovery_*.json")
    if e5:
        f, r = e5[0]
        c = r["catch_up"]
        out += ["## E5: recovery on YARN (driver killed mid-run, restart on the same HDFS checkpoints)", "",
                f"200 ev/s with anomalies, `maxOffsetsPerTrigger` {r['settings']['maxOffsetsPerTrigger']:,}. "
                f"**Downtime {r['downtime_s']} s** (kill → first batch of the resubmitted application; 33 s planned outage "
                f"+ YARN resubmission). Batch ids continue ({r['last_batch_before_kill']['batch']} → "
                f"{r['first_batch_after_restart']['batch']}). **Catch-up {c['seconds']} s** "
                f"({c['batches']} capped batches, {c['records']:,} records). Reconciliation after recovery: "
                f"**{r['reconcile_result']}** (`docs/evidence/reconcile_e5.txt`, `{f}`).", "",
                "**Reading:** the catch-up is limited by the offset cap, not by the cluster. The cap "
                "(rate × trigger-wait / 3 = rate × 10 s, the late-data validity rule) equals one trigger of new input, "
                "so the backlog only drains once the input slows; the capped batches themselves took 2–6 s.", ""]

    out += ["## Known limitations and next steps", "",
            "- **Per-batch fixed cost** (5 independent queries, each re-reading Kafka, re-parsing JSON, running its own "
            "dedup) sets a floor of ~4–7 s per micro-batch. Next step: one parse/validate/dedup stage writing a clean "
            "topic (or `foreachBatch` fan-out), so the 4 aggregates share the work.",
            "- **Dedup state grows with rate × watermark** (4 copies). Next step: the shared stage above (1 copy), "
            "RocksDB state store, or a shorter watermark.",
            "- **Python UDF** enrichment (country + UA) runs per view row; pandas UDFs or a broadcast lookup would cut it.",
            "- Single host: 3 brokers, 1 NodeManager, 1 DataNode on one laptop. Numbers are for this setup only.", ""]
    (R / "SUMMARY.md").write_text("\n".join(out) + "\n", encoding="utf-8")
    print("\n".join(out))


if __name__ == "__main__":
    main()
