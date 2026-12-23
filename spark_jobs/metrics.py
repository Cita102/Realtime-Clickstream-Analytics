"""Batch metrics: one implementation of "which progress records are real batches", used by the
pipeline's monitor (writes pipeline_batch_metrics) and by clickstream/reconcile.py.

Spark progress quirks (found in G5):
  * idle "no data" progress events carry the NEXT batch id with numInputRows = 0
  * they repeat the PREVIOUS batch's operator metrics
  * a batch re-executed after a restart reports the same id again
Rule: a real batch has input > 0; per (query, batch) keep the record with the most input.
Pure Python (no Spark import) so the host-side reconcile can import it.
"""


def is_real(p):
    return (p.get("input") or 0) > 0


def real_batches(records):
    """records: iterable of compact progress dicts {query, batch, input, ...} -> {(query, batch): record}."""
    best = {}
    for p in records:
        if not is_real(p):
            continue
        k = (p["query"], p["batch"])
        if k not in best or p["input"] >= best[k]["input"]:
            best[k] = p
    return best


def quantile(sorted_vals, q):
    """Quantile by NEAREST INDEX on the sorted list: element round(q * (n - 1)).
    Not the textbook nearest-rank ceil(q * n); the two differ by at most one position. Exact, no approximation."""
    if not sorted_vals:
        return None
    i = min(len(sorted_vals) - 1, max(0, int(round(q * (len(sorted_vals) - 1)))))
    return sorted_vals[i]


def latency_quantiles_ms(commit_s, kafka_ts_ms):
    """e2e latency of each record = commit time of its batch's upsert - its Kafka CreateTime.
    Equivalent to the assessment §9.1 form latency_q = C - quantile(kafka_ts, 1 - q)."""
    lat = sorted(commit_s * 1000.0 - t for t in kafka_ts_ms)
    return tuple(None if v is None else int(round(v)) for v in (quantile(lat, 0.50), quantile(lat, 0.95),
                                                               quantile(lat, 0.99)))
