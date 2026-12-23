"""Which progress records count as real batches, and how latency quantiles are taken."""
from bench.summarize import overlaps
from spark_jobs.metrics import latency_quantiles_ms, quantile, real_batches


def test_idle_and_repeated_progress_records_are_dropped():
    records = [
        {"query": "q", "batch": 1, "input": 100, "ts": "first"},
        {"query": "q", "batch": 2, "input": 0},                      # idle event with the next batch id
        {"query": "q", "batch": 1, "input": 100, "ts": "restart"},   # re-executed after a restart
        {"query": "q", "batch": 1, "input": 40},
    ]
    assert real_batches(records) == {("q", 1): records[2]}


def test_quantile_uses_the_nearest_index():
    assert quantile([], 0.5) is None
    assert quantile([1, 2, 3, 4, 5], 0.5) == 3
    assert quantile([1, 2, 3, 4, 5], 0.99) == 5


def test_latency_is_commit_time_minus_kafka_time():
    assert latency_quantiles_ms(10.0, [9000, 8000, 7000]) == (2000, 3000, 3000)


def test_overlaps_compares_offset_ranges_per_partition():
    run_before, run_after = {"0": 100, "1": 50}, {"0": 200, "1": 80}
    assert overlaps({"0": 150, "1": 0}, {"0": 160, "1": 10}, run_before, run_after)
    assert not overlaps({"0": 200, "1": 0}, {"0": 250, "1": 50}, run_before, run_after)
