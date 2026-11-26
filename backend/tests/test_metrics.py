import pytest

from celery_watch.metrics import QueueHistory, TaskMetrics, bucketize, percentile, runtime_stats


class TestPercentile:
    def test_empty_is_none(self):
        assert percentile([], 50) is None

    def test_single_value(self):
        assert percentile([7.0], 99) == 7.0

    @pytest.mark.parametrize(
        ("q", "expected"),
        [(0, 1.0), (25, 1.75), (50, 2.5), (75, 3.25), (90, 3.7), (100, 4.0)],
    )
    def test_linear_interpolation_matches_numpy_default(self, q, expected):
        assert percentile([4, 1, 3, 2], q) == pytest.approx(expected)

    def test_p99_of_hundred_values(self):
        values = list(range(1, 101))
        assert percentile(values, 99) == pytest.approx(99.01)
        assert percentile(values, 50) == pytest.approx(50.5)

    @pytest.mark.parametrize("q", [-1, 100.1])
    def test_out_of_range(self, q):
        with pytest.raises(ValueError):
            percentile([1, 2], q)


def test_runtime_stats():
    stats = runtime_stats([1.0, 2.0, 3.0, 10.0])
    assert stats["count"] == 4
    assert stats["mean"] == pytest.approx(4.0)
    assert stats["p50"] == pytest.approx(2.5)
    assert stats["max"] == 10.0
    assert runtime_stats([])["p90"] is None


class TestTaskMetrics:
    def test_rates_over_window(self):
        m = TaskMetrics(retention_seconds=600)
        for i in range(8):
            m.record(1000 + i, "a", "succeeded", runtime=float(i + 1))
        m.record(1010, "a", "failed")
        m.record(1011, "b", "failed")
        m.record(1012, "b", "retried")

        s = m.summary(now=1020, window_seconds=60)
        assert (s["succeeded"], s["failed"], s["retried"], s["finished"]) == (8, 2, 1, 10)
        assert s["failure_rate"] == pytest.approx(0.2)
        assert s["retry_rate"] == pytest.approx(1 / 11)
        assert s["throughput_per_min"] == pytest.approx(10.0)
        assert s["runtime"]["count"] == 8
        assert s["runtime"]["p50"] == pytest.approx(4.5)

    def test_throughput_uses_observed_time_while_window_is_not_full(self):
        m = TaskMetrics(retention_seconds=600)
        for i in range(30):
            m.record(100 + i, "a", "succeeded", 0.1)
        # Collecting for 60s of a 300s window: 30 tasks -> 30/min, not 6/min.
        s = m.summary(now=160, window_seconds=300, observed_seconds=60)
        assert s["throughput_per_min"] == pytest.approx(30.0)
        assert m.summary(now=160, window_seconds=300)["throughput_per_min"] == pytest.approx(6.0)
        grouped = m.by_task(now=160, window_seconds=300, observed_seconds=60)
        assert grouped["a"]["throughput_per_min"] == pytest.approx(30.0)

    def test_window_excludes_old_outcomes(self):
        m = TaskMetrics(retention_seconds=600)
        m.record(100, "a", "failed")
        m.record(200, "a", "succeeded", 1.0)
        m.record(290, "a", "succeeded", 1.0)
        s = m.summary(now=300, window_seconds=60)
        assert s["finished"] == 1
        assert s["failure_rate"] == 0.0
        assert m.summary(now=300, window_seconds=250)["failed"] == 1

    def test_window_is_capped_by_retention(self):
        m = TaskMetrics(retention_seconds=100)
        m.record(0, "a", "failed")
        m.record(950, "a", "succeeded", 1.0)
        assert m.summary(now=1000, window_seconds=5000)["finished"] == 1

    def test_no_finished_tasks_gives_none_rates(self):
        m = TaskMetrics(retention_seconds=60)
        s = m.summary(now=10, window_seconds=60)
        assert s["failure_rate"] is None
        assert s["retry_rate"] is None
        assert s["runtime"]["count"] == 0

    def test_filter_and_group_by_task(self):
        m = TaskMetrics(retention_seconds=600)
        m.record(10, "a", "succeeded", 1.0)
        m.record(11, "b", "failed")
        m.record(12, "b", "succeeded", 3.0)
        assert m.summary(now=20, window_seconds=60, name="b")["failure_rate"] == 0.5
        grouped = m.by_task(now=20, window_seconds=60)
        assert list(grouped) == ["a", "b"]
        assert grouped["a"]["succeeded"] == 1
        assert grouped["b"]["runtime"]["max"] == 3.0

    def test_prune_drops_outcomes_older_than_retention(self):
        m = TaskMetrics(retention_seconds=60)
        m.record(0, "a", "succeeded", 1.0)
        m.record(50, "a", "succeeded", 1.0)
        m.prune(now=100)
        assert len(m) == 1

    def test_out_of_order_records_stay_sorted(self):
        m = TaskMetrics(retention_seconds=600)
        m.record(10, "a", "succeeded", 1.0)
        m.record(30, "a", "succeeded", 1.0)
        m.record(20, "a", "failed")
        # A window starting at 15 must still see the late-recorded failure at t=20.
        assert m.counts(now=35, window_seconds=20)["failed"] == 1
        m.prune(now=615)
        assert len(m) == 2

    def test_future_outcomes_are_not_counted(self):
        m = TaskMetrics(retention_seconds=600)
        m.record(100, "a", "succeeded", 1.0)
        assert m.counts(now=50, window_seconds=60)["succeeded"] == 0

    def test_rejects_unknown_outcome(self):
        with pytest.raises(ValueError):
            TaskMetrics(60).record(0, "a", "exploded")


class TestQueueHistory:
    def test_retention_and_latest(self):
        h = QueueHistory(retention_seconds=10)
        for t in range(0, 30, 2):
            h.add(t, {"celery": t})
        assert h.latest() == {"celery": 28}
        assert [ts for ts, _ in h.since(0)] == [18, 20, 22, 24, 26, 28]
        assert len(h.since(25)) == 2

    def test_empty(self):
        assert QueueHistory(10).latest() == {}


def test_bucketize_keeps_max_per_bucket():
    samples = [(0, {"q": 1}), (5, {"q": 7}), (9, {"q": 2, "r": 1}), (10, {"q": 0})]
    assert bucketize(samples, 10) == [
        {"ts": 0, "queues": {"q": 7, "r": 1}},
        {"ts": 10, "queues": {"q": 0}},
    ]
    with pytest.raises(ValueError):
        bucketize(samples, 0)
