"""Disorder injection of the producer (simulated network jitter)."""
import pytest

from disorder import with_disorder


def rows(n, step_us=1000):
    """n trades, one every step_us."""
    return [{"agg_trade_id": i, "time_us": i * step_us} for i in range(n)]


def test_no_disorder_keeps_order():
    """fraction 0: same rows, same order, sent at their own event time."""
    out = list(with_disorder(rows(50), 0.0, 1000))
    assert [r["agg_trade_id"] for _, r in out] == list(range(50))
    assert all(t == r["time_us"] for t, r in out)


def test_disorder_delays_a_fraction_by_at_most_max_ms():
    """Every row is sent exactly once; the delayed share is close to the fraction; no row
    is sent more than max_ms of event time after its own time, nor before it."""
    n, fraction, max_ms = 20_000, 0.1, 50
    out = list(with_disorder(rows(n), fraction, max_ms, seed=7))
    assert sorted(r["agg_trade_id"] for _, r in out) == list(range(n))
    delays = [t - r["time_us"] for t, r in out]
    assert min(delays) >= 0 and max(delays) <= max_ms * 1000
    late = sum(d > 0 for d in delays)
    assert late / n == pytest.approx(fraction, abs=0.01)
    ids = [r["agg_trade_id"] for _, r in out]
    assert sum(b < a for a, b in zip(ids, ids[1:])) > 0              # really out of order
    assert [t for t, _ in out] == sorted(t for t, _ in out)          # send times ordered


def test_disorder_is_reproducible_with_the_seed():
    """Same seed, same sending order; another seed, another order."""
    order = lambda seed: [r["agg_trade_id"] for _, r in with_disorder(rows(2000), 0.2, 20, seed)]
    assert order(1) == order(1)
    assert order(1) != order(2)


def test_invalid_parameters():
    """A fraction outside [0, 1] or a negative delay is refused."""
    with pytest.raises(ValueError):
        list(with_disorder(rows(1), 1.5, 10))
    with pytest.raises(ValueError):
        list(with_disorder(rows(1), 0.1, -1))


def test_completeness_cutoff_is_a_whole_minute_one_minute_before_the_end():
    """The cutoff is at least 60 s before the last event, on a minute boundary, and the
    count is the number of trades strictly before it."""
    import pyarrow as pa
    from replay import completeness_cutoff
    times = [0, 30_000_000, 59_999_999, 60_000_000, 150_000_000, 185_000_000]
    cutoff, before = completeness_cutoff(pa.table({"time_us": times}))
    assert cutoff == 120_000_000          # 185 s - 60 s = 125 s, rounded down to 120 s
    assert before == 4
