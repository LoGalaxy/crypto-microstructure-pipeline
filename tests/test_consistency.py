"""Unit tests for batch/consistency.py comparison logic (no database needed)."""
import pandas as pd
import pytest

from consistency import VALUE_COLUMNS, compare, parse_duration_us

MIN_US = 60_000_000


def bars(*rows) -> pd.DataFrame:
    """Bars of BTCUSDT; each row = (window index, overrides dict)."""
    records = []
    for i, overrides in rows:
        bar = {"symbol": "BTCUSDT", "window_start": i * MIN_US, "window_end": (i + 1) * MIN_US,
               "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5,
               "n_agg_trades": 10, "n_trades": 20, "volume": 2.0, "quote_volume": 200.5,
               "vwap": 100.25, "buy_volume": 1.0, "sell_volume": 1.0, "signed_volume": 0.0,
               "ofi": 0.0}
        bar.update(overrides)
        records.append(bar)
    return pd.DataFrame(records)[["symbol", "window_start"] + VALUE_COLUMNS]


def test_parse_duration_us():
    """Spark-style durations are converted to microseconds; bad input is refused."""
    assert parse_duration_us("10 seconds") == 10_000_000
    assert parse_duration_us("1 minute") == 60_000_000
    assert parse_duration_us("500 milliseconds") == 500_000
    with pytest.raises(ValueError):
        parse_duration_us("ten seconds")


def test_identical_bars_match():
    """Identical bar sets: everything matched, no example rows."""
    counts, examples = compare(bars((0, {}), (1, {})), bars((0, {}), (1, {})), 1e-9, None)

    assert (counts["matched"], counts["differing"], counts["extra"]) == (2, 0, 0)
    assert examples.empty


def test_float_tolerance_and_exact_columns():
    """Float columns use a relative tolerance, count columns must be exact."""
    reference = bars((0, {}), (1, {}), (2, {}))
    test = bars((0, {"volume": 2.0 * (1 + 1e-12)}),          # within 1e-9: match
                (1, {"vwap": 100.25 * (1 + 1e-6)}),          # outside: differs
                (2, {"n_trades": 21}))                       # exact column: differs
    counts, examples = compare(test, reference, 1e-9, None)

    assert (counts["matched"], counts["differing"]) == (1, 2)
    assert list(examples["columns"]) == ["vwap", "n_trades"]


def test_near_zero_ofi_uses_scaled_tolerance():
    """OFI and signed volume near 0 are compared with a tolerance scaled to the bar."""
    # buy ~ sell: ofi and signed_volume near 0, a 1e-15 absolute difference is rounding
    reference = bars((0, {"signed_volume": 1e-16, "ofi": 5e-17}))
    test = bars((0, {"signed_volume": 2e-15, "ofi": 1e-15}))
    counts, _ = compare(test, reference, 1e-9, None)

    assert counts["matched"] == 1


def test_missing_windows_expected_only_after_final_watermark():
    """A missing window is expected only if it ends after the final watermark."""
    reference = bars((0, {}), (1, {}), (2, {}), (3, {}))
    test = bars((0, {}), (2, {}))                    # window 1 lost, window 3 not emitted
    final_watermark = 3 * MIN_US + 30_000_000        # 00:03:30 < end of window 3 (00:04)
    counts, examples = compare(test, reference, 1e-9, final_watermark)

    assert counts["missing_expected"] == 1
    assert counts["missing_unexpected"] == 1
    assert list(examples["window_start_us"]) == [1 * MIN_US]


def test_extra_windows_are_unexpected():
    """A window present only in the tested source is reported as extra."""
    counts, examples = compare(bars((0, {}), (5, {})), bars((0, {})), 1e-9, None)

    assert counts["extra"] == 1
    assert list(examples["kind"]) == ["extra"]
