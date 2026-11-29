"""Signal dataset (analysis/signal_dataset.py): returns looked up by timestamp, no
look-ahead, no return across a gap."""
import numpy as np
import pandas as pd
import pytest

from signal_dataset import build_signal, check_no_lookahead

START = pd.Timestamp("2026-11-01 00:00", tz="UTC")


def bars(closes, ofis=None, symbol="BTCUSDT", skip=()):
    """1-minute bars with the given closes; minutes listed in skip have no bar (gap)."""
    minutes = [m for m in range(len(closes) + len(skip)) if m not in skip]
    ofis = ofis if ofis is not None else [0.0] * len(closes)
    return pd.DataFrame({"window_start": [START + pd.Timedelta(minutes=m) for m in minutes],
                         "close": closes, "ofi": ofis, "volume": 1.0, "n_trades": 1,
                         "symbol": symbol})


def test_ret_next_is_the_log_return_to_the_next_minute():
    """ret_next_1 of minute t = ln(close[t+1] / close[t]); the last minute has none."""
    closes = [100.0, 101.0, 99.0, 102.0]
    signal = build_signal(bars(closes), horizons=(1, 2))
    expected = [np.log(closes[i + 1] / closes[i]) for i in range(3)] + [np.nan]
    np.testing.assert_allclose(signal["ret_next_1"], expected, equal_nan=True)
    np.testing.assert_allclose(signal["ret_next_2"],
                               [np.log(99 / 100), np.log(102 / 101), np.nan, np.nan],
                               equal_nan=True)
    np.testing.assert_allclose(signal["ret_same"],
                               [np.nan] + [np.log(closes[i] / closes[i - 1]) for i in (1, 2, 3)],
                               equal_nan=True)
    check_no_lookahead(signal, horizons=(1, 2))


def test_no_return_across_a_gap():
    """Minute 2 has no bar: minute 1 has no next-minute return (the row after it is two
    minutes later), and minute 3 has no contemporaneous return."""
    signal = build_signal(bars([100.0, 101.0, 103.0, 104.0], skip=(2,)), horizons=(1,))
    by_minute = signal.set_index(signal["window_start"].dt.minute)
    assert np.isnan(by_minute.loc[1, "ret_next_1"])
    assert np.isnan(by_minute.loc[3, "ret_same"])
    assert by_minute.loc[3, "ret_next_1"] == pytest.approx(np.log(104 / 103))
    check_no_lookahead(signal, horizons=(1,))


def test_shifted_returns_are_detected():
    """A deliberately shifted forward return (look-ahead by one more minute, or the past
    return used as 'next') fails the check."""
    signal = build_signal(bars([100.0, 101.0, 99.0, 102.0, 103.0]), horizons=(1,))
    ahead = signal.assign(ret_next_1=signal["ret_next_1"].shift(-1))
    with pytest.raises(AssertionError):
        check_no_lookahead(ahead, horizons=(1,))
    past = signal.assign(ret_next_1=signal["ret_same"])
    with pytest.raises(AssertionError):
        check_no_lookahead(past, horizons=(1,))
