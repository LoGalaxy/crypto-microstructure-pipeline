"""Pandas reference of the realized volatility (streaming/check_rv.py)."""
import numpy as np
import pandas as pd
import pytest

from check_rv import rv_5m

START = pd.Timestamp("2026-11-01 00:00:00", tz="UTC")


def test_rv_is_sqrt_of_squared_returns_over_the_last_300_seconds():
    """RV at t uses the returns of (t - 300 s, t]; a missing second is forward-filled, so
    the return across the gap is counted once, in the second that ends it."""
    seconds = [0, 1, 2, 5, 301, 302]                      # gap after 2 s and after 5 s
    closes = [100.0, 101.0, 100.5, 102.0, 101.0, 101.5]
    bars = pd.DataFrame({"symbol": "BTCUSDT", "close": closes,
                         "window_start": [START + pd.Timedelta(seconds=s) for s in seconds]})
    out = rv_5m(bars).set_index(bars["window_start"].dt.second + 60 * bars["window_start"].dt.minute)
    r = np.log(np.array(closes[1:]) / np.array(closes[:-1]))
    assert np.isnan(out.loc[0, "rv_5m"])
    assert out.loc[5, "rv_5m"] == pytest.approx(np.sqrt((r[:3] ** 2).sum()))
    assert out.loc[301, "n_returns"] == 3                 # returns at 2, 5 and 301 s
    assert out.loc[301, "rv_5m"] == pytest.approx(np.sqrt((r[1:4] ** 2).sum()))
    assert out.loc[302, "rv_5m"] == pytest.approx(np.sqrt((r[2:5] ** 2).sum()))
