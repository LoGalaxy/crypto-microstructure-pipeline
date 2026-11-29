"""Walk-forward test (analysis/signal_oos.py): thresholds from earlier months only."""
import numpy as np
import pandas as pd
import pytest

from signal_oos import trades_for_month, walk_forward
from test_signal_study import synthetic_signal


def test_walk_forward_thresholds_come_from_earlier_months_only():
    """Thresholds of a test month are quantiles of the training months; a test month
    with very different ofi values does not move them."""
    train = pd.DataFrame({"ofi": np.linspace(-1, 1, 101), "ret_next_1": 0.0})
    test = pd.DataFrame({"ofi": [0.95, -0.95, 0.0, 5.0], "ret_next_1": [1e-4, 1e-4, 0.0, -1e-4]})
    trades = trades_for_month(train, test)
    assert trades["upper"].iloc[0] == pytest.approx(0.8)
    assert trades["lower"].iloc[0] == pytest.approx(-0.8)
    assert list(trades["side"]) == [1, -1, 1]
    np.testing.assert_allclose(trades["gross_bp"], [1.0, -1.0, -1.0])

    signal = synthetic_signal(days=1).assign(
        date=lambda f: np.where(f.index % 2 == 0, pd.Timestamp("2026-09-15").date(),
                                pd.Timestamp("2026-10-15").date()))
    table = walk_forward(signal, cost_bp=20)
    btc = table[table["symbol"] == "BTCUSDT"].set_index("test_month")
    assert list(btc.index) == ["2026-10", "all"]               # first month only trains
    assert btc.loc["2026-10", "net_mean_bp"] == pytest.approx(btc.loc["2026-10", "gross_mean_bp"] - 20)
