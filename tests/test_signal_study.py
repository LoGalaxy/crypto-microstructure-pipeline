"""Signal study (analysis/signal_study.py): daily IC, summary, deciles."""
import numpy as np
import pandas as pd
import pytest

from signal_study import daily_ic, deciles, summarize_ic

START = pd.Timestamp("2026-11-01 00:00", tz="UTC")


def synthetic_signal(days=3, minutes=300, beta=1e-4, seed=0):
    """Signal rows where the next return is beta * ofi plus noise, two symbols."""
    rng = np.random.default_rng(seed)
    frames = []
    for symbol in ("BTCUSDT", "ETHUSDT"):
        for d in range(days):
            ofi = rng.uniform(-1, 1, minutes)
            ret = beta * ofi + rng.normal(0, 1e-4, minutes)
            day = (START + pd.Timedelta(days=d)).date()
            frames.append(pd.DataFrame({"symbol": symbol, "date": day, "ofi": ofi,
                                        "ret_same": 5 * ofi * 1e-4, "ret_next_1": ret}))
    return pd.concat(frames, ignore_index=True)


def test_daily_ic_and_summary():
    """A predictive synthetic signal gives a positive IC every day; ret_same is a perfect
    monotone function of ofi (IC = 1); the t-statistic is mean / (std / sqrt(days))."""
    daily = daily_ic(synthetic_signal(), targets=("ret_same", "ret_next_1"))
    assert len(daily) == 2 * 3 * 2
    summary = summarize_ic(daily).set_index(["symbol", "target"])
    assert summary.loc[("BTCUSDT", "ret_same"), "mean_ic"] == pytest.approx(1.0)
    row = summary.loc[("BTCUSDT", "ret_next_1")]
    assert row["days"] == 3 and row["positive_days"] == 1.0 and row["mean_ic"] > 0.3
    assert row["t_stat"] == pytest.approx(row["mean_ic"] / (row["std_ic"] / np.sqrt(3)))


def test_deciles_have_equal_counts_and_increase():
    """Ten deciles of equal size per symbol; mean next return increases with ofi."""
    table = deciles(synthetic_signal(), targets=("ret_next_1",))
    btc = table[table["symbol"] == "BTCUSDT"].sort_values("decile")
    assert list(btc["decile"]) == list(range(1, 11))
    assert btc["minutes"].nunique() == 1
    assert btc["mean_bp"].iloc[-1] > btc["mean_bp"].iloc[0]
    assert (btc["ofi_max"].iloc[:-1].to_numpy() <= btc["ofi_min"].iloc[1:].to_numpy()).all()
