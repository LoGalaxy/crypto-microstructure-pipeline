"""Out-of-sample test of the OFI signal with trading costs (E5).

Walk-forward by calendar month: the decile thresholds of ofi (10th and 90th percentiles)
are estimated on every month before the test month (expanding window) and applied, without
change, to the test month. Strategy: at the end of minute t, long if ofi_t >= upper
threshold, short if ofi_t <= lower threshold, position closed one minute later; trade
return = side x ret_next_1. Every signal is counted as one round trip (no netting of
consecutive minutes on the same side), with an assumed cost of 20 bp per round trip
(taker fees plus half-spread on both legs, stated as an assumption, not measured).

Output: results/signal/oos.csv (per symbol and test month, plus every month together).
Usage: python analysis/signal_oos.py [--signal data/derived/signal] [--cost-bp 20]
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from signal_study import BP, read_signal


def month_of(dates: pd.Series) -> pd.Series:
    """Calendar month ('2026-09') of each date."""
    return pd.to_datetime(dates).dt.strftime("%Y-%m")


def trades_for_month(train: pd.DataFrame, test: pd.DataFrame, low_q: float = 0.1,
                     high_q: float = 0.9) -> pd.DataFrame:
    """Signals of the test minutes with thresholds from the training minutes only."""
    lower, upper = train["ofi"].quantile([low_q, high_q])
    valid = test.dropna(subset=["ret_next_1"])
    side = np.where(valid["ofi"] >= upper, 1, np.where(valid["ofi"] <= lower, -1, 0))
    out = valid.assign(side=side, lower=lower, upper=upper)
    out = out[out["side"] != 0]
    return out.assign(gross_bp=out["side"] * out["ret_next_1"] * BP)


def summarize(trades: pd.DataFrame, cost_bp: float) -> dict:
    """Trades, longs, shorts, gross mean (bp) and its standard error, hit rate, net mean."""
    gross = trades["gross_bp"]
    n = len(gross)
    return {"trades": n, "longs": int((trades["side"] > 0).sum()),
            "shorts": int((trades["side"] < 0).sum()),
            "gross_mean_bp": gross.mean() if n else np.nan,
            "gross_se_bp": gross.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan,
            "hit_rate": (gross > 0).mean() if n else np.nan,
            "cost_bp": cost_bp, "net_mean_bp": gross.mean() - cost_bp if n else np.nan}


def walk_forward(signal: pd.DataFrame, cost_bp: float) -> pd.DataFrame:
    """One row per symbol and test month (every month after the first), plus 'all'."""
    rows = []
    signal = signal.assign(month=month_of(signal["date"]))
    for symbol, group in signal.groupby("symbol", sort=True):
        months = sorted(group["month"].unique())
        all_trades = []
        for i, month in enumerate(months[1:], start=1):
            train = group[group["month"].isin(months[:i])]
            test = group[group["month"] == month]
            trades = trades_for_month(train, test)
            all_trades.append(trades)
            rows.append({"symbol": symbol, "test_month": month,
                         "train_months": f"{months[0]}..{months[i - 1]}",
                         "test_days": test["date"].nunique(),
                         "lower": trades["lower"].iloc[0] if len(trades) else np.nan,
                         "upper": trades["upper"].iloc[0] if len(trades) else np.nan,
                         **summarize(trades, cost_bp)})
        if all_trades:
            rows.append({"symbol": symbol, "test_month": "all",
                         "train_months": "expanding",
                         "test_days": sum(r["test_days"] for r in rows
                                          if r["symbol"] == symbol and r["test_month"] != "all"),
                         "lower": np.nan, "upper": np.nan,
                         **summarize(pd.concat(all_trades), cost_bp)})
    return pd.DataFrame(rows)


def main() -> None:
    """Run the walk-forward test and write the table."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--signal", type=Path, default=Path("data/derived/signal"))
    parser.add_argument("--out", type=Path, default=Path("results/signal"))
    parser.add_argument("--cost-bp", type=float, default=20.0)
    args = parser.parse_args()
    table = walk_forward(read_signal(args.signal), args.cost_bp)
    args.out.mkdir(parents=True, exist_ok=True)
    table.to_csv(args.out / "oos.csv", index=False, float_format="%.6g")
    print(table.to_string(index=False, float_format=lambda v: f"{v:.4f}"))


if __name__ == "__main__":
    main()
