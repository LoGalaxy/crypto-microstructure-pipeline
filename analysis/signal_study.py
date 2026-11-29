"""Signal study (E5): does the order-flow imbalance of a minute predict the next return?

  - Daily Spearman IC between ofi_t and each forward return (1, 5, 15, 60 minutes) and
    the contemporaneous return ret_same (sanity check of the sign: must be strongly
    positive). Per symbol: mean, standard deviation, t-statistic of the mean over days
    (mean / (std / sqrt(days))), share of positive days.
  - Deciles of ofi_t per symbol (full sample, equal counts): mean forward return in basis
    points with its standard error, for every horizon.

Outputs: results/signal/ic_daily.csv, ic_summary.csv, deciles.csv.
Usage: python analysis/signal_study.py [--signal data/derived/signal] [--out results/signal]
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import spearmanr

HORIZONS: tuple[int, ...] = (1, 5, 15, 60)
TARGETS: tuple[str, ...] = ("ret_same",) + tuple(f"ret_next_{h}" for h in HORIZONS)
MIN_MINUTES_PER_DAY = 100      # a day with fewer valid minutes gives no IC
BP = 1e4


def read_signal(signal_dir: Path) -> pd.DataFrame:
    """Every symbol's signal dataset."""
    return pd.concat([pd.read_parquet(p) for p in sorted(signal_dir.glob("*.parquet"))],
                     ignore_index=True)


def daily_ic(signal: pd.DataFrame, targets=TARGETS) -> pd.DataFrame:
    """One row per symbol, day and target: Spearman IC of ofi vs the target, and the number
    of minutes used (rows where both are defined)."""
    rows = []
    for (symbol, day), group in signal.groupby(["symbol", "date"], sort=True):
        for target in targets:
            valid = group[["ofi", target]].dropna()
            if len(valid) < MIN_MINUTES_PER_DAY:
                continue
            ic = spearmanr(valid["ofi"], valid[target]).statistic
            rows.append({"symbol": symbol, "date": day, "target": target, "ic": ic,
                         "minutes": len(valid)})
    return pd.DataFrame(rows)


def summarize_ic(daily: pd.DataFrame) -> pd.DataFrame:
    """Per symbol and target: days, mean IC, std, t-statistic, share of positive days."""
    rows = []
    for (symbol, target), group in daily.groupby(["symbol", "target"], sort=True):
        ic = group["ic"].to_numpy()
        std = ic.std(ddof=1) if len(ic) > 1 else np.nan
        rows.append({"symbol": symbol, "target": target, "days": len(ic),
                     "mean_ic": ic.mean(), "std_ic": std,
                     "t_stat": ic.mean() / (std / np.sqrt(len(ic))) if std > 0 else np.nan,
                     "positive_days": (ic > 0).mean(),
                     "minutes": int(group["minutes"].sum())})
    return pd.DataFrame(rows)


def deciles(signal: pd.DataFrame, targets=TARGETS, n: int = 10) -> pd.DataFrame:
    """Per symbol: ofi deciles over the full sample (ties broken by order, so every decile
    has the same number of minutes), mean target return in bp and its standard error."""
    rows = []
    for symbol, group in signal.groupby("symbol", sort=True):
        decile = pd.qcut(group["ofi"].rank(method="first"), n, labels=False) + 1
        for target in targets:
            frame = pd.DataFrame({"decile": decile, "ret": group[target] * BP,
                                  "ofi": group["ofi"]}).dropna()
            for d, part in frame.groupby("decile"):
                rows.append({"symbol": symbol, "target": target, "decile": int(d),
                             "minutes": len(part), "ofi_min": part["ofi"].min(),
                             "ofi_max": part["ofi"].max(), "mean_bp": part["ret"].mean(),
                             "se_bp": part["ret"].std(ddof=1) / np.sqrt(len(part))})
    return pd.DataFrame(rows)


def main() -> None:
    """Compute and write the IC and decile tables; print the summary."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--signal", type=Path, default=Path("data/derived/signal"))
    parser.add_argument("--out", type=Path, default=Path("results/signal"))
    args = parser.parse_args()
    signal = read_signal(args.signal)
    daily = daily_ic(signal)
    summary = summarize_ic(daily)
    table = deciles(signal)
    args.out.mkdir(parents=True, exist_ok=True)
    daily.to_csv(args.out / "ic_daily.csv", index=False)
    summary.to_csv(args.out / "ic_summary.csv", index=False, float_format="%.6g")
    table.to_csv(args.out / "deciles.csv", index=False, float_format="%.6g")
    with pd.option_context("display.width", 160, "display.max_columns", 20):
        print(summary.to_string(index=False, float_format=lambda v: f"{v:.4f}"))
        print(table[table["target"] == "ret_next_1"].to_string(
            index=False, float_format=lambda v: f"{v:.3f}"))


if __name__ == "__main__":
    main()
