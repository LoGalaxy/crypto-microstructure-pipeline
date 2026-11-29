"""Signal dataset (E5): one row per symbol and minute from the batch 1-minute bars, with the
order-flow imbalance of the minute and the log-returns around it.

  ofi          order-flow imbalance of minute t (signed volume / volume, in [-1, 1])
  ret_same     ln(close_t / close_{t-1})         contemporaneous return (sign check)
  ret_next_h   ln(close_{t+h} / close_t)         forward return over h minutes, h in HORIZONS

A return is defined only if the other bar exists exactly that many minutes away (minutes
without any trade have no bar): returns are looked up by timestamp, never by row position,
so a gap gives a missing value instead of a return over a longer, unknown period. The
forward returns use only bars strictly after t; ofi uses only trades of minute t.

Usage: python analysis/signal_dataset.py [--bars data/derived/bars_batch/window=1m]
           [--out data/derived/signal]
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

HORIZONS: tuple[int, ...] = (1, 5, 15, 60)
MINUTE = pd.Timedelta(minutes=1)


def read_bars(bars_dir: Path) -> pd.DataFrame:
    """1-minute bars of every symbol (hive folders symbol=...), sorted by symbol and time."""
    frame = pd.read_parquet(bars_dir, columns=["window_start", "close", "ofi", "volume",
                                               "n_trades", "symbol"])
    frame["symbol"] = frame["symbol"].astype(str)
    frame["window_start"] = pd.to_datetime(frame["window_start"], utc=True)
    return frame.sort_values(["symbol", "window_start"]).reset_index(drop=True)


def log_return_to(close: pd.Series, minutes: int) -> pd.Series:
    """ln(close at t + minutes / close at t) for a close series indexed by minute start;
    NaN when no bar exists exactly at t + minutes (negative minutes look backwards)."""
    other = close.reindex(close.index + minutes * MINUTE).to_numpy()
    return pd.Series(np.log(other / close.to_numpy()), index=close.index)


def build_signal(bars: pd.DataFrame, horizons=HORIZONS) -> pd.DataFrame:
    """Signal rows of every symbol: ofi, ret_same and the forward returns."""
    parts = []
    for symbol, group in bars.groupby("symbol", sort=True):
        group = group.set_index("window_start")
        if not group.index.is_unique:
            raise ValueError(f"{symbol}: duplicate minutes in the bars")
        out = pd.DataFrame({"symbol": symbol, "ofi": group["ofi"], "close": group["close"],
                            "volume": group["volume"], "n_trades": group["n_trades"]},
                           index=group.index)
        out["ret_same"] = -log_return_to(group["close"], -1)       # ln(c_t / c_{t-1})
        for h in horizons:
            out[f"ret_next_{h}"] = log_return_to(group["close"], h)
        parts.append(out)
    signal = pd.concat(parts).rename_axis("window_start").reset_index()
    signal["date"] = signal["window_start"].dt.date
    return signal


def check_no_lookahead(signal: pd.DataFrame, horizons=HORIZONS) -> None:
    """Recompute every forward return independently (dictionary lookup of the close at
    t + h) and raise AssertionError on any difference: catches a shift by one row or a
    return computed across a gap."""
    for symbol, group in signal.groupby("symbol"):
        closes = dict(zip(group["window_start"], group["close"]))
        for h in horizons:
            expected = np.array([np.log(closes[t + h * MINUTE] / c) if t + h * MINUTE in closes
                                 else np.nan for t, c in zip(group["window_start"], group["close"])])
            got = group[f"ret_next_{h}"].to_numpy()
            if not np.allclose(got, expected, rtol=0, atol=1e-12, equal_nan=True):
                raise AssertionError(f"{symbol}: ret_next_{h} is not ln(close[t+{h}] / close[t])")


def main() -> None:
    """Build, check and save the dataset (one Parquet file per symbol)."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bars", type=Path, default=Path("data/derived/bars_batch/window=1m"))
    parser.add_argument("--out", type=Path, default=Path("data/derived/signal"))
    args = parser.parse_args()
    signal = build_signal(read_bars(args.bars))
    check_no_lookahead(signal)
    args.out.mkdir(parents=True, exist_ok=True)
    for symbol, group in signal.groupby("symbol"):
        group.to_parquet(args.out / f"{symbol}.parquet", index=False)
        print(f"{symbol}: {len(group):,} minutes, {group['date'].nunique()} days, "
              f"{group['ret_next_1'].notna().sum():,} with a next-minute return, "
              f"{group['date'].min()} .. {group['date'].max()}")


if __name__ == "__main__":
    main()
