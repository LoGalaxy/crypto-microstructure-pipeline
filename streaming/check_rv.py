"""Check the realized_vol_5m view against a pandas recomputation on one hour of bars_1s.

The view's 5-minute windows reach back before the hour, so the pandas side reads the hour
plus the 5 minutes before it, and the comparison is made on the hour only.
Usage: python streaming/check_rv.py SYMBOL 'YYYY-MM-DD HH:00' [--dsn ...]
"""
import argparse

import numpy as np
import pandas as pd
import psycopg2

from pipeline_config import load_config

WINDOW = pd.Timedelta(seconds=300)


def rv_5m(bars: pd.DataFrame) -> pd.DataFrame:
    """Reference computation: log-return to the previous bar (forward-fill semantics), then
    sqrt of the sum of squared returns over (t - 300 s, t], per symbol."""
    out = []
    for _, group in bars.sort_values("window_start").groupby("symbol"):
        group = group.set_index("window_start")
        r = np.log(group["close"] / group["close"].shift(1))
        sums = (r ** 2).rolling(WINDOW, closed="right").sum()
        counts = r.rolling(WINDOW, closed="right").count()
        out.append(group.assign(log_return=r, n_returns=counts, rv_5m=np.sqrt(sums)))
    return pd.concat(out).reset_index()


def query(conn, sql: str, params: tuple) -> pd.DataFrame:
    """Run a query and return its rows as a DataFrame (column names from the cursor)."""
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def main() -> None:
    """Read the hour from the view and from bars_1s, compare, exit 1 on a difference."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("symbol")
    parser.add_argument("hour", type=pd.Timestamp)
    parser.add_argument("--dsn", default=load_config()["dsn"])
    args = parser.parse_args()
    start = args.hour.tz_localize("UTC") if args.hour.tzinfo is None else args.hour
    end = start + pd.Timedelta(hours=1)
    with psycopg2.connect(args.dsn) as conn:
        bars = query(conn, "SELECT symbol, window_start, close FROM bars_1s "
                     "WHERE symbol = %s AND window_start < %s ORDER BY window_start",
                     (args.symbol, end))
        view = query(conn, "SELECT symbol, window_start, n_returns, rv_5m FROM realized_vol_5m "
                     "WHERE symbol = %s AND window_start >= %s AND window_start < %s "
                     "ORDER BY window_start", (args.symbol, start, end))
    conn.close()
    bars["close"] = bars["close"].astype(float)
    reference = rv_5m(bars)
    reference = reference[(reference["window_start"] >= start) & (reference["window_start"] < end)]
    merged = view.merge(reference, on=["symbol", "window_start"], suffixes=("_db", "_pd"))
    diff = (merged["rv_5m_db"] - merged["rv_5m_pd"]).abs()
    print(f"{args.symbol} {start:%Y-%m-%d %H:%M}: {len(view)} seconds in the view, "
          f"{len(merged)} compared; RV 5 min min {merged['rv_5m_db'].min() * 1e4:.2f} bp, "
          f"median {merged['rv_5m_db'].median() * 1e4:.2f} bp, "
          f"max {merged['rv_5m_db'].max() * 1e4:.2f} bp; max |db - pandas| = {diff.max():.3g}; "
          f"returns per window: same in {int((merged['n_returns_db'] == merged['n_returns_pd']).sum())}")
    if len(merged) != len(view) or len(view) == 0 or diff.max() > 1e-12 \
            or (merged["n_returns_db"] != merged["n_returns_pd"]).any():
        raise SystemExit("MISMATCH")
    print("OK: view equals the pandas recomputation")


if __name__ == "__main__":
    main()
