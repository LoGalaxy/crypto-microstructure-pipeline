"""Figures of the experiments, from the committed summary CSVs only (deterministic, no manual
editing). Error bars are mean +/- standard deviation over the repetitions of a
configuration. One PNG and one PDF per figure in results/figures/.

  E1  e1_throughput, e1_latency, e1_lag    (results/e1_saturation.csv)
  E2  e2_cores                             (results/e2_cores.csv)
  E2b e2b_partitions                       (results/e2b_partitions.csv)
  E3  e3_watermark                         (results/e3_watermark.csv)
  E4  e4_batch                             (results/e4_batch.csv)
  E5  e5_deciles, e5_ic_decay              (results/signal/deciles.csv, ic_daily.csv)

A missing CSV skips its figures. Usage: python analysis/plot_experiments.py
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

# Categorical slots in fixed order (validated: lightness, chroma, colour-blind separation);
# slots 3-4 are below 3:1 contrast on white, so every series also has a marker, a line
# style and a legend entry.
COLORS = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100"]
MARKERS = ["o", "s", "^", "D"]
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e4e3df"
DAY_LABELS = {"2026-11-01": "2026-11-01 (quiet day, 0.65 M trades)",
              "2026-08-21": "2026-08-21 (busy day, 4.62 M trades)"}

plt.rcParams.update({
    "figure.figsize": (6.4, 4.0), "figure.dpi": 100, "savefig.dpi": 200,
    "font.size": 9.5, "axes.titlesize": 10.5, "axes.labelsize": 9.5,
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "axes.titleweight": "bold",
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "xtick.color": MUTED, "ytick.color": MUTED,
    "lines.linewidth": 2.0, "lines.markersize": 6, "legend.frameon": False,
    "errorbar.capsize": 3, "svg.hashsalt": "figures",
})


def save(fig, out: Path, name: str) -> None:
    """Write PNG and PDF without timestamps, so the files only change with the data."""
    out.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out / f"{name}.png", metadata={"Software": None})
    fig.savefig(out / f"{name}.pdf", metadata={"CreationDate": None, "Producer": None})
    plt.close(fig)
    print(f"{name}: written")


def read(path: Path) -> pd.DataFrame | None:
    """Summary CSV restricted to finished repetitions, or None if absent."""
    if not path.exists():
        print(f"{path}: missing, figures skipped")
        return None
    frame = pd.read_csv(path)
    return frame[frame["status"] == "ok"] if "status" in frame else frame


def agg(frame: pd.DataFrame, keys: list[str], columns: list[str]) -> pd.DataFrame:
    """Mean and standard deviation (0 for a single repetition) per configuration."""
    grouped = frame.groupby(keys, sort=True)[columns]
    out = grouped.mean().join(grouped.std(ddof=1).fillna(0.0), rsuffix="_std")
    return out.join(grouped.size().rename("n")).reset_index()


def spread(frame: pd.DataFrame, keys: list[str], columns: list[str]) -> pd.DataFrame:
    """Median, minimum and maximum per configuration: for quantities whose repetitions
    differ by more than their mean (saturated runs), where mean +- std would go below 0."""
    grouped = frame.groupby(keys, sort=True)[columns]
    out = grouped.median().join(grouped.min(), rsuffix="_lo").join(grouped.max(), rsuffix="_hi")
    return out.join(grouped.size().rename("n")).reset_index()


def range_err(d: pd.DataFrame, column: str) -> list:
    """Asymmetric error bars from the median to the minimum and the maximum."""
    return [d[column] - d[f"{column}_lo"], d[f"{column}_hi"] - d[column]]


def pipeline_rate(frame: pd.DataFrame) -> pd.Series:
    """Rows per second of the slowest query of a run (both queries read every message)."""
    rates = [c for c in frame.columns if c.endswith("_rate_rows_s")]
    return frame[rates].min(axis=1)


def plot_e1(frame: pd.DataFrame, out: Path) -> None:
    """Throughput, bar latency and peak consumer lag against the offered load."""
    frame = frame.assign(offered=frame["producer_msg_per_s"], rate=pipeline_rate(frame),
                         lat50_1m=frame["1m_lat_p50_ms"] / 1e3, lat95_1m=frame["1m_lat_p95_ms"] / 1e3,
                         lat50_1s=frame["1s_lat_p50_ms"] / 1e3, lat95_1s=frame["1s_lat_p95_ms"] / 1e3,
                         lag=frame[[c for c in frame.columns if c.endswith("_max_lag")]].max(axis=1))
    lifted = frame[frame["notes"] == "lifted cap"]
    original = frame[frame["notes"] == "original cap"]
    cols = ["offered", "rate", "lat50_1m", "lat95_1m", "lat50_1s", "lat95_1s", "lag"]
    by_speed = agg(lifted, ["start", "speed"], cols).sort_values(["start", "offered"])
    by_orig = agg(original, ["start"], cols)
    ranges = spread(lifted, ["start", "speed"], cols).sort_values(["start", "offered"])
    days = [d for d in DAY_LABELS if d in set(by_speed["start"])]

    fig, ax = plt.subplots()
    top = max(by_speed["offered"].max(), by_speed["rate"].max()) * 1.5
    ax.plot([1e2, top], [1e2, top], color=MUTED, lw=1, ls=":", label="processing = offered")
    for i, day in enumerate(days):
        d = by_speed[by_speed["start"] == day]
        ax.errorbar(d["offered"], d["rate"], xerr=d["offered_std"], yerr=d["rate_std"],
                    color=COLORS[i], marker=MARKERS[i], label=DAY_LABELS[day] + ", trigger 1 s, cap 500k")
        o = by_orig[by_orig["start"] == day]
        ax.errorbar(o["offered"], o["rate"], yerr=o["rate_std"], color=COLORS[i], marker=MARKERS[i],
                    mfc="white", ls="none", ms=8, label=f"{day}, original cap (5 s, 50k)")
    ax.set(xscale="log", yscale="log", xlabel="Offered load: producer rate (messages/s)",
           ylabel="Processing rate (rows/s, slowest query)",
           title="E1: processing rate against offered load")
    ax.legend(fontsize=8, loc="upper left")
    save(fig, out, "e1_throughput")

    fig, axes = plt.subplots(1, 2, figsize=(8.8, 3.8), sharey=True)
    for ax, (label, p50, p95) in zip(axes, [("1-second bars", "lat50_1s", "lat95_1s"),
                                            ("1-minute bars", "lat50_1m", "lat95_1m")]):
        for i, day in enumerate(days):
            d = ranges[ranges["start"] == day]
            ax.errorbar(d["offered"], d[p50], yerr=range_err(d, p50), color=COLORS[i],
                        marker=MARKERS[i], label=f"{day} p50")
            ax.errorbar(d["offered"], d[p95], yerr=range_err(d, p95), color=COLORS[i],
                        marker=MARKERS[i], ls="--", mfc="white", label=f"{day} p95")
        ax.set(xscale="log", yscale="log", title=label,
               xlabel="Offered load (messages/s)")
    axes[0].set_ylabel("Bar latency: written - last trade produced (s)")
    axes[1].legend(fontsize=8, title="median of the repetitions,\nbars: min to max",
                   title_fontsize=7.5)
    fig.suptitle("E1: end-to-end bar latency (trigger 1 s, cap 500k)", fontweight="bold")
    save(fig, out, "e1_latency")

    fig, ax = plt.subplots()
    for i, day in enumerate(days):
        d = ranges[ranges["start"] == day]
        ax.errorbar(d["offered"], d["lag"], yerr=range_err(d, "lag"), color=COLORS[i],
                    marker=MARKERS[i], label=DAY_LABELS[day])
    ax.set(xscale="log", yscale="log", xlabel="Offered load (messages/s)",
           ylabel="Peak consumer lag (messages)", title="E1: peak consumer lag")
    ax.legend(fontsize=8, title="median of the repetitions, bars: min to max",
              title_fontsize=7.5)
    save(fig, out, "e1_lag")


def plot_scaling(frame: pd.DataFrame, out: Path, key: str, name: str, xlabel: str,
                 title: str) -> None:
    """Processing rate and speedup against cores or partitions."""
    frame = frame.assign(rate=pipeline_rate(frame))
    cols = ["rate"] + (["kafka_partitions_with_data"] if "kafka_partitions_with_data" in frame else [])
    d = agg(frame, [key], cols).sort_values(key)
    base = d["rate"].iloc[0]
    fig, axes = plt.subplots(1, 2, figsize=(8.8, 3.6))
    axes[0].errorbar(d[key], d["rate"], yerr=d["rate_std"], color=COLORS[0], marker=MARKERS[0])
    axes[0].set(xlabel=xlabel, ylabel="Processing rate (rows/s, slowest query)",
                title="Processing rate", ylim=(0, None))
    if key == "partitions":   # with key = symbol, not every partition receives data
        for x, y, used in zip(d[key], d["rate"], d["kafka_partitions_with_data"]):
            axes[0].annotate(f"{used:.0f} with data", (x, y), textcoords="offset points",
                             xytext=(0, 8), ha="center", fontsize=8, color=MUTED)
    axes[1].plot(d[key], d[key] / d[key].iloc[0], color=MUTED, lw=1, ls=":", label="ideal (linear)")
    axes[1].errorbar(d[key], d["rate"] / base, yerr=d["rate_std"] / base, color=COLORS[0],
                     marker=MARKERS[0], label="measured")
    axes[1].set(xlabel=xlabel, ylabel=f"Speedup vs {d[key].iloc[0]:.0f}", title="Speedup",
                ylim=(0, None))
    axes[1].legend(fontsize=8)
    for ax in axes:
        ax.set_xticks(d[key])
        ax.set_xlim(0, d[key].max() + 1)
    fig.suptitle(title, fontweight="bold")
    save(fig, out, name)


def plot_e3(frame: pd.DataFrame, out: Path) -> None:
    """Latency of the 1-second bars against their share of trades lost to the watermark
    (trades before the completeness cutoff, see bench/run.py), per trigger."""
    frame = frame.assign(lat=frame["1s_lat_p50_ms"] / 1e3, lat95=frame["1s_lat_p95_ms"] / 1e3,
                         lost=100 * frame["1s_lost_share"])
    d = agg(frame, ["trigger", "watermark"], ["lat", "lat95", "lost"])
    fig, ax = plt.subplots()
    for i, (trigger, part) in enumerate(d.groupby("trigger", sort=True)):
        part = part.assign(w=part["watermark"].str.split().str[0].astype(float)).sort_values("w")
        ax.errorbar(part["lost"], part["lat"], xerr=part["lost_std"], yerr=part["lat_std"],
                    color=COLORS[i], marker=MARKERS[i], label=f"trigger {trigger}, p50")
        for k, (_, r) in enumerate(part.iterrows()):   # first label below: 0 s and 2 s are close
            ax.annotate(f"wm {r['w']:g} s", (r["lost"], r["lat"]), textcoords="offset points",
                        xytext=(6, -11 if k == 0 else 4), fontsize=7.5, color=MUTED)
    ax.set(xlabel="Trades missing from the 1-second bars (% of those before the cutoff)",
           ylabel="1-second bar latency p50 (s)", ylim=(0, None),
           title="E3: freshness against completeness")
    ax.legend(fontsize=8)
    save(fig, out, "e3_watermark")


def plot_e4(frame: pd.DataFrame, out: Path) -> None:
    """Wall and compute time against data volume for both engines."""
    d = agg(frame, ["engine", "days"], ["total_s", "compute_s", "input_rows"])
    fig, ax = plt.subplots()
    for i, engine in enumerate(["spark", "duckdb"]):
        part = d[d["engine"] == engine].sort_values("days")
        if part.empty:
            continue
        name = {"spark": "Spark batch (local[8])", "duckdb": "DuckDB (8 threads)"}[engine]
        ax.errorbar(part["input_rows"] / 1e6, part["total_s"], yerr=part["total_s_std"],
                    color=COLORS[i], marker=MARKERS[i], label=f"{name}: wall time")
        ax.errorbar(part["input_rows"] / 1e6, part["compute_s"], yerr=part["compute_s_std"],
                    color=COLORS[i], marker=MARKERS[i], ls="--", mfc="white",
                    label=f"{name}: compute (no start-up)")
    vols = d.drop_duplicates("days").sort_values("days")
    ax.set(xscale="log", yscale="log", xlabel="Input trades (millions, BTCUSDT + ETHUSDT)",
           ylabel="Time (s)", title="E4: Spark batch vs DuckDB, 1-second and 1-minute bars")
    for days, rows in zip(vols["days"], vols["input_rows"]):
        ax.annotate(f"{days} d", (rows / 1e6, ax.get_ylim()[0]), textcoords="offset points",
                    xytext=(0, 4), ha="center", fontsize=8, color=MUTED)
    ax.legend(fontsize=8)
    save(fig, out, "e4_batch")


def plot_e5(signal_dir: Path, out: Path) -> None:
    """Decile bar chart of the next-minute return and the IC decay over horizons."""
    deciles_path, daily_path = signal_dir / "deciles.csv", signal_dir / "ic_daily.csv"
    if not deciles_path.exists() or not daily_path.exists():
        print(f"{signal_dir}: missing, E5 figures skipped")
        return
    deciles = pd.read_csv(deciles_path)
    symbols = sorted(deciles["symbol"].unique())
    fig, axes = plt.subplots(1, len(symbols), figsize=(4.4 * len(symbols), 3.6), sharey=True,
                             squeeze=False)
    for i, (ax, symbol) in enumerate(zip(axes[0], symbols)):
        d = deciles[(deciles["symbol"] == symbol) & (deciles["target"] == "ret_next_1")]
        ax.bar(d["decile"], d["mean_bp"], yerr=d["se_bp"], color=COLORS[i], width=0.8,
               edgecolor="white", linewidth=2, error_kw={"ecolor": MUTED, "capsize": 2})
        ax.axhline(0, color=MUTED, lw=1)
        ax.set(title=symbol, xlabel="OFI decile of minute t (1 = most selling)", xticks=range(1, 11))
        ax.grid(axis="x", visible=False)
    axes[0][0].set_ylabel("Mean next-minute return (bp), +/- 1 s.e.")
    fig.suptitle("E5: next-minute return by order-flow imbalance decile", fontweight="bold")
    save(fig, out, "e5_deciles")

    daily = pd.read_csv(daily_path)
    daily = daily[daily["target"].str.startswith("ret_next_")]
    daily = daily.assign(h=daily["target"].str.rsplit("_", n=1).str[1].astype(int))
    fig, ax = plt.subplots()
    for i, symbol in enumerate(symbols):
        g = daily[daily["symbol"] == symbol].groupby("h")["ic"]
        mean, se = g.mean(), g.std(ddof=1) / np.sqrt(g.count())
        ax.errorbar(mean.index, mean, yerr=se, color=COLORS[i], marker=MARKERS[i], label=symbol)
    ax.axhline(0, color=MUTED, lw=1)
    ax.set(xscale="log", xticks=[1, 5, 15, 60], xticklabels=["1", "5", "15", "60"],
           xlabel="Horizon h (minutes)", ylabel="Mean daily Spearman IC, +/- 1 s.e.",
           title="E5: IC of OFI(t) with the return over the next h minutes")
    ax.legend(fontsize=8)
    save(fig, out, "e5_ic_decay")


def main() -> None:
    """Draw every figure whose input exists."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--results", type=Path, default=Path("results"))
    args = parser.parse_args()
    out = args.results / "figures"
    if (frame := read(args.results / "e1_saturation.csv")) is not None:
        plot_e1(frame, out)
    if (frame := read(args.results / "e2_cores.csv")) is not None:
        plot_scaling(frame, out, "cores", "e2_cores", "Spark cores (local[N])",
                     "E2: scaling with Spark cores (8 symbols, 8 partitions of which 5 with data, max speed)")
    if (frame := read(args.results / "e2b_partitions.csv")) is not None:
        plot_scaling(frame, out, "partitions", "e2b_partitions", "Kafka topic partitions",
                     "E2b: scaling with topic partitions (8 symbols, local[8], max speed)")
    if (frame := read(args.results / "e3_watermark.csv")) is not None:
        plot_e3(frame, out)
    if (frame := read(args.results / "e4_batch.csv")) is not None:
        plot_e4(frame, out)
    plot_e5(args.results / "signal", out)


if __name__ == "__main__":
    main()
