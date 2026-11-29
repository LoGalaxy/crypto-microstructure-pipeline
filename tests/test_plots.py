"""Figures (analysis/plot_experiments.py): drawn from summary CSVs, byte-identical when
drawn twice, failed repetitions left out."""
import pandas as pd

import plot_experiments as plots


def e4_csv(path):
    """A small E4 summary with one failed run."""
    rows = []
    for engine in ("spark", "duckdb"):
        for days, rows_in in ((1, 650_000), (7, 4_000_000)):
            for rep in (1, 2):
                rows.append({"engine": engine, "days": days, "input_rows": rows_in,
                             "total_s": days * (3 if engine == "spark" else 1) + rep,
                             "compute_s": days + rep / 2, "status": "ok"})
    rows.append({"engine": "spark", "days": 7, "input_rows": 4_000_000, "total_s": 999,
                 "compute_s": 999, "status": "exit 1"})
    pd.DataFrame(rows).to_csv(path, index=False)


def test_e4_figure_is_deterministic(tmp_path):
    """Same CSV, same PNG and PDF bytes."""
    e4_csv(tmp_path / "e4_batch.csv")
    plots.plot_e4(plots.read(tmp_path / "e4_batch.csv"), tmp_path / "a")
    plots.plot_e4(plots.read(tmp_path / "e4_batch.csv"), tmp_path / "b")
    for ext in ("png", "pdf"):
        assert (tmp_path / "a" / f"e4_batch.{ext}").read_bytes() == \
               (tmp_path / "b" / f"e4_batch.{ext}").read_bytes()


def test_failed_runs_are_left_out_and_std_is_over_repetitions(tmp_path):
    """read() keeps status ok only; agg() gives mean, std and count per configuration."""
    e4_csv(tmp_path / "e4_batch.csv")
    frame = plots.read(tmp_path / "e4_batch.csv")
    assert (frame["status"] == "ok").all()
    d = plots.agg(frame, ["engine", "days"], ["total_s"]).set_index(["engine", "days"])
    assert d.loc[("spark", 7), "total_s"] == 22.5 and d.loc[("spark", 7), "n"] == 2
    assert d.loc[("spark", 7), "total_s_std"] == pd.Series([22.0, 23.0]).std()


def test_spread_gives_median_and_range():
    """spread(): median, min and max per configuration (used where std would exceed the mean)."""
    frame = pd.DataFrame({"speed": [1, 1, 1, 2], "lat": [3.0, 48.0, 9.0, 2.0]})
    d = plots.spread(frame, ["speed"], ["lat"]).set_index("speed")
    assert (d.loc[1, "lat"], d.loc[1, "lat_lo"], d.loc[1, "lat_hi"], d.loc[1, "n"]) == (9.0, 3.0, 48.0, 3)
    low, high = plots.range_err(d.reset_index(), "lat")
    assert list(low) == [6.0, 0.0] and list(high) == [39.0, 0.0]
