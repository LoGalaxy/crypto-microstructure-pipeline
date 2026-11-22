"""Unit tests for the streaming job helpers that do not need Kafka or a database."""
from bars_job import TABLE_COLUMNS, WINDOWS, build_upsert_sql
from features import BAR_COLUMNS


def test_table_columns_follow_bar_columns():
    assert TABLE_COLUMNS == BAR_COLUMNS + ["batch_id"]
    assert set(WINDOWS) == {"1s", "1m"}


def test_build_upsert_sql():
    sql = build_upsert_sql("bars_1s", ["window_start", "symbol", "open", "batch_id"])

    assert sql.startswith("INSERT INTO bars_1s (window_start, symbol, open, batch_id)")
    assert "VALUES %s" in sql
    assert "ON CONFLICT (symbol, window_start) DO UPDATE SET" in sql
    assert "open = EXCLUDED.open" in sql
    assert "batch_id = EXCLUDED.batch_id" in sql
    assert "written_at = now()" in sql
    # Key columns are never updated
    assert "symbol = EXCLUDED.symbol" not in sql
    assert "window_start = EXCLUDED.window_start" not in sql
