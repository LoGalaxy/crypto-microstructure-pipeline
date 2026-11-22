-- T13: order-flow features on the 1-minute bars, and a 1-second bar table.

-- New feature columns on bars_1m (nullable: rows written before this migration have none).
ALTER TABLE bars_1m
    ADD COLUMN IF NOT EXISTS quote_volume  DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS vwap          DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS buy_volume    DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS sell_volume   DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS signed_volume DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS ofi           DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS max_t_produce BIGINT;            -- epoch microseconds

-- 1-second bars: same columns as bars_1m.
CREATE TABLE IF NOT EXISTS bars_1s (
    window_start  TIMESTAMPTZ      NOT NULL,
    window_end    TIMESTAMPTZ      NOT NULL,
    symbol        TEXT             NOT NULL,
    open          DOUBLE PRECISION NOT NULL,
    high          DOUBLE PRECISION NOT NULL,
    low           DOUBLE PRECISION NOT NULL,
    close         DOUBLE PRECISION NOT NULL,
    volume        DOUBLE PRECISION NOT NULL,
    n_agg_trades  BIGINT           NOT NULL,
    n_trades      BIGINT           NOT NULL,
    batch_id      BIGINT           NOT NULL,
    written_at    TIMESTAMPTZ      NOT NULL DEFAULT now(),
    quote_volume  DOUBLE PRECISION,
    vwap          DOUBLE PRECISION,
    buy_volume    DOUBLE PRECISION,
    sell_volume   DOUBLE PRECISION,
    signed_volume DOUBLE PRECISION,
    ofi           DOUBLE PRECISION,
    max_t_produce BIGINT,                                     -- epoch microseconds
    PRIMARY KEY (symbol, window_start)
);

-- Hypertable with 1-hour chunks (up to 86,400 rows per symbol and day).
SELECT create_hypertable('bars_1s', by_range('window_start', INTERVAL '1 hour'),
                         if_not_exists => TRUE);
