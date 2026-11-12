-- Barres OHLCV d'une minute produites par le job de streaming.
CREATE TABLE IF NOT EXISTS bars_1m (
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
    PRIMARY KEY (symbol, window_start)
);

-- Transforme la table en hypertable, découpée en morceaux d'une journée.
SELECT create_hypertable('bars_1m', by_range('window_start', INTERVAL '1 day'),
                         if_not_exists => TRUE);