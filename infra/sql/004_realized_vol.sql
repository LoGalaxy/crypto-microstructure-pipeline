-- T14: realized volatility over a 5-minute sliding window, from 1-second log-returns of close.
--
-- r_t = ln(close_t / close_prev), where prev is the previous 1-second bar of the symbol.
-- A second without any trade has no bar; taking the previous bar whatever the gap is the
-- same as forward-filling the close on the 1-second grid (the filled seconds have a zero
-- return), so no price move is lost: the move across a gap is counted in the second that
-- ends it. RV_t = sqrt(sum of r^2 over the bars of (t - 300 s, t]).
--
-- Limitation: a plain view recomputes the window functions over the symbol's whole
-- history; a filter on window_start is applied after them. Fine for days of 1-second bars,
-- not for years (a continuous aggregate cannot hold window functions).
CREATE OR REPLACE VIEW realized_vol_5m AS
WITH returns AS (
    SELECT symbol, window_start, close,
           ln(close / lag(close) OVER (PARTITION BY symbol ORDER BY window_start)) AS r
    FROM bars_1s
)
SELECT symbol,
       window_start,
       close,
       r                                                              AS log_return,
       count(r) OVER w                                                AS n_returns,
       sqrt(sum(r * r) OVER w)                                        AS rv_5m,
       sqrt(sum(r * r) OVER w) * 1e4                                  AS rv_5m_bp
FROM returns
WINDOW w AS (PARTITION BY symbol ORDER BY window_start
             RANGE BETWEEN INTERVAL '299 seconds' PRECEDING AND CURRENT ROW);
