CREATE TABLE IF NOT EXISTS futures_indicator_period_scores (
  symbol TEXT NOT NULL,
  candle_open_time TIMESTAMPTZ NOT NULL,
  indicator_name TEXT NOT NULL,
  long_ok BOOLEAN NOT NULL,
  short_ok BOOLEAN NOT NULL,
  change_pct NUMERIC NOT NULL,
  horizon_candles INTEGER NOT NULL,
  PRIMARY KEY (symbol, candle_open_time, indicator_name)
);

CREATE INDEX IF NOT EXISTS futures_indicator_period_scores_horizon_idx
  ON futures_indicator_period_scores (horizon_candles, symbol, candle_open_time);

CREATE TABLE IF NOT EXISTS futures_indicator_score_runs (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  checked_at TIMESTAMPTZ NOT NULL,
  horizon_candles INTEGER NOT NULL
);
