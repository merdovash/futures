CREATE TABLE IF NOT EXISTS futures_schema_migrations (
  id TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS futures_fee_history (
  id BIGSERIAL PRIMARY KEY,
  fee_percent NUMERIC NOT NULL,
  effective_from TIMESTAMPTZ NOT NULL,
  saved_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS futures_indicator_settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  disabled TEXT[] NOT NULL DEFAULT '{}',
  inverted TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS futures_risk_overrides (
  symbol TEXT PRIMARY KEY,
  leverage INTEGER NOT NULL,
  take_profit_pct NUMERIC NOT NULL,
  stop_pct NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS futures_positions_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  updated_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS futures_positions (
  symbol TEXT PRIMARY KEY,
  contract_id INTEGER NOT NULL,
  side TEXT NOT NULL,
  status TEXT NOT NULL,
  leverage NUMERIC,
  value_base NUMERIC,
  margin_quote NUMERIC,
  avg_entry_price NUMERIC,
  liquidation_price NUMERIC,
  funding_paid_quote NUMERIC,
  auto_close_take_profit_price NUMERIC,
  auto_close_stop_loss_price NUMERIC,
  auto_close_tp_price_quote NUMERIC,
  auto_close_tp_trigger_price_quote NUMERIC,
  auto_close_tp_valid_to TIMESTAMPTZ,
  auto_close_tp_order_type TEXT NOT NULL DEFAULT '',
  auto_close_sl_price_quote NUMERIC,
  auto_close_sl_trigger_price_quote NUMERIC,
  auto_close_sl_valid_to TIMESTAMPTZ,
  auto_close_sl_order_type TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS futures_trade_stats (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  updated_at TIMESTAMPTZ,
  currency TEXT NOT NULL DEFAULT 'USDT',
  period_requested_days INTEGER,
  period_from TIMESTAMPTZ,
  period_to TIMESTAMPTZ,
  closed_trades INTEGER,
  in_profit_after_close_fee INTEGER,
  at_loss_after_close_fee INTEGER,
  result_before_fees NUMERIC,
  fees NUMERIC,
  result_after_fees NUMERIC,
  funding NUMERIC,
  result_after_fees_and_funding NUMERIC
);

CREATE TABLE IF NOT EXISTS futures_trade_stats_trades (
  id BIGSERIAL PRIMARY KEY,
  ticker TEXT NOT NULL,
  side TEXT NOT NULL,
  closed_by TEXT NOT NULL DEFAULT '',
  closed_at TIMESTAMPTZ,
  result_before_fee NUMERIC,
  close_fee NUMERIC,
  result_after_close_fee NUMERIC
);

CREATE TABLE IF NOT EXISTS futures_orders (
  order_id TEXT PRIMARY KEY,
  position_id TEXT NOT NULL,
  contract_id INTEGER NOT NULL,
  symbol TEXT NOT NULL,
  side TEXT NOT NULL,
  category TEXT NOT NULL,
  status TEXT NOT NULL,
  leverage NUMERIC,
  filled_at TIMESTAMPTZ,
  filled_price NUMERIC,
  filled_quote NUMERIC,
  margin_quote NUMERIC,
  margin_returned NUMERIC,
  pnl_quote NUMERIC,
  fee_percent NUMERIC,
  expected_fee NUMERIC,
  actual_fee NUMERIC,
  fee_delta NUMERIC,
  matched BOOLEAN,
  synced_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS futures_orders_symbol_filled_at_idx
  ON futures_orders (symbol, filled_at DESC);

CREATE TABLE IF NOT EXISTS futures_walt_tokens (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  client_id TEXT NOT NULL,
  access_token TEXT NOT NULL,
  refresh_token TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  scope TEXT NOT NULL,
  redirect_uri TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS futures_walt_oauth_pending (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  state TEXT NOT NULL,
  code_verifier TEXT NOT NULL,
  client_id TEXT NOT NULL,
  redirect_uri TEXT NOT NULL
);
