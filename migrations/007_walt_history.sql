ALTER TABLE futures_orders
  ADD COLUMN IF NOT EXISTS order_type TEXT NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS requested_size NUMERIC,
  ADD COLUMN IF NOT EXISTS requested_price NUMERIC,
  ADD COLUMN IF NOT EXISTS accounting_base NUMERIC,
  ADD COLUMN IF NOT EXISTS filled_base NUMERIC,
  ADD COLUMN IF NOT EXISTS trigger_price NUMERIC,
  ADD COLUMN IF NOT EXISTS limit_price NUMERIC,
  ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS roi NUMERIC,
  ADD COLUMN IF NOT EXISTS venue_fee NUMERIC,
  ADD COLUMN IF NOT EXISTS integrator_fee NUMERIC,
  ADD COLUMN IF NOT EXISTS liquidation_fee NUMERIC,
  ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS canceled_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS sort_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS settled BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS futures_orders_unsettled_idx
  ON futures_orders (order_id) WHERE NOT settled;

CREATE TABLE IF NOT EXISTS futures_closed_trades (
  id BIGSERIAL PRIMARY KEY,
  ticker TEXT NOT NULL,
  side TEXT NOT NULL,
  closed_by TEXT NOT NULL DEFAULT '',
  closed_at TIMESTAMPTZ NOT NULL,
  result_before_fee NUMERIC,
  close_fee NUMERIC,
  result_after_close_fee NUMERIC
);

CREATE INDEX IF NOT EXISTS futures_closed_trades_closed_at_idx
  ON futures_closed_trades (closed_at DESC);

CREATE TABLE IF NOT EXISTS futures_closed_positions (
  position_id TEXT PRIMARY KEY,
  contract_id INTEGER NOT NULL,
  symbol TEXT NOT NULL,
  side TEXT NOT NULL,
  leverage NUMERIC,
  value_base NUMERIC,
  margin_quote NUMERIC,
  avg_entry_price NUMERIC,
  close_price NUMERIC,
  liquidation_price NUMERIC,
  funding_paid_quote NUMERIC,
  fee_quote NUMERIC,
  opened_at TIMESTAMPTZ,
  closed_at TIMESTAMPTZ,
  synced_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS futures_history_sync (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  orders_backfilled BOOLEAN NOT NULL DEFAULT FALSE,
  orders_synced_until TIMESTAMPTZ,
  stats_synced_at TIMESTAMPTZ,
  archive_from TIMESTAMPTZ
);

INSERT INTO futures_history_sync (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
