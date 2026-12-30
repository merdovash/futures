DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_fee_history'
      AND column_name = 'saved_at_msk' AND data_type = 'text'
  ) THEN
    ALTER TABLE futures_fee_history ADD COLUMN IF NOT EXISTS saved_at TIMESTAMPTZ;
    UPDATE futures_fee_history
      SET saved_at = CASE
        WHEN btrim(saved_at_msk) = '' THEN effective_from
        ELSE saved_at_msk::timestamp AT TIME ZONE 'Europe/Moscow'
      END
      WHERE saved_at IS NULL;
    ALTER TABLE futures_fee_history ALTER COLUMN saved_at SET NOT NULL;
    ALTER TABLE futures_fee_history DROP COLUMN saved_at_msk;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_risk_overrides'
      AND column_name = 'take_profit_pct' AND data_type = 'double precision'
  ) THEN
    ALTER TABLE futures_risk_overrides
      ALTER COLUMN take_profit_pct TYPE NUMERIC USING take_profit_pct::numeric,
      ALTER COLUMN stop_pct TYPE NUMERIC USING stop_pct::numeric;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_positions'
      AND column_name = 'leverage' AND data_type = 'double precision'
  ) THEN
    ALTER TABLE futures_positions
      ALTER COLUMN leverage TYPE NUMERIC USING leverage::numeric;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_positions'
      AND column_name = 'auto_close_tp_valid_to' AND data_type = 'bigint'
  ) THEN
    ALTER TABLE futures_positions
      ALTER COLUMN auto_close_tp_valid_to TYPE TIMESTAMPTZ
        USING CASE WHEN auto_close_tp_valid_to IS NULL THEN NULL ELSE to_timestamp(auto_close_tp_valid_to) END,
      ALTER COLUMN auto_close_sl_valid_to TYPE TIMESTAMPTZ
        USING CASE WHEN auto_close_sl_valid_to IS NULL THEN NULL ELSE to_timestamp(auto_close_sl_valid_to) END;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_positions_state'
      AND column_name = 'updated_at_msk'
  ) THEN
    ALTER TABLE futures_positions_state ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ;
    UPDATE futures_positions_state
      SET updated_at = CASE
        WHEN updated_at_unix IS NOT NULL THEN to_timestamp(updated_at_unix)
        WHEN btrim(updated_at_msk) = '' THEN NULL
        ELSE updated_at_msk::timestamp AT TIME ZONE 'Europe/Moscow'
      END
      WHERE updated_at IS NULL;
    ALTER TABLE futures_positions_state DROP COLUMN updated_at_msk;
    ALTER TABLE futures_positions_state DROP COLUMN IF EXISTS updated_at_unix;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_trade_stats'
      AND column_name = 'updated_at_msk' AND data_type = 'text'
  ) THEN
    ALTER TABLE futures_trade_stats ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ;
    UPDATE futures_trade_stats
      SET updated_at = CASE
        WHEN btrim(updated_at_msk) = '' THEN NULL
        ELSE updated_at_msk::timestamp AT TIME ZONE 'Europe/Moscow'
      END
      WHERE updated_at IS NULL;
    ALTER TABLE futures_trade_stats DROP COLUMN updated_at_msk;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_orders'
      AND column_name = 'matched' AND data_type = 'text'
  ) THEN
    ALTER TABLE futures_orders ALTER COLUMN matched DROP NOT NULL;
    ALTER TABLE futures_orders
      ALTER COLUMN matched TYPE BOOLEAN
      USING CASE
        WHEN matched = 'совпало' THEN TRUE
        WHEN matched = 'расхождение' THEN FALSE
        ELSE NULL
      END;
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_orders'
      AND column_name = 'synced_at' AND data_type = 'text'
  ) THEN
    ALTER TABLE futures_orders ALTER COLUMN synced_at DROP NOT NULL;
    ALTER TABLE futures_orders
      ALTER COLUMN synced_at TYPE TIMESTAMPTZ
      USING CASE
        WHEN btrim(synced_at) = '' THEN NULL
        ELSE synced_at::timestamp AT TIME ZONE 'Europe/Moscow'
      END;
  END IF;
END $$;

ALTER TABLE futures_orders DROP COLUMN IF EXISTS movement;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_walt_tokens'
      AND column_name = 'expires_at' AND data_type = 'double precision'
  ) THEN
    ALTER TABLE futures_walt_tokens
      ALTER COLUMN expires_at TYPE TIMESTAMPTZ USING to_timestamp(expires_at);
  END IF;
END $$;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'futures_indicator_period_scores'
      AND column_name = 'change_pct' AND data_type = 'double precision'
  ) THEN
    ALTER TABLE futures_indicator_period_scores
      ALTER COLUMN change_pct TYPE NUMERIC USING change_pct::numeric;
  END IF;
END $$;
