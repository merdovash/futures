CREATE OR REPLACE FUNCTION futures_text_to_numeric(value TEXT)
RETURNS NUMERIC
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT CASE
    WHEN value IS NULL OR btrim(value) = '' THEN NULL
    ELSE value::numeric
  END;
$$;

DO $$
DECLARE
  item RECORD;
BEGIN
  FOR item IN
    SELECT *
    FROM (
      VALUES
        ('futures_positions', 'value_base'),
        ('futures_positions', 'margin_quote'),
        ('futures_positions', 'avg_entry_price'),
        ('futures_positions', 'liquidation_price'),
        ('futures_positions', 'funding_paid_quote'),
        ('futures_positions', 'auto_close_take_profit_price'),
        ('futures_positions', 'auto_close_stop_loss_price'),
        ('futures_positions', 'auto_close_tp_price_quote'),
        ('futures_positions', 'auto_close_tp_trigger_price_quote'),
        ('futures_positions', 'auto_close_sl_price_quote'),
        ('futures_positions', 'auto_close_sl_trigger_price_quote'),
        ('futures_trade_stats', 'result_before_fees'),
        ('futures_trade_stats', 'fees'),
        ('futures_trade_stats', 'result_after_fees'),
        ('futures_trade_stats', 'funding'),
        ('futures_trade_stats', 'result_after_fees_and_funding'),
        ('futures_trade_stats_trades', 'result_before_fee'),
        ('futures_trade_stats_trades', 'close_fee'),
        ('futures_trade_stats_trades', 'result_after_close_fee'),
        ('futures_orders', 'leverage'),
        ('futures_orders', 'filled_price'),
        ('futures_orders', 'filled_quote'),
        ('futures_orders', 'margin_quote'),
        ('futures_orders', 'margin_returned'),
        ('futures_orders', 'pnl_quote'),
        ('futures_orders', 'fee_percent'),
        ('futures_orders', 'expected_fee'),
        ('futures_orders', 'actual_fee'),
        ('futures_orders', 'fee_delta')
    ) AS cols(table_name, column_name)
  LOOP
    IF EXISTS (
      SELECT 1
      FROM information_schema.columns
      WHERE table_schema = 'public'
        AND table_name = item.table_name
        AND column_name = item.column_name
        AND data_type = 'text'
    ) THEN
      EXECUTE format(
        'ALTER TABLE %I ALTER COLUMN %I DROP DEFAULT',
        item.table_name,
        item.column_name
      );
      EXECUTE format(
        'ALTER TABLE %I ALTER COLUMN %I DROP NOT NULL',
        item.table_name,
        item.column_name
      );
      EXECUTE format(
        'ALTER TABLE %I ALTER COLUMN %I TYPE NUMERIC USING futures_text_to_numeric(%I)',
        item.table_name,
        item.column_name,
        item.column_name
      );
    END IF;
  END LOOP;
END $$;

DROP FUNCTION futures_text_to_numeric(TEXT);
