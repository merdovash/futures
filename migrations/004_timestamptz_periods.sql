DO $$
DECLARE
  item RECORD;
BEGIN
  FOR item IN
    SELECT *
    FROM (
      VALUES
        ('futures_fee_history', 'effective_from'),
        ('futures_trade_stats', 'period_from'),
        ('futures_trade_stats', 'period_to'),
        ('futures_trade_stats_trades', 'closed_at'),
        ('futures_orders', 'filled_at')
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
        'ALTER TABLE %I ALTER COLUMN %I TYPE TIMESTAMPTZ USING CASE WHEN btrim(%I) = '''' THEN NULL ELSE %I::timestamptz END',
        item.table_name,
        item.column_name,
        item.column_name,
        item.column_name
      );
    END IF;
  END LOOP;
END $$;

ALTER TABLE futures_fee_history
  ALTER COLUMN effective_from SET NOT NULL;
