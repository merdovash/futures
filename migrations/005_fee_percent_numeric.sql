DO $$
BEGIN
  IF EXISTS (
    SELECT 1
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'futures_fee_history'
      AND column_name = 'fee_percent'
      AND data_type = 'double precision'
  ) THEN
    ALTER TABLE futures_fee_history
      ALTER COLUMN fee_percent TYPE NUMERIC
      USING fee_percent::numeric;
  END IF;
END $$;
