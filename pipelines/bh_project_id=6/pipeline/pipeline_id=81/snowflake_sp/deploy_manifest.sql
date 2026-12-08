-- ====================================================================
-- Snowflake Deployment Sequence
-- Pipeline ID: 81 | Procedure: en420_gold_invoice_channel_sp
-- ====================================================================

-- Step: Target Table (target_table_1) -> datasets/datasource/default/tables/target_table_1.sql
ALTER TABLE HEPPNER_MDP.GOLD.OPERATIONAL_INVOICE_REPORT
  ADD COLUMN IF NOT EXISTS invoice_channel VARCHAR(16);

-- Step: Stored Procedure (en420_gold_invoice_channel_sp) -> pipelines/bh_project_id=6/pipeline/pipeline_id=81/snowflake_sp/en420_gold_invoice_channel_sp.sql
CREATE OR REPLACE PROCEDURE HEPPNER_MDP.GOLD.EN420_GOLD_INVOICE_CHANNEL_SP()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
  -- EN-420: Add GDM invoice_channel to gold operational invoice report
  MERGE INTO HEPPNER_MDP.GOLD.OPERATIONAL_INVOICE_REPORT AS tgt
  USING (
    SELECT
      inv.invoice_id,
      inv.customer_id,
      inv.customer_name,
      inv.net_amount,
      inv.currency_code,
      inv.invoice_date,
      inv.country_code,
      DATE_TRUNC('WEEK', inv.invoice_date)::DATE AS report_week,
      CASE
        WHEN UPPER(TRIM(inv.channel_code)) = 'W' THEN 'ONLINE'
        WHEN UPPER(TRIM(inv.channel_code)) = 'E' THEN 'EDI'
        ELSE 'MANUAL'
      END AS invoice_channel
    FROM HEPPNER_MDP.SILVER.INVOICE inv
  ) AS src
  ON tgt.invoice_id = src.invoice_id
  WHEN MATCHED THEN UPDATE SET
    customer_id = src.customer_id,
    customer_name = src.customer_name,
    net_amount = src.net_amount,
    currency_code = src.currency_code,
    invoice_date = src.invoice_date,
    country_code = src.country_code,
    report_week = src.report_week,
    invoice_channel = src.invoice_channel
  WHEN NOT MATCHED THEN INSERT (
    invoice_id, customer_id, customer_name, net_amount, currency_code,
    invoice_date, country_code, report_week, invoice_channel
  ) VALUES (
    src.invoice_id, src.customer_id, src.customer_name, src.net_amount, src.currency_code,
    src.invoice_date, src.country_code, src.report_week, src.invoice_channel
  );

  RETURN 'EN-420 gold invoice_channel merge completed';
END;
$$;

