-- Broker data hub: incremental file ingestion with Auto Loader.
-- Broker 1: Rhein Customs Services (EU imports) delivers comma-separated CSV files in EUR.
CREATE OR REFRESH STREAMING TABLE bronze_rhein_declarations
COMMENT 'Raw customs declarations from broker Rhein Customs Services (EU). CSV, EUR, ISO dates. Synthetic sample data.'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/brokers/rhein_customs',
  format => 'csv',
  header => true,
  schemaHints => 'decl_id STRING, decl_date STRING, hs_code STRING, origin_country STRING, preference_claimed STRING, fta_name STRING, origin_certificate STRING'
);
