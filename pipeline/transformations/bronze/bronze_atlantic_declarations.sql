-- Broker 2: Atlantic Brokerage (US and BR imports) delivers nested JSON lines in USD with 10-digit tariff codes.
CREATE OR REFRESH STREAMING TABLE bronze_atlantic_declarations
COMMENT 'Raw customs declarations from broker Atlantic Brokerage (US, BR). Nested JSON, USD, HTS 10-digit codes. Synthetic sample data.'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/brokers/atlantic_brokerage',
  format => 'json',
  schemaHints => 'declarationNumber STRING, filingDate STRING'
);
