-- Broker 3: AsiaPac Clearing (CN and IN imports) delivers semicolon-separated CSV in local currency with dd.mm.yyyy dates.
CREATE OR REFRESH STREAMING TABLE bronze_asiapac_declarations
COMMENT 'Raw customs declarations from broker AsiaPac Clearing (CN, IN). Semicolon CSV, CNY/INR, dd.mm.yyyy dates. Synthetic sample data.'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/brokers/asiapac_clearing',
  format => 'csv',
  header => true,
  sep => ';',
  schemaHints => 'ref STRING, date STRING, hs STRING, coo STRING, pref_scheme STRING, coo_cert STRING'
);
