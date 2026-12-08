-- ERP / supply-chain shipments, linked to broker declarations via customs_ref.
CREATE OR REFRESH STREAMING TABLE bronze_shipments
COMMENT 'ERP shipment records (transport mode, port, carrier, plant) linked to customs declarations via customs_ref. Synthetic sample data.'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/erp/shipments',
  format => 'csv',
  header => true,
  schemaHints => 'shipment_id STRING, customs_ref STRING, supplier_country STRING'
);
