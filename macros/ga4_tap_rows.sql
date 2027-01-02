{# Each tap report is a fresh snapshot of the dates it contains. A sync can
   span many batches, and more than one row can share all visible dimensions.
   Only older exports without a Singer sync ID need per-key deduplication. #}
{% macro ga4_tap_rows(source_name, table_name, legacy_dimensions) %}
SELECT *
FROM {{ source(source_name, table_name) }}
{% if is_incremental() %}
WHERE _sdc_batched_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY))
  AND PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
{% endif %}
QUALIFY IF(
  MAX(SAFE_CAST(JSON_VALUE(data, '$._sdc_sync_started_at') AS INT64)) OVER report_day IS NULL,
  ROW_NUMBER() OVER (
    PARTITION BY JSON_VALUE(data, '$.date')
      {% for dimension in legacy_dimensions %}
      , {{ ga4.ga4_legacy_field(dimension, 'STRING') }}
      {% endfor %}
    ORDER BY _sdc_extracted_at DESC, _sdc_received_at DESC, _sdc_sequence DESC
  ) = 1,
  SAFE_CAST(JSON_VALUE(data, '$._sdc_sync_started_at') AS INT64)
    = MAX(SAFE_CAST(JSON_VALUE(data, '$._sdc_sync_started_at') AS INT64)) OVER report_day
)
WINDOW report_day AS (PARTITION BY JSON_VALUE(data, '$.date'))
{% endmacro %}
