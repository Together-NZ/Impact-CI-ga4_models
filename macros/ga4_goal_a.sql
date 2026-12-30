{% macro ga4_goal_a(source_name, table_name,plan_code,dash_union_source_name,dash_union_table_name, from_transfer=false, history_source_name=none, history_table_name=none, include_host_name=false) %}
{%- set use_transfer = ga4.ga4_use_transfer(from_transfer, history_source_name) %}
{%- if from_transfer and not use_transfer %}
{%- set source_name = history_source_name %}
{%- set table_name = history_table_name or table_name %}
{%- endif %}
{% if use_transfer %}
WITH transfer_input AS (
  {{ ga4.ga4_transfer_input(source_name, table_name, [('date', 'STRING'), ('sessionSourceMedium', 'STRING'), ('sessionCampaignName', 'STRING'), ('sessionManualAdContent', 'STRING'), ('eventName', 'STRING'), ('hostName', 'STRING'), ('eventCount', 'FLOAT64'), ('eventValue', 'FLOAT64')], history_source_name, history_table_name, ['date', 'sessionSourceMedium', 'sessionCampaignName', 'sessionManualAdContent', 'eventName', 'hostName'], ['pageLocation', 'customEvent:serviceType[screen_view]', 'customEvent:form_type', 'customEvent:event_category'], [] if include_host_name else ['hostName']) }}
),
deduplicated_data AS (
  SELECT
    PARSE_DATE('%Y%m%d', g.date) AS date,
    IF (CONTAINS_SUBSTR(g.sessionSourceMedium, '/'),
        INITCAP(SPLIT(g.sessionSourceMedium, '/')[SAFE_OFFSET(0)]),
        INITCAP(g.sessionSourceMedium)) AS sessionSourceMedium,
    g.sessionCampaignName AS sessionCampaignName,
    g.sessionCampaignName AS campaign_name,
    g.sessionManualAdContent AS sessionManualAdContent,
    g.sessionSourceMedium AS sessionSourceMediumraw,
    g.eventName AS eventName,
    SAFE_CAST(g.eventCount AS INT64) AS eventCount,
    SAFE_CAST(g.eventValue AS STRING) AS eventValue,
    g.hostName AS hostName,
    CAST(NULL AS STRING) AS serviceType,
    {{ ga4.ga4_goal_a_site_name('g.sessionSourceMedium', 'g.sessionCampaignName') }}
  FROM transfer_input AS g
),
{% else %}
WITH deduplicated_data AS (
  SELECT 
    PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) AS date,
    IF (CONTAINS_SUBSTR(JSON_VALUE(data, '$.sessionSourceMedium'), '/'),
        INITCAP(SPLIT(JSON_VALUE(data, '$.sessionSourceMedium'), '/')[SAFE_OFFSET(0)]),
        INITCAP(JSON_VALUE(data, '$.sessionSourceMedium'))) AS sessionSourceMedium,
    JSON_VALUE(data, '$.sessionCampaignName') AS sessionCampaignName,
    JSON_VALUE(data, '$.sessionCampaignName') AS campaign_name,
    JSON_VALUE(data, '$.sessionManualAdContent') AS sessionManualAdContent,
    JSON_VALUE(data, '$.eventName') AS eventName,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.eventCount') AS FLOAT64) AS INT64) AS eventCount,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.eventValue') AS FLOAT64) AS STRING) AS eventValue,
    JSON_VALUE(data, '$.report_start_date') AS report_start_date,
    JSON_VALUE(data, '$.report_end_date') AS report_end_date,
    JSON_VALUE(data,'$.sessionSourceMedium') AS sessionSourceMediumraw,
    json_value(data,'$.hostName') AS hostName,
    JSON_VALUE(data,'$."customEvent:serviceType[screen_view]"') AS serviceType,
    JSON_VALUE(data,'$.pageLocation') AS pageLocation,
    JSON_VALUE(data,'$.customEvent:form_type') AS form_type,
    JSON_VALUE(data,'$.customEvent:event_category') AS event_category,
    _sdc_extracted_at,
    _sdc_received_at,
    _sdc_batched_at,
    _sdc_deleted_at,
    _sdc_sequence,
    _sdc_table_version,
    -- Apply the CASE statement here to transform raw_sessionSourceMedium into categories
    {{ ga4.ga4_goal_a_site_name("JSON_VALUE(data, '$.sessionSourceMedium')", "JSON_VALUE(data, '$.sessionCampaignName')") }},
    
    ROW_NUMBER() OVER (
      PARTITION BY 
        PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')),
        JSON_VALUE(data, '$.sessionSourceMedium'),
        JSON_VALUE(data, '$.sessionCampaignName'),
        JSON_VALUE(data, '$.sessionManualAdContent'),
        JSON_VALUE(data, '$.eventName'),
        JSON_VALUE(data, '$.pageLocation'),
        JSON_VALUE(data, '$.hostName'),
        JSON_VALUE(data,'$."customEvent:serviceType[screen_view]"'),
        JSON_VALUE(data,'$.pageLocation'),
        
        JSON_VALUE(data,'$.customEvent:form_type'),
        JSON_VALUE(data,'$.customEvent:event_category')
      ORDER BY _sdc_extracted_at DESC, _sdc_received_at DESC
    ) AS row_num

  FROM 
    {{ source(source_name, table_name) }}
    {% if is_incremental() %}
    WHERE
      _sdc_batched_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY))
      AND PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    {% endif %}
),
{% endif %}
filtered_creatives as (
  SELECT * except(sessionManualAdContent),
  CASE WHEN LOWER(sessionManualAdContent) IN (
    SELECT DISTINCT LOWER(creative_name) FROM 
    {{ source(dash_union_source_name, dash_union_table_name) }}
  ) 
  
   THEN SPLIT(sessionManualAdContent,'_')[OFFSET(ARRAY_LENGTH(SPLIT(sessionManualAdContent,'_'))-1)]
  else sessionManualAdContent
  end as sessionManualAdContent
  from deduplicated_data
),
{% if use_transfer %}
final_result AS (
SELECT
  date,
  sessionSourceMedium,
  hostName,
  serviceType,
  sessionCampaignName,
  campaign_name,
  sessionManualAdContent,
  sessionSourceMediumraw,
  eventName,
  eventCount,
  eventValue,
  site_name
FROM filtered_creatives
)
SELECT *
FROM final_result
{% else %}
final_result AS (
-- Select only the latest row for each unique combination of keys
SELECT
  date,
  sessionSourceMedium,
  hostName,
  serviceType,
  sessionCampaignName,
  campaign_name,
  sessionManualAdContent,
  sessionSourceMediumraw,
  eventName,
  eventCount,
  eventValue,
  report_start_date,
  report_end_date,
  _sdc_extracted_at,
  _sdc_received_at,
  _sdc_batched_at,
  _sdc_deleted_at,
  _sdc_sequence,
  _sdc_table_version,
  site_name
FROM filtered_creatives
WHERE row_num = 1 
),
remove_outdated_data AS (
  SELECT * FROM final_result
  WHERE NOT (
     date between DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY) and CURRENT_DATE()
     AND  ABS(DATE_DIFF(DATE(report_end_date), CURRENT_DATE(), DAY)) >=2
  )
)
SELECT * 
FROM remove_outdated_data 
{% endif %}
{% endmacro %}
