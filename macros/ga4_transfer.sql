{# Input rows for the transfer mode of the GA4 macros.
   Reads BigQuery Data Transfer columns directly. When history_source_name is set,
   dates missing from the transfer are filled from the legacy tap-ga4 raw table. #}
{% macro ga4_transfer_input(source_name, table_name, fields, history_source_name=none, history_table_name=none, history_keys=[], history_extra_keys=[], missing_fields=[]) %}
{#- fields: list of (name, type). missing_fields are absent from this transfer report. -#}
{%- set transfer = source(source_name, table_name) -%}
{%- set window_start = "DATE_SUB(CURRENT_DATE(), INTERVAL " ~ var('ga4_transfer_lookback_days', 30) ~ " DAY)" -%}
SELECT
  {%- for name, type in fields %}
  {% if name in missing_fields %}CAST(NULL AS {{ type }}){% else %}CAST(t.{{ name }} AS {{ type }}){% endif %} AS {{ name }}{{ ',' if not loop.last }}
  {%- endfor %}
FROM {{ transfer }} AS t
{% if is_incremental() -%}
WHERE t._PARTITIONTIME >= TIMESTAMP({{ window_start }})
{%- endif %}
{% if history_source_name -%}
UNION ALL
SELECT
  {%- for name, type in fields %}
  {{ name }}{{ ',' if not loop.last }}
  {%- endfor %}
FROM (
  SELECT
    {%- for name, type in fields %}
    {{ ga4.ga4_legacy_field(name, type) }} AS {{ name }},
    {%- endfor %}
    JSON_VALUE(data, '$.report_end_date') AS legacy_report_end_date,
    ROW_NUMBER() OVER (
      PARTITION BY
      {%- for key in history_keys + history_extra_keys %}
        {{ ga4.ga4_legacy_field(key, 'STRING') }}{{ ',' if not loop.last }}
      {%- endfor %}
      ORDER BY _sdc_extracted_at DESC, _sdc_received_at DESC
    ) AS legacy_row_num
  FROM {{ source(history_source_name, history_table_name or table_name) }}
  WHERE JSON_VALUE(data, '$.date') NOT IN (
      SELECT DISTINCT date FROM {{ transfer }} WHERE date IS NOT NULL
      {%- if is_incremental() %} AND _PARTITIONTIME >= TIMESTAMP({{ window_start }}){% endif %}
    )
    {%- if is_incremental() %}
    AND PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) >= {{ window_start }}
    {%- endif %}
)
WHERE legacy_row_num = 1
  AND NOT (
    PARSE_DATE('%Y%m%d', date) BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY) AND CURRENT_DATE()
    AND ABS(DATE_DIFF(DATE(legacy_report_end_date), CURRENT_DATE(), DAY)) >= 2
  )
{%- endif %}
{% endmacro %}

{% macro ga4_legacy_field(name, type) -%}
{%- if name == 'engagedSessions' -%}
SAFE_CAST(COALESCE(JSON_VALUE(data, '$.engagedSessions'), JSON_VALUE(data, '$.engagedSession')) AS {{ type }})
{%- elif ':' in name -%}
JSON_VALUE(data, '$."{{ name }}"')
{%- elif type == 'STRING' -%}
JSON_VALUE(data, '$.{{ name }}')
{%- else -%}
SAFE_CAST(JSON_VALUE(data, '$.{{ name }}') AS {{ type }})
{%- endif -%}
{%- endmacro %}

{# Staging fixtures only exist in the legacy tap-ga4 format. #}
{% macro ga4_use_transfer(from_transfer, history_source_name) -%}
{{ return(from_transfer and not (history_source_name and env_var('REFERENCE_GA4_RAW_BIGQUERY_DATASET', '') != '')) }}
{%- endmacro %}

{% macro ga4_goal_a_site_name(ssm, scn) %}
CASE 
        WHEN LOWER({{ ssm }}) LIKE '%organic%' THEN 'organic_search'
        WHEN LOWER({{ ssm }}) LIKE '%direct%' 
              AND {{ scn }} NOT LIKE 'wat-' THEN 'direct'
        WHEN LOWER({{ ssm }}) LIKE '%email%' 
              OR LOWER({{ ssm }}) LIKE '%mailout%' 
              OR (LOWER({{ ssm }}) LIKE '%automated%' 
                  AND LOWER({{ scn }}) LIKE '%email%') THEN 'email'
        WHEN (LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%social%')
              AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'facebook'
        WHEN {{ ssm }} LIKE '%google / cpc%' 
            AND (LOWER({{ scn }}) LIKE '%search%' 
                  OR LOWER({{ scn }}) LIKE '%sem%' 
                  OR LOWER({{ scn }}) LIKE '%performance max%'
                  or lower({{ scn }}) like '%pmax%')
            AND (LOWER({{ ssm }}) LIKE '%google / cpc%' 
                  AND LOWER({{ scn }}) NOT LIKE '%_uow0%'
                  AND LOWER({{ scn }}) NOT LIKE '%wat-%') THEN 'google_ads_search'
        WHEN (LOWER({{ ssm }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%native%' 
              OR (LOWER({{ scn }}) LIKE '%demand%' 
                  AND LOWER({{ scn }}) LIKE '%gen%'))
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE 'wat-%')
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE '_uow%'
                  AND LOWER({{ scn }}) NOT LIKE '%sem%'
              AND LOWER({{ scn }}) NOT LIKE '%search%') THEN 'demand_gen'
        WHEN LOWER({{ ssm }}) LIKE '%kargo%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'kargo'
        WHEN LOWER({{ ssm }}) LIKE '%linkedin%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'linkedin'
        WHEN ((LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%twitter%' 
              OR LOWER({{ ssm }}) LIKE '%linkedin%')
              AND LOWER({{ ssm }}) NOT LIKE '%cpm%' 
              AND LOWER({{ ssm }}) NOT LIKE '%cpc%')
            OR ((LOWER({{ ssm }}) LIKE '%facebook%' 
                  OR LOWER({{ ssm }}) LIKE '%instagram%' 
                  OR LOWER({{ ssm }}) LIKE '%twitter%' 
                  OR LOWER({{ ssm }}) LIKE '%linkedin%')
                  AND {{ ssm }} LIKE '%referral%') THEN 'own_social'
        WHEN LOWER({{ ssm }}) LIKE '%referral%' THEN 'referral'
        WHEN LOWER({{ ssm }}) LIKE '%snapchat%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'snapchat'
        WHEN LOWER({{ ssm }}) LIKE '%spotify%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'spotify'
        WHEN LOWER({{ ssm }}) LIKE '%stuff%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'stuff'
        WHEN LOWER({{ ssm }}) LIKE '%tiktok%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'tiktok'
        WHEN LOWER({{ ssm }}) LIKE '%twitter%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'twitter'
        WHEN LOWER({{ ssm }}) LIKE '%google / cpc%' THEN 'google_ads_search'
        ELSE SPLIT({{ ssm }},'/')[OFFSET(0)]
    END AS site_name
{% endmacro %}

{% macro ga4_goal_a_session_site_name(ssm, scn, lowercase_google_cpc=false) %}
CASE 
        WHEN LOWER({{ ssm }}) LIKE '%organic%' THEN 'organic_search'
        WHEN LOWER({{ ssm }}) LIKE '%direct%' 
              AND {{ scn }} NOT LIKE 'wat-' THEN 'direct'
        WHEN LOWER({{ ssm }}) LIKE '%email%' 
              OR LOWER({{ ssm }}) LIKE '%mailout%' 
              OR (LOWER({{ ssm }}) LIKE '%automated%' 
                  AND LOWER({{ scn }}) LIKE '%email%') THEN 'email'
        WHEN (LOWER({{ ssm }}) LIKE '%facebook%'
              OR LOWER({{ ssm }}) LIKE '%meta%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%social%')
              AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'meta'
        WHEN {{ ssm }} LIKE '%google / cpc%' 
            AND (LOWER({{ scn }}) LIKE '%search%' 
                  OR LOWER({{ scn }}) LIKE '%sem%' 
                  OR LOWER({{ scn }}) LIKE '%performance max%'
                  or lower({{ scn }}) like '%pmax%')
            AND (LOWER({{ ssm }}) LIKE '%google / cpc%' 
                  AND LOWER({{ scn }}) NOT LIKE '%_uow0%'
                  AND LOWER({{ scn }}) NOT LIKE '%wat-%') THEN 'google_ads_search'
        WHEN (LOWER({{ ssm }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%native%' 
              OR (LOWER({{ scn }}) LIKE '%demand%' 
                  AND LOWER({{ scn }}) LIKE '%gen%'))
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE 'wat-%')
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE '_uow%'
                  AND LOWER({{ scn }}) NOT LIKE '%sem%'
              AND LOWER({{ scn }}) NOT LIKE '%search%') THEN 'demand_gen'
        WHEN LOWER({{ ssm }}) LIKE '%kargo%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'kargo'
        WHEN LOWER({{ ssm }}) LIKE '%linkedin%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'linkedin'
        WHEN ((LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%twitter%' 
              OR LOWER({{ ssm }}) LIKE '%linkedin%')
              AND LOWER({{ ssm }}) NOT LIKE '%cpm%' 
              AND LOWER({{ ssm }}) NOT LIKE '%cpc%')
            OR ((LOWER({{ ssm }}) LIKE '%facebook%' 
                  OR LOWER({{ ssm }}) LIKE '%instagram%' 
                  OR LOWER({{ ssm }}) LIKE '%twitter%' 
                  OR LOWER({{ ssm }}) LIKE '%linkedin%')
                  AND {{ ssm }} LIKE '%referral%') THEN 'own_social'
        WHEN LOWER({{ ssm }}) LIKE '%referral%' THEN 'referral'
        WHEN LOWER({{ ssm }}) LIKE '%snapchat%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'snapchat'
        WHEN LOWER({{ ssm }}) LIKE '%spotify%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'spotify'
        WHEN LOWER({{ ssm }}) LIKE '%stuff%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'stuff'
        WHEN LOWER({{ ssm }}) LIKE '%tiktok%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'tiktok'
        WHEN LOWER({{ ssm }}) LIKE '%twitter%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'twitter'
        {% if lowercase_google_cpc %}WHEN LOWER({{ ssm }}) LIKE '%google / cpc%' THEN 'google_ads_search'
        {% endif %}ELSE SPLIT({{ ssm }},'/')[OFFSET(0)]
    END AS site_name
{% endmacro %}

{% macro ga4_goal_ecommerce_site_name(ssm, scn) %}
CASE 
        WHEN LOWER({{ ssm }}) LIKE '%organic%' THEN 'organic_search'
        WHEN LOWER({{ ssm }}) LIKE '%direct%' 
              AND {{ scn }} NOT LIKE 'wat-' THEN 'direct'
        WHEN LOWER({{ ssm }}) LIKE '%email%' 
              OR LOWER({{ ssm }}) LIKE '%mailout%' 
              OR (LOWER({{ ssm }}) LIKE '%automated%' 
                  AND LOWER({{ scn }}) LIKE '%email%') THEN 'email'
        WHEN (LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%social%')
              AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'facebook'
        WHEN {{ ssm }} LIKE '%google / cpc%' 
            AND (LOWER({{ scn }}) LIKE '%search%' 
                  OR LOWER({{ scn }}) LIKE '%sem%' 
                  OR LOWER({{ scn }}) LIKE '%performance max%'
                  or lower({{ scn }}) like '%pmax%')
            AND (LOWER({{ ssm }}) LIKE '%google / cpc%' 
                  AND LOWER({{ scn }}) NOT LIKE '%_uow0%'
                  AND LOWER({{ scn }}) NOT LIKE '%wat-%') THEN 'google_ads_search'
        WHEN (LOWER({{ ssm }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%native%' 
              OR (LOWER({{ scn }}) LIKE '%demand%' 
                  AND LOWER({{ scn }}) LIKE '%gen%'))
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE 'wat-%')
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE '_uow%'
                  AND LOWER({{ scn }}) NOT LIKE '%sem%'
                  AND LOWER({{ scn }}) NOT LIKE '%search%') THEN 'demand_gen'
        WHEN LOWER({{ ssm }}) LIKE '%kargo%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'kargo'
        WHEN LOWER({{ ssm }}) LIKE '%linkedin%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'linkedin'
        WHEN ((LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%twitter%' 
              OR LOWER({{ ssm }}) LIKE '%linkedin%')
              AND LOWER({{ ssm }}) NOT LIKE '%cpm%' 
              AND LOWER({{ ssm }}) NOT LIKE '%cpc%')
            OR ((LOWER({{ ssm }}) LIKE '%facebook%' 
                  OR LOWER({{ ssm }}) LIKE '%instagram%' 
                  OR LOWER({{ ssm }}) LIKE '%twitter%' 
                  OR LOWER({{ ssm }}) LIKE '%linkedin%')
                  AND {{ ssm }} LIKE '%referral%') THEN 'own_social'
        WHEN LOWER({{ ssm }}) LIKE '%referral%' THEN 'referral'
        WHEN LOWER({{ ssm }}) LIKE '%snapchat%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'snapchat'
        WHEN LOWER({{ ssm }}) LIKE '%spotify%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'spotify'
        WHEN LOWER({{ ssm }}) LIKE '%stuff%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'stuff'
        WHEN LOWER({{ ssm }}) LIKE '%tiktok%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'tiktok'
        WHEN LOWER({{ ssm }}) LIKE '%twitter%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'twitter'
        WHEN LOWER({{ ssm }}) LIKE '%google / cpc%' THEN 'google_ads_search'
        ELSE SPLIT({{ ssm }},'/')[OFFSET(0)]
    END AS site_name
{% endmacro %}

{% macro ga4_keyword_site_name(ssm, scn, lowercase_google_cpc=false) %}
CASE 
        WHEN LOWER({{ ssm }}) LIKE '%organic%' THEN 'organic_search'
        WHEN LOWER({{ ssm }}) LIKE '%direct%' 
              AND {{ scn }} NOT LIKE 'wat-' THEN 'direct'
        WHEN LOWER({{ ssm }}) LIKE '%email%' 
              OR LOWER({{ ssm }}) LIKE '%mailout%' 
              OR (LOWER({{ ssm }}) LIKE '%automated%' 
                  AND LOWER({{ scn }}) LIKE '%email%') THEN 'email'
        WHEN (LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%social%')
              AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'facebook'
        WHEN {{ ssm }} LIKE '%google / cpc%' 
            AND (LOWER({{ scn }}) LIKE '%search%' 
                  OR LOWER({{ scn }}) LIKE '%sem%' 
                  OR LOWER({{ scn }}) LIKE '%performance max%'
                  or lower({{ scn }}) like '%pmax%')
            AND (LOWER({{ ssm }}) LIKE '%google / cpc%' 
                  AND LOWER({{ scn }}) NOT LIKE '%_uow0%'
                  AND LOWER({{ scn }}) NOT LIKE '%wat-%') THEN 'google_ads_search'
        WHEN (LOWER({{ ssm }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%googleads%' 
              OR LOWER({{ scn }}) LIKE '%native%' 
              OR (LOWER({{ scn }}) LIKE '%demand%' 
                  AND LOWER({{ scn }}) LIKE '%gen%'))
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE 'wat-%')
            OR ({{ ssm }} LIKE '%google / cpc%' 
                  AND {{ scn }} LIKE '_uow%'
                  AND LOWER({{ scn }}) NOT LIKE '%sem%'
              AND LOWER({{ scn }}) NOT LIKE '%search%') THEN 'demand_gen'
        WHEN LOWER({{ ssm }}) LIKE '%kargo%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'kargo'
        WHEN LOWER({{ ssm }}) LIKE '%linkedin%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'linkedin'
        WHEN ((LOWER({{ ssm }}) LIKE '%facebook%' 
              OR LOWER({{ ssm }}) LIKE '%instagram%' 
              OR LOWER({{ ssm }}) LIKE '%twitter%' 
              OR LOWER({{ ssm }}) LIKE '%linkedin%')
              AND LOWER({{ ssm }}) NOT LIKE '%cpm%' 
              AND LOWER({{ ssm }}) NOT LIKE '%cpc%')
            OR ((LOWER({{ ssm }}) LIKE '%facebook%' 
                  OR LOWER({{ ssm }}) LIKE '%instagram%' 
                  OR LOWER({{ ssm }}) LIKE '%twitter%' 
                  OR LOWER({{ ssm }}) LIKE '%linkedin%')
                  AND {{ ssm }} LIKE '%referral%') THEN 'own_social'
        WHEN LOWER({{ ssm }}) LIKE '%referral%' THEN 'referral'
        WHEN LOWER({{ ssm }}) LIKE '%snapchat%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'snapchat'
        WHEN LOWER({{ ssm }}) LIKE '%spotify%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'spotify'
        WHEN LOWER({{ ssm }}) LIKE '%stuff%'  
            AND LOWER({{ ssm }}) NOT LIKE '%referral%' THEN 'stuff'
        WHEN LOWER({{ ssm }}) LIKE '%tiktok%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'tiktok'
        WHEN LOWER({{ ssm }}) LIKE '%twitter%' 
            AND (LOWER({{ ssm }}) LIKE '%cpm%' 
                  OR LOWER({{ ssm }}) LIKE '%cpc%') THEN 'twitter'
        {% if lowercase_google_cpc %}WHEN LOWER({{ ssm }}) LIKE '%google / cpc%' THEN 'google_ads_search'
        {% endif %}ELSE SPLIT({{ ssm }},'/')[OFFSET(0)]
    END AS site_name
{% endmacro %}

{# Transfer-mode keyword rows, shared by ga4_goal_channel_keyword and ga4_goal_a_keyword. #}
{% macro ga4_keyword_transfer_rows(source_name, table_name, lowercase_google_cpc=false) %}
WITH transfer_input AS (
  {{ ga4.ga4_transfer_input(source_name, table_name, [('date', 'STRING'), ('sessionSourceMedium', 'STRING'), ('sessionCampaignName', 'STRING'), ('sessionManualAdContent', 'STRING'), ('eventName', 'STRING'), ('googleAdsKeyword', 'STRING'), ('keyEvents', 'FLOAT64')]) }}
),
keyword_rows AS (
  SELECT
    g.sessionCampaignName AS sessionCampaignName,
    g.sessionCampaignName AS campaign_name,
    PARSE_DATE('%Y%m%d', g.date) AS date,
    CAST(g.keyEvents AS FLOAT64) AS keyEvents,
    g.sessionSourceMedium AS sessionSourceMedium,
    g.eventName AS eventName,
    g.googleAdsKeyword AS googleAdsKeyWord,
    g.sessionManualAdContent AS sessionManualAdContent,
    {{ ga4.ga4_keyword_site_name('g.sessionSourceMedium', 'g.sessionCampaignName', lowercase_google_cpc) }}
  FROM transfer_input AS g
),
{% endmacro %}
