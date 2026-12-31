{# Base keyword rows from a GA4 Data Transfer custom report, for clients with their own channel model. #}
{% macro ga4_goal_a_keyword(source_name, table_name, dash_union_source_name, dash_union_table_name, lowercase_google_cpc=false) %}
{{ ga4.ga4_keyword_transfer_rows(source_name, table_name, lowercase_google_cpc) }}
filtered_creatives AS (
  SELECT * EXCEPT(sessionManualAdContent),
  CASE WHEN LOWER(sessionManualAdContent) IN (
    SELECT DISTINCT LOWER(creative_name) FROM
    {{ source(dash_union_source_name, dash_union_table_name) }}
  )
   THEN SPLIT(sessionManualAdContent,'_')[OFFSET(ARRAY_LENGTH(SPLIT(sessionManualAdContent,'_'))-1)]
  ELSE sessionManualAdContent
  END AS sessionManualAdContent
  FROM keyword_rows
)
SELECT * FROM filtered_creatives
{% endmacro %}
