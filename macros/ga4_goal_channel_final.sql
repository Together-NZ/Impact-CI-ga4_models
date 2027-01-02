{% macro ga4_goal_channel_final(ga4_session_source_name, ga4_session_table_name, ga4_goal_source_name, ga4_goal_table_name, from_transfer=false) %}
{% if not from_transfer %}
{# Snapshot selection is complete upstream. Page, host and other dimensions
   may disappear in this projection; equal metrics are not duplicate records.
   Emit duration with its own row's session weight, never a many-to-many join. #}
WITH final_rows AS (
  SELECT
    date, eventName, SAFE_CAST(eventCount AS INT64) AS eventCount,
    SAFE_CAST(eventValue AS FLOAT64) AS eventValue,
    campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw,
    site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format,
    1 AS row_num
  FROM {{ source(ga4_goal_source_name, ga4_goal_table_name) }}

  UNION ALL

  SELECT
    date, metric, SAFE_CAST(sessions AS INT64),
    IF(metric = 'averageSessionDuration', SAFE_CAST(averageSessionDuration AS FLOAT64), NULL),
    campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw,
    site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format,
    1 AS row_num
  FROM {{ source(ga4_session_source_name, ga4_session_table_name) }}
  CROSS JOIN UNNEST(['sessions', 'averageSessionDuration']) AS metric
  WHERE (metric = 'sessions' AND sessions IS NOT NULL)
     OR (metric = 'averageSessionDuration' AND averageSessionDuration IS NOT NULL)
)
{% else %}
{%- set count_type = 'FLOAT64' %}
WITH
table1 AS (SELECT
  -- keep your dimensions here
  date,
  eventName,
  CASE WHEN eventName = 'averageSessionDuration' 
    THEN 
      NULL 
      ELSE metric_value
  END AS eventCount,
  CASE WHEN eventName = 'averageSessionDuration' 
    THEN 
      metric_value
    ELSE NULL 
  END AS eventValue,
  campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw, site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format 
     

FROM {{ source(ga4_session_source_name, ga4_session_table_name) }}
UNPIVOT (
  metric_value FOR eventName IN (
    sessions,
    averageSessionDuration,
    engagedSession,
    userEngagementDuration
  )
)),
table2 AS (
    SELECT * FROM {{ source(ga4_goal_source_name, ga4_goal_table_name) }}
),
union_table AS (
SELECT date,eventName,safe_cast(eventCount AS {{ count_type }}) as eventCount,safe_cast(eventValue AS FLOAT64) as eventValue, campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw, site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format FROM table1
UNION ALL
SELECT  date,eventName,eventCount ,SAFE_CAST(eventValue AS FLOAT64) as eventValue , campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw, site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format FROM table2
),
session_sessionDuration_reference AS (
  SELECT *
  FROM union_table
  WHERE eventName IN ('sessions', 'averageSessionDuration')
   
),
sessions_ref AS (
  SELECT
    date,
    publisher,
    campaign_name,
    sessionManualAdContent,
    sessionSourceMedium,
    eventCount AS sessions_count
  FROM session_sessionDuration_reference
  WHERE eventName = 'sessions'
),
joint AS (
  SELECT
  r.date,
  r.eventName,
  -- for avg duration: use sessions' eventCount from the matching session row
  CASE
    WHEN r.eventName = 'averageSessionDuration' THEN s.sessions_count
    ELSE r.eventCount
  END AS eventCount,
  -- keep value only for averageSessionDuration (optional: you can also keep it for sessions if you want)
  CASE
    WHEN r.eventName = 'sessions' THEN NULL
    ELSE r.eventValue
  END AS eventValue,
  r.campaign_name, 
  r.publisher, 
  r.sessionSourceMedium, 
  r.sessionCampaignName, 
  r.sessionSourceMediumraw,
  r.site_name, 
  r.channel, 
  r.campaign_name_selection, 
  r.sessionManualAdContent, r.funnel, r.media_format
FROM session_sessionDuration_reference r
LEFT JOIN sessions_ref s
  ON  r.date = s.date
  AND r.publisher = s.publisher
  AND r.campaign_name = s.campaign_name
  AND r.sessionManualAdContent = s.sessionManualAdContent
  AND r.sessionSourceMedium = s.sessionSourceMedium
),
deduplicated_joint AS (
  select * from joint 
),
final AS (
SELECT date,eventName,safe_cast(eventCount AS {{ count_type }}) as eventCount,safe_cast(eventValue AS FLOAT64) as eventValue, campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw, site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format FROM table2
UNION ALL
SELECT  date,eventName,eventCount ,SAFE_CAST(eventValue AS FLOAT64) as eventValue , campaign_name, publisher, sessionSourceMedium, sessionCampaignName, sessionSourceMediumraw, site_name, channel, campaign_name_selection, sessionManualAdContent, funnel, media_format FROM deduplicated_joint)
,ranked as (
  select *,
  ROW_NUMBER() OVER (PARTITION BY date,publisher,SAFE_CAST(eventCount as STRING),SAFE_CAST(eventValue as STRING),sessionManualAdContent,
sessionCampaignName,sessionSourceMedium,eventName) as row_num from final
),
final_rows AS (
  SELECT * REPLACE(CAST(row_num AS FLOAT64) AS row_num) FROM ranked WHERE row_num = 1
)
{% endif %}
{% if ga4_goal_source_name == 'ga4_transformed__great_journey' and ga4_session_source_name == 'ga4_transformed__great_journey' %}
{# Apply aliases after assembling the metrics. #}
{% set campaign_name = ga4.kiwirail_great_journey_campaign_name('campaign_name', 'dash_union__great_journey') %}
SELECT * REPLACE (
  {{ campaign_name }} AS campaign_name,
  {{ ga4.kiwirail_great_journey_campaign_name('sessionCampaignName', 'dash_union__great_journey') }} AS sessionCampaignName,
  IF({{ campaign_name }} != campaign_name,
     SPLIT({{ campaign_name }}, '_')[SAFE_OFFSET(1)], campaign_name_selection) AS campaign_name_selection
)
FROM final_rows
{% else %}
SELECT * FROM final_rows
{% endif %}
{% endmacro %}
