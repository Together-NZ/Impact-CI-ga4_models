{% macro ga4_goal_ecommerce(source_name, table_name,dash_source_name, dash_table_name, from_transfer=false, history_source_name=none, history_table_name=none) %}
{%- set use_transfer = ga4.ga4_use_transfer(from_transfer, history_source_name) %}
{%- if from_transfer and not use_transfer %}
{%- set source_name = history_source_name %}
{%- set table_name = history_table_name or table_name %}
{%- endif %}
{% if use_transfer %}
WITH transfer_input AS (
  {{ ga4.ga4_transfer_input(source_name, table_name, [('date', 'STRING'), ('sessionSourceMedium', 'STRING'), ('sessionCampaignName', 'STRING'), ('sessionManualAdContent', 'STRING'), ('itemName', 'STRING'), ('itemVariant', 'STRING'), ('itemsPurchased', 'FLOAT64'), ('itemRevenue', 'FLOAT64')], history_source_name, history_table_name, ['date', 'sessionSourceMedium', 'sessionCampaignName', 'sessionManualAdContent', 'itemName', 'itemVariant']) }}
),
deduplicated_data AS (
    SELECT g.sessionCampaignName AS campaign_name,
    g.sessionCampaignName AS sessionCampaignName,
    g.itemName AS product_name,
    IF (CONTAINS_SUBSTR(g.sessionSourceMedium, '/'),
        INITCAP(SPLIT(g.sessionSourceMedium, '/')[SAFE_OFFSET(0)]),
        INITCAP(g.sessionSourceMedium)) AS sessionSourceMedium,
    g.sessionSourceMedium AS sessionSourceMediumraw,
    PARSE_DATE('%Y%m%d', g.date) AS date,
    CAST(g.itemRevenue AS FLOAT64) AS itemRevenue,
    CAST(g.itemsPurchased AS FLOAT64) AS itemsPurchased,
    g.sessionManualAdContent AS sessionManualAdContent,
    g.itemVariant AS itemVariant,
    {{ ga4.ga4_goal_ecommerce_site_name('g.sessionSourceMedium', 'g.sessionCampaignName') }}
    FROM transfer_input AS g
),
{% else %}
WITH ecommerce AS (
    SELECT JSON_VALUE(data,'$.sessionCampaignName') AS campaign_name,
    JSON_VALUE(data,'$.sessionCampaignName') AS sessionCampaignName,
    JSON_VALUE(data, '$.itemName') AS product_name,
    IF (CONTAINS_SUBSTR(JSON_VALUE(data, '$.sessionSourceMedium'), '/'),
        INITCAP(SPLIT(JSON_VALUE(data, '$.sessionSourceMedium'), '/')[SAFE_OFFSET(0)]),
        INITCAP(JSON_VALUE(data, '$.sessionSourceMedium'))) AS sessionSourceMedium,
    JSON_VALUE(data,'$.sessionSourceMedium') AS sessionSourceMediumraw,
    PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) AS date,
    SAFE_CAST(JSON_VALUE(data,'$.itemRevenue') AS FLOAT64) AS itemRevenue,
    SAFE_CAST(JSON_VALUE(data,'$.itemsPurchased') AS INT64) AS itemsPurchased,
    JSON_VALUE(data,'$.sessionManualAdContent') AS sessionManualAdContent,
    _sdc_extracted_at,
    JSON_VALUE(data,'$.itemVariant') AS itemVariant,
    JSON_VALUE(data,'$.report_start_date') AS report_start_date,
    JSON_VALUE(data,'$.report_end_date') AS report_end_date,
    {{ ga4.ga4_goal_ecommerce_site_name("JSON_VALUE(data, '$.sessionSourceMedium')", "JSON_VALUE(data, '$.sessionCampaignName')") }}
    FROM {{ source(source_name, table_name) }}
    {% if is_incremental() %}
    WHERE
      _sdc_batched_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY))
      AND PARSE_DATE('%Y%m%d', JSON_VALUE(data, '$.date')) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    {% endif %}
),
deduplicated_data AS (
    SELECT *,
        -- The display source drops the medium, merging e.g. contactapp / android and contactapp / ios.
        ROW_NUMBER() OVER (
            PARTITION BY campaign_name, product_name, sessionSourceMediumraw,
                         date, sessionManualAdContent, site_name, itemVariant
            ORDER BY _sdc_extracted_at DESC
        ) AS row_num
    FROM ecommerce
),
{% endif %}
channels AS (
SELECT *,
    CASE 
        WHEN LOWER(site_name) LIKE '%acast%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%organic_search' THEN 'Organic Search'
        WHEN LOWER(site_name) LIKE '%adfenix%' THEN 'Owned Display'
        WHEN LOWER(site_name) LIKE '%adobe%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%apple_ads_search%' THEN 'Paid Search'
        WHEN LOWER(site_name) LIKE '%bing_ads_search%' THEN 'Paid Search'
        WHEN LOWER(site_name) LIKE '%blis%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%business_desk%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%clearscore%' THEN 'Affiliate'
        WHEN LOWER(site_name) LIKE '%dart_search%' THEN 'Paid Search'
        WHEN LOWER(site_name) LIKE '%demand_gen%' THEN 'Demand Gen'
        WHEN LOWER(site_name) LIKE '%direct%' THEN 'Direct'
        WHEN LOWER(site_name) LIKE '%dv_360%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%dv360%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%email%' THEN 'Email'
        WHEN LOWER(site_name) LIKE '%meta%' and (lower(sessionCampaignName) like '%wat%' or lower(split(sessionCampaignName,'_')[safe_offset(0)]) like '%00%') THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%gdn%' THEN 'Owned Display'
        WHEN LOWER(site_name) LIKE '%gmb%' THEN 'Google My Business'
        WHEN trim(LOWER(site_name)) = 'google' AND lower(sessionSourceMediumraw) LIKE '%cpc%' THEN 'Paid Search'
        WHEN LOWER(site_name) LIKE '%google_ads_display%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%google_ads_search%' THEN 'Paid Search'
        WHEN LOWER(site_name) LIKE '%google_my_business%' THEN 'Google My Business'
        WHEN LOWER(site_name) LIKE '%homes.co.nz%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%linkedin%' THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%listinglogic%' THEN 'Owned Display'
        WHEN LOWER(site_name) LIKE '%mediaworks%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%metservice%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%nzh_business%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%nzherald%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%nzme%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%organic_search%' THEN 'Organic Search'
        WHEN LOWER(site_name) LIKE '%organic_social%' THEN 'Organic Social'
        WHEN LOWER(site_name) LIKE '%outbrain%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%own_social%' or ((lower(sessionCampaignName) not like '%wat%' or lower(split(sessionCampaignName,'_')[safe_offset(0)]) not like '%00%') and lower(site_name)='meta') THEN 'Owned Social'
        WHEN LOWER(site_name) LIKE '%pinterest%' THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%quora%' THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%referral%' THEN 'Referral'
        WHEN LOWER(site_name) LIKE '%rem%' THEN 'Owned Display'
        WHEN LOWER(site_name) LIKE '%snapchat%' THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%spotify%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%stuff%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%teads%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%tiktok%' THEN 'Paid Social'
        WHEN LOWER(site_name) LIKE '%trademe%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%ttd%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%tvnz%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%twitch%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%verizon%' THEN 'Paid Display'
        WHEN LOWER(site_name) LIKE '%youtube%' THEN 'Paid Display'
        ELSE 'Unknown'
    END AS channel
FROM deduplicated_data
{% if not use_transfer %}WHERE row_num = 1{% endif %}),
with_channel AS (
select *,
  CASE 
                WHEN LOWER(site_name) like '%own_social%' THEN 'Owned Social'
                WHEN LOWER(site_name) LIKE '%meta%' AND (lower(sessionCampaignName) like '%wat%' or lower(split(sessionCampaignName,'_')[safe_offset(0)]) like '%00%') and channel like '%Paid%' THEN 'Meta'
                WHEN LOWER(site_name) LIKE '%demand_gen%' THEN 'Demand Gen'
                WHEN LOWER(site_name) LIKE '%organic_search' THEN 'Organic Search'
                WHEN LOWER(sessionSourceMedium) LIKE '%ttd%' THEN 'Ttd'
                WHEN LOWER(site_name) LIKE '%email%' THEN 'Email'
                WHEN LOWER(site_name) LIKE '%tiktok%' AND (lower(sessionCampaignName) like '%wat%' or lower(split(sessionCampaignName,'_')[safe_offset(0)]) like '%00%') and channel like '%Paid%' THEN 'Tiktok'
                WHEN LOWER(sessionSourceMedium) LIKE '%snapchat%' THEN 'Snapchat'
                WHEN LOWER(sessionSourceMedium) LIKE '%youtube%' OR LOWER(sessionSourceMedium) LIKE '%yt%' THEN 'Youtube'
                WHEN LOWER(sessionSourceMedium) LIKE '%3now%' OR LOWER(sessionSourceMedium) LIKE '%three%' THEN 'Threenow'
                WHEN LOWER(sessionSourceMedium) LIKE '%nzme%' THEN 'Nzme'
                WHEN LOWER(sessionSourceMedium) LIKE '%acast%' THEN 'Acast'
                WHEN (lower(site_name) like '%referral%') THEN 'Referral'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%' ) and (lower(sessionCampaignName) like '%youtube%'
                or lower(sessionCampaignName) like '%yt%' or lower(sessionManualAdContent) like '%yt%' or lower(sessionManualAdContent) like '%youtube%') THEN 'Youtube'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%' ) and (lower(sessionCampaignName) like '%nzme%' 
                or lower(sessionManualAdContent) like '%nzme%') THEN 'Nzme'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%' ) and (lower(sessionCampaignName) like '%tvnz%' or lower(sessionManualAdContent)
                like '%tvnz%') THEN 'Tvnz'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%' ) and (lower(sessionCampaignName) like '%3now%' or lower(sessionManualAdContent)
                like '%three%' or lower(sessionManualAdContent) like '%3now%' or lower(sessionCampaignName) like '%three%') THEN 'Threenow'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%') and (lower(sessionCampaignName) like '%stuff%' or lower(sessionManualAdContent) like '%stuff%' )
                THEN 'Stuff'
                WHEN (LOWER(site_name) LIKE '%dv360%' or lower(site_name)like '%metservice%') and (lower(sessionCampaignName) like '%metservice%' or lower(sessionManualAdContent) like '%metservice%') THEN 'Metservice'
                WHEN (LOWER(site_name) LIKE '%dv360%' or lower(site_name)like '%mediaworks%') and (lower(sessionCampaignName) like '%mediaworks%' or lower(sessionManualAdContent) like '%mediaworks%') THEN 'Mediaworks'
                WHEN (LOWER(site_name) LIKE '%dv360%' or lower(site_name) like '%nzme%') and (lower(sessionCampaignName) like '%buseinss%' and lower(sessionCampaignName) like 'desk%') THEN 'Business Desk'
                WHEN (LOWER(site_name) LIKE '%dv360%' or lower(site_name) like '%nzme%') and (lower(sessionManualAdContent) like '%buseinss%' and lower(sessionManualAdContent) like 'desk%') THEN 'Business Desk'
                WHEN (LOWER(site_name) like '%business%' and lower(site_name) like '%desk%') THEN 'Business Desk'
                WHEN (LOWER(site_name) like '%ttd%' or lower(site_name) like '%dv360%' ) AND (LOWER(sessionCampaignName) like '%acast%' or lower(sessionManualAdContent) like '%acast%') THEN 'Acast'
                WHEN (LOWER(sessionCampaignName) LIKE '%perf%' and lower(sessionCampaignName) like '%max%') or lower(sessionCampaignName) like '%pmax%' THEN 'Performance Max'
                WHEN LOWER(site_name) LIKE '%google_ads_search%' THEN 'Search'
                ELSE TRIM(INITCAP(sessionSourceMedium))
            END AS publisher
from channels),
campaign_base AS (
       SELECT *,
              CASE WHEN ARRAY_LENGTH(SPLIT(campaign_name,'_'))>=2 
              THEN SPLIT(campaign_name,'_')[1] 
              ELSE campaign_name
       END as campaign_name_raw
       FROM with_channel
),
campaign_name_selection_duplicate AS (
       SELECT COUNT(*) AS indicator,lower(campaign_name_raw) AS lower_campaign FROM (SELECT DISTINCT campaign_name_raw FROM campaign_base)
       GROUP BY LOWER(campaign_name_raw) HAVING COUNT(*)>1
),
duplicate_raw AS (
       SELECT distinct campaign_name_raw, ROW_NUMBER() OVER (PARTITION BY LOWER(campaign_name_raw) ORDER BY (campaign_name_raw)) as row_number from campaign_base cb join campaign_name_selection_duplicate cd
       ON LOWER(cb.campaign_name_raw) = LOWER(cd.lower_campaign) 
),
deduplicate_raw AS (
       select * from duplicate_raw where row_number = 1
),
final_result AS (
SELECT camb.* EXCEPT(campaign_name_raw),
CASE WHEN 
       lower(camb.campaign_name_raw) = lower(deduplicate_raw.campaign_name_raw) 
       THEN deduplicate_raw.campaign_name_raw
       ELSE camb.campaign_name_raw
END AS campaign_name_selection
 FROM campaign_base camb LEFT JOIN deduplicate_raw ON LOWER(deduplicate_raw.campaign_name_raw) = LOWER(camb.campaign_name_raw)
),
semi_final as (
SELECT
  COALESCE(t2.present, t1.publisher) AS publisher,
  t1.*
EXCEPT(publisher)
FROM final_result AS t1
LEFT JOIN `together-internal.publisher_naming.publisher_naming` AS t2
  ON LOWER(trim(t1.publisher)) = LOWER(trim(t2.publisher))),
non_media_format as (

select 
COALESCE(t2.new_campaign_name,t1.campaign_name) AS campaign_name,
t1.* except(campaign_name)
from semi_final as t1 left join `together-internal.google_ads_campaign_mapping.campaign_name_mapping` as t2
on lower(trim(t1.campaign_name)) = lower(trim(t2.old_campaign_name))),
remove_old_campaign AS (
    SELECT nmf.*
    FROM non_media_format AS nmf
    WHERE NOT (
        LOWER(TRIM(COALESCE(nmf.sessionSourceMediumraw, ''))) = 'google / cpc'
        AND EXISTS (
            SELECT 1
            FROM `together-internal.google_ads_campaign_mapping.campaign_name_mapping` AS mapped_campaign
            WHERE LOWER(TRIM(mapped_campaign.old_campaign_name)) = LOWER(TRIM(nmf.sessionCampaignName))
        )
    )
),
filtered_creatives_base AS (
  SELECT
    *,
    CASE
      WHEN LOWER(sessionManualAdContent) IN (
        SELECT DISTINCT LOWER(creative_name)
        FROM {{ source(dash_source_name, dash_table_name) }}
      )
      THEN SPLIT(sessionManualAdContent, '_')[
        OFFSET(ARRAY_LENGTH(SPLIT(sessionManualAdContent, '_')) - 1)
      ]
      ELSE sessionManualAdContent
    END AS _creative_descr
  FROM remove_old_campaign
),
filtered_creatives AS (
  SELECT
    * EXCEPT(_creative_descr),
    _creative_descr AS creative_descr
  FROM filtered_creatives_base
),
funnel_decleration_canonical AS (
  SELECT campaign_key, funnel, campaign_name, media_format, channel, publisher,
    CAST(NULL AS STRING) AS alias_campaign_name_selection
  FROM (
    SELECT
      LOWER(REGEXP_REPLACE(campaign_name, r'[^a-zA-Z0-9]+', '')) AS campaign_key,
      funnel,
      campaign_name,
      media_format,
      channel,
      publisher,
      ROW_NUMBER() OVER (
        PARTITION BY LOWER(REGEXP_REPLACE(campaign_name, r'[^a-zA-Z0-9]+', ''))
        ORDER BY campaign_name, funnel, media_format, channel, publisher
      ) AS row_number
    FROM {{ source(dash_source_name, dash_table_name) }}
    WHERE campaign_name IS NOT NULL
      AND TRIM(campaign_name) != ''
      AND REGEXP_REPLACE(campaign_name, r'[^a-zA-Z0-9]+', '') != ''
  )
  WHERE row_number = 1
),
funnel_decleration AS (
  {{ ga4.kiwirail_meta_campaign_aliases(dash_source_name, dash_table_name, 'funnel_decleration_canonical') }}
),
formatted AS (
SELECT
  md.* EXCEPT(channel, publisher),
  COALESCE(NULLIF(TRIM(fc.channel), ''), md.channel) AS channel,
  COALESCE(NULLIF(TRIM(fc.publisher), ''), md.publisher) AS publisher,
COALESCE(fc.funnel,'OTHER') as funnel,
CASE
  WHEN NULLIF(TRIM(fc.media_format), '') IS NOT NULL THEN fc.media_format
  WHEN
    LOWER(COALESCE(sessionSourceMediumraw, '')) LIKE '%social%' OR
    LOWER(COALESCE(md.campaign_name,  '')) LIKE '%social%' OR
    LOWER(TRIM(COALESCE(md.publisher,      ''))) LIKE '%facebook%' OR
    LOWER(TRIM(COALESCE(md.publisher,      ''))) LIKE '%meta%' OR
    LOWER(TRIM(COALESCE(md.publisher,      ''))) IN ('tiktok','snapchat','linkedin','twitter','x','instagram','pinterest')
  THEN 'SOCIAL'
  WHEN LOWER(COALESCE(md.campaign_name,'')) LIKE '%vod%'    OR
       LOWER(COALESCE(md.campaign_name,'')) LIKE '%vidod%'  OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%vod%'    OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%vidod%'
  THEN 'VIDOD'
  WHEN LOWER(COALESCE(md.campaign_name,'')) LIKE '%dooh%'   OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%dooh%'
  THEN 'PDOOH'
  WHEN LOWER(COALESCE(md.campaign_name,'')) LIKE '%yt%'      OR
       LOWER(COALESCE(md.campaign_name,'')) LIKE '%youtube%' OR
       LOWER(COALESCE(md.campaign_name,'')) LIKE '%you tube%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%yt%'       OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%youtube%'  OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%you tube%'
  THEN 'YT'
  WHEN LOWER(COALESCE(md.campaign_name,'')) LIKE '%native%' OR
       LOWER(COALESCE(md.campaign_name,'')) LIKE '%nat%'    OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%native%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%nat%'
  THEN 'NATIVE'
  WHEN LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%disp%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%image%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%showcase%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%post%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%link%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%interstitial%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%mobile%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%pushdown%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE 'homepage%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%banner%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%direct%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%leadgen%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%interscroller%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%big reveal%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%big_reveal%'
  THEN 'DISP'
  WHEN LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%performance max%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%pmax%' OR
       LOWER(COALESCE(md.campaign_name,''))   LIKE '%pmax%' OR
       LOWER(COALESCE(md.campaign_name,''))   LIKE '%performance max%'
  THEN 'PERFORMANCE MAX'
  WHEN LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%aud%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%audience%' OR
       LOWER(TRIM(COALESCE(md.publisher,''))) = 'spotify'
  THEN 'AUD'
  WHEN LOWER(COALESCE(md.campaign_name,''))          LIKE '%vid%' OR
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%vid%'
  THEN 'VID'
  WHEN LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%rmdisp%'
  THEN 'RMDISP'
  WHEN (LOWER(COALESCE(md.campaign_name,''))    LIKE '%search%' AND
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%cpc%' ) OR sessionCampaignName='RLNZ005 - Travel Feed - Compare - NZ'
  THEN 'SEARCH'
  WHEN LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%google%' AND
       LOWER(COALESCE(sessionSourceMediumraw,'')) LIKE '%cpc%' AND
       LOWER(COALESCE(md.campaign_name,''))    LIKE '%wat%'
  THEN 'DEMAND GEN'
  ELSE 'OTHER'
END AS media_format
FROM filtered_creatives as md
LEFT JOIN funnel_decleration AS fc
  ON fc.campaign_key = LOWER(REGEXP_REPLACE(COALESCE(md.campaign_name, ''), r'[^a-zA-Z0-9]+', ''))
)
SELECT ga4_reporting.* REPLACE (
    {{ ga4.kiwirail_great_journey_campaign_name("COALESCE(campaign_match.campaign_name, ga4_reporting.campaign_name)", dash_source_name) }} AS campaign_name,
    COALESCE(campaign_match.alias_campaign_name_selection, ga4_reporting.campaign_name_selection) AS campaign_name_selection,
    {{ ga4.kiwirail_great_journey_campaign_name("COALESCE(session_match.campaign_name, ga4_reporting.sessionCampaignName)", dash_source_name) }} AS sessionCampaignName
)
FROM formatted AS ga4_reporting
LEFT JOIN funnel_decleration AS campaign_match
    ON LOWER(REGEXP_REPLACE(COALESCE(ga4_reporting.campaign_name, ''), r'[^a-zA-Z0-9]+', '')) = campaign_match.campaign_key
LEFT JOIN funnel_decleration AS session_match
    ON LOWER(REGEXP_REPLACE(COALESCE(ga4_reporting.sessionCampaignName, ''), r'[^a-zA-Z0-9]+', '')) = session_match.campaign_key
{% if not use_transfer %}
WHERE NOT (
   date between DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY) and CURRENT_DATE()
   AND ABS(DATE_DIFF(DATE(report_end_date), CURRENT_DATE(), DAY)) >= 2
)
{% endif %}
{% endmacro %}
