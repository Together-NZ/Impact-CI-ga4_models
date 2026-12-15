{% macro ga4_dashboard_campaign_names(dashboard) %}
WITH ga4_reporting AS (
    {{ caller() }}
),
dashboard_campaigns AS (
    SELECT
        LOWER(campaign_name) AS campaign_key,
        MIN(campaign_name) AS campaign_name
    FROM {{ dashboard }}
    WHERE campaign_name IS NOT NULL AND TRIM(campaign_name) != ''
    GROUP BY campaign_key
)
SELECT ga4_reporting.* REPLACE (
    COALESCE(dashboard_campaigns.campaign_name, ga4_reporting.campaign_name) AS campaign_name
)
FROM ga4_reporting
LEFT JOIN dashboard_campaigns
    ON LOWER(ga4_reporting.campaign_name) = dashboard_campaigns.campaign_key
{% endmacro %}
