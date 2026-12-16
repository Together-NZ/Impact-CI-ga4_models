{% macro kiwirail_great_journey_campaign_name(campaign_name_sql, dash_source_name) %}
{%- if dash_source_name == 'dash_union__great_journey' -%}
CASE
  WHEN LOWER(TRIM({{ campaign_name_sql }})) IN (
    'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_consideration_ao-trains',
    'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_intent_ao-trains'
  )
    THEN 'GRJ000009_Great Journeys NZ - May-Jun 26_GJNZ_Meta_Social_Intent_AO Trains'
  ELSE {{ campaign_name_sql }}
END
{%- else -%}
{{ campaign_name_sql }}
{%- endif -%}
{% endmacro %}
