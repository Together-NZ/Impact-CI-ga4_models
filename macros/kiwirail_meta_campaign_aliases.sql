{% macro kiwirail_meta_campaign_aliases(source_name, table_name, campaigns_relation) %}
{# Historical GA4 UTM names with a single identified Meta campaign in Tahi. #}
{% set aliases = {
    'dash_union__great_journey': {
        'GRJ000009_Great Journeys NZ - May-Jun 26_GJNZ_Meta_Social_Consideration_AO Packages - LPVs': [
            'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_consideration_ao-pack',
            'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_consideration_ao-p',
            'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_consideration_ao-packages---lpv',
        ],
        'GRJ000009_Great Journeys NZ - May-Jun 26_GJNZ_Meta_Social_Intent_AO Events': [
            'grj000009_great-journeys-nz---may-jun-26_gjnz_meta_social_intent_ao-ev',
        ],
        'GRJ000006_GJNZ_LoveLocal - April-June 26_Meta_Social_Consideration_Coastal Pacific Promos': [
            'grj000006_gjnz_lovelocal---april-june26_meta_social_consideration_coasta',
            'grj000006_gjnz_gjnz_meta_social_consideration_coastal-pacific-promos',
        ],
        'GRJ000006_GJNZ_LoveLocal - April-June 26_Meta_Social_Consideration_Northern Explorer Auckland Promo': [
            'grj000006_gjnz_lovelocal---april-june26_meta_social_consideration_northern-explorer-auckland',
            'grj000006_gjnz_gjnz_meta_social_consideration_northern-explorer-auckland-promo',
        ],
        'GRJ000006_GJNZ_LoveLocal - April-June 26_Meta_Social_Consideration_Northern Explorer Wellington Promo': [
            'grj000006_gjnz_lovelocal---april-june26_meta_social_consideration_northern-explorer-w',
            'grj000006_gjnz_gjnz_meta_social_consideration_northern-explorer-wellington-promo',
        ],
    },
    'dash_union__interislander': {
        'IIL000011_Foot Passengers_Interislander_Meta_Social_Consideration_Wellington & Marlborough': [
            'iil000011_foot-passengers_interislander_meta_social_consideration_wellington-',
            'iil000011_interislander_interislander_meta_social_consideration_wellington-&-marlborough',
        ],
        'IIL000011_Foot Passengers_Interislander_Meta_Social_Consideration_NZ': [
            'iil000011_interislander_interislander_meta_social_consideration_nz',
        ],
        'IIL000010_Oneship Winter_Interislander_Meta_Social_Consideration_Packages': [
            'iil000010_interislander_interislander_meta_social_consideration_packages',
        ],
        'TG-None000002_Interislander - March 26_Interislander_Meta_Social_Awareness_Packages': [
            'TG-None000002_Interislander - March 26_Interislander_Meta_Social_Awareness',
        ],
    },
} %}

SELECT * FROM {{ campaigns_relation }}
{% if source_name == table_name and table_name in aliases %}
UNION ALL
SELECT
    campaign.* REPLACE (
        LOWER(REGEXP_REPLACE(alias.old_name, r'[^a-zA-Z0-9]+', '')) AS campaign_key,
        TRIM(SPLIT(campaign.campaign_name, '_')[SAFE_OFFSET(1)]) AS alias_campaign_name_selection
    )
FROM {{ campaigns_relation }} AS campaign
JOIN UNNEST([
    {% for canonical_name, old_names in aliases[table_name].items() %}
        {% set last_campaign = loop.last %}
        {% for old_name in old_names %}
    STRUCT('{{ old_name }}' AS old_name, '{{ canonical_name }}' AS canonical_name){% if not (last_campaign and loop.last) %},{% endif %}
        {% endfor %}
    {% endfor %}
]) AS alias
    ON campaign.campaign_name = alias.canonical_name
WHERE LOWER(TRIM(campaign.publisher)) IN ('meta', 'facebook', 'instagram')
    AND NOT EXISTS (
        SELECT 1
        FROM {{ campaigns_relation }} AS existing
        WHERE existing.campaign_key = LOWER(REGEXP_REPLACE(alias.old_name, r'[^a-zA-Z0-9]+', ''))
    )
{% endif %}
{% endmacro %}
