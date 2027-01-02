Welcome to your new dbt project!

### Using the starter project

Try running the following commands:
- dbt run
- dbt test


### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
# Impact-CI-ga4_models

## v1.3.2: keep the complete daily tap-ga4 report

For events, sessions, keyword and ecommerce reports, select the newest
`_sdc_sync_started_at` per GA4 date. One sync can contain several batches
and multiple valid records with identical visible dimensions. This assumes
each tap run exports complete days, not partial deltas. Dates without a
sync ID use the previous per-key fallback, now including `hostName` for
ecommerce.

The non-transfer final channel model keeps each input row and emits average
duration with that row's own session count. It no longer joins session rows
on display labels or deduplicates by equal counts. Campaign exclusions and
the output schema are unchanged. Session totals should be reconciled against
the API using the same report dimensions, not against a date-only report.

Rebuild base models before their channels, then final and brand outputs.
Incremental base models refresh the latest 30 days. Check raw coverage
before rebuilding older partitions. To run the BigQuery fixture tests with
application default credentials, run `python integration_tests/test_tap.py`.

## v1.3.1: preserve ecommerce source and medium

`ga4_goal_ecommerce` now deduplicates tap-ga4 rows using the full
`sessionSourceMediumraw` value. For example, `contactapp / android` and
`contactapp / ios` remain separate even though their display source is the
same. Repeated exports of the same key still use the latest extraction.
Data Transfer mode is unchanged.

Full-refresh existing ecommerce models and their downstream reports to
correct historical dates outside the incremental window.

## v1.1.0: exclude mapped old Google CPC campaign attribution

The goal/channel and ecommerce transformations exclude rows when the original
`sessionCampaignName` matches `old_campaign_name` in
`together-internal.google_ads_campaign_mapping.campaign_name_mapping` and
`sessionSourceMediumraw` is `google / cpc`. Matching ignores case and surrounding
spaces. The raw source/medium field is used because `sessionSourceMedium` has
already been reduced to the source name. Other sources, unmapped campaigns,
and null values are retained. The shared channel macro covers both goal and
session inputs.

This is a SELECT filter, not a DELETE statement against raw tables. Existing
materializations need a full rebuild to remove matching historical rows.
Kiwibank's custom goal/session models implement the same filter.

Validated by a full rebuild of Kiwibank's goal, session, ecommerce, combined,
and eleven brand-split outputs. No excluded rows remained; non-mapped Google
CPC records and history from January 2024 were retained. Kiwibank's ecommerce
source was empty at validation time.

## v1.3.0: BigQuery Data Transfer mode

`ga4_goal_a`, `ga4_goal_a_session` and `ga4_goal_ecommerce` accept
`from_transfer=true`. In this mode `source_name` and `table_name` point at a
partitioned GA4 Data Transfer custom report table (`p_ga4_...`). The macros read
its columns directly, skip deduplication, and drop the `_sdc_*`,
`report_start_date`, `report_end_date` and `row_num` columns. Incremental runs
overwrite the last 30 days (`ga4_transfer_lookback_days`).

- `history_source_name` (and optional `history_table_name`): legacy tap-ga4 raw
  source used for dates the transfer does not cover. When
  `REFERENCE_GA4_RAW_BIGQUERY_DATASET` is set for staging, the legacy path runs
  against that source.
- `include_host_name=true`: the goal report includes `hostName`.
- `include_session_medium=false`: the session report has no `sessionMedium`.
- `lowercase_google_cpc=true`: case-insensitive `google / cpc` fallback in the
  session classification.

Set `on_schema_change='sync_all_columns'` on existing incremental models so the
removed columns are dropped without a full refresh. Without `from_transfer` the
macros behave as before.

## data-transfer-v1.1.0: keyword models

Releases for the Data Transfer line are tagged `data-transfer-vX.Y.Z`.
`data-transfer-v1.0.0` is the same code as `v1.3.0`.

- `ga4_goal_channel_keyword` accepts `from_transfer=true` and then reads only
  the transfer table. Without it the macro behaves as before.
- `ga4_goal_a_keyword` builds the base keyword rows from a transfer table for
  clients that keep their own channel model. `lowercase_google_cpc=true` adds
  the case-insensitive `google / cpc` fallback.

The transfer report needs `date`, `eventName`, `googleAdsKeyword`,
`sessionSourceMedium`, `sessionCampaignName`, `sessionManualAdContent` and
`keyEvents`. `report_start_date` and
`report_end_date` are dropped, so set `on_schema_change='sync_all_columns'` on
existing incremental models and any incremental models that select from them.

## data-transfer-v1.2.0: FLOAT64 metrics

In transfer mode every numeric output column is `FLOAT64`: `eventCount`,
`eventValue`, `sessions`, `engagedSession`, `userEngagementDuration`,
`averageSessionDuration`, `itemsPurchased`, `itemRevenue` and `keyEvents`.
Pass `from_transfer=true` to `ga4_goal_channel_final` so its `eventCount` and
`row_num` are `FLOAT64` too. Without it the macro behaves as before.

BigQuery cannot change these column types in place, so run a dbt full refresh
on existing incremental models after upgrading.
