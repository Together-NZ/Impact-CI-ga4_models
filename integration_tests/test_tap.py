"""Run directly with BigQuery ADC. Only literal fixtures are queried."""
import unittest
from pathlib import Path
from types import SimpleNamespace

from google.cloud import bigquery
from jinja2 import Environment, FileSystemLoader, StrictUndefined


class TapReports(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = bigquery.Client()
        macros = Path(__file__).resolve().parents[1] / "macros"
        env = Environment(loader=FileSystemLoader(macros), undefined=StrictUndefined)
        env.globals.update(source=lambda _, table: table, is_incremental=lambda: False)
        env.globals["ga4"] = SimpleNamespace(
            ga4_legacy_field=env.get_template("ga4_transfer.sql").module.ga4_legacy_field
        )
        cls.tap = env.get_template("ga4_tap_rows.sql").module.ga4_tap_rows
        cls.final = env.get_template("ga4_goal_channel_final.sql").module.ga4_goal_channel_final

    def test_snapshot_per_date_and_legacy_hostnames(self):
        sql = self.tap("fixture", "raw", ["sessionSourceMedium", "hostName"])
        result = self.client.query(f"""
            WITH raw AS (
              SELECT JSON_OBJECT('date', d, '_sdc_sync_started_at', sync_id,
                                 'hostName', host, 'sessionSourceMedium', medium) AS data,
                     n AS _sdc_extracted_at, n AS _sdc_received_at, n AS _sdc_sequence
              FROM UNNEST([
                STRUCT('20261230' AS d, 9 AS sync_id, 'old' AS host, 'app / ios' AS medium, 1 AS n),
                ('20261230', 10, 'a', 'app / ios', 2),
                ('20261230', 10, 'a', 'app / ios', 3),
                ('20261231', 9, 'a', 'app / ios', 4),
                ('20261229', NULL, 'a', 'app / ios', 5),
                ('20261229', NULL, 'a', 'app / ios', 6),
                ('20261229', NULL, 'b', 'app / ios', 7),
                ('20261229', NULL, 'b', 'app / android', 8)
              ])
            )
            SELECT ARRAY_AGG(_sdc_sequence ORDER BY _sdc_sequence) AS kept FROM ({sql})
        """).result()
        self.assertEqual(next(iter(result)).kept, [2, 3, 4, 6, 7, 8])

    def test_equal_metrics_and_duration_weights(self):
        sql = self.final("fixture", "session_rows", "fixture", "goal_rows")
        result = self.client.query(f"""
            WITH dims AS (
              SELECT DATE '2027-01-01' AS date, 'c' campaign_name, 'p' publisher,
                     'app' sessionSourceMedium, 'c' sessionCampaignName,
                     'app / ios' sessionSourceMediumraw, 'a' site_name, 'b' channel,
                     's' campaign_name_selection, 'x' sessionManualAdContent,
                     'f' funnel, 'm' media_format
            ), goal_rows AS (
              SELECT dims.*, 'view' eventName, 12 eventCount, 0 eventValue, pageLocation
              FROM dims CROSS JOIN UNNEST(['a', 'b']) AS pageLocation
            ), session_rows AS (
              SELECT dims.*, sessions, averageSessionDuration
              FROM dims CROSS JOIN UNNEST([
                STRUCT('3' AS sessions, '10' AS averageSessionDuration),
                ('3','10'), ('5','30')
              ])
            )
            SELECT eventName, COUNT(*) AS n, SUM(eventCount) AS total,
                   SUM(eventCount * eventValue) AS weighted FROM ({sql}) GROUP BY 1
        """).result()
        metrics = {r.eventName: (r.n, r.total, r.weighted) for r in result}
        self.assertEqual(metrics, {"view": (2, 24, 0), "sessions": (3, 11, None),
                                   "averageSessionDuration": (3, 11, 210)})


if __name__ == "__main__":
    unittest.main()
