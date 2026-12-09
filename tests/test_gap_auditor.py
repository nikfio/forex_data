# -*- coding: utf-8 -*-
"""Unit tests for LocalDB gap auditor, repair pipeline, and CLI command."""

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import polars as pl
from typer.testing import CliRunner

from cli.fx_agg_app import app
from forex_data.data_management.common import COLUMN_NAME, POLARS_DTYPE_DICT
from forex_data.data_management.database import write_parquet
from forex_data.data_management.remoteconnector import (
    CTraderConnector,
    DukascopyConnector,
)
from forex_data.data_management.gap_auditor import (
    audit_localdb_gaps,
    count_expected_fx_open_minutes,
    discover_localdb_targets,
    is_expected_fx_open_minute,
    scan_raw_tick_file,
)


def _make_tick_rows(timestamps: list[datetime], price: float = 1.1) -> pl.DataFrame:
    n = len(timestamps)
    return pl.DataFrame(
        {
            COLUMN_NAME.TIMESTAMP: timestamps,
            COLUMN_NAME.ASK: [price] * n,
            COLUMN_NAME.BID: [price - 0.0001] * n,
            COLUMN_NAME.VWMP: [price - 0.00005] * n,
            COLUMN_NAME.ASK_VOLUME: [1.5] * n,
            COLUMN_NAME.BID_VOLUME: [1.5] * n,
        }
    ).cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)


class TestGapAuditor(unittest.TestCase):
    """Tests for LocalDB gap scanning, hybrid patching, and CLI."""

    temp_dir: tempfile.TemporaryDirectory

    @classmethod
    def setUpClass(cls) -> None:
        cls.temp_dir = tempfile.TemporaryDirectory()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temp_dir.cleanup()

    def _create_mock_manager(self, root: Path) -> MagicMock:
        db_root = root / "HistoricalData" / "LocalDB"
        mgr = MagicMock()
        mgr.data_path = root
        mgr.engine = "polars"
        mgr.polars_gpu_engine = False
        mgr._tf_list = ["5m", "1h"]
        mgr._stop_event = None
        mgr._histdata_connector = []

        db_conn = MagicMock()
        db_conn.data_path = db_root

        def _get_filename(market: str, ticker: str, tf: str, year: int) -> str:
            return f"{market.lower()}_{ticker.lower()}_{tf.lower()}_{year}.parquet"

        db_conn._get_filename = _get_filename
        mgr._db_connector = db_conn
        return mgr

    def test_expected_fx_open_minutes_calendar_rules(self) -> None:
        # Weekday midday UTC is open
        self.assertTrue(is_expected_fx_open_minute(datetime(2025, 7, 1, 12, 0)))
        # Saturday and Sunday are closed
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 7, 5, 12, 0)))
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 7, 6, 12, 0)))
        # US Christmas & NY holidays are closed
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 12, 25, 12, 0)))
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 1, 1, 12, 0)))
        # Friday NY close in EDT (21:00 UTC) and EST (22:00 UTC)
        self.assertTrue(is_expected_fx_open_minute(datetime(2025, 7, 11, 20, 30)))
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 7, 11, 21, 0)))
        self.assertTrue(is_expected_fx_open_minute(datetime(2025, 11, 14, 21, 30)))
        self.assertFalse(is_expected_fx_open_minute(datetime(2025, 11, 14, 22, 0)))
        # Weekend span (Friday 21:00 close -> Monday 00:00 open) counts 0 missed mins
        missed_wknd = count_expected_fx_open_minutes(
            datetime(2025, 7, 11, 20, 59),
            datetime(2025, 7, 14, 0, 0),
        )
        self.assertEqual(missed_wknd, 0)
        # Missing weekday hour counts 60 open minutes
        missed_hr = count_expected_fx_open_minutes(
            datetime(2025, 7, 1, 0, 59, 59),
            datetime(2025, 7, 1, 2, 0, 1),
        )
        self.assertEqual(missed_hr, 60)

    def test_scan_detects_missing_hours_and_corrupt_rows_dynamically(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db_root = root / "HistoricalData" / "LocalDB"
            tick_path = (
                db_root / "forex" / "symone" / "tick" / "forex_symone_tick_2025.parquet"
            )
            tick_path.parent.mkdir(parents=True, exist_ok=True)

            # Build continuous 20m spaced ticks except:
            # 1) genuine 1h gap on Tuesday 2025-07-01 01:00..02:00 UTC
            # 2) corrupt row (ask=0.0) at 2025-07-01 10:15:10
            ts = [
                datetime(2025, 7, 1, 0, 20),
                datetime(2025, 7, 1, 0, 40),
                datetime(2025, 7, 1, 0, 59, 59),
                datetime(2025, 7, 1, 2, 0, 1),
                datetime(2025, 7, 1, 2, 30),
                datetime(2025, 7, 1, 3, 0),
                datetime(2025, 7, 1, 3, 30),
                datetime(2025, 7, 1, 4, 0),
            ]
            # Keep every 30m up to 10:15 so only 01:00..02:00 is a missing hour
            ts.extend(
                [
                    datetime(2025, 7, 1, h, m)
                    for h in range(4, 10)
                    for m in (30,)
                ]
            )
            ts.extend(
                [
                    datetime(2025, 7, 1, h, 0)
                    for h in range(5, 11)
                ]
            )
            ts.extend(
                [
                    datetime(2025, 7, 1, 10, 15, 0),
                    datetime(2025, 7, 1, 10, 15, 10),
                    datetime(2025, 7, 1, 10, 15, 20),
                ]
            )
            ts = sorted(set(ts))
            bad_ts = datetime(2025, 7, 1, 10, 15, 10)
            df = _make_tick_rows(ts).with_columns(
                pl.when(pl.col(COLUMN_NAME.TIMESTAMP) == bad_ts)
                .then(pl.lit(0.0, dtype=pl.Float32))
                .otherwise(pl.col(COLUMN_NAME.ASK))
                .alias(COLUMN_NAME.ASK)
            )
            write_parquet(df, tick_path)

            targets = discover_localdb_targets(db_root)
            self.assertEqual(list(targets.keys()), ["SYMONE"])
            self.assertEqual(list(targets["SYMONE"].keys()), [2025])

            anomalies, bounds = scan_raw_tick_file(
                tick_filepath=tick_path,
                ticker="SYMONE",
                year=2025,
                min_gap_minutes=50,
            )
            self.assertIsNotNone(bounds)
            self.assertEqual(len(anomalies), 2)
            kinds = {a[2] for a in anomalies}
            self.assertEqual(kinds, {"missing_time", "corrupt_rows"})

    def test_hybrid_repair_reframes_once_and_caches_unfillable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mgr = self._create_mock_manager(root)
            db_root = mgr._db_connector.data_path
            tick_path = (
                db_root / "forex" / "testfx" / "tick" / "forex_testfx_tick_2025.parquet"
            )
            tick_path.parent.mkdir(parents=True, exist_ok=True)

            # Dense half-hour baseline across Jul 1..3 except the three 1h holes:
            # A) 2025-07-01 01:00..02:00 (dukascopy fills)
            # B) 2025-07-02 03:00..04:00 (duka empty -> ctrader fills)
            # C) 2025-07-03 05:00..06:00 (both empty -> unfillable)
            base_ts = []
            cur = datetime(2025, 7, 1, 0, 30)
            end_cur = datetime(2025, 7, 3, 7, 0)
            while cur <= end_cur:
                in_a = datetime(2025, 7, 1, 1, 0) <= cur < datetime(2025, 7, 1, 2, 0)
                in_b = datetime(2025, 7, 2, 3, 0) <= cur < datetime(2025, 7, 2, 4, 0)
                in_c = datetime(2025, 7, 3, 5, 0) <= cur < datetime(2025, 7, 3, 6, 0)
                if not (in_a or in_b or in_c):
                    base_ts.append(cur)
                cur = cur + timedelta(minutes=30)
            baseline_rows = len(base_ts)
            write_parquet(_make_tick_rows(base_ts), tick_path)

            duka_repl = _make_tick_rows(
                [datetime(2025, 7, 1, 1, 5, 0), datetime(2025, 7, 1, 1, 35, 0)]
            )
            ct_repl = _make_tick_rows(
                [datetime(2025, 7, 2, 3, 10, 0), datetime(2025, 7, 2, 3, 40, 0)]
            )

            mock_duka = MagicMock(spec=DukascopyConnector)

            def _duka_dl(ticker, start_date, end_date, **kw):
                if start_date.day == 1:
                    return duka_repl
                return _make_tick_rows([])

            mock_duka.download_range_raw.side_effect = _duka_dl

            mock_ct = MagicMock(spec=CTraderConnector)

            def _ct_dl(ticker, start_date, end_date, **kw):
                if start_date.day == 2:
                    return ct_repl
                return _make_tick_rows([])

            mock_ct.download_range_raw.side_effect = _ct_dl
            mgr._histdata_connector = [mock_duka, mock_ct]

            summary = audit_localdb_gaps(
                manager=mgr,
                fix=True,
                source="auto",
                min_gap_minutes=50,
            )
            self.assertEqual(summary.gaps_patched, 2)
            self.assertEqual(summary.gaps_unfillable, 1)
            self.assertEqual(summary.files_modified, 1)
            self.assertEqual(summary.timeframes_reframed, 2)

            # Check downstream reframed parquets exist & contain patched ticks
            tf_1h = db_root / "forex" / "testfx" / "1h" / "forex_testfx_1h_2025.parquet"
            tf_5m = db_root / "forex" / "testfx" / "5m" / "forex_testfx_5m_2025.parquet"
            self.assertTrue(tf_1h.exists())
            self.assertTrue(tf_5m.exists())

            repaired_ticks = pl.read_parquet(tick_path)
            self.assertEqual(repaired_ticks.height, baseline_rows + 4)

            # Second audit run skips known unfillable without hitting remote
            mock_duka.reset_mock()
            mock_ct.reset_mock()
            summary2 = audit_localdb_gaps(
                manager=mgr,
                fix=True,
                source="auto",
                min_gap_minutes=50,
            )
            self.assertEqual(summary2.gaps_skipped_known, 1)
            self.assertEqual(summary2.gaps_patched, 0)
            self.assertEqual(mock_duka.download_range_raw.call_count, 0)
            self.assertEqual(mock_ct.download_range_raw.call_count, 0)

            # Dry-run also classifies cached unfillable gap under skipped_known
            dry_after = audit_localdb_gaps(
                manager=mgr,
                fix=False,
                min_gap_minutes=50,
            )
            self.assertEqual(dry_after.missing_windows, 0)
            self.assertEqual(dry_after.gaps_skipped_known, 1)

    def test_transient_error_is_not_marked_unfillable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mgr = self._create_mock_manager(root)
            db_root = mgr._db_connector.data_path
            tick_path = (
                db_root / "forex" / "errfx" / "tick" / "forex_errfx_tick_2025.parquet"
            )
            tick_path.parent.mkdir(parents=True, exist_ok=True)
            write_parquet(
                _make_tick_rows(
                    [datetime(2025, 7, 1, 0, 59, 59), datetime(2025, 7, 1, 2, 0, 1)]
                ),
                tick_path,
            )

            mock_duka = MagicMock(spec=DukascopyConnector)
            mock_duka.download_range_raw.side_effect = RuntimeError("429 throttled")
            mgr._histdata_connector = [mock_duka]

            summary = audit_localdb_gaps(
                manager=mgr,
                fix=True,
                source="dukascopy",
                min_gap_minutes=50,
            )
            self.assertEqual(summary.gaps_errored, 1)
            self.assertEqual(summary.gaps_unfillable, 0)
            ledger_file = db_root / "log" / "gap_audit_unfillable.json"
            self.assertFalse(ledger_file.exists())

    def test_cli_audit_gaps_dry_run_and_report_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tick_path = (
                root
                / "HistoricalData"
                / "LocalDB"
                / "forex"
                / "mockfx"
                / "tick"
                / "forex_mockfx_tick_2025.parquet"
            )
            tick_path.parent.mkdir(parents=True, exist_ok=True)
            write_parquet(
                _make_tick_rows(
                    [datetime(2025, 7, 1, 0, 59, 59), datetime(2025, 7, 1, 2, 0, 1)]
                ),
                tick_path,
            )
            report_file = root / "audit_out.json"
            runner = CliRunner()
            res = runner.invoke(
                app,
                [
                    "audit-gaps",
                    "--data-path",
                    str(root),
                    "--dry-run",
                    "--skip-timeframes",
                    "--report-path",
                    str(report_file),
                ],
            )
            self.assertEqual(res.exit_code, 0, msg=res.stdout)
            self.assertIn("[DRY-RUN] Gap Audit Complete", res.stdout)
            self.assertTrue(report_file.exists())
            payload = json.loads(report_file.read_text(encoding="utf-8"))
            self.assertEqual(payload["missing_windows"], 1)
            self.assertTrue(payload["dry_run"])

    def test_secrets_file_permission_enforced(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            sec_path = root / "bad_secrets.json"
            sec_path.write_text('{"CTRADER_CLIENT_ID": "x"}', encoding="utf-8")
            os.chmod(sec_path, 0o644)
            mgr = self._create_mock_manager(root)
            with patch(
                "forex_data.data_management.gap_auditor.discover_localdb_targets",
                return_value={},
            ):
                with self.assertRaises(PermissionError):
                    audit_localdb_gaps(
                        manager=mgr,
                        fix=True,
                        source="ctrader",
                        secrets_file=sec_path,
                    )

            # Fixing permissions avoids PermissionError (though missing rest skips)
            os.chmod(sec_path, 0o600)
            with patch(
                "forex_data.data_management.gap_auditor.discover_localdb_targets",
                return_value={},
            ):
                summary = audit_localdb_gaps(
                    manager=mgr,
                    fix=True,
                    source="ctrader",
                    secrets_file=sec_path,
                )
            self.assertEqual(summary.tickers_scanned, 0)


if __name__ == "__main__":
    unittest.main()
