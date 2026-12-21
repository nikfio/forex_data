# -*- coding: utf-8 -*-
"""Unit, causality, parity, isolation, and security tests for MacroManagerDB."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import polars as pl
from typer.testing import CliRunner

from cli.macro_cli import app as macro_cli_app
from forex_data import (
    LocalDBConnector,
    MACRO_FEATURE_NAMES,
    MACRO_SERIES_SPECS,
    MacroManagerDB,
    MacroSeriesSpec,
)
from forex_data.data_management.macro import (
    _validate_macro_url,
    parse_bundesbank_csv,
    parse_ecb_sdmx_csv,
    parse_fred_json,
    parse_nyfed_effr_json,
    parse_us_treasury_csv,
)


def _make_daily_df(
    start_dt: datetime,
    num_days: int,
    base_value: float,
    step: float,
    pub_lag_hours: float,
) -> pl.DataFrame:
    """Create synthetic weekday macro observations with exact pub lag."""
    obs_dates = []
    avail_dates = []
    values = []
    idx = 0
    cursor = start_dt
    lag = timedelta(hours=pub_lag_hours)
    while len(obs_dates) < num_days:
        if cursor.weekday() < 5:
            obs_dates.append(cursor)
            avail_dates.append(cursor + lag)
            values.append(base_value + step * idx)
            idx += 1
        cursor += timedelta(days=1)
    return pl.DataFrame(
        {
            "obs_date": obs_dates,
            "available_at_utc": avail_dates,
            "value": values,
        },
        schema={
            "obs_date": pl.Datetime("us"),
            "available_at_utc": pl.Datetime("us"),
            "value": pl.Float64,
        },
    )


class TestMacroManagerDB(unittest.TestCase):
    """Comprehensive tests for exogenous macro storage and causal features."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp_dir = Path(tempfile.mkdtemp(prefix="macro_mgr_test_"))
        cls.db_root = cls.tmp_dir / "db"
        cls.localdb_dir = cls.db_root / "HistoricalData" / "LocalDB"
        cls.macro_dir = cls.localdb_dir / "macro"
        cls.macro_dir.mkdir(parents=True, exist_ok=True)
        cls.runner = CliRunner()

        start_dt = datetime(2026, 1, 2)
        cls.synthetic_raw = {
            "US_3M": _make_daily_df(start_dt, 120, 4.10, 0.002, 22.0),
            "US_2Y": _make_daily_df(start_dt, 120, 4.40, 0.005, 22.0),
            "US_10Y": _make_daily_df(start_dt, 120, 4.60, 0.003, 22.0),
            "US_EFFR": _make_daily_df(start_dt, 120, 4.25, 0.001, 22.0),
            "US_10Y_REAL": _make_daily_df(start_dt, 120, 2.10, 0.004, 22.0),
            "VIX": _make_daily_df(start_dt, 120, 16.0, 0.08, 22.0),
            "US_BAA10Y": _make_daily_df(start_dt, 120, 1.50, 0.006, 22.0),
            "DE_2Y": _make_daily_df(start_dt, 120, 2.30, -0.002, 18.0),
            "DE_10Y": _make_daily_df(start_dt, 120, 2.60, -0.001, 18.0),
            "ECB_DFR": _make_daily_df(start_dt, 120, 2.50, -0.001, 14.0),
        }
        for sid, df in cls.synthetic_raw.items():
            df.write_parquet(cls.macro_dir / f"{sid}.parquet")
        cls.tuesday_dt = datetime(2026, 6, 9, 19, 0, 0)
        cls.monday_dt = datetime(2026, 6, 8, 0, 0, 0)
        cls.tuesday_obs_dt = datetime(2026, 6, 9, 0, 0, 0)

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.tmp_dir.exists():
            shutil.rmtree(cls.tmp_dir, ignore_errors=True)

    def test_exports_and_specs(self) -> None:
        """Verify canonical specs and 11D feature vector contract."""
        self.assertEqual(len(MACRO_FEATURE_NAMES), 11)
        self.assertIn("macro_vix_z60", MACRO_FEATURE_NAMES)
        self.assertIn("macro_baa10y_z60", MACRO_FEATURE_NAMES)
        self.assertIn("US_BAA10Y", MACRO_SERIES_SPECS)
        self.assertEqual(MACRO_SERIES_SPECS["US_BAA10Y"].remote_id, "BAA10Y")
        self.assertIsInstance(MACRO_SERIES_SPECS["US_2Y"], MacroSeriesSpec)

    def test_parse_fred_json(self) -> None:
        """Verify FRED JSON parser skips missing '.' tokens and sets lag."""
        payload = {
            "observations": [
                {"date": "2026-06-08", "value": "4.50"},
                {"date": "2026-06-09", "value": "."},
                {"date": "2026-06-10", "value": "4.62"},
            ]
        }
        df = parse_fred_json(payload, pub_lag_hours=22.0)
        self.assertEqual(df.height, 2)
        self.assertIsNone(df.schema["obs_date"].time_zone)
        self.assertIsNone(df.schema["available_at_utc"].time_zone)
        self.assertEqual(df["obs_date"][0], datetime(2026, 6, 8, 0, 0))
        self.assertEqual(df["available_at_utc"][0], datetime(2026, 6, 8, 22, 0))
        self.assertAlmostEqual(df["value"][1], 4.62, places=6)

    def test_parse_us_treasury_csv(self) -> None:
        """Verify U.S. Treasury nominal/real CSV parser extracts target column."""
        csv_text = (
            '\ufeffDate,"3 Mo","2 Yr","10 Yr"\n'
            '06/10/2026,4.35,4.71,4.90\n'
            '06/09/2026,4.33,4.67,4.84\n'
        )
        df = parse_us_treasury_csv(csv_text, "2 Yr", pub_lag_hours=22.0)
        self.assertEqual(df.height, 2)
        self.assertEqual(df["obs_date"][0], datetime(2026, 6, 9, 0, 0))
        self.assertAlmostEqual(df["value"][0], 4.67, places=6)
        self.assertAlmostEqual(df["value"][1], 4.71, places=6)

    def test_parse_nyfed_effr_json(self) -> None:
        """Verify NY Fed EFFR JSON parser extracts effectiveDate & percentRate."""
        payload = {
            "refRates": [
                {"effectiveDate": "2026-06-10", "percentRate": 4.14},
                {"effectiveDate": "2026-06-09", "percentRate": 4.15},
            ]
        }
        df = parse_nyfed_effr_json(payload, pub_lag_hours=22.0)
        self.assertEqual(df.height, 2)
        self.assertEqual(df["obs_date"][0], datetime(2026, 6, 9, 0, 0))
        self.assertAlmostEqual(df["value"][1], 4.14, places=6)

    def test_parse_bundesbank_csv_en_and_de(self) -> None:
        """Verify Bundesbank parser handles EN comma/dot and DE semicolon/comma."""
        en_text = (
            '"",BBSIS.D.I.ZST\n'
            'Decimals,2,\n'
            '2026-06-08,.,No value available\n'
            '2026-06-09,2.97,\n'
            '2026-06-10,3.03,\n'
        )
        df_en = parse_bundesbank_csv(en_text, pub_lag_hours=18.0)
        self.assertEqual(df_en.height, 2)
        self.assertAlmostEqual(df_en["value"][0], 2.97, places=6)
        self.assertEqual(df_en["available_at_utc"][0], datetime(2026, 6, 9, 18, 0))

        de_text = (
            '\ufeff"";BBSIS.D.I.ZST\n'
            'Kommentar;;\n'
            '2026-06-09;2,97;\n'
            '2026-06-10;3,03;\n'
        )
        df_de = parse_bundesbank_csv(de_text, pub_lag_hours=18.0)
        self.assertEqual(df_de.height, 2)
        self.assertAlmostEqual(df_de["value"][0], 2.97, places=6)
        self.assertAlmostEqual(df_de["value"][1], 3.03, places=6)

    def test_parse_ecb_sdmx_csv(self) -> None:
        """Verify ECB SDMX CSV parser extracts TIME_PERIOD and OBS_VALUE."""
        ecb_text = (
            "KEY,TIME_PERIOD,OBS_VALUE\n"
            "FM.D.U2.EUR.4F.KR.DFR.LEV,2026-06-09,2.5\n"
            "FM.D.U2.EUR.4F.KR.DFR.LEV,2026-06-10,2.5\n"
        )
        df = parse_ecb_sdmx_csv(ecb_text, pub_lag_hours=14.0)
        self.assertEqual(df.height, 2)
        self.assertEqual(df["available_at_utc"][0], datetime(2026, 6, 9, 14, 0))
        self.assertAlmostEqual(df["value"][0], 2.5, places=6)

    def test_cross_country_anti_lookahead(self) -> None:
        """At Tue 19:00 UTC, DE uses Tue 18:00 while US still uses Mon 22:00."""
        base_mgr = MacroManagerDB(data_path=self.db_root)
        raw_snap = base_mgr.get_raw_asof(self.tuesday_dt, ["DE_2Y", "US_2Y"])
        self.assertIsNotNone(raw_snap["DE_2Y"])
        self.assertIsNotNone(raw_snap["US_2Y"])
        self.assertEqual(raw_snap["DE_2Y"]["obs_date"][:10], "2026-06-09")
        self.assertEqual(raw_snap["US_2Y"]["obs_date"][:10], "2026-06-08")
        base_vec = base_mgr.get_macro_features_asof(self.tuesday_dt)

        # Copy DB and drastically mutate Tuesday's US_2Y close (published 22:00).
        mutated_root = self.tmp_dir / "mutated_db"
        mutated_macro = mutated_root / "HistoricalData" / "LocalDB" / "macro"
        shutil.copytree(self.macro_dir, mutated_macro, dirs_exist_ok=True)
        us_df = pl.read_parquet(mutated_macro / "US_2Y.parquet").with_columns(
            pl.when(pl.col("obs_date") == self.tuesday_obs_dt)
            .then(pl.lit(99.0))
            .otherwise(pl.col("value"))
            .alias("value")
        )
        us_df.write_parquet(mutated_macro / "US_2Y.parquet")

        mut_mgr = MacroManagerDB(data_path=mutated_root)
        mut_vec = mut_mgr.get_macro_features_asof(self.tuesday_dt)
        np.testing.assert_array_equal(base_vec, mut_vec)

        # After Tuesday 22:00 UTC, the mutated Tuesday US_2Y MUST be visible.
        post_pub_dt = datetime(2026, 6, 9, 22, 0, 0)
        base_post = base_mgr.get_macro_features_asof(post_pub_dt)
        mut_post = mut_mgr.get_macro_features_asof(post_pub_dt)
        self.assertFalse(np.array_equal(base_post, mut_post))

    def test_batch_vs_live_single_parity_and_tz_normalization(self) -> None:
        """Batch and single-timestamp queries match bit-for-bit across tz inputs."""
        mgr = MacroManagerDB(data_path=self.db_root)
        query_dts = [
            datetime(2026, 4, 15, 9, 0, 0),
            datetime(2026, 5, 1, 15, 30, 0),
            datetime(2026, 6, 9, 19, 0, 0),
            datetime(2026, 6, 9, 23, 0, 0),
        ]
        batch = mgr.get_macro_features_asof(query_dts)
        self.assertEqual(batch.shape, (len(query_dts), 11))
        self.assertEqual(batch.dtype, np.float32)
        self.assertTrue(np.all(np.isfinite(batch)))
        self.assertTrue(np.all((batch >= -1.0) & (batch <= 1.0)))

        for i, dt in enumerate(query_dts):
            single = mgr.get_macro_features_asof(dt)
            np.testing.assert_array_equal(batch[i], single)

        # Equivalent representations (aware UTC, +02:00, pd.Timestamp, epoch int).
        ref = datetime(2026, 6, 9, 19, 0, 0)
        ref_vec = mgr.get_macro_features_asof(ref)
        equiv_inputs = [
            "2026-06-09 19:00:00",
            "2026-06-09T21:00:00+02:00",
            datetime(2026, 6, 9, 19, 0, 0, tzinfo=timezone.utc),
            pd.Timestamp("2026-06-09 19:00:00", tz="UTC"),
            int(ref.replace(tzinfo=timezone.utc).timestamp()),
        ]
        for item in equiv_inputs:
            with self.subTest(item=item):
                np.testing.assert_array_equal(
                    ref_vec, mgr.get_macro_features_asof(item)
                )

    def test_localdb_connector_excludes_macro_dir(self) -> None:
        """LocalDBConnector ignores LocalDB/macro/ in listing and clear_database."""
        isolated_localdb = self.tmp_dir / "isolated_localdb"
        macro_sub = isolated_localdb / "macro"
        fx_sub = isolated_localdb / "forex" / "EURUSD"
        macro_sub.mkdir(parents=True, exist_ok=True)
        fx_sub.mkdir(parents=True, exist_ok=True)

        macro_file = macro_sub / "US_2Y.parquet"
        fx_file = fx_sub / "forex_EURUSD_1h_2026.parquet"
        self.synthetic_raw["US_2Y"].write_parquet(macro_file)
        self.synthetic_raw["US_2Y"].write_parquet(fx_file)

        conn = LocalDBConnector(data_path=isolated_localdb, data_type="parquet")
        files, names = conn._list_local_data()
        self.assertIn("forex_EURUSD_1h_2026.parquet", names)
        self.assertNotIn("US_2Y.parquet", names)
        self.assertTrue(all("macro" not in p.parts for p in files))

        conn.clear_database()
        self.assertFalse(fx_file.exists())
        self.assertTrue(macro_file.exists())

    def test_security_masking_permissions_and_allowlist(self) -> None:
        """Verify repr masks secrets, 0644 files fail, bad hosts/schemes fail."""
        fake_val = "unit_test_secret_token_xyz"
        mgr = MacroManagerDB(data_path=self.db_root, fred_api_key=fake_val)
        self.assertNotIn(fake_val, repr(mgr))
        self.assertNotIn(fake_val, str(mgr))

        insecure_file = self.tmp_dir / "insecure_secrets.json"
        insecure_file.write_text(json.dumps({"STLOUIS_FRED_KEY": fake_val}), "utf-8")
        os.chmod(insecure_file, 0o644)
        with self.assertRaises(PermissionError):
            MacroManagerDB(data_path=self.db_root, secrets_file=insecure_file)

        secure_file = self.tmp_dir / "secure_secrets.json"
        secure_file.write_text(json.dumps({"STLOUIS_FRED_KEY": fake_val}), "utf-8")
        os.chmod(secure_file, 0o600)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("STLOUIS_FRED_KEY", None)
            os.environ.pop("FRED_API_KEY", None)
            mgr_sec = MacroManagerDB(
                data_path=self.db_root, secrets_file=secure_file
            )
            self.assertEqual(mgr_sec.fred_api_key, fake_val)
            self.assertNotIn(fake_val, repr(mgr_sec))

        with self.assertRaises(ValueError):
            _validate_macro_url("http://api.stlouisfed.org/fred/series/observations")
        with self.assertRaises(ValueError):
            _validate_macro_url("https://example.invalid/data.csv")
        self.assertTrue(
            _validate_macro_url("https://api.stlouisfed.org/fred/series/observations")
        )

    def test_atomic_idempotent_resync_overwrites_revisions(self) -> None:
        """Re-sync merges cleanly, deduplicates obs_date, and keeps latest value."""
        sync_root = self.tmp_dir / "sync_db"
        mgr = MacroManagerDB(data_path=sync_root)
        first = _make_daily_df(datetime(2026, 6, 1), 5, 4.0, 0.1, 22.0)
        revised = first.with_columns(
            pl.when(pl.col("obs_date") == datetime(2026, 6, 5))
            .then(pl.lit(9.99))
            .otherwise(pl.col("value"))
            .alias("value")
        )
        with patch.object(
            MacroManagerDB, "_fetch_series", return_value=(first, "mock:US_2Y")
        ):
            info1 = mgr.sync_series("US_2Y", start_date="2026-06-01")
        with patch.object(
            MacroManagerDB, "_fetch_series", return_value=(revised, "mock:US_2Y")
        ):
            info2 = mgr.sync_series("US_2Y", start_date="2026-06-01")

        self.assertEqual(info1["row_count"], 5)
        self.assertEqual(info2["row_count"], 5)
        loaded = mgr.load_raw_series("US_2Y")
        self.assertEqual(loaded.height, 5)
        self.assertAlmostEqual(float(loaded["value"][-1]), 9.99, places=6)
        self.assertTrue(mgr.meta_path.exists())

    def test_cli_status_and_inspect(self) -> None:
        """Verify typer macro CLI status and inspect subcommands run cleanly."""
        res_status = self.runner.invoke(
            macro_cli_app, ["status", "--data-path", str(self.db_root)]
        )
        self.assertEqual(res_status.exit_code, 0, msg=res_status.output)
        self.assertIn("US_BAA10Y", res_status.output)

        res_inspect = self.runner.invoke(
            macro_cli_app,
            [
                "inspect",
                "--data-path",
                str(self.db_root),
                "--as-of",
                "2026-06-09 19:00:00",
            ],
        )
        self.assertEqual(res_inspect.exit_code, 0, msg=res_inspect.output)
        self.assertIn("macro_spread_2y_z60", res_inspect.output)
