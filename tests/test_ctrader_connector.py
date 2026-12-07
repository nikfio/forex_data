# -*- coding: utf-8 -*-
"""
Tests for CTraderConnector / cTraderDataConnector.
Verifies connection, auth handshake, symbol resolution, tick reconstruction,
trendbar decoding, schema adherence, and 50/50 volume split calculation.
"""

import os
import struct
import tempfile
import unittest
from datetime import (
    datetime,
    timedelta,
    timezone,
)
from pathlib import Path
from unittest.mock import MagicMock, patch

import polars as pl
from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import ProtoMessage
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAAccountAuthRes,
    ProtoOAApplicationAuthRes,
    ProtoOAErrorRes,
    ProtoOAGetTickDataReq,
    ProtoOAGetTickDataRes,
    ProtoOAGetTrendbarsRes,
    ProtoOASymbolsListRes,
)
from ctrader_open_api.messages.OpenApiModelMessages_pb2 import ProtoOATrendbarPeriod

from forex_data import (
    POLARS_DTYPE_DICT,
    CTraderConnector,
    cTraderDataConnector,
)


def make_mock_packet(msg) -> bytes:
    proto_msg = ProtoMessage()
    proto_msg.payloadType = msg.payloadType
    proto_msg.payload = msg.SerializeToString()

    serialized = proto_msg.SerializeToString()
    length_header = struct.pack(">I", len(serialized))
    return length_header + serialized


def parse_sent_tick_requests(raw_bytes: bytes):
    """Extract all ProtoOAGetTickDataReq messages from framed wire bytes."""
    tick_req_type = ProtoOAGetTickDataReq().payloadType
    reqs = []
    idx = 0
    total = len(raw_bytes)
    while idx + 4 <= total:
        length = struct.unpack(">I", raw_bytes[idx:idx + 4])[0]
        idx += 4
        payload = raw_bytes[idx:idx + length]
        idx += length
        proto_msg = ProtoMessage()
        proto_msg.ParseFromString(payload)
        if proto_msg.payloadType == tick_req_type:
            req = ProtoOAGetTickDataReq()
            req.ParseFromString(proto_msg.payload)
            reqs.append(req)
    return reqs


class MockSSLSocket:
    def __init__(self):
        self.sent_data = b""
        self.recv_queue = []

    def connect(self, address):
        pass

    def sendall(self, data):
        self.sent_data += data

    def recv(self, bufsize):
        if not self.recv_queue:
            return b""
        current_chunk = self.recv_queue[0]
        if len(current_chunk) <= bufsize:
            self.recv_queue.pop(0)
            return current_chunk
        else:
            ret = current_chunk[:bufsize]
            self.recv_queue[0] = current_chunk[bufsize:]
            return ret

    def close(self):
        pass


class TestCTraderConnector(unittest.TestCase):
    """
    Unit tests for CTraderConnector.
    """

    @classmethod
    def setUpClass(cls):
        pass

    @classmethod
    def tearDownClass(cls):
        pass

    @patch("forex_data.data_management.remoteconnector.ssl.create_default_context")
    @patch("forex_data.data_management.remoteconnector.socket.socket")
    def setUp(self, mock_socket, mock_create_default_context):
        mock_context = MagicMock()
        mock_create_default_context.return_value = mock_context
        self.mock_ssl_sock = MockSSLSocket()
        mock_context.wrap_socket.return_value = self.mock_ssl_sock

        app_res = ProtoOAApplicationAuthRes()
        acc_res = ProtoOAAccountAuthRes()
        acc_res.ctidTraderAccountId = 123456
        sym_res = ProtoOASymbolsListRes()
        sym_res.ctidTraderAccountId = 123456
        s1 = sym_res.symbol.add()
        s1.symbolId = 42
        s1.symbolName = "EURUSD"
        s2 = sym_res.symbol.add()
        s2.symbolId = 43
        s2.symbolName = "USDJPY"

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(app_res),
            make_mock_packet(acc_res),
            make_mock_packet(sym_res),
        ])

        self.connector = CTraderConnector(
            client_id="test-client-id",
            client_secret="test-client-secret",
            access_token="test-access-token",
            broker_account_id="123456",
            data_path=Path.home() / ".test_database",
            tick_request_min_interval_sec=0.0,
        )
        self.connector.connect()

    def tearDown(self):
        self.connector.close()
        self.connector.clear_temporary_folder()

    def test_alias(self):
        self.assertIs(cTraderDataConnector, CTraderConnector)

    def test_connect_and_symbols_mapping(self):
        self.assertEqual(self.connector._symbol_name_to_id.get("EURUSD"), 42)
        self.assertIn("EURUSD", self.connector.get_available_tickers())

    def test_lazy_connection(self):
        """Verify that CTraderConnector does not open a socket upon instantiation."""
        conn = CTraderConnector(
            client_id="test-client-id",
            client_secret="test-client-secret",
            access_token="test-access-token",
            broker_account_id="123456",
            data_path=Path.home() / ".test_database",
        )
        try:
            self.assertIsNone(conn._socket)
        finally:
            conn.close()
            conn.clear_temporary_folder()

    def test_trendbars_and_volume_split(self):
        """
        Verify that trendbars are correctly decoded and that ask_volume and
        bid_volume are each exactly 50% of the total tick volume.
        """
        tb_res = ProtoOAGetTrendbarsRes()
        tb_res.ctidTraderAccountId = 123456
        tb_res.period = ProtoOATrendbarPeriod.H1
        tb_res.timestamp = 1705276800000

        # Bar 1: volume=1000, low=108000, deltaOpen=50, deltaHigh=100, deltaClose=80
        b1 = tb_res.trendbar.add()
        b1.utcTimestampInMinutes = 28421280  # valid UTC timestamp in minutes
        b1.volume = 1000
        b1.low = 108000
        b1.deltaOpen = 50
        b1.deltaHigh = 100
        b1.deltaClose = 80

        # Bar 2: volume=2400, low=108050, deltaOpen=30, deltaHigh=70, deltaClose=40
        b2 = tb_res.trendbar.add()
        b2.utcTimestampInMinutes = 28421340
        b2.volume = 2400
        b2.low = 108050
        b2.deltaOpen = 30
        b2.deltaHigh = 70
        b2.deltaClose = 40

        self.mock_ssl_sock.recv_queue.append(make_mock_packet(tb_res))

        lf = self.connector.get_data(
            symbol="EURUSD",
            timeframe="1h",
            start_date="2024-01-15 00:00:00",
            end_date="2024-01-15 02:00:00",
        )
        self.assertIsInstance(lf, pl.LazyFrame)
        df = lf.collect()

        self.assertEqual(len(df), 2)

        # Check schema
        for col, dtype in POLARS_DTYPE_DICT.TIME_TF_DTYPE.items():
            self.assertIn(col, df.columns)
            self.assertEqual(df.schema[col], dtype)

        # Check prices for Bar 1 (scale 100,000 for EURUSD)
        self.assertAlmostEqual(df["low"][0], 1.08000, places=5)
        self.assertAlmostEqual(df["open"][0], 1.08050, places=5)
        self.assertAlmostEqual(df["high"][0], 1.08100, places=5)
        self.assertAlmostEqual(df["close"][0], 1.08080, places=5)
        # Default synthetic full spread is 0.3 pips (0.00003), split symmetrically
        self.assertAlmostEqual(
            float(df["ask"][0] - df["bid"][0]), 0.00003, places=5
        )
        self.assertAlmostEqual(
            float((df["ask"][0] + df["bid"][0]) / 2.0), 1.08080, places=5
        )
        # vwmp tracks bar close while vwmp_avg tracks OHLC4 mean (non-zero vwap_trend)
        self.assertAlmostEqual(df["vwmp"][0], 1.08080, places=5)
        self.assertAlmostEqual(
            df["vwmp_avg"][0],
            (1.08050 + 1.08100 + 1.08000 + 1.08080) / 4.0,
            places=5,
        )
        self.assertNotAlmostEqual(df["vwmp"][0], df["vwmp_avg"][0], places=5)

        # 50/50 Volume Split Verification:
        # Bar 1: total volume = 1000 -> ask_volume = 500, bid_volume = 500
        self.assertAlmostEqual(df["ask_volume"][0], 500.0)
        self.assertAlmostEqual(df["bid_volume"][0], 500.0)
        self.assertAlmostEqual(df["ask_volume"][0] + df["bid_volume"][0], 1000.0)

        # Bar 2: total volume = 2400 -> ask_volume = 1200, bid_volume = 1200
        self.assertAlmostEqual(df["ask_volume"][1], 1200.0)
        self.assertAlmostEqual(df["bid_volume"][1], 1200.0)
        self.assertAlmostEqual(df["ask_volume"][1] + df["bid_volume"][1], 2400.0)

    def test_trendbar_spread_uses_cached_live_ticks(self):
        """
        Verify _resolve_trendbar_spread uses the median spread from cached live
        ticks when available, and falls back to 0.3 pips (5-digit) / 0.003 (JPY).
        """
        self.assertAlmostEqual(
            self.connector._resolve_trendbar_spread("EURUSD", 5), 0.00003, places=6
        )
        self.assertAlmostEqual(
            self.connector._resolve_trendbar_spread("USDJPY", 3), 0.003, places=6
        )
        with self.connector._tick_cache_lock:
            self.connector._tick_cache["EURUSD"] = pl.DataFrame(
                {
                    "timestamp": [
                        datetime(2026, 12, 7, 1, 0, 0),
                        datetime(2026, 12, 7, 1, 0, 5),
                        datetime(2026, 12, 7, 1, 0, 10),
                    ],
                    "ask": [1.08256, 1.08259, 1.08262],
                    "bid": [1.08254, 1.08255, 1.08258],
                }
            )
        try:
            resolved = self.connector._resolve_trendbar_spread("EURUSD", 5)
            self.assertAlmostEqual(resolved, 0.00004, places=6)
        finally:
            with self.connector._tick_cache_lock:
                self.connector._tick_cache.pop("EURUSD", None)

    def test_trendbars_4h_reframing(self):
        """
        Verify that 4h timeframe queries request 1h bars and reframe them,
        preserving the 50/50 volume split aggregated over the 4-hour window.
        """
        tb_res = ProtoOAGetTrendbarsRes()
        tb_res.ctidTraderAccountId = 123456
        tb_res.period = ProtoOATrendbarPeriod.H1
        tb_res.timestamp = 1705276800000

        # Provide 4 consecutive 1-hour bars starting at 00:00 UTC
        # (1705276800 -> 28421280 minutes), each with 500 tick volume (ask=250, bid=250)
        base_min = 28421280
        for i in range(4):
            b = tb_res.trendbar.add()
            b.utcTimestampInMinutes = base_min + (i * 60)
            b.volume = 500
            b.low = 108000 + (i * 10)
            b.deltaOpen = 10
            b.deltaHigh = 20
            b.deltaClose = 15

        self.mock_ssl_sock.recv_queue.append(make_mock_packet(tb_res))

        lf = self.connector.get_data(
            symbol="EURUSD",
            timeframe="4h",
            start_date="2024-01-15 00:00:00",
            end_date="2024-01-15 04:00:00",
        )
        df = lf.collect()

        self.assertEqual(len(df), 1)
        # Total volume across 4 hours = 4 * 500 = 2000
        # Aggregated 50/50 volume split: ask_volume = 1000, bid_volume = 1000
        self.assertAlmostEqual(df["ask_volume"][0], 1000.0)
        self.assertAlmostEqual(df["bid_volume"][0], 1000.0)

    def test_get_tick_data(self):
        # True cTrader wire format: ticks[0] is absolute newest tick,
        # ticks[1:] have negative ms deltas and signed price deltas.
        bid_res = ProtoOAGetTickDataRes()
        bid_res.ctidTraderAccountId = 123456
        bid_res.hasMore = False
        t_b1 = bid_res.tickData.add()
        t_b1.timestamp = 1717000000000  # 2024-05-29 16:26:40.000 UTC
        t_b1.tick = 108120              # 1.08120
        t_b2 = bid_res.tickData.add()
        t_b2.timestamp = -5000          # 5s earlier: 16:26:35.000 UTC
        t_b2.tick = -10                 # 108120 - 10 = 108110 -> 1.08110

        ask_res = ProtoOAGetTickDataRes()
        ask_res.ctidTraderAccountId = 123456
        ask_res.hasMore = False
        t_a1 = ask_res.tickData.add()
        t_a1.timestamp = 1717000000000  # 2024-05-29 16:26:40.000 UTC
        t_a1.tick = 108140              # 1.08140
        t_a2 = ask_res.tickData.add()
        t_a2.timestamp = -5000          # 5s earlier: 16:26:35.000 UTC
        t_a2.tick = -10                 # 108140 - 10 = 108130 -> 1.08130

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(bid_res),
            make_mock_packet(ask_res),
        ])

        lazy_df = self.connector.get_data(
            symbol="EURUSD",
            timeframe="TICK",
            start_date="2024-05-29 00:00:00",
            end_date="2024-05-30 00:00:00",
        )
        self.assertIsInstance(lazy_df, pl.LazyFrame)
        df = lazy_df.collect()

        for col, dtype in POLARS_DTYPE_DICT.TIME_TICK_DTYPE.items():
            self.assertIn(col, df.columns)
            self.assertEqual(df.schema[col], dtype)

        self.assertEqual(df.height, 2)
        self.assertEqual(df["timestamp"][0], datetime(2024, 5, 29, 16, 26, 35))
        self.assertEqual(df["timestamp"][1], datetime(2024, 5, 29, 16, 26, 40))
        self.assertAlmostEqual(df["bid"][0], 1.08110, places=5)
        self.assertAlmostEqual(df["ask"][0], 1.08130, places=5)
        self.assertAlmostEqual(df["vwmp"][0], 1.08120, places=5)
        self.assertAlmostEqual(df["bid"][1], 1.08120, places=5)
        self.assertAlmostEqual(df["ask"][1], 1.08140, places=5)
        self.assertAlmostEqual(df["vwmp"][1], 1.08130, places=5)
        self.assertAlmostEqual(df["ask_volume"][0], 0.5, places=5)
        self.assertAlmostEqual(df["bid_volume"][0], 0.5, places=5)

    def test_get_tick_data_multipage_pagination_and_jpy_scaling(self):
        """
        Verify hasMore=True pagination walks backwards on negative deltas
        and JPY ticks divide by 100000.0 with 3-digit precision.
        """
        t_base = int(
            datetime(2024, 5, 29, 12, 10, 0, tzinfo=timezone.utc).timestamp() * 1000
        )

        # BID page 1 (newest) -> hasMore=True
        bid_p1 = ProtoOAGetTickDataRes()
        bid_p1.ctidTraderAccountId = 123456
        bid_p1.hasMore = True
        b1 = bid_p1.tickData.add()
        b1.timestamp = t_base
        b1.tick = 15234500  # 152.345
        b2 = bid_p1.tickData.add()
        b2.timestamp = -60_000
        b2.tick = -200  # 152.343

        # BID page 2 (older) -> hasMore=False
        bid_p2 = ProtoOAGetTickDataRes()
        bid_p2.ctidTraderAccountId = 123456
        bid_p2.hasMore = False
        b3 = bid_p2.tickData.add()
        b3.timestamp = t_base - 120_000
        b3.tick = 15234000  # 152.340

        # ASK single page
        ask_p1 = ProtoOAGetTickDataRes()
        ask_p1.ctidTraderAccountId = 123456
        ask_p1.hasMore = False
        a1 = ask_p1.tickData.add()
        a1.timestamp = t_base
        a1.tick = 15235500  # 152.355
        a2 = ask_p1.tickData.add()
        a2.timestamp = -120_000
        a2.tick = -500  # 152.350

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(bid_p1),
            make_mock_packet(bid_p2),
            make_mock_packet(ask_p1),
        ])

        df = self.connector.get_data(
            symbol="USDJPY",
            timeframe="TICK",
            start_date="2024-05-29 12:00:00",
            end_date="2024-05-29 12:15:00",
        ).collect()

        self.assertEqual(df.height, 3)
        self.assertEqual(df["timestamp"][0], datetime(2024, 5, 29, 12, 8, 0))
        self.assertEqual(df["timestamp"][1], datetime(2024, 5, 29, 12, 9, 0))
        self.assertEqual(df["timestamp"][2], datetime(2024, 5, 29, 12, 10, 0))
        self.assertAlmostEqual(df["bid"][0], 152.340, places=3)
        self.assertAlmostEqual(df["ask"][0], 152.350, places=3)
        self.assertAlmostEqual(df["bid"][1], 152.343, places=3)
        self.assertAlmostEqual(df["ask"][1], 152.350, places=3)
        self.assertAlmostEqual(df["bid"][2], 152.345, places=3)
        self.assertAlmostEqual(df["ask"][2], 152.355, places=3)
        self.assertEqual(self.mock_ssl_sock.recv_queue, [])

    def test_raw_tick_fetch_mode_reframes_mid_ohlc_and_real_quotes(self):
        """
        When ctrader_raw_tick_fetch_mode=True, non-tick timeframes fetch raw
        BID/ASK ticks and reframe into MID-OHLC bars with real ask/bid quotes
        and 50/50 tick-count volume (ask_volume + bid_volume == N_ticks).
        """
        self.connector.ctrader_raw_tick_fetch_mode = True
        self.assertTrue(self.connector.ctrader_raw_tick_fetch_mode)

        t_bar_start = int(
            datetime(2024, 5, 29, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000
        )

        # 3 ticks inside the 10:00-10:05 5m bar:
        # 10:00:10 -> bid=1.08000, ask=1.08020, mid=1.08010 (open & low)
        # 10:02:00 -> bid=1.08050, ask=1.08070, mid=1.08060 (high)
        # 10:04:50 -> bid=1.08020, ask=1.08030, mid=1.08025 (close, real spread 1.0 pip)
        bid_res = ProtoOAGetTickDataRes()
        bid_res.ctidTraderAccountId = 123456
        bid_res.hasMore = False
        b0 = bid_res.tickData.add()
        b0.timestamp = t_bar_start + 290_000  # 10:04:50
        b0.tick = 108020
        b1 = bid_res.tickData.add()
        b1.timestamp = -170_000               # 10:02:00
        b1.tick = 30                          # 108050
        b2 = bid_res.tickData.add()
        b2.timestamp = -110_000               # 10:00:10
        b2.tick = -50                         # 108000

        ask_res = ProtoOAGetTickDataRes()
        ask_res.ctidTraderAccountId = 123456
        ask_res.hasMore = False
        a0 = ask_res.tickData.add()
        a0.timestamp = t_bar_start + 290_000  # 10:04:50
        a0.tick = 108030
        a1 = ask_res.tickData.add()
        a1.timestamp = -170_000               # 10:02:00
        a1.tick = 40                          # 108070
        a2 = ask_res.tickData.add()
        a2.timestamp = -110_000               # 10:00:10
        a2.tick = -50                         # 108020

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(bid_res),
            make_mock_packet(ask_res),
        ])

        lf = self.connector.get_data(
            symbol="EURUSD",
            timeframe="5m",
            start_date="2024-05-29 10:00:00",
            end_date="2024-05-29 10:05:00",
        )
        self.assertIsInstance(lf, pl.LazyFrame)
        df = lf.collect()

        for col, dtype in POLARS_DTYPE_DICT.TIME_TF_DTYPE.items():
            self.assertIn(col, df.columns)
            self.assertEqual(df.schema[col], dtype)

        self.assertEqual(df.height, 1)
        self.assertEqual(df["timestamp"][0], datetime(2024, 5, 29, 10, 0, 0))
        self.assertAlmostEqual(df["open"][0], 1.08010, places=5)
        self.assertAlmostEqual(df["high"][0], 1.08060, places=5)
        self.assertAlmostEqual(df["low"][0], 1.08010, places=5)
        self.assertAlmostEqual(df["close"][0], 1.08025, places=5)
        self.assertAlmostEqual(df["ask"][0], 1.08030, places=5)
        self.assertAlmostEqual(df["bid"][0], 1.08020, places=5)
        self.assertAlmostEqual(df["vwmp"][0], 1.08025, places=5)
        self.assertAlmostEqual(
            df["vwmp_avg"][0],
            (1.08010 + 1.08060 + 1.08025) / 3.0,
            places=5,
        )
        # 3 ticks in the 5m bar -> 0.5/0.5 per tick sums to 1.5 / 1.5 (total = 3.0)
        self.assertAlmostEqual(df["ask_volume"][0], 1.5, places=5)
        self.assertAlmostEqual(df["bid_volume"][0], 1.5, places=5)

    def test_raw_tick_fetch_mode_yaml_config_loading(self):
        """
        Verify CTRADER_RAW_TICK_FETCH_MODE loads cleanly from YAML config
        and defaults to False when omitted.
        """
        self.assertFalse(self.connector.ctrader_raw_tick_fetch_mode)

        with tempfile.TemporaryDirectory() as tmpdir:
            yaml_true = Path(tmpdir) / "raw_true.yaml"
            yaml_true.write_text(
                "CTRADER_RAW_TICK_FETCH_MODE: true\n",
                encoding="utf-8",
            )
            conn_true = CTraderConnector(
                config=str(yaml_true),
                client_id="test-client-id",
                client_secret="test-client-secret",
                access_token="test-access-token",
                broker_account_id="123456",
                data_path=Path(tmpdir),
            )
            self.assertTrue(conn_true.ctrader_raw_tick_fetch_mode)

            yaml_false = Path(tmpdir) / "raw_false.yaml"
            yaml_false.write_text(
                "CTRADER_RAW_TICK_FETCH_MODE: false\n",
                encoding="utf-8",
            )
            conn_false = CTraderConnector(
                config=str(yaml_false),
                client_id="test-client-id",
                client_secret="test-client-secret",
                access_token="test-access-token",
                broker_account_id="123456",
                data_path=Path(tmpdir),
            )
            self.assertFalse(conn_false.ctrader_raw_tick_fetch_mode)

    def test_tick_cache_incremental_tail_fetch(self):
        """
        Verify rolling tick cache serves overlapping windows without refetching
        history and only queries the incremental tail on subsequent polls.
        """
        self.connector.ctrader_raw_tick_fetch_mode = True
        self.connector.clear_tick_cache()

        t_1000 = int(
            datetime(2024, 5, 29, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000
        )
        t_1005 = int(
            datetime(2024, 5, 29, 10, 5, 0, tzinfo=timezone.utc).timestamp() * 1000
        )

        # Call 1: [10:00, 10:05] -> 1 bar at 10:00
        bid_1 = ProtoOAGetTickDataRes()
        bid_1.ctidTraderAccountId = 123456
        bid_1.hasMore = False
        b = bid_1.tickData.add()
        b.timestamp = t_1000 + 30_000
        b.tick = 108000

        ask_1 = ProtoOAGetTickDataRes()
        ask_1.ctidTraderAccountId = 123456
        ask_1.hasMore = False
        a = ask_1.tickData.add()
        a.timestamp = t_1000 + 30_000
        a.tick = 108020

        # Call 2: [10:00, 10:10] -> should only request tail [10:04:59, 10:10:00]
        bid_2 = ProtoOAGetTickDataRes()
        bid_2.ctidTraderAccountId = 123456
        bid_2.hasMore = False
        b2 = bid_2.tickData.add()
        b2.timestamp = t_1005 + 30_000
        b2.tick = 108100

        ask_2 = ProtoOAGetTickDataRes()
        ask_2.ctidTraderAccountId = 123456
        ask_2.hasMore = False
        a2 = ask_2.tickData.add()
        a2.timestamp = t_1005 + 30_000
        a2.tick = 108120

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(bid_1),
            make_mock_packet(ask_1),
            make_mock_packet(bid_2),
            make_mock_packet(ask_2),
        ])

        self.mock_ssl_sock.sent_data = b""
        df1 = self.connector.get_data(
            symbol="EURUSD",
            timeframe="5m",
            start_date="2024-05-29 10:00:00",
            end_date="2024-05-29 10:05:00",
        ).collect()
        self.assertEqual(df1.height, 1)

        # Call 1b: exact cache hit should send 0 additional requests
        self.mock_ssl_sock.sent_data = b""
        df1_cached = self.connector.get_data(
            symbol="EURUSD",
            timeframe="5m",
            start_date="2024-05-29 10:00:00",
            end_date="2024-05-29 10:05:00",
        ).collect()
        self.assertEqual(df1_cached.height, 1)
        self.assertEqual(parse_sent_tick_requests(self.mock_ssl_sock.sent_data), [])

        # Call 2: extended tail should only request from 10:04:59 (1s overlap)
        self.mock_ssl_sock.sent_data = b""
        df2 = self.connector.get_data(
            symbol="EURUSD",
            timeframe="5m",
            start_date="2024-05-29 10:00:00",
            end_date="2024-05-29 10:10:00",
        ).collect()
        self.assertEqual(df2.height, 2)
        self.assertEqual(df2["timestamp"][0], datetime(2024, 5, 29, 10, 0, 0))
        self.assertEqual(df2["timestamp"][1], datetime(2024, 5, 29, 10, 5, 0))

        tail_reqs = parse_sent_tick_requests(self.mock_ssl_sock.sent_data)
        self.assertEqual(len(tail_reqs), 2)
        expected_tail_from = t_1005 - 1000  # 10:04:59
        for req in tail_reqs:
            self.assertEqual(req.fromTimestamp, expected_tail_from)

    @patch("forex_data.data_management.remoteconnector.time.sleep")
    def test_historical_rate_limit_pacing_and_backoff(self, mock_sleep):
        """
        Verify historical tick requests pace calls and retry with backoff
        without dropping the socket on REQUEST_FREQUENCY_EXCEEDED.
        """
        self.connector.tick_request_min_interval_sec = 0.22
        self.connector.tick_cache_max_hours = 0

        err_res = ProtoOAErrorRes()
        err_res.errorCode = "REQUEST_FREQUENCY_EXCEEDED"
        err_res.description = "Historical rate limit exceeded"

        t_ts = int(
            datetime(2024, 5, 29, 11, 0, 0, tzinfo=timezone.utc).timestamp() * 1000
        )
        bid_res = ProtoOAGetTickDataRes()
        bid_res.ctidTraderAccountId = 123456
        bid_res.hasMore = False
        b = bid_res.tickData.add()
        b.timestamp = t_ts
        b.tick = 108200

        ask_res = ProtoOAGetTickDataRes()
        ask_res.ctidTraderAccountId = 123456
        ask_res.hasMore = False
        a = ask_res.tickData.add()
        a.timestamp = t_ts
        a.tick = 108220

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(err_res),
            make_mock_packet(bid_res),
            make_mock_packet(ask_res),
        ])

        orig_sock = self.connector._socket
        df = self.connector.get_data(
            symbol="EURUSD",
            timeframe="TICK",
            start_date="2024-05-29 10:55:00",
            end_date="2024-05-29 11:05:00",
        ).collect()

        self.assertEqual(df.height, 1)
        self.assertIs(self.connector._socket, orig_sock)
        sleep_args = [call.args[0] for call in mock_sleep.call_args_list]
        self.assertIn(1.0, sleep_args)

    def test_download_day_raw_respects_raw_tick_fetch_mode(self):
        """
        Verify download_day_raw keeps 1m trendbar synthesis when disabled
        and routes to real _get_tick_data when ctrader_raw_tick_fetch_mode=True.
        """
        # 1. Disabled (default): trendbar synthesis path
        self.connector.ctrader_raw_tick_fetch_mode = False
        tb_res = ProtoOAGetTrendbarsRes()
        tb_res.ctidTraderAccountId = 123456
        tb_res.period = ProtoOATrendbarPeriod.M1
        tb_res.timestamp = int(
            datetime(2024, 5, 29, 10, 0, tzinfo=timezone.utc).timestamp() * 1000
        )
        b = tb_res.trendbar.add()
        b.utcTimestampInMinutes = int(
            datetime(2024, 5, 29, 10, 0, tzinfo=timezone.utc).timestamp() // 60
        )
        b.volume = 16
        b.low = 108000
        b.deltaOpen = 10
        b.deltaHigh = 30
        b.deltaClose = 20
        self.mock_ssl_sock.recv_queue.append(make_mock_packet(tb_res))

        synth_df = self.connector.download_day_raw(
            "EURUSD", "2024-05-29", engine="polars"
        )
        self.assertEqual(synth_df.height, 4)
        self.assertGreater(synth_df["ask_volume"][0], 0.0)

        # 2. Enabled: real tick path
        self.connector.ctrader_raw_tick_fetch_mode = True
        self.connector.clear_tick_cache()
        t_ts = int(
            datetime(2024, 5, 29, 10, 0, 5, tzinfo=timezone.utc).timestamp() * 1000
        )
        bid_res = ProtoOAGetTickDataRes()
        bid_res.ctidTraderAccountId = 123456
        bid_res.hasMore = False
        tb = bid_res.tickData.add()
        tb.timestamp = t_ts
        tb.tick = 108010

        ask_res = ProtoOAGetTickDataRes()
        ask_res.ctidTraderAccountId = 123456
        ask_res.hasMore = False
        ta = ask_res.tickData.add()
        ta.timestamp = t_ts
        ta.tick = 108030

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(bid_res),
            make_mock_packet(ask_res),
        ])

        real_df = self.connector.download_day_raw(
            "EURUSD", "2024-05-29", engine="polars"
        )
        self.assertEqual(real_df.height, 1)
        self.assertAlmostEqual(real_df["bid"][0], 1.08010, places=5)
        self.assertAlmostEqual(real_df["ask"][0], 1.08030, places=5)
        self.assertAlmostEqual(real_df["vwmp"][0], 1.08020, places=5)
        self.assertAlmostEqual(real_df["ask_volume"][0], 0.5, places=5)
        self.assertAlmostEqual(real_df["bid_volume"][0], 0.5, places=5)

    def test_trendbars_paginated_chunks(self):
        """
        Verify large trendbar windows paginate using chunk_size and deduplicate
        overlapping boundary bars cleanly without holes.
        """
        self.connector.chunk_size = 3
        base_min = 28421280  # 2024-01-15 00:00 UTC

        res_chunk_1 = ProtoOAGetTrendbarsRes()
        res_chunk_1.ctidTraderAccountId = 123456
        res_chunk_1.period = ProtoOATrendbarPeriod.H1
        res_chunk_1.timestamp = 1705276800000
        for offset in range(3):
            b = res_chunk_1.trendbar.add()
            b.utcTimestampInMinutes = base_min + offset * 60
            b.volume = 1000
            b.low = 108000
            b.deltaOpen = 10
            b.deltaHigh = 20
            b.deltaClose = 15

        # Chunk 2 overlaps on offset=2 and continues through offset=4
        res_chunk_2 = ProtoOAGetTrendbarsRes()
        res_chunk_2.ctidTraderAccountId = 123456
        res_chunk_2.period = ProtoOATrendbarPeriod.H1
        res_chunk_2.timestamp = 1705294800000
        for offset in (2, 3, 4):
            b = res_chunk_2.trendbar.add()
            b.utcTimestampInMinutes = base_min + offset * 60
            b.volume = 1000
            b.low = 108000
            b.deltaOpen = 10
            b.deltaHigh = 20
            b.deltaClose = 15

        self.mock_ssl_sock.recv_queue.extend([
            make_mock_packet(res_chunk_1),
            make_mock_packet(res_chunk_2),
        ])

        lf = self.connector.get_data(
            symbol="EURUSD",
            timeframe="1h",
            start_date="2024-01-15 00:00:00",
            end_date="2024-01-15 05:00:00",
        )
        df = lf.collect()
        self.assertEqual(df.height, 5)
        self.assertEqual(df["timestamp"].n_unique(), 5)
        self.assertEqual(df["timestamp"][0], datetime(2024, 1, 15, 0, 0, 0))
        self.assertEqual(df["timestamp"][-1], datetime(2024, 1, 15, 4, 0, 0))
        self.assertEqual(self.mock_ssl_sock.recv_queue, [])


class TestCTraderLiveConnector(unittest.TestCase):
    """
    Live real data fetch tests for CTraderConnector.
    Verifies actual connection, authentication handshake, and trendbar data
    retrieval from demo.ctraderapi.com.
    """

    @classmethod
    def setUpClass(cls):
        pass

    @classmethod
    def tearDownClass(cls):
        pass

    @unittest.skipUnless(
        os.environ.get("RUN_REALTIME_CONNECTOR_TEST") == "1",
        "Skipped by default to prevent using API keys in pipeline. "
        "Run with RUN_REALTIME_CONNECTOR_TEST=1"
    )
    def setUp(self):
        required_vars = [
            "CTRADER_CLIENT_ID",
            "CTRADER_CLIENT_SECRET",
            "CTRADER_ACCESS_TOKEN",
            "CTRADER_ACCOUNT_ID"
        ]
        missing_vars = [v for v in required_vars if not os.environ.get(v)]
        if missing_vars:
            raise AssertionError(
                f"Missing required cTrader environment variables: {missing_vars}.\n"
                "Realtime cTrader tests require active API credentials to test live "
                "data fetch.\n"
                "Remediation:\n"
                "1. Register at Spotware Open API: https://openapi.ctrader.com/.\n"
                "2. Create an Open API Application to obtain Client ID and "
                "Client Secret.\n"
                "3. Generate an Access Token and obtain your cTrader Account ID.\n"
                "4. Export the variables in your system:\n"
                "   - Linux / macOS:\n"
                "       export CTRADER_CLIENT_ID=\"<client_id>\"\n"
                "       export CTRADER_CLIENT_SECRET=\"<client_secret>\"\n"
                "       export CTRADER_ACCESS_TOKEN=\"<access_token>\"\n"
                "       export CTRADER_ACCOUNT_ID=\"<account_id>\"\n"
                "   - Windows (Command Prompt):\n"
                "       set CTRADER_CLIENT_ID=<client_id>\n"
                "       set CTRADER_CLIENT_SECRET=<client_secret>\n"
                "       set CTRADER_ACCESS_TOKEN=<access_token>\n"
                "       set CTRADER_ACCOUNT_ID=<account_id>\n"
                "   - Windows (PowerShell):\n"
                "       $env:CTRADER_CLIENT_ID=\"<client_id>\"\n"
                "       $env:CTRADER_CLIENT_SECRET=\"<client_secret>\"\n"
                "       $env:CTRADER_ACCESS_TOKEN=\"<access_token>\"\n"
                "       $env:CTRADER_ACCOUNT_ID=\"<account_id>\""
            )

    def test_live_data_fetch(self):
        """Tests live trendbar fetching from cTrader OpenAPI."""
        conn = CTraderConnector(
            client_id=os.environ["CTRADER_CLIENT_ID"],
            client_secret=os.environ["CTRADER_CLIENT_SECRET"],
            access_token=os.environ["CTRADER_ACCESS_TOKEN"],
            broker_account_id=os.environ["CTRADER_ACCOUNT_ID"],
        )
        try:
            conn.connect()
            end_dt = datetime.now(timezone.utc)
            start_dt = end_dt - timedelta(days=3)
            start_str = start_dt.strftime("%Y-%m-%d %H:%M:%S")
            end_str = end_dt.strftime("%Y-%m-%d %H:%M:%S")
            lf = conn.get_data("EURUSD", "1h", start_str, end_str)
            df = lf.collect()
            self.assertGreater(
                df.height,
                0,
                "cTrader returned no trendbar data for EURUSD. Verify that the "
                "market is open or the requested date range contains historical bars."
            )
            for col in [
                "timestamp", "open", "high", "low", "close",
                "ask_volume", "bid_volume"
            ]:
                self.assertIn(col, df.columns)
        except ConnectionError as e:
            raise AssertionError(
                f"Failed to connect or authenticate with cTrader: {e}.\n"
                "Your cTrader tokens may be expired or invalid. Please refresh your "
                "Access Token at https://openapi.ctrader.com/ or check your "
                "Account ID."
            ) from e
        finally:
            conn.close()

    @unittest.skipUnless(
        os.environ.get("RUN_REALTIME_CONNECTOR_TEST") == "1",
        "Skipped by default to prevent using API keys in pipeline. "
        "Run with RUN_REALTIME_CONNECTOR_TEST=1"
    )
    def test_live_raw_tick_fetch_mode(self):
        """Tests live raw tick fetching and MID-OHLC reframing for EURUSD and USDJPY."""
        conn = CTraderConnector(
            client_id=os.environ["CTRADER_CLIENT_ID"],
            client_secret=os.environ["CTRADER_CLIENT_SECRET"],
            access_token=os.environ["CTRADER_ACCESS_TOKEN"],
            broker_account_id=os.environ["CTRADER_ACCOUNT_ID"],
            ctrader_raw_tick_fetch_mode=True,
        )
        try:
            conn.connect()
            end_dt = datetime.now(timezone.utc)
            start_dt = end_dt - timedelta(days=3)
            # Use a 1-hour slice inside the last active weekday session
            probe_end = end_dt
            while probe_end.weekday() >= 5:
                probe_end -= timedelta(days=1)
            probe_end = probe_end.replace(hour=14, minute=0, second=0, microsecond=0)
            if probe_end > end_dt:
                probe_end = end_dt
            probe_start = max(start_dt, probe_end - timedelta(hours=1))
            start_str = probe_start.strftime("%Y-%m-%d %H:%M:%S")
            end_str = probe_end.strftime("%Y-%m-%d %H:%M:%S")

            for sym, min_price, max_price in [
                ("EURUSD", 0.5, 2.0),
                ("USDJPY", 50.0, 300.0),
            ]:
                df = conn.get_data(sym, "5m", start_str, end_str).collect()
                self.assertGreater(df.height, 0, f"No raw-tick bars returned for {sym}")
                self.assertTrue((df["ask"] >= df["bid"]).all())
                self.assertTrue((df["open"] >= min_price).all())
                self.assertTrue((df["open"] <= max_price).all())
                self.assertTrue((df["ask_volume"] > 0.0).all())
                self.assertTrue((df["bid_volume"] == df["ask_volume"]).all())
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
