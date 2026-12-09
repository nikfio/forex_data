# -*- coding: utf-8 -*-
"""LocalDB gap auditor, verifier, and hybrid repair utilities."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import inspect
import json
from pathlib import Path
import os
import re
import stat
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
from zoneinfo import ZoneInfo

from attrs import fields_dict
from filelock import FileLock
from loguru import logger
import polars as pl

from .common import (
    COLUMN_NAME,
    US_holiday_dates,
    business_days_data,
    check_timeframe_str,
    collect_lazyframe,
    reframe_data,
)
from .database import read_parquet, write_parquet
from .remoteconnector import CTraderConnector, DukascopyConnector

_YEAR_SUFFIX_RE = re.compile(r"_(\d{4})\.parquet$", re.IGNORECASE)
_NY_TZ = ZoneInfo("America/New_York")
_UTC_TZ = timezone.utc
_HOLIDAYS_SET = frozenset(US_holiday_dates)


@dataclass
class GapWindow:
    """Represents a single detected or repaired data anomaly in LocalDB."""

    ticker: str
    year: int
    kind: str
    start: str
    end: str
    wall_minutes: float = 0.0
    open_business_minutes: int = 0
    corrupt_rows: int = 0
    timeframe: str = "tick"
    status: str = "detected"
    source: str = ""
    ticks_spliced: int = 0
    detail: str = ""


@dataclass
class GapAuditSummary:
    """Aggregated result of scanning and optionally repairing LocalDB gaps."""

    db_root: str
    dry_run: bool
    started_at_utc: str
    finished_at_utc: str = ""
    tickers_scanned: int = 0
    files_scanned: int = 0
    corrupt_windows: int = 0
    missing_windows: int = 0
    timeframe_issues: int = 0
    gaps_patched: int = 0
    gaps_unfillable: int = 0
    gaps_skipped_known: int = 0
    gaps_errored: int = 0
    files_modified: int = 0
    timeframes_reframed: int = 0
    windows: List[Dict[str, Any]] = field(default_factory=list)


def _timeframe_duration(tf: str) -> timedelta:
    """Convert timeframe string to approximate timedelta using Polars offset_by."""
    norm = check_timeframe_str(tf.lower(), engine="polars")
    ref = datetime(2020, 1, 1)
    nxt = pl.select(t=pl.lit(ref).dt.offset_by(str(norm)))["t"][0]
    return nxt - ref


def is_expected_fx_open_minute(ts_naive: datetime) -> bool:
    """Return True if naive UTC minute falls within active forex business hours."""
    if ts_naive.weekday() >= 5:
        return False
    if ts_naive.date() in _HOLIDAYS_SET:
        return False
    # Exclude Christmas Eve / New Year's Eve late global wind-down (>= 20:00 UTC)
    if (
        (ts_naive.month == 12 and ts_naive.day in (24, 31) and ts_naive.hour >= 20)
        or (ts_naive.month == 1 and ts_naive.day == 2 and ts_naive.hour < 1)
    ):
        return False
    # Exclude Friday after 17:00 America/New_York market close
    ny_dt = ts_naive.replace(tzinfo=_UTC_TZ).astimezone(_NY_TZ)
    if ny_dt.weekday() == 4 and ny_dt.hour >= 17:
        return False
    return True


def count_expected_fx_open_minutes(
    start_naive: datetime,
    end_naive: datetime,
    stop_after: Optional[int] = None,
) -> int:
    """Count open FX business-hour minutes strictly inside (start_naive, end_naive)."""
    if end_naive <= start_naive:
        return 0
    cur = start_naive.replace(second=0, microsecond=0) + timedelta(minutes=1)
    limit = end_naive.replace(second=0, microsecond=0)
    open_mins = 0
    while cur < limit:
        d = cur.date()
        if cur.weekday() >= 5 or d in _HOLIDAYS_SET:
            # Skip non-business day completely in O(1) per day
            next_day = datetime(d.year, d.month, d.day) + timedelta(days=1)
            cur = next_day
            continue
        if is_expected_fx_open_minute(cur):
            open_mins += 1
            if stop_after is not None and open_mins >= stop_after:
                return open_mins
        cur += timedelta(minutes=1)
    return open_mins


def discover_localdb_targets(
    db_root: Path,
    tickers: Optional[Sequence[str]] = None,
    years: Optional[Sequence[int]] = None,
) -> Dict[str, Dict[int, Path]]:
    """
    Dynamically discover all ticker -> {year: tick_parquet_path} in LocalDB.
    """
    forex_dir = db_root / "forex"
    if not forex_dir.exists() or not forex_dir.is_dir():
        return {}

    wanted_tickers = (
        {t.strip().upper() for t in tickers if str(t).strip()}
        if tickers
        else None
    )
    wanted_years = {int(y) for y in years} if years else None

    targets: Dict[str, Dict[int, Path]] = {}
    for ticker_dir in sorted(forex_dir.iterdir(), key=lambda p: p.name.upper()):
        if not ticker_dir.is_dir():
            continue
        sym = ticker_dir.name.upper()
        if wanted_tickers is not None and sym not in wanted_tickers:
            continue
        tick_dir = ticker_dir / "tick"
        if not tick_dir.exists() or not tick_dir.is_dir():
            continue
        year_map: Dict[int, Path] = {}
        for pq in sorted(tick_dir.glob("*.parquet")):
            m = _YEAR_SUFFIX_RE.search(pq.name)
            if not m:
                continue
            yr = int(m.group(1))
            if wanted_years is not None and yr not in wanted_years:
                continue
            year_map[yr] = pq
        if year_map:
            targets[sym] = year_map
    return targets


def _resolve_ticker_dir(db_root: Path, ticker_upper: str) -> Path:
    """Resolve ticker directory preferring existing lowercase path on disk."""
    lower_dir = db_root / "forex" / ticker_upper.lower()
    if lower_dir.exists():
        return lower_dir
    upper_dir = db_root / "forex" / ticker_upper
    if upper_dir.exists():
        return upper_dir
    return lower_dir


def _discover_ticker_year_timeframes(
    db_connector: Any,
    ticker_upper: str,
    year: int,
    configured_tfs: Optional[Sequence[str]] = None,
) -> List[str]:
    """
    Discover non-tick timeframes applicable to a specific (ticker, year).

    Includes any non-tick timeframe folder whose parquet file exists for that year
    plus explicitly configured timeframes on the manager.
    """
    tfs = {tf.lower() for tf in (configured_tfs or []) if tf}
    ticker_dir = _resolve_ticker_dir(db_connector.data_path, ticker_upper)
    if ticker_dir.exists() and ticker_dir.is_dir():
        for child in ticker_dir.iterdir():
            if not child.is_dir() or child.name.lower() == "tick":
                continue
            tf_norm = child.name.lower()
            tf_filename = db_connector._get_filename(
                "forex", ticker_upper, tf_norm, year
            )
            if (child / tf_filename).is_file():
                tfs.add(tf_norm)
    tfs.discard("tick")
    return sorted(tfs)


def _merge_windows(
    windows: List[Tuple[datetime, datetime, str, int, int, float]],
    merge_gap: timedelta = timedelta(minutes=10),
) -> List[Tuple[datetime, datetime, str, int, int, float]]:
    """Merge overlapping or adjacent patch windows within a ticker/year."""
    if not windows:
        return []
    ordered = sorted(windows, key=lambda w: w[0])
    merged: List[List[Any]] = [list(ordered[0])]
    for start, end, kind, open_m, corrupt_n, wall_m in ordered[1:]:
        cur = merged[-1]
        if start <= cur[1] + merge_gap:
            if end > cur[1]:
                cur[1] = end
            if cur[2] != kind:
                cur[2] = "corrupt_and_missing"
            cur[3] += open_m
            cur[4] += corrupt_n
            cur[5] = max(
                float(cur[5]),
                (cur[1] - cur[0]).total_seconds() / 60.0,
            )
        else:
            merged.append([start, end, kind, open_m, corrupt_n, wall_m])
    return [(w[0], w[1], w[2], w[3], w[4], w[5]) for w in merged]


def scan_raw_tick_file(
    tick_filepath: Path,
    ticker: str,
    year: int,
    engine: str = "polars",
    polars_gpu_engine: bool = False,
    min_gap_minutes: int = 50,
    cutoff_start: Optional[datetime] = None,
    now_utc: Optional[datetime] = None,
) -> Tuple[
    List[Tuple[datetime, datetime, str, int, int, float]],
    Optional[Tuple[datetime, datetime, int]],
]:
    """
    Scan a single yearly raw tick parquet for corrupt rows and missing open hours.

    Returns
    -------
    (raw_anomalies, tick_bounds)
        tick_bounds is (first_ts, last_ts, row_count) or None when file is empty.
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    head_guard = now_utc - timedelta(minutes=15)

    file_lock_path = str(tick_filepath) + ".lock"
    with FileLock(file_lock_path):
        lf = read_parquet(engine, tick_filepath)
        df = collect_lazyframe(lf, polars_gpu_engine) if hasattr(lf, "collect") else lf

    if df.is_empty():
        return [], None

    if COLUMN_NAME.TIMESTAMP not in df.columns:
        return [], None

    df = df.sort(COLUMN_NAME.TIMESTAMP)
    first_ts = df[COLUMN_NAME.TIMESTAMP][0]
    last_ts = df[COLUMN_NAME.TIMESTAMP][-1]
    row_count = int(df.height)

    raw_anomalies: List[Tuple[datetime, datetime, str, int, int, float]] = []

    # 1. Corrupt value rows across numerical columns
    feature_cols = [c for c in df.columns if c != COLUMN_NAME.TIMESTAMP]
    if feature_cols:
        predicates = [
            pl.col(col_name).is_null()
            | pl.col(col_name).is_nan()
            | (pl.col(col_name) <= 0.0)
            for col_name in feature_cols
        ]

        corrupt_ts = (
            df.filter(pl.any_horizontal(predicates))
            .select(COLUMN_NAME.TIMESTAMP)
            .to_series()
            .to_list()
        )
        if corrupt_ts:
            # Group contiguous corrupt timestamps within 2 minutes
            grp_start = corrupt_ts[0]
            grp_end = corrupt_ts[0]
            grp_count = 1
            for ts_val in corrupt_ts[1:]:
                if (ts_val - grp_end) <= timedelta(minutes=2):
                    grp_end = ts_val
                    grp_count += 1
                else:
                    p_start = grp_start.replace(second=0, microsecond=0)
                    p_end = grp_end.replace(second=59, microsecond=999999)
                    if cutoff_start is None or p_end >= cutoff_start:
                        raw_anomalies.append((
                            p_start,
                            p_end,
                            "corrupt_rows",
                            0,
                            grp_count,
                            max((p_end - p_start).total_seconds() / 60.0, 1.0),
                        ))
                    grp_start = ts_val
                    grp_end = ts_val
                    grp_count = 1
            p_start = grp_start.replace(second=0, microsecond=0)
            p_end = grp_end.replace(second=59, microsecond=999999)
            if cutoff_start is None or p_end >= cutoff_start:
                raw_anomalies.append((
                    p_start,
                    p_end,
                    "corrupt_rows",
                    0,
                    grp_count,
                    max((p_end - p_start).total_seconds() / 60.0, 1.0),
                ))

    # 2. Missing business-hour timestamp gaps
    min_gap_seconds = max(int(min_gap_minutes), 1) * 60
    gaps_df = df.select(
        prev=pl.col(COLUMN_NAME.TIMESTAMP),
        nxt=pl.col(COLUMN_NAME.TIMESTAMP).shift(-1),
        gap_s=(
            pl.col(COLUMN_NAME.TIMESTAMP).shift(-1) - pl.col(COLUMN_NAME.TIMESTAMP)
        ).dt.total_seconds(),
    ).filter(
        pl.col("nxt").is_not_null() & (pl.col("gap_s") >= float(min_gap_seconds))
    )

    for row in gaps_df.iter_rows(named=True):
        prev_ts: datetime = row["prev"]
        next_ts: datetime = row["nxt"]
        if next_ts > head_guard:
            continue
        if cutoff_start is not None and next_ts < cutoff_start:
            continue
        open_mins = count_expected_fx_open_minutes(prev_ts, next_ts)
        if open_mins < min_gap_minutes:
            continue
        # Splice strictly inside (prev_ts, next_ts) at ms precision so valid ticks stay
        p_start = prev_ts + timedelta(milliseconds=1)
        p_end = next_ts - timedelta(milliseconds=1)
        if p_end <= p_start:
            continue
        wall_mins = round(float(row["gap_s"]) / 60.0, 1)
        raw_anomalies.append((
            p_start,
            p_end,
            "missing_time",
            open_mins,
            0,
            wall_mins,
        ))

    return _merge_windows(raw_anomalies), (first_ts, last_ts, row_count)


def _check_timeframe_issues(
    db_connector: Any,
    ticker_upper: str,
    year: int,
    tick_bounds: Tuple[datetime, datetime, int],
    timeframes: Sequence[str],
    engine: str = "polars",
    polars_gpu_engine: bool = False,
) -> List[str]:
    """Identify missing, corrupt, or out-of-sync timeframe parquets for a year."""
    _, tick_last, _ = tick_bounds
    ticker_dir = _resolve_ticker_dir(db_connector.data_path, ticker_upper)
    stale_or_corrupt: List[str] = []
    for tf in timeframes:
        tf_norm = tf.lower()
        tf_filename = db_connector._get_filename("forex", ticker_upper, tf_norm, year)
        tf_path = ticker_dir / tf_norm / tf_filename
        if not (tf_path.exists() and tf_path.is_file()):
            stale_or_corrupt.append(tf_norm)
            continue

        with FileLock(str(tf_path) + ".lock"):
            lf = read_parquet(engine, tf_path)
            df = (
                collect_lazyframe(lf, polars_gpu_engine)
                if hasattr(lf, "collect")
                else lf
            )

        if df.is_empty() or COLUMN_NAME.TIMESTAMP not in df.columns:
            stale_or_corrupt.append(tf_norm)
            continue

        # Check null/NaN or non-positive OHLC prices
        check_cols = [
            c for c in df.columns
            if c in (
                COLUMN_NAME.OPEN,
                COLUMN_NAME.HIGH,
                COLUMN_NAME.LOW,
                COLUMN_NAME.CLOSE,
                COLUMN_NAME.ASK,
                COLUMN_NAME.BID,
            )
        ]
        if check_cols:
            bad = df.filter(
                pl.any_horizontal([
                    pl.col(c).is_null() | pl.col(c).is_nan() | (pl.col(c) <= 0.0)
                    for c in check_cols
                ])
            )
            if not bad.is_empty():
                stale_or_corrupt.append(tf_norm)
                continue

        try:
            tf_td = (
                timedelta(days=62)
                if tf_norm == "1mo"
                else _timeframe_duration(tf_norm)
            )
            tf_last = df[COLUMN_NAME.TIMESTAMP].max()
            if tf_last is not None and (tick_last - tf_last) > tf_td:
                stale_or_corrupt.append(tf_norm)
        except Exception:
            pass

    return stale_or_corrupt


def _load_unfillable_ledger(ledger_path: Path) -> Dict[str, Dict[str, Any]]:
    """Load previously verified unfillable gap keys from disk."""
    if not ledger_path.exists():
        return {}
    try:
        data = json.loads(ledger_path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {}


def _save_unfillable_ledger(
    ledger_path: Path,
    ledger: Dict[str, Dict[str, Any]],
) -> None:
    """Persist verified unfillable gaps atomically."""
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = ledger_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(ledger, indent=2, sort_keys=True), encoding="utf-8")
    tmp_path.replace(ledger_path)


def _gap_ledger_key(ticker: str, start: datetime, end: datetime) -> str:
    return f"{ticker.upper()}|{start.isoformat()}|{end.isoformat()}"


def _load_broker_secrets_from_file(
    secrets_file: Optional[Union[str, Path]] = None,
) -> Dict[str, str]:
    """Load broker credentials from 0600/0400 JSON file, prioritizing disk over env."""
    raw_path = secrets_file or os.environ.get("FOREX_SECRETS_FILE")
    if not raw_path:
        return {}
    path = Path(raw_path).expanduser().resolve()
    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"Secrets file not found: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Secrets file {path} has insecure permissions ({oct(mode)}); "
            "require 0600 or 0400."
        )
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        return {}
    mapping = {
        "client_id": (
            payload.get("CTRADER_CLIENT_ID")
            or payload.get("client_id")
            or ""
        ),
        "client_secret": (
            payload.get("CTRADER_CLIENT_SECRET")
            or payload.get("client_secret")
            or ""
        ),
        "access_token": (
            payload.get("CTRADER_ACCESS_TOKEN")
            or payload.get("access_token")
            or ""
        ),
        "refresh_token": (
            payload.get("CTRADER_REFRESH_ACCESS_TOKEN")
            or payload.get("refresh_token")
            or ""
        ),
        "broker_account_id": (
            payload.get("CTRADER_ACCOUNT_ID")
            or payload.get("broker_account_id")
            or ""
        ),
    }
    return {k: str(v) for k, v in mapping.items() if v}


def _build_optional_connector(
    cls: Any,
    kwargs: Dict[str, Any],
) -> Optional[Any]:
    """Instantiate connector safely filtering kwargs against attrs fields."""
    try:
        valid_attrs = set(fields_dict(cls).keys())
    except Exception:
        valid_attrs = set()
    if not valid_attrs:
        sig = inspect.signature(cls)
        filtered = {k: v for k, v in kwargs.items() if k in sig.parameters}
    else:
        filtered = {k: v for k, v in kwargs.items() if k in valid_attrs}
    try:
        return cls(**filtered)
    except Exception as exc:
        logger.bind(target="histmanager").debug(
            f"Optional connector {cls.__name__} unavailable for gap repair: {exc}"
        )
        return None


def _reframe_timeframes_for_year(
    db_connector: Any,
    ticker_upper: str,
    year: int,
    tick_df: pl.DataFrame,
    timeframes: Sequence[str],
) -> int:
    """Re-reframe requested timeframes from raw tick_df and write atomically."""
    reframed_count = 0
    ticker_dir = _resolve_ticker_dir(db_connector.data_path, ticker_upper)

    for tf in timeframes:
        tf_norm = tf.lower()
        try:
            tf_df = reframe_data(tick_df, tf_norm)
            tf_df = business_days_data(tf_df)
            tf_filename = db_connector._get_filename(
                "forex", ticker_upper, tf_norm, year
            )
            tf_filepath = ticker_dir / tf_norm / tf_filename
            tf_filepath.parent.mkdir(parents=True, exist_ok=True)
            with FileLock(str(tf_filepath) + ".lock"):
                write_parquet(tf_df, tf_filepath)
            reframed_count += 1
            logger.bind(target="histmanager").info(
                f"Re-reframed {tf_norm} for {ticker_upper} {year}: "
                f"{tf_df.height} bars -> {tf_filepath}"
            )
        except Exception as exc:
            logger.bind(target="histmanager").error(
                f"Failed to re-reframe {tf_norm} for {ticker_upper} {year}: {exc}"
            )
    return reframed_count


def audit_localdb_gaps(
    manager: Any,
    tickers: Optional[Sequence[str]] = None,
    years: Optional[Sequence[int]] = None,
    recent_days: Optional[int] = None,
    fix: bool = False,
    source: str = "auto",
    min_gap_minutes: int = 50,
    verify_timeframes: bool = True,
    recheck_unfillable: bool = False,
    stop_event: Optional[threading.Event] = None,
    report_path: Optional[Path] = None,
    secrets_file: Optional[Union[str, Path]] = None,
) -> GapAuditSummary:
    """
    Scan LocalDB raw tick and downstream timeframe parquets across discovered
    tickers/years and optionally patch detected gaps with Dukascopy/cTrader.
    """
    source_norm = source.strip().lower()
    if source_norm not in ("auto", "dukascopy", "ctrader"):
        raise ValueError(
            f"Unsupported repair source '{source}'. "
            "Choose from: auto, dukascopy, ctrader."
        )

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff_start: Optional[datetime] = None
    filtered_years = list(years) if years else None
    if recent_days is not None and recent_days > 0:
        cutoff_start = now_utc - timedelta(days=int(recent_days))

    db_root = Path(manager._db_connector.data_path)
    targets = discover_localdb_targets(db_root, tickers=tickers, years=filtered_years)

    if cutoff_start is not None:
        targets = {
            sym: {y: p for y, p in ym.items() if y >= cutoff_start.year}
            for sym, ym in targets.items()
        }
        targets = {sym: ym for sym, ym in targets.items() if ym}

    summary = GapAuditSummary(
        db_root=str(db_root),
        dry_run=not fix,
        started_at_utc=now_utc.isoformat(),
        tickers_scanned=len(targets),
    )

    ledger_path = db_root / "log" / "gap_audit_unfillable.json"
    ledger = _load_unfillable_ledger(ledger_path)
    ledger_dirty = False

    duka_conn: Optional[DukascopyConnector] = None
    ctrader_conn: Optional[CTraderConnector] = None
    if fix:
        for conn in getattr(manager, "_histdata_connector", []):
            if isinstance(conn, DukascopyConnector) and duka_conn is None:
                duka_conn = conn
            elif isinstance(conn, CTraderConnector) and ctrader_conn is None:
                ctrader_conn = conn
        if source_norm in ("auto", "dukascopy") and duka_conn is None:
            duka_conn = _build_optional_connector(
                DukascopyConnector,
                {
                    "data_path": str(manager.data_path),
                    "engine": "polars",
                    "polars_gpu_engine": getattr(manager, "polars_gpu_engine", False),
                },
            )
        if source_norm in ("auto", "ctrader") and ctrader_conn is None:
            secret_overrides = _load_broker_secrets_from_file(secrets_file)
            ctrader_kwargs: Dict[str, Any] = {
                "data_path": str(manager.data_path),
                "engine": "polars",
                "polars_gpu_engine": getattr(manager, "polars_gpu_engine", False),
            }
            ctrader_kwargs.update(secret_overrides)
            ctrader_conn = _build_optional_connector(
                CTraderConnector,
                ctrader_kwargs,
            )

    configured_tfs = list(getattr(manager, "_tf_list", []) or [])

    try:
        for ticker_upper, year_map in targets.items():
            for year, tick_path in sorted(year_map.items(), reverse=True):
                if stop_event is not None and stop_event.is_set():
                    break
                tfs = _discover_ticker_year_timeframes(
                    manager._db_connector, ticker_upper, year, configured_tfs
                )
                summary.files_scanned += 1
                anomalies, tick_bounds = scan_raw_tick_file(
                    tick_filepath=tick_path,
                    ticker=ticker_upper,
                    year=year,
                    engine=getattr(manager, "engine", "polars"),
                    polars_gpu_engine=getattr(manager, "polars_gpu_engine", False),
                    min_gap_minutes=min_gap_minutes,
                    cutoff_start=cutoff_start,
                    now_utc=now_utc,
                )

                tf_issues: List[str] = []
                if verify_timeframes and tick_bounds is not None and tfs:
                    tf_issues = _check_timeframe_issues(
                        manager._db_connector,
                        ticker_upper,
                        year,
                        tick_bounds,
                        tfs,
                        engine=getattr(manager, "engine", "polars"),
                        polars_gpu_engine=getattr(
                            manager, "polars_gpu_engine", False
                        ),
                    )
                    if tf_issues:
                        summary.timeframe_issues += len(tf_issues)
                        win_start = tick_bounds[0].isoformat()
                        win_end = tick_bounds[1].isoformat()
                        win = GapWindow(
                            ticker=ticker_upper,
                            year=year,
                            kind="timeframe_sync",
                            start=win_start,
                            end=win_end,
                            timeframe=",".join(tf_issues),
                            status="detected",
                            detail=f"Out-of-sync or corrupt timeframes: {tf_issues}",
                        )
                        if not fix:
                            summary.windows.append(asdict(win))

                if not anomalies:
                    if fix and tf_issues and tick_bounds is not None:
                        with FileLock(str(tick_path) + ".lock"):
                            lf = read_parquet(
                                getattr(manager, "engine", "polars"), tick_path
                            )
                            full_ticks = (
                                collect_lazyframe(
                                    lf, getattr(manager, "polars_gpu_engine", False)
                                )
                                if hasattr(lf, "collect")
                                else lf
                            )
                        n_ref = _reframe_timeframes_for_year(
                            manager._db_connector,
                            ticker_upper,
                            year,
                            full_ticks,
                            tf_issues,
                        )
                        summary.timeframes_reframed += n_ref
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind="timeframe_sync",
                                    start=tick_bounds[0].isoformat(),
                                    end=tick_bounds[1].isoformat(),
                                    timeframe=",".join(tf_issues),
                                    status="patched" if n_ref else "error",
                                    source="local_tick_reframe",
                                    detail=f"Re-reframed {n_ref} timeframe(s)",
                                )
                            )
                        )
                    continue

                for p_start, p_end, kind, open_m, corrupt_n, wall_m in anomalies:
                    l_key = _gap_ledger_key(ticker_upper, p_start, p_end)
                    is_known_unfillable = not recheck_unfillable and l_key in ledger
                    if is_known_unfillable and not fix:
                        summary.gaps_skipped_known += 1
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="skipped_known_unfillable",
                                    detail="Previously verified empty upstream",
                                )
                            )
                        )
                        continue

                    if not is_known_unfillable:
                        if kind == "corrupt_rows":
                            summary.corrupt_windows += 1
                        elif kind == "missing_time":
                            summary.missing_windows += 1
                        else:
                            summary.corrupt_windows += 1
                            summary.missing_windows += 1

                    if not fix:
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="detected",
                                )
                            )
                        )

                if not fix:
                    continue

                logger.bind(target="histmanager").info(
                    f"Repairing {len(anomalies)} gap(s) for "
                    f"{ticker_upper} {year} (source={source_norm})"
                )
                # Repair phase for this (ticker, year)
                pending_slices: List[Tuple[datetime, datetime, pl.DataFrame, str]] = []
                for p_start, p_end, kind, open_m, corrupt_n, wall_m in anomalies:
                    if stop_event is not None and stop_event.is_set():
                        break
                    l_key = _gap_ledger_key(ticker_upper, p_start, p_end)
                    if not recheck_unfillable and l_key in ledger:
                        summary.gaps_skipped_known += 1
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="skipped_known_unfillable",
                                    detail="Previously verified empty upstream",
                                )
                            )
                        )
                        continue

                    repl_df: Optional[pl.DataFrame] = None
                    used_source = ""
                    had_transient_err = False
                    err_msgs: List[str] = []

                    # Try Dukascopy first when allowed
                    if source_norm in ("auto", "dukascopy") and duka_conn is not None:
                        try:
                            # Tightly bound Dukascopy fetch hours when boundary ticks
                            # sit cleanly at hour edges (e.g. :59 -> :00)
                            adj_start = (
                                p_start + timedelta(minutes=2)
                                if p_start.minute >= 58
                                else p_start
                            )
                            adj_end = (
                                p_end - timedelta(minutes=2)
                                if p_end.minute <= 1
                                else p_end
                            )
                            if adj_end < adj_start:
                                adj_start, adj_end = p_start, p_end
                            fetch_start = adj_start.replace(
                                minute=0, second=0, microsecond=0
                            )
                            fetch_end = adj_end.replace(
                                minute=0, second=0, microsecond=0
                            ) + timedelta(hours=1)
                            duka_kwargs: Dict[str, Any] = {
                                "engine": "polars",
                                "stop_event": stop_event,
                                "infinite_retries": False,
                                "cooldown_retries": (
                                    0 if ctrader_conn is not None else 1
                                ),
                            }
                            if ctrader_conn is not None:
                                duka_kwargs["max_retry_attempts"] = 1
                            d_res = duka_conn.download_range_raw(
                                ticker_upper,
                                fetch_start,
                                fetch_end,
                                **duka_kwargs,
                            )
                            d_df = (
                                collect_lazyframe(d_res, False)
                                if hasattr(d_res, "collect")
                                else d_res
                            )
                            d_df = d_df.filter(
                                (pl.col(COLUMN_NAME.TIMESTAMP) >= p_start)
                                & (pl.col(COLUMN_NAME.TIMESTAMP) <= p_end)
                            )
                            if not d_df.is_empty():
                                repl_df = d_df
                                used_source = "dukascopy"
                        except Exception as exc:
                            had_transient_err = True
                            err_msgs.append(f"dukascopy: {exc}")
                            logger.bind(target="histmanager").warning(
                                f"Dukascopy patch attempt failed for "
                                f"{ticker_upper} [{p_start}, {p_end}]: {exc}"
                            )

                    # Fallback to cTrader if needed and available
                    if (
                        (repl_df is None or repl_df.is_empty())
                        and source_norm in ("auto", "ctrader")
                        and ctrader_conn is not None
                    ):
                        try:
                            time.sleep(1.0)
                            start_day = datetime(
                                p_start.year, p_start.month, p_start.day, 0, 0, 0
                            )
                            end_day = datetime(
                                p_end.year, p_end.month, p_end.day, 23, 59, 59
                            )
                            c_res = ctrader_conn.download_range_raw(
                                ticker_upper,
                                start_day,
                                end_day,
                                engine="polars",
                            )
                            c_df = (
                                collect_lazyframe(c_res, False)
                                if hasattr(c_res, "collect")
                                else c_res
                            )
                            c_df = c_df.filter(
                                (pl.col(COLUMN_NAME.TIMESTAMP) >= p_start)
                                & (pl.col(COLUMN_NAME.TIMESTAMP) <= p_end)
                            )
                            if not c_df.is_empty():
                                repl_df = c_df
                                used_source = "ctrader"
                        except Exception as exc:
                            had_transient_err = True
                            err_msgs.append(f"ctrader: {exc}")
                            logger.bind(target="histmanager").warning(
                                f"cTrader patch attempt failed for "
                                f"{ticker_upper} [{p_start}, {p_end}]: {exc}"
                            )

                    if repl_df is not None and not repl_df.is_empty():
                        pending_slices.append((p_start, p_end, repl_df, used_source))
                        summary.gaps_patched += 1
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="patched",
                                    source=used_source,
                                    ticks_spliced=int(repl_df.height),
                                )
                            )
                        )
                    elif had_transient_err:
                        summary.gaps_errored += 1
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="error",
                                    detail="; ".join(err_msgs),
                                )
                            )
                        )
                    else:
                        summary.gaps_unfillable += 1
                        ledger[l_key] = {
                            "ticker": ticker_upper,
                            "start": p_start.isoformat(),
                            "end": p_end.isoformat(),
                            "checked_at_utc": now_utc.isoformat(),
                            "source_mode": source_norm,
                        }
                        ledger_dirty = True
                        summary.windows.append(
                            asdict(
                                GapWindow(
                                    ticker=ticker_upper,
                                    year=year,
                                    kind=kind,
                                    start=p_start.isoformat(),
                                    end=p_end.isoformat(),
                                    wall_minutes=round(wall_m, 1),
                                    open_business_minutes=open_m,
                                    corrupt_rows=corrupt_n,
                                    status="unfillable",
                                    detail="Upstream returned 0 ticks in window",
                                )
                            )
                        )

                if pending_slices:
                    with FileLock(str(tick_path) + ".lock"):
                        lf = read_parquet(
                            getattr(manager, "engine", "polars"), tick_path
                        )
                        cur_df = (
                            collect_lazyframe(
                                lf, getattr(manager, "polars_gpu_engine", False)
                            )
                            if hasattr(lf, "collect")
                            else lf
                        )
                        drop_preds = [
                            (pl.col(COLUMN_NAME.TIMESTAMP) >= ps)
                            & (pl.col(COLUMN_NAME.TIMESTAMP) <= pe)
                            for ps, pe, _, _ in pending_slices
                        ]
                        clean_df = cur_df.filter(~pl.any_horizontal(drop_preds))
                        aligned_repl = [
                            sl.select(clean_df.columns).cast(clean_df.schema)
                            for _, _, sl, _ in pending_slices
                        ]
                        patched_tick_df = (
                            pl.concat([clean_df] + aligned_repl)
                            .unique(subset=[COLUMN_NAME.TIMESTAMP], keep="last")
                            .sort(COLUMN_NAME.TIMESTAMP)
                        )
                        write_parquet(patched_tick_df, tick_path)
                    summary.files_modified += 1
                    logger.bind(target="histmanager").info(
                        f"Spliced {len(pending_slices)} patch(es) into {tick_path} "
                        f"(rows={patched_tick_df.height})"
                    )
                    if tfs:
                        summary.timeframes_reframed += _reframe_timeframes_for_year(
                            manager._db_connector,
                            ticker_upper,
                            year,
                            patched_tick_df,
                            tfs,
                        )
                elif tf_issues and tick_bounds is not None:
                    with FileLock(str(tick_path) + ".lock"):
                        lf = read_parquet(
                            getattr(manager, "engine", "polars"), tick_path
                        )
                        full_ticks = (
                            collect_lazyframe(
                                lf, getattr(manager, "polars_gpu_engine", False)
                            )
                            if hasattr(lf, "collect")
                            else lf
                        )
                    summary.timeframes_reframed += _reframe_timeframes_for_year(
                        manager._db_connector,
                        ticker_upper,
                        year,
                        full_ticks,
                        tf_issues,
                    )
    finally:
        if fix and ledger_dirty:
            _save_unfillable_ledger(ledger_path, ledger)
        if duka_conn is not None and duka_conn not in getattr(
            manager, "_histdata_connector", []
        ):
            try:
                duka_conn.clear_temporary_folder()
            except Exception:
                pass
        if ctrader_conn is not None and ctrader_conn not in getattr(
            manager, "_histdata_connector", []
        ):
            try:
                ctrader_conn.close()
            except Exception:
                pass

    summary.finished_at_utc = datetime.now(timezone.utc).replace(
        tzinfo=None
    ).isoformat()
    if report_path is not None:
        rp = Path(report_path).expanduser()
        rp.parent.mkdir(parents=True, exist_ok=True)
        rp.write_text(json.dumps(asdict(summary), indent=2), encoding="utf-8")
    return summary
