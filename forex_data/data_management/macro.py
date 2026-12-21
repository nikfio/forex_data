# -*- coding: utf-8 -*-
"""
Exogenous macro yield, carry & global risk database manager.

Stores daily official rates/yields/credit/volatility series under
``{DATA_PATH}/HistoricalData/LocalDB/macro/*.parquet`` using universal
timezone-naive UTC timestamps and strict ``available_at_utc`` publication
lags to guarantee zero look-ahead and 1:1 offline-vs-live parity.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import csv
import io
import json
import math
import os
from pathlib import Path
import re
import stat
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union
from urllib.parse import urlparse

from attrs import define, field
from filelock import FileLock
import httpx
from loguru import logger
import numpy as np
import polars as pl

from .common import DEFAULT_PATHS, normalize_to_naive_utc

MACRO_SUBDIR = "macro"
MACRO_SYNC_META_FILENAME = "macro_sync_meta.json"
MACRO_LOCK_FILENAME = ".macro.lock"
MACRO_PARQUET_SCHEMA = {
    "obs_date": pl.Datetime("us"),
    "available_at_utc": pl.Datetime("us"),
    "value": pl.Float64,
}

ALLOWED_MACRO_HOSTS = frozenset({
    "api.stlouisfed.org",
    "home.treasury.gov",
    "markets.newyorkfed.org",
    "api.statistiken.bundesbank.de",
    "data-api.ecb.europa.eu",
})

MACRO_FEATURE_NAMES: Tuple[str, ...] = (
    "macro_spread_2y_z60",
    "macro_spread_2y_mom5",
    "macro_spread_2y_mom20",
    "macro_spread_10y_z60",
    "macro_rel_slope_mom20",
    "macro_us_real10y_z60",
    "macro_policy_carry",
    "macro_risk_stress",
    "macro_us_2y_3m_z60",
    "macro_vix_z60",
    "macro_baa10y_z60",
)

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SAFE_SERIES_ID_RE = re.compile(r"^[A-Z0-9_]+$")
_DEFAULT_START_DATE = "1999-01-01"
_DEFAULT_HTTP_TIMEOUT = 30.0
_ROLLING_Z_WINDOW = 60
_ROLLING_Z_MIN_SAMPLES = 20
_EOD_UTC_HOUR = 22
_STD_EPS = 1e-8
_MIN_ALLOWED_SECRETS_MODE = 0o077


@dataclass(frozen=True)
class MacroSeriesSpec:
    """Metadata specification for a canonical exogenous macro series."""

    series_id: str
    provider: str
    remote_id: str
    pub_lag_hours: float
    description: str
    fallback_provider: Optional[str] = None
    fallback_column: Optional[str] = None


MACRO_SERIES_SPECS: Dict[str, MacroSeriesSpec] = {
    "US_3M": MacroSeriesSpec(
        series_id="US_3M",
        provider="fred",
        remote_id="DGS3MO",
        pub_lag_hours=22.0,
        description="U.S. 3-Month Treasury Constant Maturity Rate (%)",
        fallback_provider="treasury_nominal",
        fallback_column="3 Mo",
    ),
    "US_2Y": MacroSeriesSpec(
        series_id="US_2Y",
        provider="fred",
        remote_id="DGS2",
        pub_lag_hours=22.0,
        description="U.S. 2-Year Treasury Constant Maturity Rate (%)",
        fallback_provider="treasury_nominal",
        fallback_column="2 Yr",
    ),
    "US_10Y": MacroSeriesSpec(
        series_id="US_10Y",
        provider="fred",
        remote_id="DGS10",
        pub_lag_hours=22.0,
        description="U.S. 10-Year Treasury Constant Maturity Rate (%)",
        fallback_provider="treasury_nominal",
        fallback_column="10 Yr",
    ),
    "US_EFFR": MacroSeriesSpec(
        series_id="US_EFFR",
        provider="fred",
        remote_id="DFF",
        pub_lag_hours=22.0,
        description="U.S. Effective Federal Funds Rate (%)",
        fallback_provider="nyfed_effr",
        fallback_column="percentRate",
    ),
    "US_10Y_REAL": MacroSeriesSpec(
        series_id="US_10Y_REAL",
        provider="fred",
        remote_id="DFII10",
        pub_lag_hours=22.0,
        description="U.S. 10-Year Treasury Inflation-Indexed Real Yield (%)",
        fallback_provider="treasury_real",
        fallback_column="10 YR",
    ),
    "US_10Y_BEI": MacroSeriesSpec(
        series_id="US_10Y_BEI",
        provider="fred",
        remote_id="T10YIE",
        pub_lag_hours=22.0,
        description="U.S. 10-Year Breakeven Inflation Rate (%) [diagnostics]",
    ),
    "VIX": MacroSeriesSpec(
        series_id="VIX",
        provider="fred",
        remote_id="VIXCLS",
        pub_lag_hours=22.0,
        description="CBOE Volatility Index (VIX close)",
    ),
    "US_BAA10Y": MacroSeriesSpec(
        series_id="US_BAA10Y",
        provider="fred",
        remote_id="BAA10Y",
        pub_lag_hours=22.0,
        description=(
            "Moody's Baa Corporate Bond Yield Relative to 10-Year Treasury (%)"
        ),
    ),
    "DE_2Y": MacroSeriesSpec(
        series_id="DE_2Y",
        provider="bundesbank",
        remote_id="D.I.ZST.ZI.EUR.S1311.B.A604.R02XX.R.A.A._Z._Z.A",
        pub_lag_hours=18.0,
        description="German Bund 2-Year Yield (Svensson, %)",
    ),
    "DE_10Y": MacroSeriesSpec(
        series_id="DE_10Y",
        provider="bundesbank",
        remote_id="D.I.ZST.ZI.EUR.S1311.B.A604.R10XX.R.A.A._Z._Z.A",
        pub_lag_hours=18.0,
        description="German Bund 10-Year Yield (Svensson, %)",
    ),
    "ECB_DFR": MacroSeriesSpec(
        series_id="ECB_DFR",
        provider="ecb",
        remote_id="D.U2.EUR.4F.KR.DFR.LEV",
        pub_lag_hours=14.0,
        description="ECB Deposit Facility Rate (%)",
    ),
}

_REQUIRED_FEATURE_SERIES: Tuple[str, ...] = (
    "US_3M",
    "US_2Y",
    "US_10Y",
    "US_EFFR",
    "US_10Y_REAL",
    "VIX",
    "US_BAA10Y",
    "DE_2Y",
    "DE_10Y",
    "ECB_DFR",
)


def _validate_macro_url(url: str) -> str:
    """Validate that an outbound macro HTTP URL uses HTTPS and an allowed host."""
    parsed = urlparse(url)
    if parsed.scheme != "https":
        raise ValueError(f"Disallowed URL scheme for macro request: {parsed.scheme!r}")
    hostname = (parsed.hostname or "").lower()
    if hostname not in ALLOWED_MACRO_HOSTS:
        raise ValueError(f"Disallowed host for macro request: {hostname!r}")
    return url


def _resolve_localdb_dir(data_path: Optional[Union[str, Path]]) -> Path:
    """Resolve the HistoricalData/LocalDB directory from a base or LocalDB path."""
    if data_path is None or str(data_path).strip() == "":
        raw = os.environ.get("FOREX_DATA_PATH") or DEFAULT_PATHS.BASE_PATH
    else:
        raw = str(data_path)
    base = Path(raw).expanduser()
    name_lower = base.name.lower()
    if name_lower == "localdb":
        return base
    if name_lower == "historicaldata":
        return base / "LocalDB"
    if (base / "LocalDB").exists():
        return base / "LocalDB"
    return base / DEFAULT_PATHS.HIST_DATA_FOLDER / "LocalDB"


def _load_fred_key_from_secrets_file(secrets_file: Union[str, Path]) -> Optional[str]:
    """Load FRED API key from a 0600/0400 JSON or KEY=VALUE secrets file."""
    path = Path(secrets_file).expanduser()
    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"Secrets file not found: {path}")
    file_mode = stat.S_IMODE(path.stat().st_mode)
    if file_mode & _MIN_ALLOWED_SECRETS_MODE:
        raise PermissionError(
            f"Secrets file {path} has insecure permissions {oct(file_mode)}; "
            "expected 0600 or 0400."
        )
    content = path.read_text(encoding="utf-8").strip()
    if not content:
        return None
    if content.startswith("{"):
        parsed = json.loads(content)
        if not isinstance(parsed, dict):
            return None
        for key_name in ("STLOUIS_FRED_KEY", "FRED_API_KEY"):
            val = parsed.get(key_name)
            if isinstance(val, str) and val.strip():
                return val.strip()
        return None
    found: Dict[str, str] = {}
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        found[k.strip()] = v.strip().strip('"').strip("'")
    for key_name in ("STLOUIS_FRED_KEY", "FRED_API_KEY"):
        val = found.get(key_name)
        if val:
            return val
    return None


def _empty_series_df() -> pl.DataFrame:
    """Return an empty DataFrame with the canonical macro raw-series schema."""
    return pl.DataFrame(schema=MACRO_PARQUET_SCHEMA)


def _finalize_series_rows(
    rows: List[Tuple[datetime, float]],
    pub_lag_hours: float,
) -> pl.DataFrame:
    """Build a sorted, deduplicated, naive-UTC Polars DataFrame from raw tuples."""
    if not rows:
        return _empty_series_df()
    lag = timedelta(hours=float(pub_lag_hours))
    obs_dates: List[datetime] = []
    avail_dates: List[datetime] = []
    values: List[float] = []
    for dt_raw, val in rows:
        if not math.isfinite(val):
            continue
        obs_dt = normalize_to_naive_utc(dt_raw, to_pydatetime=True)
        obs_dt = obs_dt.replace(hour=0, minute=0, second=0, microsecond=0)
        obs_dates.append(obs_dt)
        avail_dates.append(obs_dt + lag)
        values.append(float(val))
    if not obs_dates:
        return _empty_series_df()
    df = pl.DataFrame(
        {
            "obs_date": obs_dates,
            "available_at_utc": avail_dates,
            "value": values,
        },
        schema=MACRO_PARQUET_SCHEMA,
    )
    return (
        df.unique(subset=["obs_date"], keep="last")
        .sort("obs_date")
    )


def _parse_float_token(raw: Any, decimal_comma: bool = False) -> Optional[float]:
    """Safely parse a numeric string token into a finite float or None."""
    if raw is None:
        return None
    txt = str(raw).strip()
    if not txt or txt in (".", "-", "N/A", "NA", "NaN", "nan"):
        return None
    if decimal_comma:
        if "," in txt and "." not in txt:
            txt = txt.replace(",", ".")
        elif "," in txt and "." in txt:
            txt = txt.replace(".", "").replace(",", ".")
    try:
        val = float(txt)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def parse_fred_json(payload: Dict[str, Any], pub_lag_hours: float) -> pl.DataFrame:
    """Parse FRED ``/fred/series/observations`` JSON payload."""
    observations = payload.get("observations")
    if not isinstance(observations, list):
        return _empty_series_df()
    rows: List[Tuple[datetime, float]] = []
    for item in observations:
        if not isinstance(item, dict):
            continue
        date_str = str(item.get("date", "")).strip()
        if not _ISO_DATE_RE.match(date_str):
            continue
        val = _parse_float_token(item.get("value"))
        if val is None:
            continue
        dt_val = datetime.strptime(date_str, "%Y-%m-%d")
        rows.append((dt_val, val))
    return _finalize_series_rows(rows, pub_lag_hours)


def parse_us_treasury_csv(
    text: str,
    column_name: str,
    pub_lag_hours: float,
) -> pl.DataFrame:
    """Parse U.S. Treasury daily nominal or real yield curve CSV."""
    cleaned = text.lstrip("\ufeff")
    if not cleaned.strip():
        return _empty_series_df()
    reader = csv.DictReader(io.StringIO(cleaned))
    rows: List[Tuple[datetime, float]] = []
    for row in reader:
        if not row:
            continue
        date_raw = (row.get("Date") or "").strip()
        if not date_raw:
            continue
        dt_val: Optional[datetime] = None
        for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
            try:
                dt_val = datetime.strptime(date_raw, fmt)
                break
            except ValueError:
                continue
        if dt_val is None:
            continue
        val = _parse_float_token(row.get(column_name))
        if val is None:
            continue
        rows.append((dt_val, val))
    return _finalize_series_rows(rows, pub_lag_hours)


def parse_nyfed_effr_json(
    payload: Dict[str, Any],
    pub_lag_hours: float,
) -> pl.DataFrame:
    """Parse NY Fed ``/api/rates/unsecured/effr/search.json`` payload."""
    ref_rates = payload.get("refRates")
    if not isinstance(ref_rates, list):
        return _empty_series_df()
    rows: List[Tuple[datetime, float]] = []
    for item in ref_rates:
        if not isinstance(item, dict):
            continue
        date_str = str(item.get("effectiveDate", "")).strip()
        if not _ISO_DATE_RE.match(date_str):
            continue
        val = _parse_float_token(item.get("percentRate"))
        if val is None:
            continue
        dt_val = datetime.strptime(date_str, "%Y-%m-%d")
        rows.append((dt_val, val))
    return _finalize_series_rows(rows, pub_lag_hours)


def parse_bundesbank_csv(text: str, pub_lag_hours: float) -> pl.DataFrame:
    """Parse Bundesbank SDMX CSV (handles both EN `,`/`.` and DE `;`/`,` formats)."""
    cleaned = text.lstrip("\ufeff")
    lines = cleaned.splitlines()
    if not lines:
        return _empty_series_df()
    sample = "\n".join(lines[:30])
    delimiter = ";" if sample.count(";") > sample.count(",") else ","
    decimal_comma = delimiter == ";"
    rows: List[Tuple[datetime, float]] = []
    reader = csv.reader(io.StringIO(cleaned), delimiter=delimiter)
    for parts in reader:
        if len(parts) < 2:
            continue
        date_str = parts[0].strip().strip('"')
        if not _ISO_DATE_RE.match(date_str):
            continue
        val = _parse_float_token(parts[1], decimal_comma=decimal_comma)
        if val is None:
            continue
        dt_val = datetime.strptime(date_str, "%Y-%m-%d")
        rows.append((dt_val, val))
    return _finalize_series_rows(rows, pub_lag_hours)


def parse_ecb_sdmx_csv(text: str, pub_lag_hours: float) -> pl.DataFrame:
    """Parse ECB SDMX ``format=csvdata`` response."""
    cleaned = text.lstrip("\ufeff")
    if not cleaned.strip():
        return _empty_series_df()
    reader = csv.DictReader(io.StringIO(cleaned))
    rows: List[Tuple[datetime, float]] = []
    for row in reader:
        if not row:
            continue
        date_str = (row.get("TIME_PERIOD") or "").strip()
        if not _ISO_DATE_RE.match(date_str):
            continue
        val = _parse_float_token(row.get("OBS_VALUE"))
        if val is None:
            continue
        dt_val = datetime.strptime(date_str, "%Y-%m-%d")
        rows.append((dt_val, val))
    return _finalize_series_rows(rows, pub_lag_hours)


def _atomic_write_parquet(df: pl.DataFrame, target_path: Path) -> None:
    """Atomically write a Polars DataFrame to Parquet via temp file + os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{os.getpid()}.tmp")
    try:
        df.write_parquet(tmp_path)
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def _atomic_write_json(payload: Dict[str, Any], target_path: Path) -> None:
    """Atomically write JSON metadata via temp file + os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{os.getpid()}.tmp")
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True), "utf-8")
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def _tanh_scaled_series(expr: pl.Expr, scale: float) -> pl.Expr:
    """Apply finite-safe tanh(expr / scale) clipped to [-1.0, 1.0]."""
    scaled = (expr / float(scale)).tanh()
    return (
        pl.when(scaled.is_finite())
        .then(scaled.clip(-1.0, 1.0))
        .otherwise(0.0)
        .cast(pl.Float32)
    )


def _zscore_expr(val_col: str, mean_col: str, std_col: str) -> pl.Expr:
    """Compute finite-safe z-score expression returning null if std is invalid."""
    return (
        pl.when(
            pl.col(val_col).is_finite()
            & pl.col(mean_col).is_finite()
            & pl.col(std_col).is_finite()
            & (pl.col(std_col) > _STD_EPS)
        )
        .then((pl.col(val_col) - pl.col(mean_col)) / pl.col(std_col))
        .otherwise(None)
    )


@define(kw_only=True)
class MacroManagerDB:
    """
    Manager for exogenous macro series stored inside LocalDB/macro/.

    Attributes
    ----------
    data_path : Optional[Union[str, Path]]
        Base database path, HistoricalData path, or LocalDB path.
    fred_api_key : Optional[str]
        Optional St. Louis Fed FRED API key (masked with ``repr=False``).
    secrets_file : Optional[Union[str, Path]]
        Optional path to a 0600/0400 secrets file holding ``STLOUIS_FRED_KEY``
        or ``FRED_API_KEY``.
    http_timeout : float
        Timeout in seconds for outbound HTTP requests.
    """

    data_path: Optional[Union[str, Path]] = field(default=None)
    fred_api_key: Optional[str] = field(default=None, repr=False)
    secrets_file: Optional[Union[str, Path]] = field(default=None)
    http_timeout: float = field(default=_DEFAULT_HTTP_TIMEOUT)

    localdb_dir: Path = field(init=False)
    macro_dir: Path = field(init=False)
    meta_path: Path = field(init=False)
    lock_path: Path = field(init=False)
    _series_cache: Dict[str, pl.DataFrame] = field(init=False, factory=dict, repr=False)
    _panel_cache: Optional[Tuple[pl.DataFrame, pl.DataFrame]] = field(
        init=False, default=None, repr=False
    )

    def __attrs_post_init__(self) -> None:
        self.localdb_dir = _resolve_localdb_dir(self.data_path)
        self.macro_dir = self.localdb_dir / MACRO_SUBDIR
        self.meta_path = self.macro_dir / MACRO_SYNC_META_FILENAME
        self.lock_path = self.macro_dir / MACRO_LOCK_FILENAME
        self._resolve_fred_api_key()

    def _resolve_fred_api_key(self) -> None:
        """Resolve FRED API key using secrets_file -> env priority."""
        if self.fred_api_key and str(self.fred_api_key).strip():
            self.fred_api_key = str(self.fred_api_key).strip()
            return
        if self.secrets_file is not None:
            loaded = _load_fred_key_from_secrets_file(self.secrets_file)
            if loaded:
                self.fred_api_key = loaded
                return
        for env_name in ("STLOUIS_FRED_KEY", "FRED_API_KEY"):
            val = os.environ.get(env_name)
            if val and val.strip():
                self.fred_api_key = val.strip()
                return
        self.fred_api_key = None

    def _series_parquet_path(self, series_id: str) -> Path:
        """Return safe parquet path for a validated canonical series ID."""
        sid = series_id.strip().upper()
        if not _SAFE_SERIES_ID_RE.match(sid) or sid not in MACRO_SERIES_SPECS:
            raise ValueError(f"Unknown macro series_id: {series_id!r}")
        return self.macro_dir / f"{sid}.parquet"

    def _invalidate_caches(self) -> None:
        """Clear in-memory raw and panel caches after a sync write."""
        self._series_cache.clear()
        self._panel_cache = None

    def _http_get(
        self,
        url: str,
        params: Optional[Dict[str, str]] = None,
    ) -> httpx.Response:
        """Execute a validated HTTPS GET with verify=True and no redirects."""
        safe_url = _validate_macro_url(url)
        with httpx.Client(
            timeout=self.http_timeout,
            verify=True,
            follow_redirects=False,
        ) as client:
            resp = client.get(safe_url, params=params)
            resp.raise_for_status()
            return resp

    def _fetch_fred(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        """Fetch series observations from official FRED JSON API."""
        if not self.fred_api_key:
            raise RuntimeError("No FRED API key configured.")
        url = "https://api.stlouisfed.org/fred/series/observations"
        params = {
            "series_id": spec.remote_id,
            "api_key": self.fred_api_key,
            "file_type": "json",
            "observation_start": start_dt.strftime("%Y-%m-%d"),
            "observation_end": end_dt.strftime("%Y-%m-%d"),
        }
        try:
            resp = self._http_get(url, params=params)
        except httpx.HTTPError as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            raise RuntimeError(
                f"FRED request failed for {spec.series_id} ({spec.remote_id}), "
                f"status={status}."
            ) from None
        return parse_fred_json(resp.json(), spec.pub_lag_hours)

    def _fetch_treasury_fallback(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        """Fetch U.S. Treasury nominal or real yield curve CSVs year by year."""
        if not spec.fallback_column:
            return _empty_series_df()
        curve_type = (
            "daily_treasury_real_yield_curve"
            if spec.fallback_provider == "treasury_real"
            else "daily_treasury_yield_curve"
        )
        frames: List[pl.DataFrame] = []
        for year in range(start_dt.year, end_dt.year + 1):
            url = (
                "https://home.treasury.gov/resource-center/data-chart-center/"
                f"interest-rates/daily-treasury-rates.csv/{year}/all"
            )
            params = {
                "type": curve_type,
                "field_tdr_date_value": str(year),
                "page": "",
                "_format": "csv",
            }
            try:
                resp = self._http_get(url, params=params)
            except httpx.HTTPError as exc:
                logger.warning(
                    f"Treasury fallback failed for {spec.series_id} year={year}: "
                    f"{type(exc).__name__}"
                )
                continue
            part = parse_us_treasury_csv(
                resp.text, spec.fallback_column, spec.pub_lag_hours
            )
            if not part.is_empty():
                frames.append(part)
        if not frames:
            return _empty_series_df()
        return (
            pl.concat(frames)
            .unique(subset=["obs_date"], keep="last")
            .sort("obs_date")
        )

    def _fetch_nyfed_effr_fallback(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        """Fetch EFFR history from NY Fed public JSON API."""
        url = "https://markets.newyorkfed.org/api/rates/unsecured/effr/search.json"
        params = {
            "startDate": start_dt.strftime("%Y-%m-%d"),
            "endDate": end_dt.strftime("%Y-%m-%d"),
        }
        resp = self._http_get(url, params=params)
        return parse_nyfed_effr_json(resp.json(), spec.pub_lag_hours)

    def _fetch_bundesbank(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        """Fetch German Bund yield history from Bundesbank SDMX REST API."""
        url = (
            "https://api.statistiken.bundesbank.de/rest/data/BBSIS/"
            f"{spec.remote_id}"
        )
        params = {
            "format": "csv",
            "lang": "en",
            "startPeriod": start_dt.strftime("%Y-%m-%d"),
            "endPeriod": end_dt.strftime("%Y-%m-%d"),
        }
        resp = self._http_get(url, params=params)
        return parse_bundesbank_csv(
            resp.content.decode("utf-8-sig", errors="replace"),
            spec.pub_lag_hours,
        )

    def _fetch_ecb(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        """Fetch ECB Deposit Facility Rate from ECB SDMX REST API."""
        url = f"https://data-api.ecb.europa.eu/service/data/FM/{spec.remote_id}"
        params = {
            "format": "csvdata",
            "startPeriod": start_dt.strftime("%Y-%m-%d"),
            "endPeriod": end_dt.strftime("%Y-%m-%d"),
        }
        resp = self._http_get(url, params=params)
        return parse_ecb_sdmx_csv(
            resp.content.decode("utf-8-sig", errors="replace"),
            spec.pub_lag_hours,
        )

    def _fetch_series(
        self,
        spec: MacroSeriesSpec,
        start_dt: datetime,
        end_dt: datetime,
    ) -> Tuple[pl.DataFrame, str]:
        """Fetch a series from its primary provider with keyless official fallback."""
        if spec.provider == "fred":
            if self.fred_api_key:
                try:
                    df = self._fetch_fred(spec, start_dt, end_dt)
                    return df, f"fred:{spec.remote_id}"
                except Exception as exc:
                    if not spec.fallback_provider:
                        raise
                    logger.warning(
                        f"Primary FRED fetch failed for {spec.series_id} ({exc}); "
                        f"trying fallback {spec.fallback_provider}."
                    )
            if spec.fallback_provider in ("treasury_nominal", "treasury_real"):
                df = self._fetch_treasury_fallback(spec, start_dt, end_dt)
                return df, f"fallback:{spec.fallback_provider}"
            if spec.fallback_provider == "nyfed_effr":
                df = self._fetch_nyfed_effr_fallback(spec, start_dt, end_dt)
                return df, f"fallback:{spec.fallback_provider}"
            raise RuntimeError(
                f"Series {spec.series_id} requires STLOUIS_FRED_KEY / FRED_API_KEY "
                "(no keyless fallback available)."
            )
        if spec.provider == "bundesbank":
            df = self._fetch_bundesbank(spec, start_dt, end_dt)
            return df, f"bundesbank:{spec.remote_id}"
        if spec.provider == "ecb":
            df = self._fetch_ecb(spec, start_dt, end_dt)
            return df, f"ecb:{spec.remote_id}"
        raise ValueError(f"Unsupported macro provider: {spec.provider!r}")

    def _load_meta_unlocked(self) -> Dict[str, Any]:
        """Read sync metadata JSON (caller holds lock when mutating)."""
        if not self.meta_path.exists():
            return {"version": 1, "series": {}}
        try:
            data = json.loads(self.meta_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("version", 1)
                data.setdefault("series", {})
                return data
        except Exception as exc:
            logger.warning(f"Failed reading macro metadata {self.meta_path}: {exc}")
        return {"version": 1, "series": {}}

    def sync_series(
        self,
        series_id: str,
        start_date: Any = _DEFAULT_START_DATE,
        end_date: Any = "now",
        force: bool = False,
    ) -> Dict[str, Any]:
        """Fetch, merge, and atomically store one canonical macro series."""
        sid = series_id.strip().upper()
        spec = MACRO_SERIES_SPECS.get(sid)
        if spec is None:
            raise ValueError(f"Unknown macro series_id: {series_id!r}")
        start_dt = normalize_to_naive_utc(start_date, to_pydatetime=True)
        end_dt = normalize_to_naive_utc(end_date, to_pydatetime=True)
        target_path = self._series_parquet_path(sid)

        self.macro_dir.mkdir(parents=True, exist_ok=True)
        effective_start = start_dt
        existing_df = _empty_series_df()
        if target_path.exists() and not force:
            existing_df = pl.read_parquet(target_path).cast(MACRO_PARQUET_SCHEMA)
            if not existing_df.is_empty():
                max_obs = existing_df["obs_date"].max()
                min_obs = existing_df["obs_date"].min()
                if min_obs is not None and min_obs <= start_dt and max_obs is not None:
                    # Re-fetch a 14-day overlap to capture recent provider revisions.
                    overlap_start = max_obs - timedelta(days=14)
                    if overlap_start > effective_start:
                        effective_start = overlap_start

        fetched_df, source_used = self._fetch_series(spec, effective_start, end_dt)
        with FileLock(str(self.lock_path)):
            if not existing_df.is_empty() and not force:
                disk_df = (
                    pl.read_parquet(target_path).cast(MACRO_PARQUET_SCHEMA)
                    if target_path.exists()
                    else _empty_series_df()
                )
            else:
                disk_df = _empty_series_df()
            if disk_df.is_empty() and fetched_df.is_empty():
                merged = _empty_series_df()
            elif disk_df.is_empty():
                merged = fetched_df
            elif fetched_df.is_empty():
                merged = disk_df
            else:
                merged = (
                    pl.concat([disk_df, fetched_df])
                    .unique(subset=["obs_date"], keep="last")
                    .sort("obs_date")
                )
            _atomic_write_parquet(merged, target_path)
            now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
            entry = {
                "series_id": sid,
                "row_count": int(merged.height),
                "min_obs_date": (
                    merged["obs_date"].min().isoformat() if merged.height > 0 else None
                ),
                "max_obs_date": (
                    merged["obs_date"].max().isoformat() if merged.height > 0 else None
                ),
                "max_available_at_utc": (
                    merged["available_at_utc"].max().isoformat()
                    if merged.height > 0
                    else None
                ),
                "pub_lag_hours": spec.pub_lag_hours,
                "source_used": source_used,
                "synced_at_utc": now_utc.isoformat(),
            }
            meta = self._load_meta_unlocked()
            meta["series"][sid] = entry
            meta["updated_at_utc"] = now_utc.isoformat()
            _atomic_write_json(meta, self.meta_path)
        self._invalidate_caches()
        return entry

    def sync_all(
        self,
        start_date: Any = _DEFAULT_START_DATE,
        end_date: Any = "now",
        series_ids: Optional[Sequence[str]] = None,
        force: bool = False,
    ) -> Dict[str, Dict[str, Any]]:
        """Sync all (or selected) canonical macro series into LocalDB/macro/."""
        selected = (
            [s.strip().upper() for s in series_ids]
            if series_ids
            else list(MACRO_SERIES_SPECS.keys())
        )
        results: Dict[str, Dict[str, Any]] = {}
        for sid in selected:
            try:
                results[sid] = self.sync_series(
                    sid, start_date=start_date, end_date=end_date, force=force
                )
            except Exception as exc:
                logger.error(f"Failed syncing macro series {sid}: {exc}")
                results[sid] = {"series_id": sid, "error": str(exc)}
        return results

    def sync_if_stale(
        self,
        max_age_hours: float = 12.0,
        start_date: Any = _DEFAULT_START_DATE,
        series_ids: Optional[Sequence[str]] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Sync only series that are missing or older than ``max_age_hours``."""
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        meta = self._load_meta_unlocked().get("series", {})
        selected = (
            [s.strip().upper() for s in series_ids]
            if series_ids
            else list(MACRO_SERIES_SPECS.keys())
        )
        stale: List[str] = []
        for sid in selected:
            path = self._series_parquet_path(sid)
            info = meta.get(sid)
            if not path.exists() or not isinstance(info, dict):
                stale.append(sid)
                continue
            synced_str = info.get("synced_at_utc")
            if not synced_str:
                stale.append(sid)
                continue
            synced_dt = normalize_to_naive_utc(synced_str, to_pydatetime=True)
            age_hours = (now_utc - synced_dt).total_seconds() / 3600.0
            if age_hours >= float(max_age_hours):
                stale.append(sid)
        if not stale:
            return {}
        return self.sync_all(start_date=start_date, series_ids=stale)

    def load_raw_series(self, series_id: str) -> pl.DataFrame:
        """Load one raw macro series DataFrame (cached in memory, naive UTC)."""
        sid = series_id.strip().upper()
        if sid in self._series_cache:
            return self._series_cache[sid]
        path = self._series_parquet_path(sid)
        if not path.exists():
            df = _empty_series_df()
        else:
            df = (
                pl.read_parquet(path)
                .cast(MACRO_PARQUET_SCHEMA)
                .with_columns(
                    pl.col("obs_date").dt.replace_time_zone(None),
                    pl.col("available_at_utc").dt.replace_time_zone(None),
                )
                .sort("obs_date")
            )
        self._series_cache[sid] = df
        return df

    def status(self) -> Dict[str, Any]:
        """Return summary status for all canonical macro series on disk."""
        meta_series = self._load_meta_unlocked().get("series", {})
        series_status: Dict[str, Dict[str, Any]] = {}
        for sid, spec in MACRO_SERIES_SPECS.items():
            path = self._series_parquet_path(sid)
            exists = path.exists()
            info = meta_series.get(sid, {})
            row_count = int(info.get("row_count", 0))
            min_obs = info.get("min_obs_date")
            max_obs = info.get("max_obs_date")
            max_avail = info.get("max_available_at_utc")
            if exists and row_count == 0:
                df = self.load_raw_series(sid)
                row_count = int(df.height)
                if row_count > 0:
                    min_obs = df["obs_date"].min().isoformat()
                    max_obs = df["obs_date"].max().isoformat()
                    max_avail = df["available_at_utc"].max().isoformat()
            series_status[sid] = {
                "exists": exists,
                "row_count": row_count,
                "min_obs_date": min_obs,
                "max_obs_date": max_obs,
                "max_available_at_utc": max_avail,
                "pub_lag_hours": spec.pub_lag_hours,
                "source_used": info.get("source_used"),
                "synced_at_utc": info.get("synced_at_utc"),
                "description": spec.description,
            }
        return {
            "macro_dir": str(self.macro_dir),
            "fred_key_configured": self.fred_api_key is not None,
            "series": series_status,
        }

    def get_raw_asof(
        self,
        as_of: Any,
        series_ids: Optional[Sequence[str]] = None,
    ) -> Dict[str, Optional[Dict[str, Any]]]:
        """Return the latest causal observation (available_at_utc <= as_of)."""
        ts_naive = normalize_to_naive_utc(as_of, to_pydatetime=True)
        selected = (
            [s.strip().upper() for s in series_ids]
            if series_ids
            else list(MACRO_SERIES_SPECS.keys())
        )
        out: Dict[str, Optional[Dict[str, Any]]] = {}
        for sid in selected:
            df = self.load_raw_series(sid)
            if df.is_empty():
                out[sid] = None
                continue
            eligible = df.filter(pl.col("available_at_utc") <= ts_naive).sort(
                "available_at_utc"
            )
            if eligible.is_empty():
                out[sid] = None
                continue
            row = eligible.tail(1).to_dicts()[0]
            out[sid] = {
                "obs_date": row["obs_date"].isoformat(),
                "available_at_utc": row["available_at_utc"].isoformat(),
                "value": float(row["value"]),
            }
        return out

    def _build_causal_tables(self) -> Tuple[pl.DataFrame, pl.DataFrame]:
        """Build cached (eod_stats, raw_available_tables) for causal asof joins."""
        if self._panel_cache is not None:
            return self._panel_cache

        raw_map: Dict[str, pl.DataFrame] = {}
        min_date: Optional[datetime] = None
        max_date: Optional[datetime] = None
        for sid in _REQUIRED_FEATURE_SERIES:
            df = self.load_raw_series(sid)
            raw_map[sid] = df
            if not df.is_empty():
                d_min = df["obs_date"].min()
                d_max = df["obs_date"].max()
                if min_date is None or d_min < min_date:
                    min_date = d_min
                if max_date is None or d_max > max_date:
                    max_date = d_max

        if min_date is None or max_date is None:
            empty_eod = pl.DataFrame(schema={"eod_ts": pl.Datetime("us")})
            empty_raw = pl.DataFrame(schema={"available_at_utc": pl.Datetime("us")})
            self._panel_cache = (empty_eod, empty_raw)
            return self._panel_cache

        # Build business-day EOD (22:00 UTC) timeline covering full raw history.
        all_days = pl.datetime_range(
            min_date, max_date + timedelta(days=2), interval="1d", eager=True
        )
        eod_df = (
            pl.DataFrame({"obs_date": all_days})
            .filter(pl.col("obs_date").dt.weekday() <= 5)
            .with_columns(
                (pl.col("obs_date") + pl.duration(hours=_EOD_UTC_HOUR))
                .cast(pl.Datetime("us"))
                .alias("eod_ts")
            )
            .select("eod_ts")
            .sort("eod_ts")
        )

        for sid in _REQUIRED_FEATURE_SERIES:
            sdf = raw_map[sid]
            if sdf.is_empty():
                eod_df = eod_df.with_columns(pl.lit(None, dtype=pl.Float64).alias(sid))
            else:
                right = (
                    sdf.select(["available_at_utc", "value"])
                    .rename({"available_at_utc": "eod_ts", "value": sid})
                    .unique(subset=["eod_ts"], keep="last")
                    .sort("eod_ts")
                )
                eod_df = eod_df.join_asof(right, on="eod_ts", strategy="backward")

        eod_df = eod_df.with_columns(
            (pl.col("US_2Y") - pl.col("DE_2Y")).alias("diff_2y"),
            (pl.col("US_10Y") - pl.col("DE_10Y")).alias("diff_10y"),
            (
                (pl.col("US_10Y") - pl.col("US_2Y"))
                - (pl.col("DE_10Y") - pl.col("DE_2Y"))
            ).alias("rel_slope"),
            (pl.col("US_2Y") - pl.col("US_3M")).alias("us_2y_3m"),
        )

        eod_stats = eod_df.with_columns(
            pl.col("diff_2y")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("diff_2y_mean60"),
            pl.col("diff_2y")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("diff_2y_std60"),
            pl.col("diff_2y").shift(5).alias("diff_2y_lag5"),
            pl.col("diff_2y").shift(20).alias("diff_2y_lag20"),
            pl.col("diff_10y")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("diff_10y_mean60"),
            pl.col("diff_10y")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("diff_10y_std60"),
            pl.col("rel_slope").shift(20).alias("rel_slope_lag20"),
            pl.col("US_10Y_REAL")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("us_real10y_mean60"),
            pl.col("US_10Y_REAL")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("us_real10y_std60"),
            pl.col("VIX")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("vix_mean60"),
            pl.col("VIX")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("vix_std60"),
            pl.col("US_BAA10Y")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("baa10y_mean60"),
            pl.col("US_BAA10Y")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("baa10y_std60"),
            pl.col("us_2y_3m")
            .rolling_mean(
                window_size=_ROLLING_Z_WINDOW, min_samples=_ROLLING_Z_MIN_SAMPLES
            )
            .alias("us_2y_3m_mean60"),
            pl.col("us_2y_3m")
            .rolling_std(
                window_size=_ROLLING_Z_WINDOW,
                min_samples=_ROLLING_Z_MIN_SAMPLES,
                ddof=1,
            )
            .alias("us_2y_3m_std60"),
        ).select([
            "eod_ts",
            "diff_2y_mean60",
            "diff_2y_std60",
            "diff_2y_lag5",
            "diff_2y_lag20",
            "diff_10y_mean60",
            "diff_10y_std60",
            "rel_slope_lag20",
            "us_real10y_mean60",
            "us_real10y_std60",
            "vix_mean60",
            "vix_std60",
            "baa10y_mean60",
            "baa10y_std60",
            "us_2y_3m_mean60",
            "us_2y_3m_std60",
        ]).sort("eod_ts")

        # Union of all exact publication timestamps for intraday raw lookups.
        pub_frames = [
            sdf.select("available_at_utc")
            for sdf in raw_map.values()
            if not sdf.is_empty()
        ]
        raw_timeline = (
            pl.concat(pub_frames)
            .unique()
            .sort("available_at_utc")
        )
        for sid in _REQUIRED_FEATURE_SERIES:
            sdf = raw_map[sid]
            if sdf.is_empty():
                raw_timeline = raw_timeline.with_columns(
                    pl.lit(None, dtype=pl.Float64).alias(sid)
                )
            else:
                right = (
                    sdf.select(["available_at_utc", "value"])
                    .rename({"value": sid})
                    .unique(subset=["available_at_utc"], keep="last")
                    .sort("available_at_utc")
                )
                raw_timeline = raw_timeline.join_asof(
                    right, on="available_at_utc", strategy="backward"
                )

        self._panel_cache = (eod_stats, raw_timeline)
        return self._panel_cache

    def get_macro_features_asof(
        self,
        timestamps: Union[Any, Sequence[Any]],
        return_dataframe: bool = False,
    ) -> Union[np.ndarray, pl.DataFrame]:
        """
        Compute the 9-scalar bounded ``[-1, 1]`` macro feature vector(s) causally.

        For every query timestamp ``T`` (normalized to naive UTC), each raw
        series leg uses the latest row with ``available_at_utc <= T``, and
        rolling 5D/20D/60D baselines use strictly completed daily EOD (22:00 UTC)
        snapshots with ``eod_ts <= T``.

        Parameters
        ----------
        timestamps : timestamp-like or sequence of timestamp-like
            Single timestamp (returns shape ``(9,)`` ``float32`` array) or
            sequence/Series of timestamps (returns shape ``(N, 9)`` ``float32``
            array in the original input order).
        return_dataframe : bool
            If True, return a Polars DataFrame containing ``timestamp`` plus
            the 9 feature columns in original input order.
        """
        is_single = (
            not isinstance(timestamps, (list, tuple, np.ndarray, pl.Series))
            and not hasattr(timestamps, "__iter__")
        ) or isinstance(timestamps, (str, bytes))
        raw_list = [timestamps] if is_single else list(timestamps)
        if not raw_list:
            empty_arr = np.zeros((0, len(MACRO_FEATURE_NAMES)), dtype=np.float32)
            if return_dataframe:
                schema: Dict[str, Any] = {"timestamp": pl.Datetime("us")}
                for name in MACRO_FEATURE_NAMES:
                    schema[name] = pl.Float32
                return pl.DataFrame(schema=schema)
            return empty_arr

        norm_ts = [normalize_to_naive_utc(t, to_pydatetime=True) for t in raw_list]
        q_df = (
            pl.DataFrame(
                {
                    "_ord": list(range(len(norm_ts))),
                    "timestamp": norm_ts,
                },
                schema={"_ord": pl.Int64, "timestamp": pl.Datetime("us")},
            )
            .sort("timestamp")
        )

        eod_stats, raw_timeline = self._build_causal_tables()
        if eod_stats.is_empty() or raw_timeline.is_empty():
            zeros = np.zeros(
                (len(norm_ts), len(MACRO_FEATURE_NAMES)), dtype=np.float32
            )
            if return_dataframe:
                data: Dict[str, Any] = {"timestamp": norm_ts}
                for name in MACRO_FEATURE_NAMES:
                    data[name] = np.zeros(len(norm_ts), dtype=np.float32)
                return pl.DataFrame(data)
            return zeros[0] if is_single else zeros

        joined = q_df.join_asof(
            raw_timeline.rename({"available_at_utc": "timestamp"}),
            on="timestamp",
            strategy="backward",
        ).join_asof(
            eod_stats.rename({"eod_ts": "timestamp"}),
            on="timestamp",
            strategy="backward",
        )

        joined = joined.with_columns(
            (pl.col("US_2Y") - pl.col("DE_2Y")).alias("cur_diff_2y"),
            (pl.col("US_10Y") - pl.col("DE_10Y")).alias("cur_diff_10y"),
            (
                (pl.col("US_10Y") - pl.col("US_2Y"))
                - (pl.col("DE_10Y") - pl.col("DE_2Y"))
            ).alias("cur_rel_slope"),
            (pl.col("US_2Y") - pl.col("US_3M")).alias("cur_us_2y_3m"),
            _zscore_expr("VIX", "vix_mean60", "vix_std60").alias("_z_vix"),
            _zscore_expr("US_BAA10Y", "baa10y_mean60", "baa10y_std60").alias(
                "_z_baa10y"
            ),
        )

        risk_blend = (
            pl.when(
                pl.col("_z_vix").is_not_null() & pl.col("_z_baa10y").is_not_null()
            )
            .then(0.5 * (pl.col("_z_vix") + pl.col("_z_baa10y")))
            .when(pl.col("_z_vix").is_not_null())
            .then(pl.col("_z_vix"))
            .when(pl.col("_z_baa10y").is_not_null())
            .then(pl.col("_z_baa10y"))
            .otherwise(None)
        )

        feat_df = joined.with_columns(
            _tanh_scaled_series(
                _zscore_expr("cur_diff_2y", "diff_2y_mean60", "diff_2y_std60"),
                3.0,
            ).alias("macro_spread_2y_z60"),
            _tanh_scaled_series(
                pl.col("cur_diff_2y") - pl.col("diff_2y_lag5"),
                0.25,
            ).alias("macro_spread_2y_mom5"),
            _tanh_scaled_series(
                pl.col("cur_diff_2y") - pl.col("diff_2y_lag20"),
                0.50,
            ).alias("macro_spread_2y_mom20"),
            _tanh_scaled_series(
                _zscore_expr("cur_diff_10y", "diff_10y_mean60", "diff_10y_std60"),
                3.0,
            ).alias("macro_spread_10y_z60"),
            _tanh_scaled_series(
                pl.col("cur_rel_slope") - pl.col("rel_slope_lag20"),
                0.40,
            ).alias("macro_rel_slope_mom20"),
            _tanh_scaled_series(
                _zscore_expr(
                    "US_10Y_REAL", "us_real10y_mean60", "us_real10y_std60"
                ),
                3.0,
            ).alias("macro_us_real10y_z60"),
            _tanh_scaled_series(
                pl.col("US_EFFR") - pl.col("ECB_DFR"),
                2.5,
            ).alias("macro_policy_carry"),
            _tanh_scaled_series(risk_blend, 3.0).alias("macro_risk_stress"),
            _tanh_scaled_series(
                _zscore_expr("cur_us_2y_3m", "us_2y_3m_mean60", "us_2y_3m_std60"),
                3.0,
            ).alias("macro_us_2y_3m_z60"),
            _tanh_scaled_series(pl.col("_z_vix"), 3.0).alias("macro_vix_z60"),
            _tanh_scaled_series(pl.col("_z_baa10y"), 3.0).alias(
                "macro_baa10y_z60"
            ),
        ).sort("_ord").select(["timestamp", *MACRO_FEATURE_NAMES])

        if return_dataframe:
            return feat_df

        arr = feat_df.select(list(MACRO_FEATURE_NAMES)).to_numpy().astype(
            np.float32, copy=False
        )
        arr = np.nan_to_num(arr, nan=0.0, posinf=1.0, neginf=-1.0)
        arr = np.clip(arr, -1.0, 1.0)
        return arr[0] if is_single else arr
