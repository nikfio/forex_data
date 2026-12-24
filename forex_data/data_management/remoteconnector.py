# -*- coding: utf-8 -*-
"""
Created on Sun Feb 23 00:02:36 2025

@author: fiora
"""

#
#     Module to connect to a database instance
#
#     Design constraint:
#
#         start with only support for polars, prefer lazyframe when possibile
#
#         read and write using polars dataframe or lazyframe
#         exec requests using SQL query language
#         OSS versions for windows required
#

import asyncio
import logging
import os
import re
from re import search
import shutil
import socket
import ssl
import struct
import sys
import threading
import time
import urllib3
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter
import zoneinfo
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from textwrap import dedent
from typing import Any, Callable, ClassVar, Dict, List, Optional, Tuple, Union
from uuid import uuid4
from zipfile import BadZipFile, ZipExtFile, ZipFile

from bs4 import BeautifulSoup
from filelock import FileLock, Timeout as FileLockTimeout
import pandas as pd
import polars as pl
from polars import (
    String as polars_string,
    col,
)
from polars.exceptions import ComputeError
import requests
from requests import Session
from attrs import define, field, validate, validators
from loguru import logger

try:
    import tick_vault
    from tick_vault import (
        download_range,
        read_tick_data,
        reload_config,
    )
    from tick_vault.constants import PIPET_SIZE_REGISTRY
    from tick_vault.metadata import MetadataDB
    HAS_TICK_VAULT = True
except ImportError:
    HAS_TICK_VAULT = False
    reload_config = None  # type: ignore[assignment]
    download_range = None  # type: ignore[assignment]
    read_tick_data = None  # type: ignore[assignment]
    PIPET_SIZE_REGISTRY = {}  # type: ignore[assignment]
    MetadataDB = None  # type: ignore[assignment]

from pyarrow import (
    int64 as pyarrow_int64,
    string as pyarrow_string,
    float32 as pyarrow_float32,
    BufferReader,
    csv as arrow_csv,
    compute as pc,
    schema,
    Table,
    duration,
    timestamp as pyarrow_timestamp
)

from .common import (
    DEFAULT_PATHS,
    PolarsDataFrame,
    PolarsLazyFrame,
    PolarsFloat32,
    DATE_FORMAT_SQL,
    TEMP_FOLDER,
    TEMP_CSV_FILE,
    SUPPORTED_DATA_FILES,
    SUPPORTED_DATA_ENGINES,
    DATA_COLUMN_NAMES,
    DATA_FILE_COLUMN_INDEX,
    COLUMN_NAME,
    DATE_FORMAT_HISTDATA_CSV,
    HISTDATA_URL_TICKDATA_TEMPLATE,
    HISTDATA_BASE_DOWNLOAD_METHOD,
    HISTDATA_BASE_DOWNLOAD_URL,
    MONTHS,
    DTYPE_DICT,
    PYARROW_DTYPE_DICT,
    POLARS_DTYPE_DICT,
    TWELVE_DATA_CHUNK_SIZE,
    TWELVE_DATA_FREE_TIER_MINUTE_RATE_LIMIT,
    TWELVE_DATA_PRO_MINUTE_RATE_LIMIT,
    TWELVEDATA_PROVIDER_PLAN_LIST,
    TICK_TIMEFRAME,
    TWELVE_DATA_TIMEFRAMES,
    TIINGO_PROVIDER,
    TIINGO_PROVIDER_PLAN_LIST,
    TIINGO_CHUNK_SIZE,
    TIINGO_TIMEFRAMES,
    CTRADER_PROVIDER,
    CTRADER_CHUNK_SIZE,
    CTRADER_PRICE_DIVISOR,
    CTRADER_TICK_REQ_MIN_INTERVAL_SEC,
    CTRADER_TICK_CACHE_MAX_HOURS,
    CTRADER_RATE_LIMIT_MAX_RETRIES,
    CTRADER_TIMEFRAMES,
    read_csv,
    PolarsDatetime,
    any_date_to_datetime64,
    normalize_to_naive_utc,
    business_days_data,
    reframe_data,
    TickerNotFoundError,
    TickerDataNotFoundError,
    TickerDataBadTypeException,
    get_attrs_names,
    collect_lazyframe,
)

from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import ProtoMessage
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAAccountAuthReq,
    ProtoOAAccountAuthRes,
    ProtoOAApplicationAuthReq,
    ProtoOAApplicationAuthRes,
    ProtoOAErrorRes,
    ProtoOAGetTickDataReq,
    ProtoOAGetTickDataRes,
    ProtoOAGetTrendbarsReq,
    ProtoOAGetTrendbarsRes,
    ProtoOASymbolsListReq,
    ProtoOASymbolsListRes,
)
from ctrader_open_api.messages.OpenApiModelMessages_pb2 import ProtoOATrendbarPeriod

from ..config import _apply_config


@define(kw_only=True, slots=True)
class RemoteConnector:

    # interface parameters
    data_path: Union[str, Path] = field(
        default=str(DEFAULT_PATHS.BASE_PATH),
        validator=validators.or_(
            validators.instance_of(str),
            validators.instance_of(Path)
        )
    )
    data_type: str = field(default='parquet',
                           validator=validators.in_(SUPPORTED_DATA_FILES))
    engine: str = field(default='polars_lazy',
                        validator=validators.in_(SUPPORTED_DATA_ENGINES))
    polars_gpu_engine: bool = field(default=False,
                                    validator=validators.instance_of(bool))
    volume_data: bool = field(default=False,
                              validator=validators.instance_of(bool))

    # internal parameters
    _tickers_years_info_filepath = field(default=Path('.'))
    _temporary_data_path = field(default=Path('.'))
    _temp_dir_lock: Any = field(default=None, init=False, repr=False)

    def __init__(self, **kwargs: Any) -> None:

        pass

    def __attrs_post_init__(self) -> None:
        if self._temporary_data_path != Path('.'):
            return

        # create data folder if not exists
        if not self.data_path or str(self.data_path).strip() in ('', '.'):
            self.data_path = Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
        else:
            self.data_path = Path(self.data_path).expanduser().resolve()

        if (
            not self.data_path.exists() or
            not self.data_path.is_dir()
        ):

            self.data_path.mkdir(parents=True,
                                 exist_ok=True)

        # Each instance gets its own unique temp subfolder under Temp/
        # so that parallel HistoricalManagerDB instances never share or
        # conflict on the same temporary directory.
        self._temporary_data_path = (
            self.data_path / TEMP_FOLDER / str(uuid4())
        )

        # remove any left over files in case of previous crash
        self.clear_temporary_folder()
        self._ensure_temporary_folder(exist_ok=False)

    def _acquire_temp_lock(self) -> None:
        """Hold a non-blocking OS lock for `_temporary_data_path` across active runs."""
        if self._temp_dir_lock is not None or self._temporary_data_path == Path('.'):
            return
        self._temporary_data_path.parent.mkdir(parents=True, exist_ok=True)
        lock = FileLock(f"{self._temporary_data_path}.lock")
        lock.acquire(timeout=0)
        self._temp_dir_lock = lock

    def _release_temp_lock(self) -> None:
        """Release and remove the OS lock file for `_temporary_data_path`."""
        lock = self._temp_dir_lock
        self._temp_dir_lock = None
        if lock is not None:
            try:
                lock.release()
            except Exception:
                pass
        if self._temporary_data_path != Path('.'):
            lock_path = Path(f"{self._temporary_data_path}.lock")
            if lock_path.exists():
                try:
                    lock_path.unlink()
                except OSError:
                    pass

    def _ensure_temporary_folder(self, exist_ok: bool = True) -> None:
        """Ensure `_temporary_data_path` exists and is lock-protected from orphan GC."""
        self._acquire_temp_lock()
        self._temporary_data_path.mkdir(parents=True, exist_ok=exist_ok)

    def connect(self) -> Any:
        """Connect to database - must be implemented by subclasses."""
        raise NotImplementedError("Subclasses must implement connect")

    def check_connection(self) -> bool:
        """Check database connection - must be implemented by subclasses."""
        raise NotImplementedError("Subclasses must implement check_connection")

    def clear_temporary_folder(self) -> None:
        try:
            tv_logger = logging.getLogger("tick_vault")
            for handler in list(tv_logger.handlers):
                if isinstance(handler, logging.FileHandler):
                    handler.close()
                    tv_logger.removeHandler(handler)
        except Exception:
            pass

        if self._temporary_data_path.exists():
            try:
                shutil.rmtree(self._temporary_data_path)
            except Exception as e:
                logger.bind(target='dukascopy').warning(
                    f"Failed to delete temporary directory {self._temporary_data_path}: {e}"
                )
        self._release_temp_lock()

        # Clean up any orphaned temp directories from previous crashed sessions
        # that are no longer lock-held by another live process and older than 15m.
        temp_root = self.data_path / TEMP_FOLDER
        if temp_root.exists() and temp_root.is_dir():
            now = time.time()
            for p in temp_root.iterdir():
                if p.is_dir() and p != self._temporary_data_path:
                    orphan_lock_path = Path(f"{p}.lock")
                    orphan_lock = FileLock(str(orphan_lock_path))
                    try:
                        orphan_lock.acquire(timeout=0)
                    except FileLockTimeout:
                        continue
                    try:
                        if now - p.stat().st_mtime > 900:
                            shutil.rmtree(p)
                    except Exception:
                        pass
                    finally:
                        try:
                            orphan_lock.release()
                        except Exception:
                            pass
                        if not p.exists() and orphan_lock_path.exists():
                            try:
                                orphan_lock_path.unlink()
                            except OSError:
                                pass
                elif p.is_file() and p.name.endswith(".lock"):
                    target_dir = temp_root / p.name[:-5]
                    if not target_dir.exists() and p != Path(f"{self._temporary_data_path}.lock"):
                        stale_lock = FileLock(str(p))
                        try:
                            stale_lock.acquire(timeout=0)
                        except FileLockTimeout:
                            continue
                        try:
                            stale_lock.release()
                            p.unlink()
                        except Exception:
                            pass

            try:
                # If the root temp directory is empty, remove it
                if not any(temp_root.iterdir()):
                    temp_root.rmdir()
            except Exception:
                pass

    @staticmethod
    def _build_realtime_default_data_path(connector_folder: str) -> Path:
        """Return default `<BASE_PATH>/RealtimeData/<connector_folder>` directory."""
        return (
            Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
            / DEFAULT_PATHS.REALTIME_DATA_FOLDER
            / connector_folder
        )

    @staticmethod
    def _resolve_realtime_data_path(
        raw_data_path: Union[str, Path],
        connector_folder: str,
        legacy_folders: Tuple[str, ...] = (),
    ) -> Path:
        """Resolve a realtime connector path under `<data_path>/RealtimeData/<connector_folder>`."""
        base_path = (
            Path(raw_data_path).expanduser().resolve()
            if raw_data_path and str(raw_data_path).strip() not in ("", ".")
            else Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
        )
        parts_lower = [part.lower() for part in base_path.parts]
        realtime_root_lower = DEFAULT_PATHS.REALTIME_DATA_FOLDER.lower()
        if realtime_root_lower in parts_lower:
            rt_idx = len(parts_lower) - 1 - parts_lower[::-1].index(realtime_root_lower)
            return Path(*base_path.parts[: rt_idx + 1]) / connector_folder

        legacy_names = {"realtime", *(name.lower() for name in legacy_folders)}
        if base_path.name.lower() in legacy_names:
            return (
                base_path.parent
                / DEFAULT_PATHS.REALTIME_DATA_FOLDER
                / connector_folder
            )

        return base_path / DEFAULT_PATHS.REALTIME_DATA_FOLDER / connector_folder

    def _configure_log_sink(self, target: str) -> Path:
        """Register a deduplicated rotating Loguru file sink under `<data_path>/log/<target>.log`."""
        log_dir = self.data_path / "log"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / f"{target}.log"

        handlers_to_remove = []
        for handler_id, handler in logger._core.handlers.items():
            if hasattr(handler, "_sink") and hasattr(handler._sink, "_path"):
                if str(handler._sink._path) == str(log_path):
                    handlers_to_remove.append(handler_id)

        for handler_id in handlers_to_remove:
            try:
                logger.remove(handler_id)
            except ValueError:
                pass

        logger.add(
            log_path,
            level="TRACE",
            rotation="5 MB",
            filter=lambda record: (
                target == record["extra"].get("target")
                and bool(record["extra"].get("target"))
            ),
        )
        return log_path

    def get_available_tickers(self) -> List[str]:
        """Get available tickers - must be implemented by subclasses."""
        raise NotImplementedError("Subclasses must implement get_available_tickers")

    def get_data(self, symbol: str, timeframe: str, start_date: str, end_date: str) -> PolarsLazyFrame:
        """Get data - must be implemented by subclasses."""
        raise NotImplementedError("Subclasses must implement get_data")

    def get_recent_data(self, symbol: str, timeframe: str, interval_window: timedelta) -> PolarsLazyFrame:
        """Get recent data - must be implemented by subclasses."""
        raise NotImplementedError("Subclasses must implement get_recent_data")

    def download_month_raw(
        self,
        ticker: str,
        year: int,
        month_num: int,
        engine: str = 'polars_lazy',
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """Download a single month of tick data from histdata.com and
        parse it into a DataFrame.

        Scrapes the download token from the histdata page, POSTs to
        the download endpoint to retrieve the ZIP archive, extracts
        the CSV content, and converts it to a DataFrame using the
        specified engine.

        Parameters
        ----------
        ticker : str
            The ticker symbol for the currency pair (e.g. 'EURUSD').
        year : int
            The year of the data to download (e.g. 2023).
        month_num : int
            The month number (1-12) of the data to download.
        engine : str, optional
            The DataFrame engine to use: 'pandas' for pandas.DataFrame
            or 'polars' for PolarsDataFrame. Defaults to 'polars'.

        Returns
        -------
        Union[PolarsDataFrame, PolarsLazyFrame]
            The tick data loaded into a DataFrame of the specified engine.
        """
        raise NotImplementedError("Subclasses must implement download_month_raw")


# HISTORICAL DATA CONNECTOR CLASS (histdata.com)


@define(kw_only=True, slots=True)
class HistDataConnector(RemoteConnector):
    """
    Connector class that encapsulates all HTTP interactions with histdata.com.

    Wraps connectivity checks, ticker list scraping, download token extraction,
    and monthly tick data ZIP downloads behind a single remote
    connector interface.
    """

    # interface parameters
    ssl_verify: bool = field(default=True, validator=validators.instance_of(bool))

    # internal parameters
    _session: Session = field(factory=Session)
    _tickers_cache: List[str] = field(factory=list,
                                      validator=validators.instance_of(list))

    def __init__(self, **kwargs: Any) -> None:

        _class_attributes_name = get_attrs_names(self, **kwargs)
        _not_assigned_attrs_index_mask = [True] * len(_class_attributes_name)

        if not _apply_config(
                self,
                kwargs,
                _class_attributes_name,
                _not_assigned_attrs_index_mask):

            # no config file is defined
            # call generated init
            self.__attrs_init__(**kwargs)  # type: ignore[attr-defined]

        else:

            self.__attrs_post_init__(**kwargs)

        validate(self)

    def __attrs_post_init__(self, **kwargs: Any) -> None:
        base_path = (
            Path(self.data_path).expanduser().resolve()
            if self.data_path
            else Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
        )
        if "historicaldata" not in [p.lower() for p in base_path.parts] and base_path.name.lower() != "histdata":
            self.data_path = base_path / DEFAULT_PATHS.HIST_DATA_FOLDER / "histdata"
        else:
            self.data_path = base_path

        super().__attrs_post_init__()

        self._configure_log_sink("histdata")
        self.connect()

    def connect(self) -> None:
        """Configure the requests session with SSL settings and retry adapter."""
        self._session = Session()
        self._session.verify = self.ssl_verify
        retry_strategy = Retry(
            total=3,
            connect=3,
            read=3,
            status=3,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["HEAD", "GET", "POST"]),
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)
        if not self.ssl_verify:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def check_connection(self) -> bool:
        """Test connectivity to histdata.com."""
        url = "https://www.histdata.com/download-free-forex-data/?/ascii/1-minute-bar-quotes"
        try:
            self._session.head(url, timeout=5)
            return True
        except Exception as e:
            logger.bind(target='histdata').error(
                f'Failed to connect to {url}: {e}')
            return False

    def get_available_tickers(self) -> List[str]:
        """
        Scrape available tickers from histdata.com.

        Results are cached after the first successful call on this instance.

        Returns
        -------
        List[str]
            Sorted, deduplicated list of ticker symbols
            (e.g. ['EURUSD', 'GBPUSD', ...]).
        """
        if self._tickers_cache:
            return self._tickers_cache

        url = "https://www.histdata.com/download-free-forex-data/?/ascii/1-minute-bar-quotes"

        try:
            self._session.head(url, timeout=5)
        except Exception as e:
            logger.bind(target='histdata').error(
                f'Failed to connect to {url}: {e}')
            return []

        try:
            response = self._session.get(url, timeout=(10, 60))
            response.raise_for_status()
            soup = BeautifulSoup(response.content, 'html.parser')

            tickers = []
            # Tickers are typically in links that lead to the pair's specific page
            for link in soup.find_all('a', href=True):
                href = link['href']
                # Pattern check based on the observed links
                if "/ascii/1-minute-bar-quotes/" in href:
                    parts = href.split('/')
                    ticker = parts[-1]
                    # Validate it's a valid ticker (usually 6 chars like EURUSD)
                    if ticker and len(ticker) >= 6:
                        tickers.append(ticker.upper())

            self._tickers_cache = sorted(list(set(tickers)))
            return self._tickers_cache

        except Exception as e:
            logger.bind(target='histdata').error(
                f'Failed to retrieve tickers from HistData: {e}')
            return []

    def download_month_raw(
        self,
        ticker: str,
        year: int,
        month_num: int,
        engine: str = 'polars_lazy',
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Download a single month of tick data from histdata.com and
        parse it into a DataFrame.

        Scrapes the download token from the histdata page, POSTs to
        the download endpoint to retrieve the ZIP archive, extracts
        the CSV content, and converts it to a DataFrame using the
        specified engine.

        Parameters
        ----------
        ticker : str
            Forex pair symbol (e.g. 'eurusd').
        year : int
            Data year.
        month_num : int
            Month number (1-12).
        engine : str
            DataFrame engine to use for parsing.
            One of 'pandas', 'pyarrow', 'polars', 'polars_lazy'.

        Returns
        -------
        Union[PolarsDataFrame, PolarsLazyFrame]
            Parsed tick data DataFrame with columns:
            timestamp, ask, bid, vol, p.

        Raises
        ------
        TickerNotFoundError
            If the download token cannot be scraped (ticker not supported).
        TickerDataBadTypeException
            If the downloaded content is not a valid ZIP file.
        TickerDataNotFoundError
            If the ZIP archive contents cannot be extracted.
        TickerDataInvalidException
            If the extracted file type is unexpected.
        """

        self._ensure_temporary_folder(exist_ok=True)

        try:
            temp_filepath = str(
                self._temporary_data_path /
                (f'{ticker}_' +
                 f'{year}_' +
                 f'{MONTHS[month_num - 1]}_' +
                 TEMP_CSV_FILE)
            )

            url = HISTDATA_URL_TICKDATA_TEMPLATE.format(
                ticker=ticker.lower(),
                year=year,
                month_num=month_num
            )
            r = self._session.get(url, timeout=(10, 60))

            token = None
            try:
                token = search('id="tk" value="(.*?)"', r.text).groups()[0]
            except AttributeError:
                logger.bind(target='histdata').critical(
                    f'token value was not found scraping '
                    f'url {url}: {ticker} not existing or'
                    f'not supported by histdata.com: {ticker} - '
                    f'{year}-{MONTHS[month_num - 1]}')

            # If exception was caught, token will still be None
            if token is None:
                raise TickerNotFoundError(
                    f"Ticker {ticker} not found or not supported by histdata.com")

            headers = {'Referer': url}
            data = {
                'tk': token,
                'date': year,
                'datemonth': "%d%02d" % (year, month_num),
                'platform': 'ASCII',
                'timeframe': 'T',
                'fxpair': ticker
            }

            # logger trace ticker year and month specifed are being downloaded
            logger.bind(target='histdata').trace(
                f'{ticker} - {year} - {MONTHS[month_num - 1]}: downloading')
            r = self._session.request(
                HISTDATA_BASE_DOWNLOAD_METHOD,
                HISTDATA_BASE_DOWNLOAD_URL,
                data=data,
                headers=headers,
                stream=True,
                timeout=(10, 60),
            )

            bio = BytesIO()

            # write content to stream
            bio.write(r.content)

            try:
                zf = ZipFile(bio)
            except BadZipFile as e:
                # here will be a warning log
                logger.bind(target='histdata').error(
                    dedent(f'''Data {ticker} - {year} - {MONTHS[month_num - 1]}: {e}
                               url: {url}'''))
                raise TickerDataBadTypeException(
                    dedent(f'''Data {ticker} - {year} - {MONTHS[month_num - 1]} BadZipFile error: {e}
                               url: {url}'''))
            else:
                # extract and parse zip file content
                try:
                    ExtFile = zf.open(zf.namelist()[0])
                except Exception as e:
                    logger.bind(target='histdata').error(
                        f'{ticker} - {year} - {MONTHS[month_num - 1]}: '
                        f'not found or invalid download: {e}')
                    raise TickerDataNotFoundError(
                        f"Data {ticker} - {year} - {MONTHS[month_num - 1]} not found or not supported by histdata.com")
                else:
                    if isinstance(ExtFile, ZipExtFile):
                        return self._raw_zipfile_to_df(
                            ExtFile, temp_filepath, engine=engine
                        )
                    else:
                        logger.bind(target='histdata').error(
                            f'{ticker} - {year} - {MONTHS[month_num - 1]}: '
                            f'data type not expected')
                        raise TickerDataBadTypeException(
                            f"Data {ticker} - {year} - {MONTHS[month_num - 1]} type not expected")
        finally:
            self.clear_temporary_folder()

    def _raw_zipfile_to_df(
        self,
        raw_file: ZipExtFile,
        temp_filepath: str,
        engine: str = 'polars'
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Convert a raw ZIP-extracted file to a DataFrame.

        Handles engine-specific parsing for pandas, pyarrow, polars,
        and polars_lazy engines. Computes the 'p' (mid-price) column
        and performs deduplication and business-day filtering.

        Parameters
        ----------
        raw_file : ZipExtFile
            The opened file from the downloaded ZIP archive.
        temp_filepath : str
            Path for temporary CSV file used during parsing.
        engine : str, optional
            DataFrame engine to use, by default 'polars'.

        Returns
        -------
        Union[PolarsDataFrame, PolarsLazyFrame]
            Parsed tick data DataFrame.
        """
        if engine == 'pandas':

            # pandas with python engine can read a runtime opened
            # zip file

            df = read_csv(
                'pandas',
                raw_file,
                sep=',',
                names=[COLUMN_NAME.TIMESTAMP, COLUMN_NAME.ASK, COLUMN_NAME.BID, COLUMN_NAME.VOLUME],
                dtype={COLUMN_NAME.ASK: 'float32', COLUMN_NAME.BID: 'float32', COLUMN_NAME.VOLUME: 'float32'},
                parse_dates=[0],
                date_format=DATE_FORMAT_HISTDATA_CSV,
                engine='c'
            )

            # Localize and convert timezone from America/New_York (EST/EDT) to UTC
            df[COLUMN_NAME.TIMESTAMP] = (
                pd.to_datetime(df[COLUMN_NAME.TIMESTAMP])
                .dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT')
                .dt.tz_convert('UTC')
                .dt.tz_localize(None)
            )
            df = df.dropna(subset=[COLUMN_NAME.TIMESTAMP])

            # calculate ask_volume, bid_volume, vwmp
            df[COLUMN_NAME.ASK_VOLUME] = 0.0
            df[COLUMN_NAME.BID_VOLUME] = 0.0
            df[COLUMN_NAME.VWMP] = (df[COLUMN_NAME.ASK] + df[COLUMN_NAME.BID]) / 2

            # select columns matching TICK_DATA schema
            df = df[DATA_COLUMN_NAMES.TICK_DATA]

        elif engine == 'pyarrow':

            buf = BufferReader(raw_file.read())

            if (
                Path(temp_filepath).exists() and
                Path(temp_filepath).is_file()
            ):

                Path(temp_filepath).unlink(missing_ok=True)

            else:

                # create temporary files directory if not present
                tempdir_path = Path(temp_filepath).parent
                tempdir_path.mkdir(exist_ok=True)

            # download buffer to file
            buf.download(temp_filepath)

            # use pyarrow native options
            read_opts = arrow_csv.ReadOptions(
                use_threads=True,
                column_names=[COLUMN_NAME.TIMESTAMP, COLUMN_NAME.ASK, COLUMN_NAME.BID, COLUMN_NAME.VOLUME]
            )

            parse_opts = arrow_csv.ParseOptions(
                delimiter=','
            )

            modtypes = {
                COLUMN_NAME.TIMESTAMP: pyarrow_string(),
                COLUMN_NAME.ASK: pyarrow_float32(),
                COLUMN_NAME.BID: pyarrow_float32(),
                COLUMN_NAME.VOLUME: pyarrow_float32()
            }

            convert_opts = arrow_csv.ConvertOptions(
                column_types=modtypes
            )

            # at first read file with timestamp as a string
            df = read_csv(
                'pyarrow',
                temp_filepath,
                read_options=read_opts,
                parse_options=parse_opts,
                convert_options=convert_opts
            )

            # convert timestamp string array to pyarrow timestamp('ms')
            mod_format = DATE_FORMAT_HISTDATA_CSV.removesuffix('%f')
            ts2 = pc.strptime(pc.utf8_slice_codeunits(
                df[COLUMN_NAME.TIMESTAMP], 0, 15), format=mod_format, unit="ms")
            d = pc.utf8_slice_codeunits(df[COLUMN_NAME.TIMESTAMP],
                                        15,
                                        99).cast(pyarrow_int64()).cast(duration("ms"))
            timecol = pc.add(ts2, d)

            # Localize and convert timezone from America/New_York (EST/EDT) to UTC
            timecol_aware = pc.assume_timezone(timecol, 'America/New_York', ambiguous='earliest', nonexistent='earliest')
            timecol_utc = pc.cast(timecol_aware, pyarrow_timestamp('ms', tz='UTC'))
            timecol = pc.cast(timecol_utc, pyarrow_timestamp('ms', tz=None))

            # calculate ask_volume, bid_volume, vwmp
            ask_volume = pc.cast(pc.multiply(df[COLUMN_NAME.VOLUME], 0.0), pyarrow_float32())
            bid_volume = pc.cast(pc.multiply(df[COLUMN_NAME.VOLUME], 0.0), pyarrow_float32())
            vwmp = pc.divide(
                pc.add_checked(df[COLUMN_NAME.ASK], df[COLUMN_NAME.BID]),
                2
            )

            # aggregate in a new table matching pyarrow schema
            df = Table.from_arrays(
                [
                    timecol,
                    df[COLUMN_NAME.ASK],
                    df[COLUMN_NAME.BID],
                    ask_volume,
                    bid_volume,
                    vwmp
                ],
                schema=schema(PYARROW_DTYPE_DICT.TIME_TICK_DTYPE.copy().items())
            )

        elif engine == 'polars':

            # download to temporary csv file
            buf = BufferReader(raw_file.read())

            if (
                Path(temp_filepath).exists() and
                Path(temp_filepath).is_file()
            ):

                Path(temp_filepath).unlink(missing_ok=True)

            else:

                # create temporary files directory if not present
                tempdir_path = Path(temp_filepath).parent
                tempdir_path.mkdir(exist_ok=True)

            buf.download(temp_filepath)

            try:
                # Fast path: try reading directly as Float32
                raw_file_dtypes = {
                    COLUMN_NAME.TIMESTAMP: polars_string,
                    COLUMN_NAME.ASK: PolarsFloat32,
                    COLUMN_NAME.BID: PolarsFloat32,
                    COLUMN_NAME.VOLUME: PolarsFloat32
                }

                df = read_csv(
                    'polars',
                    temp_filepath,
                    separator=',',
                    has_header=False,
                    new_columns=[COLUMN_NAME.TIMESTAMP, COLUMN_NAME.ASK, COLUMN_NAME.BID, COLUMN_NAME.VOLUME],
                    schema_overrides=raw_file_dtypes,
                    use_pyarrow=True
                )
                df = df.with_columns(
                    col(COLUMN_NAME.TIMESTAMP).str.strptime(
                        PolarsDatetime('ms'),
                        format=DATE_FORMAT_HISTDATA_CSV
                    )
                )

            except Exception as e:

                logger.bind(target='histdata').warning(f'Occurred Exception: {type(e).__name__} - {e}.'
                                                       'Trying remove trailing spaces method')

                # Safe path: fallback to parsing all as String, stripping whitespace, and casting
                df = read_csv(
                    'polars',
                    temp_filepath,
                    separator=',',
                    has_header=False,
                    schema={
                        'column_1': polars_string,
                        'column_2': polars_string,
                        'column_3': polars_string,
                        'column_4': polars_string
                    }
                )
                df = df.rename({
                    'column_1': COLUMN_NAME.TIMESTAMP,
                    'column_2': COLUMN_NAME.ASK,
                    'column_3': COLUMN_NAME.BID,
                    'column_4': COLUMN_NAME.VOLUME
                })
                df = df.with_columns([
                    col(COLUMN_NAME.TIMESTAMP).str.strptime(
                        PolarsDatetime('ms'),
                        format=DATE_FORMAT_HISTDATA_CSV
                    ),
                    col(COLUMN_NAME.ASK).str.strip_chars().cast(PolarsFloat32),
                    col(COLUMN_NAME.BID).str.strip_chars().cast(PolarsFloat32),
                    col(COLUMN_NAME.VOLUME).str.strip_chars().cast(PolarsFloat32)
                ])

            # Localize and convert timezone from America/New_York (EST/EDT) to UTC
            df = df.with_columns(
                col(COLUMN_NAME.TIMESTAMP)
                .dt.replace_time_zone('America/New_York', ambiguous='earliest', non_existent='null')
                .dt.convert_time_zone('UTC')
                .dt.replace_time_zone(None)
            ).filter(col(COLUMN_NAME.TIMESTAMP).is_not_null())

            # calculate ask_volume, bid_volume, vwmp
            df = df.with_columns([
                (col(COLUMN_NAME.VOLUME) * 0.0).alias(COLUMN_NAME.ASK_VOLUME),
                (col(COLUMN_NAME.VOLUME) * 0.0).alias(COLUMN_NAME.BID_VOLUME),
                ((col(COLUMN_NAME.ASK) + col(COLUMN_NAME.BID)) / 2).alias(COLUMN_NAME.VWMP)
            ])

            # final cast to standard dtypes
            df = df.select(DATA_COLUMN_NAMES.TICK_DATA).cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)

            # clean duplicated timestamps rows, keep first by default
            df = df.unique(subset=[COLUMN_NAME.TIMESTAMP],
                           keep='first')

            # remove business days
            df = business_days_data(df)

        elif engine == 'polars_lazy':

            # download to temporary csv file
            buf = BufferReader(raw_file.read())

            if (
                Path(temp_filepath).exists() and
                Path(temp_filepath).is_file()
            ):

                Path(temp_filepath).unlink(missing_ok=True)

            else:

                # create temporary files directory if not present
                tempdir_path = Path(temp_filepath).parent
                tempdir_path.mkdir(exist_ok=True)

            # download buffer to file
            buf.download(temp_filepath)

            try:
                # Fast path: try reading directly as Float32
                raw_file_dtypes = {
                    COLUMN_NAME.TIMESTAMP: polars_string,
                    COLUMN_NAME.ASK: PolarsFloat32,
                    COLUMN_NAME.BID: PolarsFloat32,
                    COLUMN_NAME.VOLUME: PolarsFloat32
                }

                df = read_csv(
                    'polars_lazy',
                    temp_filepath,
                    separator=',',
                    has_header=False,
                    new_columns=[COLUMN_NAME.TIMESTAMP, COLUMN_NAME.ASK, COLUMN_NAME.BID, COLUMN_NAME.VOLUME],
                    schema_overrides=raw_file_dtypes
                )
                df = df.with_columns(
                    col(COLUMN_NAME.TIMESTAMP).str.strptime(
                        PolarsDatetime('ms'),
                        format=DATE_FORMAT_HISTDATA_CSV
                    )
                )
                df = collect_lazyframe(df, self.polars_gpu_engine).lazy()

            except Exception as e:
                logger.bind(target='histdata').warning(f'Occurred Exception: {type(e).__name__}\n'
                                                       f' {e}. \n'
                                                       'Trying remove trailing spaces method')
                # Safe path: fallback to parsing all as String, stripping whitespace, and casting
                df = read_csv(
                    'polars_lazy',
                    temp_filepath,
                    separator=',',
                    has_header=False,
                    schema={
                        'column_1': polars_string,
                        'column_2': polars_string,
                        'column_3': polars_string,
                        'column_4': polars_string
                    }
                )
                df = df.rename({
                    'column_1': COLUMN_NAME.TIMESTAMP,
                    'column_2': COLUMN_NAME.ASK,
                    'column_3': COLUMN_NAME.BID,
                    'column_4': COLUMN_NAME.VOLUME
                })
                df = df.with_columns([
                    col(COLUMN_NAME.TIMESTAMP).str.strptime(
                        PolarsDatetime('ms'),
                        format=DATE_FORMAT_HISTDATA_CSV
                    ),
                    col(COLUMN_NAME.ASK).str.strip_chars().cast(PolarsFloat32),
                    col(COLUMN_NAME.BID).str.strip_chars().cast(PolarsFloat32),
                    col(COLUMN_NAME.VOLUME).str.strip_chars().cast(PolarsFloat32)
                ])
                df = collect_lazyframe(df, self.polars_gpu_engine).lazy()

            # Localize and convert timezone from America/New_York (EST/EDT) to UTC
            df = df.with_columns(
                col(COLUMN_NAME.TIMESTAMP)
                .dt.replace_time_zone('America/New_York', ambiguous='earliest', non_existent='null')
                .dt.convert_time_zone('UTC')
                .dt.replace_time_zone(None)
            ).filter(col(COLUMN_NAME.TIMESTAMP).is_not_null())

            # calculate ask_volume, bid_volume, vwmp
            df = df.with_columns([
                (col(COLUMN_NAME.VOLUME) * 0.0).alias(COLUMN_NAME.ASK_VOLUME),
                (col(COLUMN_NAME.VOLUME) * 0.0).alias(COLUMN_NAME.BID_VOLUME),
                ((col(COLUMN_NAME.ASK) + col(COLUMN_NAME.BID)) / 2).alias(COLUMN_NAME.VWMP)
            ])

            # final cast to standard dtypes
            df = df.select(DATA_COLUMN_NAMES.TICK_DATA).cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)

            # clean duplicated timestamps rows, keep first by default
            df = df.unique(subset=[COLUMN_NAME.TIMESTAMP],
                           keep='first')

            # remove business days
            df = business_days_data(df)

        else:

            logger.bind(target='histdata').error(f'Engine {engine} is not supported')
            raise TypeError

        # return dataframe
        return df


class InterceptHandler(logging.Handler):
    """
    Standard logging Handler that intercepts log records and redirects
    them to Loguru, preserving caller location and extra target tagging.
    """

    def __init__(
        self, target: str = "dukascopy", level: int = logging.NOTSET
    ) -> None:
        super().__init__(level)
        self.target = target

    def emit(self, record: logging.LogRecord) -> None:
        try:
            level = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno

        depth = 2
        try:
            frame = sys._getframe(2)
            log_dir = os.path.dirname(logging.__file__)
            while frame and (
                frame.f_code.co_filename == logging.__file__
                or frame.f_code.co_filename.startswith(log_dir)
            ):
                if frame.f_back:
                    frame = frame.f_back
                    depth += 1
                else:
                    break
        except Exception:
            depth = 2

        logger.bind(target=self.target).opt(
            depth=depth, exception=record.exc_info
        ).log(level, record.getMessage())


@define(kw_only=True, slots=True)
class DukascopyConnector(RemoteConnector):
    """
    Connector class that encapsulates all HTTP interactions with Dukascopy's historical datafeed.

    Wraps connectivity checks, ticker registry, and tick data downloading via tick_vault library
    behind a single RemoteConnector-derived interface.
    """

    DEFAULT_DATA_FOLDER: ClassVar[str] = "dukascopy"

    # interface parameters
    ssl_verify: bool = field(default=True, validator=validators.instance_of(bool))

    # internal parameters
    _session: Session = field(factory=Session)
    _tickers_cache: List[str] = field(factory=list,
                                      validator=validators.instance_of(list))

    @classmethod
    def get_default_data_path(cls) -> Path:
        """Return default data directory for Dukascopy connector."""
        return (
            Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
            / DEFAULT_PATHS.HIST_DATA_FOLDER
            / cls.DEFAULT_DATA_FOLDER
        )

    def __init__(self, **kwargs: Any) -> None:

        _class_attributes_name = get_attrs_names(self, **kwargs)
        _not_assigned_attrs_index_mask = [True] * len(_class_attributes_name)

        if not _apply_config(
                self,
                kwargs,
                _class_attributes_name,
                _not_assigned_attrs_index_mask):

            # no config file is defined
            # call generated init
            self.__attrs_init__(**kwargs)  # type: ignore[attr-defined]

        else:

            self.__attrs_post_init__(**kwargs)

        validate(self)

    def __attrs_post_init__(self, **kwargs: Any) -> None:
        base_path = (
            Path(self.data_path).expanduser().resolve()
            if self.data_path
            else Path(DEFAULT_PATHS.BASE_PATH).expanduser().resolve()
        )
        if (
            "historicaldata" not in [p.lower() for p in base_path.parts]
            and base_path.name.lower() != self.DEFAULT_DATA_FOLDER
        ):
            self.data_path = (
                base_path / DEFAULT_PATHS.HIST_DATA_FOLDER / self.DEFAULT_DATA_FOLDER
            )
        else:
            self.data_path = base_path

        super().__attrs_post_init__()

        self._configure_log_sink("dukascopy")
        self._setup_tick_vault_logging()
        self.connect()

    def _setup_tick_vault_logging(self) -> None:
        """Configure tick_vault standard logger to route records through Loguru."""
        if not HAS_TICK_VAULT:
            return
        tv_logger = logging.getLogger("tick_vault")
        has_intercept = any(
            isinstance(h, InterceptHandler) for h in tv_logger.handlers
        )
        if not has_intercept:
            for h in list(tv_logger.handlers):
                if isinstance(h, logging.FileHandler):
                    h.close()
                tv_logger.removeHandler(h)
            tv_logger.addHandler(InterceptHandler(target="dukascopy"))
            tv_logger.setLevel(logging.DEBUG)
            tv_logger.propagate = False

    def connect(self) -> None:
        """Configure session and tick_vault base directory."""
        self._session = Session()
        self._session.verify = self.ssl_verify
        self._session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0.0.0 Safari/537.36"
            )
        })
        if not self.ssl_verify:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

        # Configure tick_vault if it's imported
        if HAS_TICK_VAULT and reload_config is not None:
            self._setup_tick_vault_logging()
            reload_config(
                base_directory=str(self.data_path),
                worker_per_proxy=3,
                fetch_max_retry_attempts=3,
            )
        else:
            logger.bind(target='dukascopy').warning("tick_vault is not installed. Please install it to use DukascopyConnector.")

    def check_connection(self) -> bool:
        """Test connectivity to dukascopy.com."""
        url = "https://www.dukascopy.com/swiss/english/marketwatch/historical/"
        try:
            response = self._session.head(url, timeout=30)
            if response.status_code == 200:
                return True
        except Exception:
            pass

        try:
            response = self._session.get(url, timeout=30)
            return response.status_code == 200
        except Exception as e:

            logger.bind(target='dukascopy').error(
                f'Failed to connect to {url}: {e}')
            return False

    def get_available_tickers(self) -> List[str]:
        """
        Get list of available tickers from tick_vault's registry and Dukascopy's tools page.

        Returns
        -------
        List[str]
            Sorted, deduplicated list of ticker symbols (e.g. ['BTCUSD', 'EURUSD', ...]).
        """
        if self._tickers_cache:
            return self._tickers_cache

        tickers_set = set()

        # 1. Add tickers from local tick_vault constants if available
        if HAS_TICK_VAULT and PIPET_SIZE_REGISTRY:
            for k in PIPET_SIZE_REGISTRY.keys():
                tickers_set.add(k.upper())
        else:
            logger.bind(target='dukascopy').warning("Failed to import pipet size registry from tick_vault.")

        # 2. Scrape tickers from Dukascopy tools page
        scrape_url = "https://www.dukascopy.com/swiss/english/marketwatch/historical/"
        try:
            response = self._session.get(scrape_url, timeout=30)

            if response.status_code == 200:
                soup = BeautifulSoup(response.content, 'html.parser')
                links = soup.find_all('a', href=re.compile(r'/charts/'))
                for link in links:
                    href = link.get('href', '')
                    match = re.search(r'/charts/([a-z]{3,6}-[a-z]{3,6})/?', href, re.IGNORECASE)
                    if match:
                        ticker = match.group(1).replace('-', '').upper()
                        tickers_set.add(ticker)
        except Exception as e:
            logger.bind(target='dukascopy').error(f"Failed to scrape tickers from Dukascopy website: {e}")

        self._tickers_cache = sorted(list(tickers_set))
        return self._tickers_cache

    def _pandas_ticks_to_polars(
        self,
        pandas_df: pd.DataFrame,
        engine: str = 'polars_lazy',
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """Convert tick_vault DataFrame to normalized TIME_TICK_DTYPE Polars frame."""
        if pandas_df is None or pandas_df.empty:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        pl_df = pl.from_pandas(pandas_df).lazy()
        pl_df = pl_df.rename({"time": COLUMN_NAME.TIMESTAMP})
        pl_df = pl_df.filter(
            (pl.col(COLUMN_NAME.ASK_VOLUME) > 0.0) &
            (pl.col(COLUMN_NAME.BID_VOLUME) > 0.0) &
            (pl.col(COLUMN_NAME.ASK) > 0.0) &
            (pl.col(COLUMN_NAME.BID) > 0.0)
        )
        total_vol = pl.col(COLUMN_NAME.ASK_VOLUME) + pl.col(COLUMN_NAME.BID_VOLUME)
        weighted_price = (
            pl.col(COLUMN_NAME.BID) * pl.col(COLUMN_NAME.ASK_VOLUME) +
            pl.col(COLUMN_NAME.ASK) * pl.col(COLUMN_NAME.BID_VOLUME)
        )
        pl_df = pl_df.with_columns([
            pl.col(COLUMN_NAME.ASK_VOLUME).cast(pl.Float32),
            pl.col(COLUMN_NAME.BID_VOLUME).cast(pl.Float32),
            (weighted_price / total_vol).cast(pl.Float32).alias(COLUMN_NAME.VWMP),
        ])
        pl_df = (
            pl_df.select(list(POLARS_DTYPE_DICT.TIME_TICK_DTYPE.keys()))
            .cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            .unique(subset=[COLUMN_NAME.TIMESTAMP], keep='first', maintain_order=True)
            .sort(COLUMN_NAME.TIMESTAMP)
        )
        pl_df = business_days_data(pl_df)
        return pl_df if engine == 'polars_lazy' else collect_lazyframe(pl_df, self.polars_gpu_engine)

    def download_range_raw(
        self,
        ticker: str,
        start_date: Any,
        end_date: Any,
        engine: str = 'polars',
        stop_event: Optional[threading.Event] = None,
        infinite_retries: bool = True,
        cooldown_retries: int = 2,
        max_retry_attempts: int = 3,
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """Download raw tick data from Dukascopy for an arbitrary UTC window."""
        ticker_upper = ticker.upper()
        if ticker_upper not in self.get_available_tickers():
            raise TickerNotFoundError(f"Ticker {ticker_upper} is not supported by Dukascopy.")
        if engine not in ('polars', 'polars_lazy'):
            raise ValueError(f"Unsupported engine: {engine}. Only 'polars' and 'polars_lazy' are supported.")
        if not HAS_TICK_VAULT or download_range is None or read_tick_data is None:
            raise RuntimeError("tick_vault is not installed.")

        start = normalize_to_naive_utc(start_date, to_pydatetime=True).replace(minute=0, second=0, microsecond=0)
        end = normalize_to_naive_utc(end_date, to_pydatetime=True)
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        if end > now_utc:
            end = now_utc
        if start >= end:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        self._ensure_temporary_folder(exist_ok=True)
        self._setup_tick_vault_logging()
        if reload_config is not None:
            reload_config(
                base_directory=str(self._temporary_data_path),
                worker_per_proxy=3,
                fetch_max_retry_attempts=max(int(max_retry_attempts), 0),
                fetch_infinite_retries=bool(infinite_retries),
                fetch_cooldown_retries=int(cooldown_retries),
            )

        try:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)

            dl_kwargs: Dict[str, Any] = {
                "symbol": ticker_upper,
                "start": start,
                "end": end,
            }
            if stop_event is not None:
                dl_kwargs["stop_event"] = stop_event

            try:
                loop.run_until_complete(download_range(**dl_kwargs))
            except Exception as dl_err:
                logger.bind(target='dukascopy').error(
                    f"Dukascopy download_range failed for {ticker_upper} [{start}, {end}]: {dl_err}"
                )
                raise

            pandas_df = read_tick_data(
                symbol=ticker_upper,
                start=start,
                end=end,
                strict=False,
            )
            return self._pandas_ticks_to_polars(pandas_df, engine=engine)
        finally:
            self.clear_temporary_folder()

    def download_month_raw(
        self,
        ticker: str,
        year: int,
        month_num: int,
        temp_filepath: str = '',
        engine: str = 'polars_lazy',
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        stop_event: Optional[threading.Event] = None,
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Downloads tick data for a specific year and month from Dukascopy using tick_vault.

        Parameters
        ----------
        ticker: str
            The currency pair (e.g., 'EURUSD').
        year: int
            Year of the data to download.
        month_num: int
            Month of the data (1-12).
        temp_filepath: str
            Optional temporary file path.
        engine: str
            Either 'polars' or 'polars_lazy'.
        start_date: Optional[datetime]
            Optional start datetime boundary (inclusive).
        end_date: Optional[datetime]
            Optional end datetime boundary (exclusive).

        Returns
        -------
        Union[PolarsDataFrame, PolarsLazyFrame]
            Polars DataFrame or LazyFrame with column names matching HistDataConnector.
        """
        # Input validation
        ticker_upper = ticker.upper()
        if ticker_upper not in self.get_available_tickers():
            raise TickerNotFoundError(f"Ticker {ticker_upper} is not supported by Dukascopy.")

        if not isinstance(year, int) or year < 2000 or year > datetime.now().year + 1:
            raise ValueError(f"Invalid year: {year}")

        if not isinstance(month_num, int) or month_num < 1 or month_num > 12:
            raise ValueError(f"Invalid month number: {month_num}")

        if engine not in ('polars', 'polars_lazy'):
            raise ValueError(f"Unsupported engine: {engine}. Only 'polars' and 'polars_lazy' are supported.")

        if not HAS_TICK_VAULT or download_range is None or read_tick_data is None:
            logger.bind(target='dukascopy').error("tick_vault is not installed. Cannot download data.")
            raise RuntimeError("tick_vault is not installed.")

        # Ensure temporary data path exists and reconfigure tick_vault to use it
        self._ensure_temporary_folder(exist_ok=True)
        self._setup_tick_vault_logging()
        if reload_config is not None:
            reload_config(
                base_directory=str(self._temporary_data_path),
                worker_per_proxy=3,
                fetch_max_retry_attempts=3,
            )

        try:
            # Determine start and end date for the month
            start = datetime(year, month_num, 1)
            if month_num == 12:
                end = datetime(year + 1, 1, 1)
            else:
                end = datetime(year, month_num + 1, 1)

            if start_date is not None:
                start = max(start, normalize_to_naive_utc(start_date, to_pydatetime=True))
            if end_date is not None:
                end = min(end, normalize_to_naive_utc(end_date, to_pydatetime=True))

            now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
            if end > now_utc:
                end = min(end, now_utc)

            # Round start down to the hour for chunk alignment
            start = start.replace(minute=0, second=0, microsecond=0)

            if start >= end:
                logger.bind(target='dukascopy').info(
                    f"Start time {start} >= end time {end} for {ticker_upper}. Nothing to download."
                )
                empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
                return empty_df.lazy() if engine == 'polars_lazy' else empty_df

            # Run async download process in the event loop
            logger.bind(target='dukascopy').info(f"Downloading {ticker_upper} for {year}-{month_num:02d}...")
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)

            dl_kwargs: Dict[str, Any] = {
                "symbol": ticker_upper,
                "start": start,
                "end": end,
            }
            if stop_event is not None:
                dl_kwargs["stop_event"] = stop_event

            try:
                loop.run_until_complete(download_range(**dl_kwargs))
            except (TimeoutError, asyncio.TimeoutError):
                logger.bind(target='dukascopy').warning(
                    f"Dukascopy download_range timed out for {ticker_upper} {year}-{month_num:02d} "
                    "(Dukascopy CDN unavailable/503); skipping month."
                )
                empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
                return empty_df.lazy() if engine == 'polars_lazy' else empty_df
            except Exception as dl_err:
                logger.bind(target='dukascopy').error(
                    f"Dukascopy download_range failed for {ticker_upper} {year}-{month_num:02d}: {dl_err}"
                )
                raise

            read_end = end
            if stop_event is not None and stop_event.is_set() and MetadataDB is not None:
                with MetadataDB() as mdb:
                    missing = mdb.find_not_attempted_chunks(ticker_upper, start, end)
                if missing:
                    read_end = min(end, missing[0].time.replace(tzinfo=None))

            if read_end <= start:
                empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
                return empty_df.lazy() if engine == 'polars_lazy' else empty_df

            # Read downloaded tick data into Pandas DataFrame
            logger.bind(target='dukascopy').info(f"Reading downloaded tick data for {ticker_upper}...")
            try:
                pandas_df = read_tick_data(
                    symbol=ticker_upper,
                    start=start,
                    end=read_end,
                    strict=False,
                )
            except (ValueError, RuntimeError) as read_err:
                if stop_event is not None and stop_event.is_set():
                    logger.bind(target='dukascopy').warning(
                        f"Partial tick recovery stopped with no readable range for {ticker_upper}: {read_err}"
                    )
                    empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
                    return empty_df.lazy() if engine == 'polars_lazy' else empty_df
                raise

            return self._pandas_ticks_to_polars(pandas_df, engine=engine)
        finally:
            self.clear_temporary_folder()

    def get_recent_data(
        self,
        symbol: str,
        timeframe: str,
        interval_window: timedelta,
        engine: str = 'polars_lazy'
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Fetches recent data relative to the current time minus the interval_window.

        Parameters
        ----------
        symbol: str
            The currency pair (e.g. 'EURUSD').
        timeframe: str
            The target timeframe (e.g. 'TICK', '1m', '5m').
        interval_window: timedelta
            The duration of data to fetch (e.g., timedelta(days=90)).
        engine: str
            Either 'polars' or 'polars_lazy'.

        Returns
        -------
        Union[PolarsDataFrame, PolarsLazyFrame]
            Polars DataFrame or LazyFrame containing recent data.
        """
        symbol_upper = symbol.upper()
        if symbol_upper not in self.get_available_tickers():
            raise TickerNotFoundError(f"Ticker {symbol_upper} is not supported by Dukascopy.")

        if engine not in ('polars', 'polars_lazy'):
            raise ValueError(f"Unsupported engine: {engine}. Only 'polars' and 'polars_lazy' are supported.")

        if not HAS_TICK_VAULT or download_range is None or read_tick_data is None:
            logger.bind(target='dukascopy').error("tick_vault is not installed. Cannot fetch recent data.")
            raise RuntimeError("tick_vault is not installed.")

        # Ensure temporary data path exists and reconfigure tick_vault to use it
        self._ensure_temporary_folder(exist_ok=True)
        self._setup_tick_vault_logging()
        if reload_config is not None:
            reload_config(
                base_directory=str(self._temporary_data_path),
                worker_per_proxy=3,
                fetch_max_retry_attempts=3,
            )

        try:
            # Subtract 2 hours from current UTC time because Dukascopy CDN historical files
            # are uploaded with some latency (usually up to 1-2 hours).
            end = datetime.now(timezone.utc) - timedelta(hours=2)

            # Roll back to Friday 21:00 UTC if the end time falls on a weekend.
            # Weekday: 0=Monday, ..., 4=Friday, 5=Saturday, 6=Sunday.
            # Market close: Friday 22:00 UTC. Market open: Sunday 22:00 UTC.
            wd = end.weekday()
            if (wd == 4 and end.hour >= 22) or (wd == 5) or (wd == 6 and end.hour < 22):
                days_to_subtract = {4: 0, 5: 1, 6: 2}[wd]
                end = end - timedelta(days=days_to_subtract)
                end = end.replace(hour=21, minute=0, second=0, microsecond=0)

                # In case the input end date is greater than the available range in the metadata DB,
                # use the last available date in the DB if one exists.
                if MetadataDB is not None:
                    try:
                        with MetadataDB() as db:
                            db._ensure_table_exists(symbol_upper)
                            table_name = db._get_table_name(symbol_upper)
                            cursor = db.conn.execute(
                                f"SELECT MAX(timestamp) FROM {table_name} WHERE has_data = 1"
                            )
                            row = cursor.fetchone()
                            if row and row[0] is not None:
                                last_available = datetime.fromtimestamp(row[0], tz=timezone.utc)
                                last_available_end = last_available
                                if end > last_available_end:
                                    end = last_available_end
                    except Exception as e:
                        logger.bind(target='dukascopy').debug(
                            f"Could not check metadata database for last available range: {e}"
                        )

            start = end - interval_window

            # Run async download process
            logger.bind(target='dukascopy').info(f"Downloading recent data for {symbol_upper} from {start} to {end}...")
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)

            try:
                loop.run_until_complete(download_range(symbol=symbol_upper, start=start, end=end))
            except Exception as dl_err:
                logger.bind(target='dukascopy').error(
                    f"Dukascopy recent download_range failed for {symbol_upper}: {dl_err}"
                )
                raise

            # Read downloaded tick data
            pandas_df = read_tick_data(symbol=symbol_upper, start=start, end=end, strict=False)

            if pandas_df.empty:
                logger.bind(target='dukascopy').warning(f"No recent data returned for {symbol_upper}")
                empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
                return empty_df.lazy() if engine == 'polars_lazy' else empty_df

            # Convert to Polars LazyFrame
            pl_df = pl.from_pandas(pandas_df).lazy()
            pl_df = pl_df.rename({"time": COLUMN_NAME.TIMESTAMP})
            pl_df = pl_df.with_columns([
                pl.col(COLUMN_NAME.ASK_VOLUME).cast(pl.Float32),
                pl.col(COLUMN_NAME.BID_VOLUME).cast(pl.Float32),
                ((pl.col(COLUMN_NAME.BID) * pl.col(COLUMN_NAME.ASK_VOLUME) + pl.col(COLUMN_NAME.ASK) * pl.col(COLUMN_NAME.BID_VOLUME)) /
                 (pl.col(COLUMN_NAME.ASK_VOLUME) + pl.col(COLUMN_NAME.BID_VOLUME))).cast(pl.Float32).alias(COLUMN_NAME.VWMP)
            ])
            pl_df = pl_df.select(list(POLARS_DTYPE_DICT.TIME_TICK_DTYPE.keys())).cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            pl_df = pl_df.unique(subset=[COLUMN_NAME.TIMESTAMP], keep='first', maintain_order=True).sort(COLUMN_NAME.TIMESTAMP)
            pl_df = business_days_data(pl_df)

            # Reframe data if timeframe is not TICK
            if timeframe.lower() != TICK_TIMEFRAME.lower():
                # reframe_data
                pl_df = reframe_data(pl_df, timeframe)

            return pl_df if engine == 'polars_lazy' else collect_lazyframe(pl_df, self.polars_gpu_engine)
        finally:
            self.clear_temporary_folder()


# REAL-TIME DATABASE CONNECTOR CLASS


@define(kw_only=True, slots=True)
class TwelveDataConnector(RemoteConnector):
    """
    Class to read real-time data from the database using TwelveData API.
    """

    DEFAULT_DATA_FOLDER: ClassVar[str] = "twelvedata"

    # interface parameters
    api_key: str = field(default='', repr=False, validator=validators.instance_of(str))
    plan: str = field(
        default='',
        validator=validators.and_(
            validators.instance_of(str),
            validators.in_(TWELVEDATA_PROVIDER_PLAN_LIST)
        ),
        converter=str.lower
    )

    # internal parameters
    _chunk_size: int = field(
        default=TWELVE_DATA_CHUNK_SIZE,
        validator=validators.instance_of(int)
    )
    _max_requests_per_minute: int = field(
        default=8,
        validator=validators.instance_of(int)
    )
    _request_timestamps: List[float] = field(factory=list, init=False)
    _base_url: str = field(default="https://api.twelvedata.com", init=False)

    @classmethod
    def get_default_data_path(cls) -> Path:
        """Return default data directory for TwelveData connector."""
        return cls._build_realtime_default_data_path(cls.DEFAULT_DATA_FOLDER)

    @property
    def tier(self) -> str:
        """Alias for plan to avoid AttributeError: self.tier."""
        return self.plan

    def __init__(self, **kwargs: Any) -> None:

        _class_attributes_name = get_attrs_names(self, **kwargs)
        _not_assigned_attrs_index_mask = [True] * len(_class_attributes_name)

        if not _apply_config(
                self,
                kwargs,
                _class_attributes_name,
                _not_assigned_attrs_index_mask):

            # no config file is defined
            # call generated init
            self.__attrs_init__(**kwargs)  # type: ignore[attr-defined]

        else:

            self.__attrs_post_init__(**kwargs)

        validate(self)

    def __attrs_post_init__(self, **kwargs: Any) -> None:
        # api key if not defined get it from env variable TWELVE_DATA_API_KEY
        if not self.api_key:
            self.api_key = os.environ.get("TWELVE_DATA_API_KEY", "")

        if not self.api_key:
            raise ValueError("API key is required for TwelveDataConnector")

        self.data_path = self._resolve_realtime_data_path(
            self.data_path,
            self.DEFAULT_DATA_FOLDER,
            legacy_folders=("realtime_twelvedata",),
        )

        super().__attrs_post_init__()

        self._configure_log_sink("twelvedata")

        # set default twelve data chunk size
        self._chunk_size = TWELVE_DATA_CHUNK_SIZE

        # Configure rate limits and safety margins based on tier
        if self.tier == "free":
            self._max_requests_per_minute = TWELVE_DATA_FREE_TIER_MINUTE_RATE_LIMIT
        else:  # 'paid' / 'grow' plan specifications
            self._max_requests_per_minute = TWELVE_DATA_PRO_MINUTE_RATE_LIMIT

    @property
    def chunk_size(self) -> int:
        """Max number of data points per request."""
        return self._chunk_size

    @property
    def max_requests_per_minute(self) -> int:
        """Max number of requests per minute."""
        return self._max_requests_per_minute

    def _enforce_rate_limit(self) -> None:
        """Tracks requests internally and blocks execution if exceeding the rate limit."""
        now = time.time()
        # Evict timestamps older than 60 seconds
        self._request_timestamps = [t for t in self._request_timestamps if now - t < 60]

        if len(self._request_timestamps) >= self._max_requests_per_minute:
            # Calculate sleep required to let the oldest request clear the 60s window
            sleep_time = 60 - (now - self._request_timestamps[0]) + 0.1
            print(f"[Rate Limiter] Approaching {self.tier} tier threshold. Pausing for {sleep_time:.2f} seconds...")
            time.sleep(max(sleep_time, 0.1))

        self._request_timestamps.append(time.time())

    def _execute_request(self, endpoint: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Handles HTTP mechanics, rate limiting, and standard headers."""
        self._enforce_rate_limit()

        url = f"{self._base_url}/{endpoint}"
        params["apikey"] = self.api_key

        headers = {"Accept": "application/json"}
        response = requests.get(url, params=params, headers=headers)

        if response.status_code != 200:
            logger.bind(target='twelvedata').error(f"API Error [{response.status_code}]: {response.text}")

        data = response.json()
        if "status" in data and data["status"] == "error":
            logger.bind(target='twelvedata').error(f"Twelve Data Error: {data.get('message')}")

        return data

    def get_realtime_price(self, symbol: str) -> PolarsLazyFrame:
        """
        Fetches the instantaneous real-time price and outputs as a 1-row LazyFrame.
        """
        data = self._execute_request("price", {"symbol": symbol})
        record = {}

        if "price" not in data:
            logger.bind(target='twelvedata').error(
                f"Twelve Data response did not contain 'price': {data}")
            return {}

        record = {
            "timestamp": datetime.now(),
            "ticker": symbol,
            "price": float(data["price"]),
            "timezone": "UTC"
        }
        return PolarsDataFrame([record]).lazy()

    def get_data(self, symbol: str, timeframe: str, start_date: str, end_date: str) -> PolarsLazyFrame:
        """
        Fetches historical data for a specific date range.
        Automatically checks boundaries for maximum output limits per call.
        """

        # Sanity check - check if timeframe is supported by Twelve Data
        if timeframe not in TWELVE_DATA_TIMEFRAMES:
            logger.bind(target='twelvedata').warning(
                f"Timeframe {timeframe} "
                f"is not supported by Twelve Data. "
                f"Supported: {', '.join(TWELVE_DATA_TIMEFRAMES)}")
            return PolarsLazyFrame({})

        start_dt = any_date_to_datetime64(start_date)
        if start_dt.year < 2026:
            logger.bind(target='twelvedata').error(
                "For real time connectors start_date cannot be before January 2026")
            raise ValueError("For real time connectors start_date cannot be before January 2026")

        params = {
            "symbol": symbol,
            "interval": timeframe,
            "start_date": start_date,
            "end_date": end_date,
            "outputsize": self._chunk_size,
            "timezone": "UTC"
        }

        data = self._execute_request("time_series", params)

        if "values" not in data:
            logger.bind(target='twelvedata').warning(
                f"Twelve Data response did not contain 'values': {data}")
            return PolarsLazyFrame({})

        lf = PolarsLazyFrame(data["values"])
        tf_schema = POLARS_DTYPE_DICT.TIME_TF_DTYPE

        # Convert timestamp to America/New_York to filter weekends with DST
        # Market closes Friday 17:00 NY time and opens Sunday 17:00 NY time
        ny_time = (
            pl.col("timestamp")
            .dt.replace_time_zone("UTC")
            .dt.convert_time_zone("America/New_York")
        )
        is_weekend = (
            (ny_time.dt.weekday() == 6)
            | ((ny_time.dt.weekday() == 5) & (ny_time.dt.hour() >= 17))
            | ((ny_time.dt.weekday() == 7) & (ny_time.dt.hour() < 17))
        )

        # return data ordered by timestamp in ascending order
        return (
            lf.with_columns([
                pl.col("datetime").str.to_datetime("%Y-%m-%d %H:%M:%S").alias("timestamp"),
                pl.col("open").cast(pl.Float32),
                pl.col("high").cast(pl.Float32),
                pl.col("low").cast(pl.Float32),
                pl.col("close").cast(pl.Float32),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.ASK),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.BID),
                pl.lit(0.0).cast(pl.Float32).alias(COLUMN_NAME.ASK_VOLUME),
                pl.lit(0.0).cast(pl.Float32).alias(COLUMN_NAME.BID_VOLUME),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP_AVG)
            ])
            .filter(~is_weekend)
            .select(list(tf_schema.keys()))
            .cast(tf_schema)
            .sort("timestamp")
        )

    def get_recent_data(self, symbol: str, timeframe: str, interval_window: timedelta) -> PolarsLazyFrame:
        """
        Fetches recent data relative to the current time minus the interval_window.
        Example: Pass timedelta(days=90) to get the most recent rolling 3 months.
        """

        # Sanity check - check if timeframe is supported by Twelve Data
        if timeframe not in TWELVE_DATA_TIMEFRAMES:
            logger.bind(target='twelvedata').warning(
                f"Timeframe {timeframe} "
                f"is not supported by Twelve Data. "
                f"Supported: {', '.join(TWELVE_DATA_TIMEFRAMES)}")
            return PolarsLazyFrame({})

        # Check if now is weekend in New York timezone
        ny_tz = zoneinfo.ZoneInfo("America/New_York")
        now_ny = datetime.now(ny_tz)
        wkday = now_ny.weekday()  # Mon=0, ..., Sun=6
        is_wknd = (
            (wkday == 5)
            or (wkday == 4 and now_ny.hour >= 17)
            or (wkday == 6 and now_ny.hour < 17)
        )

        params = {
            "symbol": symbol,
            "interval": timeframe,
            "outputsize": self._chunk_size,
            "timezone": "UTC"
        }

        if is_wknd:
            # Set end_date to last active time (most recent Friday at 17:00 NY time)
            # wkday - 4 subtracts 0 days for Friday, 1 for Saturday, 2 for Sunday
            last_active_ny = (
                now_ny.replace(hour=17, minute=0, second=0, microsecond=0)
                - timedelta(days=wkday - 4)
            )
            # Convert to UTC as strings
            last_active_utc = last_active_ny.astimezone(zoneinfo.ZoneInfo("UTC"))
            start_dt = last_active_utc - interval_window

            params["end_date"] = last_active_utc.strftime("%Y-%m-%d %H:%M:%S")
            params["start_date"] = start_dt.strftime("%Y-%m-%d %H:%M:%S")

        data = self._execute_request("time_series", params)

        if "values" not in data:
            logger.bind(target='twelvedata').warning(
                f"Twelve Data response did not contain 'values': {data}")
            return PolarsLazyFrame({})

        lf = PolarsLazyFrame(data["values"])
        tf_schema = POLARS_DTYPE_DICT.TIME_TF_DTYPE

        processed_lf = lf.with_columns([
            pl.col("datetime").str.to_datetime("%Y-%m-%d %H:%M:%S").alias("timestamp"),
            pl.col("open").cast(pl.Float32),
            pl.col("high").cast(pl.Float32),
            pl.col("low").cast(pl.Float32),
            pl.col("close").cast(pl.Float32),
            pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.ASK),
            pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.BID),
            pl.lit(0.0).cast(pl.Float32).alias(COLUMN_NAME.ASK_VOLUME),
            pl.lit(0.0).cast(pl.Float32).alias(COLUMN_NAME.BID_VOLUME),
            pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP),
            pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP_AVG)
        ])

        # Convert timestamp to America/New_York to filter weekends with DST
        # Market closes Friday 17:00 NY time and opens Sunday 17:00 NY time
        ny_time = (
            pl.col("timestamp")
            .dt.replace_time_zone("UTC")
            .dt.convert_time_zone("America/New_York")
        )
        is_weekend = (
            (ny_time.dt.weekday() == 6)
            | ((ny_time.dt.weekday() == 5) & (ny_time.dt.hour() >= 17))
            | ((ny_time.dt.weekday() == 7) & (ny_time.dt.hour() < 17))
        )

        # Filter out weekend data first
        processed_lf = processed_lf.filter(~is_weekend)

        # Set the cutoff to start from the most recent timestamp of the retrieved data
        max_ts_df = collect_lazyframe(processed_lf.select(pl.col("timestamp").max()), self.polars_gpu_engine)
        if max_ts_df.height > 0 and max_ts_df.item(0, 0) is not None:
            cutoff_dt = max_ts_df.item(0, 0) - interval_window
        else:
            cutoff_dt = datetime.now() - interval_window

        # return data ordered by timestamp in ascending order
        return (
            processed_lf
            .select(list(tf_schema.keys()))
            .cast(tf_schema)
            .filter(pl.col("timestamp") >= cutoff_dt)
            .sort("timestamp")
        )


@define(kw_only=True, slots=False)
class TiingoConnector(RemoteConnector):
    """
    Real-time and intraday market data connector for Forex using Tiingo API.
    Provides top-of-book bid/ask quotes and size liquidity in base currency units.
    """

    DEFAULT_DATA_FOLDER: ClassVar[str] = "tiingo"

    api_key: str = field(default='', repr=False, validator=validators.instance_of(str))
    plan: str = field(
        default='free',
        validator=validators.and_(
            validators.instance_of(str),
            validators.in_(TIINGO_PROVIDER_PLAN_LIST)
        ),
        converter=str.lower
    )

    _chunk_size: int = field(
        default=TIINGO_CHUNK_SIZE,
        validator=validators.instance_of(int)
    )
    _max_requests_per_hour: int = field(
        default=45,
        validator=validators.instance_of(int)
    )
    _request_timestamps: List[float] = field(factory=list, init=False)
    _base_url: str = field(default="https://api.tiingo.com", init=False)

    @classmethod
    def get_default_data_path(cls) -> Path:
        """Return default data directory for Tiingo connector."""
        return cls._build_realtime_default_data_path(cls.DEFAULT_DATA_FOLDER)

    @property
    def tier(self) -> str:
        return self.plan

    @property
    def chunk_size(self) -> int:
        """Max number of data points per request."""
        return self._chunk_size

    @property
    def max_requests_per_hour(self) -> int:
        """Max number of requests per hour."""
        return self._max_requests_per_hour

    def __init__(self, **kwargs: Any) -> None:
        _class_attributes_name = get_attrs_names(self, **kwargs)
        _not_assigned_attrs_index_mask = [True] * len(_class_attributes_name)

        if not _apply_config(
                self,
                kwargs,
                _class_attributes_name,
                _not_assigned_attrs_index_mask):
            self.__attrs_init__(**kwargs)  # type: ignore[attr-defined]
        else:
            self.__attrs_post_init__(**kwargs)

        validate(self)

    def __attrs_post_init__(self, **kwargs: Any) -> None:
        self.data_path = self._resolve_realtime_data_path(
            self.data_path,
            self.DEFAULT_DATA_FOLDER,
            legacy_folders=("realtime_tiingo",),
        )

        super().__attrs_post_init__()

        self._configure_log_sink("tiingo")

        if not self.api_key:
            self.api_key = os.environ.get("TIINGO_API_KEY", "")

        if not self.api_key:
            logger.bind(target='tiingo').warning("API key is not set for TiingoConnector. Live queries may fail.")

        self._chunk_size = TIINGO_CHUNK_SIZE

    def _rate_limit(self) -> None:
        """Enforces request rate limits for free / starter tier."""
        now = time.time()
        self._request_timestamps = [ts for ts in self._request_timestamps if now - ts < 3600]

        if len(self._request_timestamps) >= self._max_requests_per_hour:
            sleep_duration = 3600 - (now - self._request_timestamps[0]) + 1
            if sleep_duration > 0:
                logger.bind(target='tiingo').warning(
                    f"Tiingo hourly rate limit reached ({self._max_requests_per_hour}/hour). "
                    f"Sleeping for {sleep_duration:.2f} seconds."
                )
                time.sleep(sleep_duration)
        self._request_timestamps.append(time.time())

    def _execute_request(self, endpoint: str, params: Dict[str, Any] = None) -> Any:
        self._rate_limit()

        url = f"{self._base_url}/{endpoint.lstrip('/')}"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Token {self.api_key}"
        }

        try:
            response = requests.get(url, params=params, headers=headers, timeout=30)
            if response.status_code == 429:
                logger.bind(target='tiingo').error("Tiingo rate limit exceeded (HTTP 429).")
                return {}
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logger.bind(target='tiingo').error(f"Error querying Tiingo API ({url}): {e}")
            return {}

    def _format_symbol(self, symbol: str) -> str:
        """Format ticker to tiingo forex format, e.g. EUR/USD -> eurusd."""
        return symbol.replace('/', '').replace('-', '').replace('_', '').lower()

    def _format_timeframe(self, tf: str) -> str:
        """Format timeframe string to Tiingo resampleFreq."""
        mapping = {
            '1m': '1min',
            '5m': '5min',
            '15m': '15min',
            '30m': '30min',
            '1h': '1hour',
            '2h': '2hour',
            '4h': '4hour',
            '1d': '1day',
        }
        return mapping.get(tf.lower(), tf.lower())

    def get_top_of_book(self, symbol: str) -> Dict[str, Any]:
        """
        Fetches current top-of-book data (bidPrice, bidSize, askPrice, askSize, midPrice).
        """
        clean_symbol = self._format_symbol(symbol)
        data = self._execute_request("tiingo/fx/top", params={"tickers": clean_symbol})
        if isinstance(data, list) and len(data) > 0:
            return data[0]
        return {}

    def get_realtime_price(self, symbol: str) -> PolarsLazyFrame:
        """
        Fetches current real-time top-of-book price and returns it as a PolarsLazyFrame.
        """
        tob = self.get_top_of_book(symbol)
        if not tob:
            return PolarsLazyFrame({})

        ts = tob.get("quoteTimestamp") or datetime.now(timezone.utc).isoformat()
        mid_price = tob.get("midPrice")
        if mid_price is None:
            bid = tob.get("bidPrice", 0.0)
            ask = tob.get("askPrice", 0.0)
            mid_price = (bid + ask) / 2.0 if (bid + ask) > 0 else 0.0

        record = {
            "timestamp": pd.to_datetime(ts),
            "ticker": symbol,
            "price": float(mid_price),
            "bid": float(tob.get("bidPrice", mid_price)),
            "ask": float(tob.get("askPrice", mid_price)),
            "bid_volume": float(tob.get("bidSize", 0.0)),
            "ask_volume": float(tob.get("askSize", 0.0)),
            "timezone": "UTC"
        }
        return PolarsDataFrame([record]).lazy()

    def get_data(self, symbol: str, timeframe: str, start_date: str, end_date: str) -> PolarsLazyFrame:
        """
        Fetches intraday historical candles and enriches them with top-of-book spread and volume.
        """
        clean_symbol = self._format_symbol(symbol)
        tiingo_tf = self._format_timeframe(timeframe)

        params = {
            "startDate": pd.to_datetime(start_date).strftime("%Y-%m-%d"),
            "endDate": pd.to_datetime(end_date).strftime("%Y-%m-%d"),
            "resampleFreq": tiingo_tf
        }

        data = self._execute_request(f"tiingo/fx/{clean_symbol}/prices", params=params)
        if not isinstance(data, list) or len(data) == 0:
            logger.bind(target='tiingo').warning(f"No price data returned from Tiingo for {clean_symbol}")
            return PolarsLazyFrame({})

        lf = PolarsLazyFrame(data)
        tf_schema = POLARS_DTYPE_DICT.TIME_TF_DTYPE

        # Fetch latest top-of-book for spread and volume sizing reference
        tob = self.get_top_of_book(symbol)
        ref_spread = 0.00015
        ref_bid_size = 1500000.0
        ref_ask_size = 1500000.0
        if tob:
            bid_p = tob.get("bidPrice")
            ask_p = tob.get("askPrice")
            if bid_p and ask_p and ask_p > bid_p:
                ref_spread = float(ask_p - bid_p)
            if tob.get("bidSize"):
                ref_bid_size = float(tob["bidSize"])
            if tob.get("askSize"):
                ref_ask_size = float(tob["askSize"])

        half_spread = ref_spread / 2.0

        ts_utc = pl.col("date").str.to_datetime(time_zone="UTC")
        ny_time = ts_utc.dt.convert_time_zone("America/New_York")

        is_weekend = (
            (ny_time.dt.weekday() == 6)
            | ((ny_time.dt.weekday() == 5) & (ny_time.dt.hour() >= 17))
            | ((ny_time.dt.weekday() == 7) & (ny_time.dt.hour() < 17))
        )

        processed_lf = (
            lf.with_columns([
                ts_utc.dt.replace_time_zone(None).alias("timestamp"),
                pl.col("open").cast(pl.Float32),
                pl.col("high").cast(pl.Float32),
                pl.col("low").cast(pl.Float32),
                pl.col("close").cast(pl.Float32),
                (pl.col("close") + half_spread).cast(pl.Float32).alias(COLUMN_NAME.ASK),
                (pl.col("close") - half_spread).cast(pl.Float32).alias(COLUMN_NAME.BID),
                pl.lit(ref_ask_size).cast(pl.Float32).alias(COLUMN_NAME.ASK_VOLUME),
                pl.lit(ref_bid_size).cast(pl.Float32).alias(COLUMN_NAME.BID_VOLUME),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP),
                pl.col("close").cast(pl.Float32).alias(COLUMN_NAME.VWMP_AVG)
            ])
            .filter(~is_weekend)
            .select(list(tf_schema.keys()))
            .cast(tf_schema)
            .sort("timestamp")
        )
        return processed_lf

    def get_recent_data(self, symbol: str, timeframe: str, interval_window: timedelta) -> PolarsLazyFrame:
        """
        Fetches recent data up to current time minus interval_window.
        """
        end_dt = datetime.now(timezone.utc)
        start_dt = end_dt - interval_window
        return self.get_data(
            symbol=symbol,
            timeframe=timeframe,
            start_date=start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            end_date=end_dt.strftime("%Y-%m-%d %H:%M:%S")
        )


@define(kw_only=True, slots=True)
class CTraderConnector(RemoteConnector):
    """
    Connector class to retrieve market data from cTrader OpenAPI.
    Fetches real broker trendbars and ticks, applying a 50/50 volume split
    formula to derive ask_volume and bid_volume from total tick volume.
    """

    DEFAULT_DATA_FOLDER: ClassVar[str] = "ctrader"

    client_id: str = field(default='', validator=validators.instance_of(str))
    client_secret: str = field(default='', repr=False, validator=validators.instance_of(str))
    access_token: str = field(default='', repr=False, validator=validators.instance_of(str))
    refresh_token: str = field(default='', repr=False, validator=validators.instance_of(str))
    broker_account_id: str = field(default='', validator=validators.instance_of(str))
    broker_account_is_demo: bool = field(default=True, validator=validators.instance_of(bool))
    chunk_size: int = field(default=CTRADER_CHUNK_SIZE, validator=validators.instance_of(int))
    ctrader_raw_tick_fetch_mode: bool = field(
        default=False,
        validator=validators.instance_of(bool),
    )
    tick_request_min_interval_sec: float = field(
        default=CTRADER_TICK_REQ_MIN_INTERVAL_SEC,
        validator=validators.instance_of((int, float)),
        converter=float,
    )
    tick_cache_max_hours: int = field(
        default=CTRADER_TICK_CACHE_MAX_HOURS,
        validator=validators.instance_of(int),
    )
    on_token_refresh_callback: Optional[Callable[[], Tuple[str, str]]] = field(default=None, repr=False)

    _socket: Any = field(init=False, default=None)
    _symbol_name_to_id: Dict[str, int] = field(init=False, factory=dict)
    _asset_id_to_name: Dict[int, str] = field(init=False, factory=dict)
    _last_hist_req_monotonic: float = field(init=False, default=0.0, repr=False)
    _tick_cache: Dict[str, pl.DataFrame] = field(init=False, factory=dict, repr=False)
    _tick_cache_ranges: Dict[str, Tuple[datetime, datetime]] = field(init=False, factory=dict, repr=False)
    _tick_cache_lock: threading.Lock = field(init=False, factory=threading.Lock, repr=False)

    @classmethod
    def get_default_data_path(cls) -> Path:
        """Return default data directory for cTrader connector."""
        return cls._build_realtime_default_data_path(cls.DEFAULT_DATA_FOLDER)

    def __init__(self, **kwargs: Any) -> None:
        _class_attributes_name = get_attrs_names(self, **kwargs)
        _not_assigned_attrs_index_mask = [True] * len(_class_attributes_name)

        if not _apply_config(self, kwargs, _class_attributes_name, _not_assigned_attrs_index_mask):
            self.__attrs_init__(**kwargs)
        else:
            self.__attrs_post_init__(**kwargs)
        validate(self)

    def __attrs_post_init__(self, **kwargs: Any) -> None:
        self.data_path = self._resolve_realtime_data_path(
            self.data_path,
            self.DEFAULT_DATA_FOLDER,
            legacy_folders=("realtime_ctrader",),
        )

        super().__attrs_post_init__()

        self._configure_log_sink("ctrader")

        # Fallbacks to env
        if not self.client_id:
            self.client_id = os.environ.get("CTRADER_CLIENT_ID", "")
        if not self.client_secret:
            self.client_secret = os.environ.get("CTRADER_CLIENT_SECRET", "")
        if not self.access_token:
            self.access_token = os.environ.get("CTRADER_ACCESS_TOKEN", "")
        if not self.refresh_token:
            self.refresh_token = os.environ.get("CTRADER_REFRESH_ACCESS_TOKEN", "")
        if not self.broker_account_id:
            self.broker_account_id = os.environ.get("CTRADER_ACCOUNT_ID", "")

        if not self.client_id or not self.client_secret or not self.access_token or not self.broker_account_id:
            raise ValueError("cTrader credentials and account ID are required.")

    def connect(self) -> None:
        if self._socket is not None:
            return

        host = "demo.ctraderapi.com" if self.broker_account_is_demo else "live.ctraderapi.com"
        port = 5035

        logger.bind(target='ctrader').info(f"Connecting to cTrader at {host}:{port}...")
        demo_fallback_ip = "145.241.247.143"
        live_fallback_ip = "143.47.254.136"

        try:
            connect_host = socket.gethostbyname(host)
        except Exception:
            connect_host = demo_fallback_ip if self.broker_account_is_demo else live_fallback_ip

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(15.0)
            context = ssl.create_default_context()
            ssl_sock = context.wrap_socket(sock, server_hostname=host)
            ssl_sock.connect((connect_host, port))
            self._socket = ssl_sock
        except Exception as e:
            logger.bind(target='ctrader').error(f"Failed to connect: {e}")
            raise ConnectionError(f"Failed to connect to cTrader: {e}") from e

        try:
            # 1. Application auth
            app_req = ProtoOAApplicationAuthReq()
            app_req.clientId = self.client_id
            app_req.clientSecret = self.client_secret
            self._send_and_receive_raw(app_req, ProtoOAApplicationAuthRes)

            # 2. Account auth
            acc_req = ProtoOAAccountAuthReq()
            acc_req.ctidTraderAccountId = int(self.broker_account_id)
            acc_req.accessToken = self.access_token
            try:
                self._send_and_receive_raw(acc_req, ProtoOAAccountAuthRes)
            except Exception as e_auth:
                if self._is_token_expired_error(e_auth) and self.on_token_refresh_callback is not None:
                    logger.bind(target='ctrader').info(
                        "cTrader access token expired during connector handshake. Invoking refresh callback..."
                    )
                    new_acc, new_ref = self.on_token_refresh_callback()
                    self.update_tokens(new_acc, new_ref)
                    acc_req.accessToken = self.access_token
                    self._send_and_receive_raw(acc_req, ProtoOAAccountAuthRes)
                else:
                    raise e_auth

            # 3. Retrieve Symbols list
            sym_req = ProtoOASymbolsListReq()
            sym_req.ctidTraderAccountId = int(self.broker_account_id)
            sym_res = self._send_and_receive_raw(sym_req, ProtoOASymbolsListRes)

            self._symbol_name_to_id = {
                s.symbolName.upper().replace('/', '').replace('_', ''): s.symbolId
                for s in sym_res.symbol
            }
        except Exception as e:
            self.close()
            raise ConnectionError(f"Failed during cTrader handshake / authorization: {e}") from e

    def _send_and_receive_raw(self, request_msg: Any, expected_res_klass: Any) -> Any:
        ssl_sock = self._socket
        if ssl_sock is None:
            raise ConnectionError("Socket is not initialized.")

        proto_msg = ProtoMessage()
        proto_msg.payloadType = request_msg.payloadType
        proto_msg.payload = request_msg.SerializeToString()

        serialized = proto_msg.SerializeToString()
        length_header = struct.pack(">I", len(serialized))
        ssl_sock.sendall(length_header + serialized)

        while True:
            length_data = ssl_sock.recv(4)
            if not length_data or len(length_data) < 4:
                raise ConnectionError("Disconnected or incomplete header from cTrader.")
            length = struct.unpack(">I", length_data)[0]

            payload_data = b""
            while len(payload_data) < length:
                chunk = ssl_sock.recv(length - len(payload_data))
                if not chunk:
                    raise ConnectionError("Disconnected while reading payload.")
                payload_data += chunk

            res_proto_msg = ProtoMessage()
            res_proto_msg.ParseFromString(payload_data)

            if res_proto_msg.payloadType == expected_res_klass().payloadType:
                res_msg = expected_res_klass()
                res_msg.ParseFromString(res_proto_msg.payload)
                return res_msg
            elif res_proto_msg.payloadType == ProtoOAErrorRes().payloadType:
                err_msg = ProtoOAErrorRes()
                err_msg.ParseFromString(res_proto_msg.payload)
                raise ValueError(f"cTrader error: {err_msg.errorCode} - {err_msg.description}")

    def _send_and_receive(self, request_msg: Any, expected_res_klass: Any) -> Any:
        try:
            self.connect()
            return self._send_and_receive_raw(request_msg, expected_res_klass)
        except ValueError:
            raise
        except Exception:
            self.close()
            self.connect()
            return self._send_and_receive_raw(request_msg, expected_res_klass)

    def _pace_historical_request(self) -> None:
        if self.tick_request_min_interval_sec <= 0.0:
            return
        now_mono = time.monotonic()
        if self._last_hist_req_monotonic > 0.0:
            elapsed = now_mono - self._last_hist_req_monotonic
            remaining = self.tick_request_min_interval_sec - elapsed
            if remaining > 0.0:
                time.sleep(remaining)
        self._last_hist_req_monotonic = time.monotonic()

    @staticmethod
    def _is_rate_limit_error(e: Exception) -> bool:
        msg = str(e).upper()
        return "REQUEST_FREQUENCY_EXCEEDED" in msg or "RATE_LIMIT" in msg

    def _send_historical_request(self, request_msg: Any, expected_res_klass: Any) -> Any:
        for attempt in range(CTRADER_RATE_LIMIT_MAX_RETRIES + 1):
            self._pace_historical_request()
            try:
                return self._send_and_receive(request_msg, expected_res_klass)
            except ValueError as err:
                if self._is_rate_limit_error(err) and attempt < CTRADER_RATE_LIMIT_MAX_RETRIES:
                    backoff = float(2 ** attempt)
                    logger.bind(target='ctrader').warning(
                        f"cTrader historical rate limit hit (attempt {attempt + 1}/"
                        f"{CTRADER_RATE_LIMIT_MAX_RETRIES}): {err}. Backing off {backoff:.1f}s..."
                    )
                    time.sleep(backoff)
                    self._last_hist_req_monotonic = time.monotonic()
                    continue
                raise

    def clear_tick_cache(self, symbol: Optional[str] = None) -> None:
        """Clear cached raw tick DataFrames for a specific symbol or all symbols."""
        with self._tick_cache_lock:
            if symbol is None:
                self._tick_cache.clear()
                self._tick_cache_ranges.clear()
            else:
                symbol_norm = symbol.upper().replace("/", "").replace("_", "").replace("-", "")
                self._tick_cache.pop(symbol_norm, None)
                self._tick_cache_ranges.pop(symbol_norm, None)

    def update_tokens(self, access_token: str, refresh_token: Optional[str] = None) -> None:
        """Update active access_token and refresh_token in memory."""
        self.access_token = access_token
        if refresh_token:
            self.refresh_token = refresh_token

    @staticmethod
    def _is_token_expired_error(e: Exception) -> bool:
        msg = str(e).lower()
        return any(term in msg for term in [
            "ch_access_denied",
            "ch_access_token_invalid",
            "unauthorized",
            "expired",
            "invalid access token",
            "access token"
        ])

    def close(self) -> None:
        if self._socket:
            try:
                self._socket.close()
            except Exception:
                pass
            self._socket = None

    def check_connection(self) -> bool:
        try:
            self.connect()
            return self._socket is not None
        except Exception:
            return False

    def get_available_tickers(self) -> List[str]:
        if not self._symbol_name_to_id:
            try:
                self.connect()
            except Exception:
                pass
        return list(self._symbol_name_to_id.keys())

    def get_data(self, symbol: str, timeframe: str, start_date: str, end_date: str) -> PolarsLazyFrame:
        if not self._symbol_name_to_id:
            self.connect()
        symbol_norm = symbol.upper().replace("/", "").replace("_", "").replace("-", "")
        symbol_id = self._symbol_name_to_id.get(symbol_norm)
        if symbol_id is None:
            raise TickerNotFoundError(f"Symbol {symbol} not found in cTrader symbols.")

        if timeframe.lower() == TICK_TIMEFRAME.lower():
            return self._get_tick_data(symbol_id, symbol_norm, start_date, end_date)
        elif self.ctrader_raw_tick_fetch_mode:
            return self._get_bars_from_raw_ticks(
                symbol_id, symbol_norm, timeframe, start_date, end_date
            )
        else:
            return self._get_trendbar_data(symbol_id, symbol_norm, timeframe, start_date, end_date)

    def _get_bars_from_raw_ticks(
        self,
        symbol_id: int,
        symbol_norm: str,
        timeframe: str,
        start_date: Any,
        end_date: Any,
    ) -> PolarsLazyFrame:
        """Fetch real BID/ASK ticks and reframe into MID-OHLC + real ask/bid bars."""
        ticks_lf = self._get_tick_data(symbol_id, symbol_norm, start_date, end_date)
        ticks_df = collect_lazyframe(ticks_lf, self.polars_gpu_engine)
        if ticks_df.is_empty():
            return PolarsLazyFrame(schema=POLARS_DTYPE_DICT.TIME_TF_DTYPE)

        reframed = reframe_data(ticks_df.lazy(), timeframe)
        tf_schema = POLARS_DTYPE_DICT.TIME_TF_DTYPE
        return (
            reframed
            .select(list(tf_schema.keys()))
            .cast(tf_schema)
            .sort(COLUMN_NAME.TIMESTAMP)
        )

    def _resolve_trendbar_spread(self, symbol_norm: str, digits: int) -> float:
        """
        Return an estimated full bid-ask spread for synthetic trendbar ask/bid
        columns: prefers the median spread from cached live ticks when available,
        otherwise falls back to a realistic interbank FX default (0.3 pips).
        """
        default_spread = 0.00003 if digits == 5 else 0.003
        with self._tick_cache_lock:
            cached_df = self._tick_cache.get(symbol_norm)
            if (
                cached_df is not None
                and not cached_df.is_empty()
                and COLUMN_NAME.ASK in cached_df.columns
                and COLUMN_NAME.BID in cached_df.columns
            ):
                recent = cached_df.tail(200)
                spreads = (
                    recent.select(
                        (pl.col(COLUMN_NAME.ASK) - pl.col(COLUMN_NAME.BID)).alias("_sp")
                    )
                    .filter(pl.col("_sp").is_finite() & (pl.col("_sp") > 0.0))
                )
                if spreads.height > 0:
                    med = spreads["_sp"].median()
                    if med is not None and float(med) > 0.0:
                        return float(med)
        return default_spread

    @staticmethod
    def _decode_trendbar_records(
        trendbars: Any,
        scale: float,
        spread_offset: float,
    ) -> List[Dict[str, Any]]:
        """Decode protobuf trendbars into normalized OHLCV dictionary records.

        ``spread_offset`` is the full bid-ask spread; half is applied above and
        below ``close`` so ``ask - bid == spread_offset``.
        """
        half_spread = float(spread_offset) / 2.0
        records: List[Dict[str, Any]] = []
        for b in trendbars:
            ts = datetime.fromtimestamp(
                b.utcTimestampInMinutes * 60, tz=timezone.utc
            ).replace(tzinfo=None)
            low_p = float(b.low) / scale
            open_p = float(b.low + b.deltaOpen) / scale
            high_p = float(b.low + b.deltaHigh) / scale
            close_p = float(b.low + b.deltaClose) / scale
            vol = float(b.volume)
            # 50/50 volume split formula applied directly to tick volume
            ask_vol = 0.5 * vol
            bid_vol = 0.5 * vol
            vwmp_avg = (open_p + high_p + low_p + close_p) / 4.0

            records.append({
                "timestamp": ts,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "ask": close_p + half_spread,
                "bid": close_p - half_spread,
                "ask_volume": ask_vol,
                "bid_volume": bid_vol,
                "vwmp": close_p,
                "vwmp_avg": vwmp_avg,
            })
        return records

    def _get_trendbar_data(
        self, symbol_id: int, symbol_norm: str, timeframe: str, start_date: str, end_date: str
    ) -> PolarsLazyFrame:
        tf_lower = timeframe.lower()
        reframe_timeframes = {"2h", "3h", "4h", "6h", "8h", "12h", "1d"}
        needs_reframe = tf_lower in reframe_timeframes
        fetch_tf = "1h" if needs_reframe else tf_lower

        tf_mapping = {
            "1m": (ProtoOATrendbarPeriod.M1, 60_000),
            "2m": (ProtoOATrendbarPeriod.M2, 120_000),
            "3m": (ProtoOATrendbarPeriod.M3, 180_000),
            "4m": (ProtoOATrendbarPeriod.M4, 240_000),
            "5m": (ProtoOATrendbarPeriod.M5, 300_000),
            "10m": (ProtoOATrendbarPeriod.M10, 600_000),
            "15m": (ProtoOATrendbarPeriod.M15, 900_000),
            "30m": (ProtoOATrendbarPeriod.M30, 1_800_000),
            "1h": (ProtoOATrendbarPeriod.H1, 3_600_000),
            "4h": (ProtoOATrendbarPeriod.H4, 14_400_000),
            "12h": (ProtoOATrendbarPeriod.H12, 43_200_000),
            "1d": (ProtoOATrendbarPeriod.D1, 86_400_000),
        }
        mapped = tf_mapping.get(fetch_tf)
        if mapped is None:
            raise ValueError(f"Unsupported timeframe for cTrader: {timeframe}")
        period, tf_ms = mapped

        ts_from = int(pd.to_datetime(start_date, utc=True).timestamp() * 1000)
        ts_to = int(pd.to_datetime(end_date, utc=True).timestamp() * 1000)
        if ts_from >= ts_to:
            return PolarsLazyFrame(schema=POLARS_DTYPE_DICT.TIME_TF_DTYPE)

        digits = 3 if "JPY" in symbol_norm else 5
        scale = float(10 ** digits)
        spread_offset = self._resolve_trendbar_spread(symbol_norm, digits)

        max_bars = max(int(self.chunk_size or CTRADER_CHUNK_SIZE), 1)
        span_ms = max_bars * tf_ms
        step_ms = max(max_bars - 1, 1) * tf_ms

        records: List[Dict[str, Any]] = []
        chunk_start = ts_from
        while chunk_start < ts_to:
            chunk_end = (
                ts_to if (ts_to - chunk_start) <= span_ms else chunk_start + step_ms
            )
            tb_req = ProtoOAGetTrendbarsReq()
            tb_req.ctidTraderAccountId = int(self.broker_account_id)
            tb_req.symbolId = symbol_id
            tb_req.period = period
            tb_req.fromTimestamp = chunk_start
            tb_req.toTimestamp = chunk_end

            tb_res = self._send_and_receive(tb_req, ProtoOAGetTrendbarsRes)
            if tb_res.trendbar:
                records.extend(
                    self._decode_trendbar_records(
                        tb_res.trendbar, scale=scale, spread_offset=spread_offset
                    )
                )

            if chunk_end >= ts_to:
                break
            chunk_start = chunk_end

        if not records:
            return PolarsLazyFrame(schema=POLARS_DTYPE_DICT.TIME_TF_DTYPE)

        df = pl.DataFrame(records).unique(
            subset=[COLUMN_NAME.TIMESTAMP], keep="first", maintain_order=True
        ).sort(COLUMN_NAME.TIMESTAMP)
        if df.is_empty():
            return PolarsLazyFrame(schema=POLARS_DTYPE_DICT.TIME_TF_DTYPE)

        if needs_reframe:
            df = reframe_data(df, timeframe)

        tf_schema = POLARS_DTYPE_DICT.TIME_TF_DTYPE
        df = df.select(list(tf_schema.keys())).cast(tf_schema).sort("timestamp")
        return df.lazy()

    def _fetch_raw_ticks_range(
        self,
        symbol_id: int,
        symbol_norm: str,
        start_dt: datetime,
        end_dt: datetime,
    ) -> pl.DataFrame:
        tick_schema = POLARS_DTYPE_DICT.TIME_TICK_DTYPE
        if start_dt >= end_dt:
            return pl.DataFrame(schema=tick_schema)

        chunks: List[Tuple[datetime, datetime]] = []
        chunk_start = start_dt
        while chunk_start < end_dt:
            chunk_end = min(chunk_start + timedelta(days=7), end_dt)
            chunks.append((chunk_start, chunk_end))
            chunk_start = chunk_end

        all_dfs: List[pl.DataFrame] = []
        for c_start, c_end in chunks:
            bid_df = self._fetch_ticks_type(
                symbol_id, 1, c_start, c_end, symbol_norm=symbol_norm
            )  # 1 = BID
            ask_df = self._fetch_ticks_type(
                symbol_id, 2, c_start, c_end, symbol_norm=symbol_norm
            )  # 2 = ASK

            if bid_df.height == 0 and ask_df.height == 0:
                continue

            merged = bid_df.join(ask_df, on="timestamp", how="full")
            merged = (
                merged.with_columns(
                    pl.coalesce(["timestamp", "timestamp_right"]).alias("timestamp")
                )
                .drop("timestamp_right")
                .sort("timestamp")
            )
            merged = merged.with_columns([
                pl.col("bid").forward_fill(),
                pl.col("ask").forward_fill(),
            ]).drop_nulls(subset=["bid", "ask"])

            if merged.height == 0:
                continue

            # Assign 0.5/0.5 unit tick-count volume per tick so reframe_data
            # sums ask_volume + bid_volume = N_ticks_in_bar for VWAP weights.
            merged = merged.with_columns([
                pl.lit(0.5, dtype=pl.Float32).alias(COLUMN_NAME.ASK_VOLUME),
                pl.lit(0.5, dtype=pl.Float32).alias(COLUMN_NAME.BID_VOLUME),
                ((pl.col("ask") + pl.col("bid")) / 2.0)
                .cast(pl.Float32)
                .alias(COLUMN_NAME.VWMP),
            ])

            final_df = merged.select(list(tick_schema.keys())).cast(tick_schema)
            all_dfs.append(final_df)

        if not all_dfs:
            return pl.DataFrame(schema=tick_schema)

        return (
            pl.concat(all_dfs)
            .sort(COLUMN_NAME.TIMESTAMP)
            .unique(subset=[COLUMN_NAME.TIMESTAMP], keep="last", maintain_order=True)
        )

    def _get_tick_data(
        self,
        symbol_id: int,
        symbol_norm: str,
        start_date: Any,
        end_date: Any,
    ) -> PolarsLazyFrame:
        start_dt = normalize_to_naive_utc(start_date, to_pydatetime=True)
        end_dt = normalize_to_naive_utc(end_date, to_pydatetime=True)
        tick_schema = POLARS_DTYPE_DICT.TIME_TICK_DTYPE

        if start_dt >= end_dt:
            return PolarsLazyFrame(schema=tick_schema)

        if self.tick_cache_max_hours <= 0:
            raw_df = self._fetch_raw_ticks_range(symbol_id, symbol_norm, start_dt, end_dt)
        else:
            with self._tick_cache_lock:
                now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
                effective_end = min(end_dt, now_utc)
                cached_df = self._tick_cache.get(symbol_norm)
                cached_range = self._tick_cache_ranges.get(symbol_norm)

                if (
                    cached_df is not None
                    and cached_range is not None
                    and start_dt <= cached_range[1]
                    and end_dt >= cached_range[0]
                ):
                    cov_start, cov_end = cached_range
                    pieces: List[pl.DataFrame] = []

                    if start_dt < cov_start:
                        head_end = min(end_dt, cov_start + timedelta(seconds=1))
                        head_df = self._fetch_raw_ticks_range(
                            symbol_id, symbol_norm, start_dt, head_end
                        )
                        if not head_df.is_empty():
                            pieces.append(head_df)

                    if not cached_df.is_empty():
                        pieces.append(cached_df)

                    if end_dt > cov_end:
                        tail_start = max(start_dt, cov_end - timedelta(seconds=1))
                        tail_df = self._fetch_raw_ticks_range(
                            symbol_id, symbol_norm, tail_start, end_dt
                        )
                        if not tail_df.is_empty():
                            pieces.append(tail_df)

                    if pieces:
                        raw_df = (
                            pl.concat(pieces)
                            .sort(COLUMN_NAME.TIMESTAMP)
                            .unique(
                                subset=[COLUMN_NAME.TIMESTAMP],
                                keep="last",
                                maintain_order=True,
                            )
                        )
                    else:
                        raw_df = pl.DataFrame(schema=tick_schema)

                    new_cov_start = min(cov_start, start_dt)
                    new_cov_end = max(cov_end, effective_end)
                    cutoff = new_cov_end - timedelta(hours=self.tick_cache_max_hours)
                    if new_cov_start < cutoff:
                        stored_df = raw_df.filter(pl.col(COLUMN_NAME.TIMESTAMP) >= cutoff)
                        self._tick_cache[symbol_norm] = stored_df
                        self._tick_cache_ranges[symbol_norm] = (cutoff, new_cov_end)
                    else:
                        self._tick_cache[symbol_norm] = raw_df
                        self._tick_cache_ranges[symbol_norm] = (new_cov_start, new_cov_end)
                else:
                    raw_df = self._fetch_raw_ticks_range(
                        symbol_id, symbol_norm, start_dt, end_dt
                    )
                    if cached_range is None or effective_end >= cached_range[1]:
                        cutoff = effective_end - timedelta(hours=self.tick_cache_max_hours)
                        if start_dt < cutoff:
                            stored_df = raw_df.filter(
                                pl.col(COLUMN_NAME.TIMESTAMP) >= cutoff
                            )
                            self._tick_cache[symbol_norm] = stored_df
                            self._tick_cache_ranges[symbol_norm] = (cutoff, effective_end)
                        else:
                            self._tick_cache[symbol_norm] = raw_df
                            self._tick_cache_ranges[symbol_norm] = (start_dt, effective_end)

        if raw_df.is_empty():
            return PolarsLazyFrame(schema=tick_schema)

        filtered = raw_df.filter(
            (pl.col(COLUMN_NAME.TIMESTAMP) >= start_dt)
            & (pl.col(COLUMN_NAME.TIMESTAMP) <= end_dt)
        )
        if filtered.is_empty():
            return PolarsLazyFrame(schema=tick_schema)

        return business_days_data(filtered.lazy())

    def _fetch_ticks_type(
        self,
        symbol_id: int,
        quote_type: int,
        start: Any,
        end: Any,
        symbol_norm: str = "",
    ) -> pl.DataFrame:
        start_dt = normalize_to_naive_utc(start, to_pydatetime=True)
        end_dt = normalize_to_naive_utc(end, to_pydatetime=True)
        from_ts = int(start_dt.replace(tzinfo=timezone.utc).timestamp() * 1000)
        to_ts = int(end_dt.replace(tzinfo=timezone.utc).timestamp() * 1000)

        digits = 3 if "JPY" in symbol_norm.upper() else 5
        pages_ts: List[List[int]] = []
        pages_prices: List[List[float]] = []

        current_to = to_ts
        while current_to > from_ts:
            req = ProtoOAGetTickDataReq()
            req.ctidTraderAccountId = int(self.broker_account_id)
            req.symbolId = symbol_id
            req.type = quote_type
            req.fromTimestamp = from_ts
            req.toTimestamp = current_to

            res = self._send_historical_request(req, ProtoOAGetTickDataRes)
            ticks = res.tickData
            if not ticks:
                break

            current_time = int(ticks[0].timestamp)
            current_tick = int(ticks[0].tick)
            chunk_timestamps = [current_time]
            chunk_prices = [round(current_tick / CTRADER_PRICE_DIVISOR, digits)]

            for tick in ticks[1:]:
                current_time += int(tick.timestamp)
                current_tick += int(tick.tick)
                chunk_timestamps.append(current_time)
                chunk_prices.append(round(current_tick / CTRADER_PRICE_DIVISOR, digits))

            # Each page arrives newest-first; reverse to chronological order
            chunk_timestamps.reverse()
            chunk_prices.reverse()
            pages_ts.append(chunk_timestamps)
            pages_prices.append(chunk_prices)

            oldest_ts = min(chunk_timestamps)
            if res.hasMore and oldest_ts < current_to and oldest_ts > from_ts:
                current_to = oldest_ts - 1
            else:
                break

        col_name = "bid" if quote_type == 1 else "ask"
        if not pages_ts:
            return pl.DataFrame(schema={"timestamp": pl.Datetime("ms"), col_name: pl.Float32})

        all_timestamps: List[int] = []
        all_prices: List[float] = []
        for ts_page, price_page in zip(reversed(pages_ts), reversed(pages_prices)):
            all_timestamps.extend(ts_page)
            all_prices.extend(price_page)

        dt_series = pl.Series("timestamp", all_timestamps, dtype=pl.Int64).cast(pl.Datetime("ms"))
        return (
            pl.DataFrame({
                "timestamp": dt_series,
                col_name: pl.Series(all_prices, dtype=pl.Float32),
            })
            .sort("timestamp")
            .unique(subset=["timestamp"], keep="last", maintain_order=True)
        )

    def get_recent_data(self, symbol: str, timeframe: str, interval_window: timedelta) -> PolarsLazyFrame:
        """
        Fetches recent data up to current time minus interval_window.
        """
        end_dt = datetime.now(timezone.utc)
        start_dt = end_dt - interval_window
        return self.get_data(
            symbol=symbol,
            timeframe=timeframe,
            start_date=start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            end_date=end_dt.strftime("%Y-%m-%d %H:%M:%S")
        )

    def download_day_raw(
        self,
        ticker: str,
        day_date: Union[str, datetime, date],
        engine: str = 'polars_lazy'
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Download raw tick data synthesized from 1-minute trendbars for a single day.
        Uses 4-point OHLC tick synthesis at seconds :00, :15, :30, :45 to preserve
        the exact Open, High, Low, Close, and regular VWMP with volumes when reframed.
        """
        self.connect()
        dt_val = normalize_to_naive_utc(day_date, to_pydatetime=True)
        start_dt = datetime(dt_val.year, dt_val.month, dt_val.day, 0, 0, 0)
        end_dt = start_dt + timedelta(days=1)

        symbol_norm = ticker.upper().replace("/", "").replace("_", "").replace("-", "")
        symbol_id = self._symbol_name_to_id.get(symbol_norm)
        if symbol_id is None:
            raise TickerNotFoundError(f"Symbol {ticker} not found in cTrader symbols.")

        if self.ctrader_raw_tick_fetch_mode:
            ticks_lf = self._get_tick_data(
                symbol_id,
                symbol_norm,
                start_dt,
                end_dt - timedelta(milliseconds=1),
            )
            if engine == 'polars_lazy':
                return ticks_lf
            return collect_lazyframe(ticks_lf, self.polars_gpu_engine)

        from_ts = int(start_dt.replace(tzinfo=timezone.utc).timestamp() * 1000)
        to_ts = int(end_dt.replace(tzinfo=timezone.utc).timestamp() * 1000)

        req = ProtoOAGetTrendbarsReq()
        req.ctidTraderAccountId = int(self.broker_account_id)
        req.symbolId = symbol_id
        req.period = ProtoOATrendbarPeriod.M1
        req.fromTimestamp = from_ts
        req.toTimestamp = to_ts

        res = self._send_and_receive(req, ProtoOAGetTrendbarsRes)
        if not res.trendbar:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        digits = 3 if "JPY" in symbol_norm else 5
        scale = float(10 ** digits)
        spread_offset = self._resolve_trendbar_spread(symbol_norm, digits)
        half_spread = spread_offset / 2.0

        records = []
        for b in res.trendbar:
            ts = datetime.fromtimestamp(b.utcTimestampInMinutes * 60, tz=timezone.utc).replace(tzinfo=None)
            low_p = float(b.low) / scale
            open_p = float(b.low + b.deltaOpen) / scale
            high_p = float(b.low + b.deltaHigh) / scale
            close_p = float(b.low + b.deltaClose) / scale
            vol = max(float(b.volume), 1.0)

            # Sequence preserving OHLC direction
            if open_p <= close_p:
                prices = [open_p, low_p, high_p, close_p]
            else:
                prices = [open_p, high_p, low_p, close_p]

            # Scale cTrader tick count by 2,500,000.0 (average currency units per tick in interbank FX)
            # to match Dukascopy volume magnitude and prevent relative volume normalization underflow
            tick_vol = (vol / 8.0) * 2_500_000.0  # V/4 total per tick, split 50/50 ask/bid
            for i, p in enumerate(prices):
                records.append({
                    COLUMN_NAME.TIMESTAMP: ts + timedelta(seconds=i * 15),
                    COLUMN_NAME.ASK: p + half_spread,
                    COLUMN_NAME.BID: p - half_spread,
                    COLUMN_NAME.ASK_VOLUME: tick_vol,
                    COLUMN_NAME.BID_VOLUME: tick_vol,
                    COLUMN_NAME.VWMP: p,
                })

        if not records:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        df = pl.DataFrame(records).cast(POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
        df = df.unique(subset=[COLUMN_NAME.TIMESTAMP], keep='first', maintain_order=True).sort(COLUMN_NAME.TIMESTAMP)
        df = business_days_data(df)

        return df.lazy() if engine == 'polars_lazy' else df

    def download_range_raw(
        self,
        ticker: str,
        start_date: Union[str, datetime, date],
        end_date: Union[str, datetime, date],
        engine: str = 'polars_lazy'
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Download raw tick data across a date range in 1-day chunks.
        """
        self.connect()
        start_dt = normalize_to_naive_utc(start_date, to_pydatetime=True)
        end_dt = normalize_to_naive_utc(end_date, to_pydatetime=True)

        current_day = datetime(start_dt.year, start_dt.month, start_dt.day, 0, 0, 0)
        end_day = datetime(end_dt.year, end_dt.month, end_dt.day, 0, 0, 0)

        all_dfs = []
        while current_day <= end_day:
            day_df = self.download_day_raw(ticker, current_day, engine='polars')
            if isinstance(day_df, PolarsLazyFrame):
                day_df = collect_lazyframe(day_df, self.polars_gpu_engine)
            if not day_df.is_empty():
                all_dfs.append(day_df)
            current_day += timedelta(days=1)

        if not all_dfs:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        combined = pl.concat(all_dfs).filter(
            (pl.col(COLUMN_NAME.TIMESTAMP) >= start_dt) &
            (pl.col(COLUMN_NAME.TIMESTAMP) <= end_dt)
        ).unique(subset=[COLUMN_NAME.TIMESTAMP], keep='first', maintain_order=True).sort(COLUMN_NAME.TIMESTAMP)

        return combined.lazy() if engine == 'polars_lazy' else combined

    def download_month_raw(
        self,
        ticker: str,
        year: int,
        month_num: int,
        temp_filepath: str = '',
        engine: str = 'polars_lazy',
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        stop_event: Optional[threading.Event] = None,
    ) -> Union[PolarsDataFrame, PolarsLazyFrame]:
        """
        Download raw tick data for an entire month from cTrader in 1-day chunks.
        Matches the interface of DukascopyConnector.download_month_raw.
        """
        start = datetime(year, month_num, 1)
        if month_num == 12:
            end = datetime(year + 1, 1, 1) - timedelta(milliseconds=1)
        else:
            end = datetime(year, month_num + 1, 1) - timedelta(milliseconds=1)

        if start_date is not None:
            start = max(start, normalize_to_naive_utc(start_date, to_pydatetime=True))
        if end_date is not None:
            end = min(end, normalize_to_naive_utc(end_date, to_pydatetime=True))

        if start >= end:
            empty_df = PolarsDataFrame(schema=POLARS_DTYPE_DICT.TIME_TICK_DTYPE)
            return empty_df.lazy() if engine == 'polars_lazy' else empty_df

        return self.download_range_raw(ticker, start, end, engine=engine)


cTraderDataConnector = CTraderConnector
