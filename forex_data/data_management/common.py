# -*- coding: utf-8 -*-
"""
Created on Sat Apr 30 09:23:19 2022

@author: fiora
"""


from loguru import logger

from re import (
    fullmatch,
    findall,
    search,
    IGNORECASE
)

from typing import (
    cast,
    Any,
    List,
    Literal,
    Dict,
    Tuple
)

import requests
import random
import urllib3
from math import ceil
from bs4 import BeautifulSoup

from datetime import (
    timedelta,
    datetime,
    date,
    timezone
)

from pathlib import Path
import os
from uuid import uuid4

from attrs import (
    field,
    validators
)

from holidays import (
    country_holidays
)

# PANDAS
from pandas import (
    DataFrame as pandas_dataframe,
    concat as pandas_concat,
    Timestamp,
    isnull,
    bdate_range,
    to_datetime,
    to_timedelta,
    Timedelta,
    read_parquet as pandas_read_parquet,
    read_csv as pandas_read_csv
)

from pandas.api.types import is_datetime64_any_dtype
from pandas.tseries.frequencies import to_offset
from pandas.tseries.offsets import DateOffset

# PYARROW
from pyarrow import (
    float32 as pyarrow_float32,
    timestamp as pyarrow_timestamp,
    schema as pyarrow_schema,
    Table,
    table as pyarrow_table,
    concat_tables,
    csv as arrow_csv
)

from pyarrow.parquet import (
    write_table,
    read_table
)

# POLARS
from polars import (
    Float32 as PolarsFloat32,
    Datetime as PolarsDatetime,
    read_csv as polars_read_csv,
    concat as polars_concat,
    col,
    len as polars_len,
    read_parquet as polars_read_parquet,
    from_arrow,
    DataFrame as PolarsDataFrame,
    LazyFrame as PolarsLazyFrame,
    scan_csv as polars_scan_csv,
    scan_parquet as polars_scan_parquet,
    business_day_count
)

from dateutil.rrule import (
    rrule,
    DAILY,
    MO,
    TU,
    WE,
    TH,
    FR
)

__all__ = [
    'YEARS',
    'MONTHS',
    'DATE_FORMAT_SQL',
    'DATE_FORMAT_HISTDATA_CSV',
    'HISTDATA_URL_TICKDATA_TEMPLATE',
    'HISTDATA_BASE_DOWNLOAD_METHOD',
    'HISTDATA_BASE_DOWNLOAD_URL',
    'DEFAULT_PATHS',
    'DATA_TYPE',
    'COLUMN_NAME',
    'DATA_FILE_COLUMN_INDEX',
    'SUPPORTED_DATA_FILES',
    'SUPPORTED_DATA_ENGINES',
    'ASSET_TYPE',
    'TEMP_FOLDER',
    'TEMP_CSV_FILE',
    'DTYPE_DICT',
    'PYARROW_DTYPE_DICT',
    'POLARS_DTYPE_DICT',
    'DATA_COLUMN_NAMES',
    'FILENAME_TEMPLATE',
    'DATA_KEY',
    'TICK_TIMEFRAME',
    'YearMonthList',
    'NormalizedDict',
    'FILENAME_STR',
    'FILENAME_YEAR_STR',
    'DATE_NO_HOUR_FORMAT',
    'SQL_COMPARISON_OPERATORS',
    'SUPPORTED_SQL_COMPARISON_OPERATORS',
    'SUPPORTED_COLUMN_NAME',
    'SQL_CONDITION_AGGREGATION_MODES',
    'SUPPORTED_SQL_CONDITION_AGGREGATION_MODES',
    'HISTORICAL_DB_MIN_DATE',
    'FOREX_HOLIDAYS',
    'HISTDATA_PROVIDER',
    'DUKASCOPY_PROVIDER',
    'DISCREPANCY_ONLY_DUKASCOPY',
    'SUPPORTED_HISTORICAL_DATA_PROVIDERS',
    'TWELVEDATA_PROVIDER',
    'TWELVEDATA_PROVIDER_PLAN_LIST',
    'TWELVE_DATA_CHUNK_SIZE',
    'TWELVE_DATA_FREE_TIER_MINUTE_RATE_LIMIT',
    'TWELVE_DATA_FREE_TIER_DAY_RATE_LIMIT',
    'TWELVE_DATA_PRO_MINUTE_RATE_LIMIT',
    'TWELVE_DATA_PRO_DAY_RATE_LIMIT',
    'TWELVE_DATA_LIMIT_DATE',
    'TWELVE_DATA_TIMEFRAMES',
    'TIINGO_PROVIDER',
    'TIINGO_PROVIDER_PLAN_LIST',
    'TIINGO_CHUNK_SIZE',
    'TIINGO_TIMEFRAMES',
    'CTRADER_PROVIDER',
    'CTRADER_CHUNK_SIZE',
    'CTRADER_PRICE_DIVISOR',
    'CTRADER_TICK_REQ_MIN_INTERVAL_SEC',
    'CTRADER_TICK_CACHE_MAX_HOURS',
    'CTRADER_RATE_LIMIT_MAX_RETRIES',
    'CTRADER_TIMEFRAMES',
    'SUPPORTED_REALTIME_DATA_PROVIDERS',
    'collect_lazyframe',

    'validator_file_path',
    'validator_dir_path',
    'validate_timedelta_str',
    'get_attrs_names',
    'check_timeframe_str',
    'any_date_to_datetime64',
    'normalize_to_naive_utc',
    'empty_dataframe',
    'is_empty_dataframe',
    'shape_dataframe',
    'get_dataframe_column',
    'get_dataframe_row',
    'get_dataframe_element',
    'astype',
    'read_csv',
    'sort_dataframe',
    'concat_data',
    'list_remove_duplicates',
    'reframe_data',
    'write_csv',
    'write_parquet',
    'read_parquet',
    'to_pandas_dataframe',
    'get_pair_symbols',
    'to_source_symbol',
    'get_date_interval',
    'random_date_between',
    'get_histdata_tickers',
    'TickerNotFoundError',
    'TickerDataNotFoundError',
    'TickerDataBadTypeException',
    'TickerDataInvalidException',
    'business_days_data',
    'update_ticker_years_dict',
    'get_class_attr_keys',
    'get_class_attr_values',
    'get_class_attr_dict',
    'get_forex_holidays',
    'adjust_end_date_to_business_days',
    'adjust_start_date_to_business_days',
    'estimate_start_date_to_business_days',
    'estimate_end_date_to_business_days',
    'Timestamp',
    'PolarsDatetime',
    'PolarsFloat32',
    'PolarsDataFrame',
    'PolarsLazyFrame',
]

DISCREPANCY_ONLY_DUKASCOPY: str = '2h'


# CUSTOM EXCEPTIONS
# =============================================================================

# TickerNotFoundError:
# This exception is raised when the ticker requested is misspelled
# or does not exist in the database.


class TickerNotFoundError(Exception):
    pass


# TickerDataNotFoundError:
# This exception is raised when the ticker is found
# but data is not available or data retrieval failed.
class TickerDataNotFoundError(Exception):
    pass


# TickerDataBadTypeException:
# This exception is raised when the ticker data
# is found but data type is not compliant with the expected type.
class TickerDataBadTypeException(Exception):
    pass


# TickerDataInvalidException:
# This exception is raised when the ticker data
# is not found or invalid for generic reasons.
class TickerDataInvalidException(Exception):
    pass


# common functions, constants and templates
TEMP_FOLDER = "Temp"
TEMP_CSV_FILE = "Temp.csv"

HISTDATA_URL_TICKDATA_TEMPLATE = (
    'https://www.histdata.com/download-free-forex-historical-data/?/'
    'ascii/tick-data-quotes/{ticker}/{year}/{month_num}'
)

HISTDATA_URL_ONEMINDATA_TEMPLATE = (
    'http://www.histdata.com/download-free-forex-data/?/'
    'ascii/1-minute-bar-quotes/{pair}/{year}/{month_num}'
)

HISTDATA_BASE_DOWNLOAD_URL = "http://www.histdata.com/get.php"
HISTDATA_BASE_DOWNLOAD_METHOD = 'POST'

MONTHS = ['January', 'February', 'March', 'April', 'May', 'June',
          'July', 'August', 'September', 'October', 'November', 'December']
YEARS = list(range(2000, datetime.now().year + 1, 1))
HISTORICAL_DB_MIN_DATE = datetime(2000, 1, 1)


DATE_NO_HOUR_FORMAT = '%Y-%m-%d'
DATE_FORMAT_ISO8601 = 'ISO8601'
DATE_FORMAT_SQL = '%Y-%m-%d %H:%M:%S.%f'
DATE_FORMAT_HISTDATA_CSV = '%Y%m%d %H%M%S%3f'

# DATA_KEY_TEMPLATE_STR           = '{ticker}.Y{year}.{tf}'
# DATA_KEY_TEMPLATE_PATTERN       =  '^[A-Za-z]+.Y[0-9]+.[A-Za-z0-9]+'
# FILENAME_STR                    = '{ticker}_Y{year}_{tf}.{file_ext}'
DATA_KEY_TEMPLATE_STR = '{market}.{ticker}.{tf}'
DATA_KEY_TEMPLATE_PATTERN = '^[A-Za-z0-9]_[A-Za-z]+.[A-Za-z0-9]+'
FILENAME_STR = '{market}_{ticker}_{tf}.{file_ext}'
FILENAME_YEAR_STR = '{market}_{ticker}_{tf}_{year}.{file_ext}'
DEFAULT_TIMEZONE = 'utc'
TICK_TIMEFRAME = 'tick'

# ticker PAIR of forex market
SINGLE_CURRENCY_PATTERN_STR = '[A-Za-z]{3}'
TICKER_PATTERN = '^' + SINGLE_CURRENCY_PATTERN_STR  \
    + SINGLE_CURRENCY_PATTERN_STR + '$'
PAIR_GENERIC_FORMAT = '{TO}/{FROM}'

# TIME PATTERN
TIME_WINDOW_PATTERN_STR = '^[-+]?[0-9]+[A-Za-z]{1,}$'
TIME_WINDOW_COMPONENTS_PATTERN_STR = '^[-+]?[0-9]+|[A-Za-z]{1,}$'
TIME_WINDOW_UNIT_PATTERN_STR = '[A-Za-z]{1,}$'
GET_YEAR_FROM_TICK_KEY_PATTERN_STR = '^[A-Za-z].Y[0-9].TICK'
YEAR_FIELD_PATTERN_STR = '^Y([0-9]{4,})$'
POLARS_DURATION_PATTERN_STR = '^[0-9]+(ns|us|ms|s|m|h|d|w|mo|q|y|i)$'
PYARROW_DURATION_PATTERN_STR = '^[0-9]+(ns|us|ms|s|m|h|d|w|mo|q|y|i)$'


# GENERAL UTILITIES
def get_class_attr_keys(var):

    defined_keys = []

    try:

        keys = vars(var)

        defined_keys = [key for key in keys
                        if not search(r'__(\w+)__',
                                      key)]

    except Exception:

        return None

    return defined_keys


def get_class_attr_values(var):

    defined_vals = []

    dict_var = dict(vars(var))
    keys = get_class_attr_keys(var)

    try:

        defined_vals = [dict_var[key] for key in keys]

    except Exception:

        return None

    return defined_vals


def get_class_attr_dict(var):

    def_keys = get_class_attr_keys(var)

    return {key: getattr(var, key)
            for key in def_keys}

# auxiliary CONSTANT DEFINITIONS

# key template: <ticker>.Y<year>.<timeframe>.<data-type>


class DATA_KEY:

    MARKET = 0
    TICKER_INDEX = 1
    TF_INDEX = 2
    YEAR_INDEX = 3


# filename template : <ticker>_Y<year>_<timeframe>.<filetype>
class FILENAME_TEMPLATE:

    TICKER_INDEX = 0
    YEAR_INDEX = 1
    YEAR_NUMERICAL_CHAR = 1
    TF_INDEX = 2
    FILETYPE_INDEX = 3


class DEFAULT_PATHS:

    BASE_PATH = str(Path.home() / '.database')
    HIST_DATA_FOLDER = 'HistoricalData'
    REALTIME_DATA_FOLDER = 'RealtimeData'


class DATA_TYPE:
    CSV_FILETYPE = 'csv'
    PARQUET_FILETYPE = 'parquet'


class DATA_FILE_COLUMN_INDEX:

    TIMESTAMP = 0


SUPPORTED_DATA_FILES = [
    DATA_TYPE.CSV_FILETYPE,
    DATA_TYPE.PARQUET_FILETYPE
]

# supported dataframe engines
# pyarrow is inserted but reframe operation all in pyarrow
# is not yet available, now it is masked
# to a refame call with polars
# reframe_data() on pyarrow Table
SUPPORTED_DATA_ENGINES = [
    'pandas',
    'pyarrow',
    'polars',
    'polars_lazy'
]

# SINGLE BASE DATA COMPOSIION TEMPLATE: ['open','close','high','low']
# with datetime/timestamp as index
# column names for dataframes TICK and timeframe filtered
# OHLC and related column names


class COLUMN_NAME:

    TIMESTAMP = 'timestamp'
    OPEN = 'open'
    HIGH = 'high'
    LOW = 'low'
    CLOSE = 'close'
    ASK = 'ask'
    BID = 'bid'
    VOLUME = 'volume'
    ASK_VOLUME = 'ask_volume'
    BID_VOLUME = 'bid_volume'
    VWMP = 'vwmp'  # volume weighted mid price
    VWMP_AVG = 'vwmp_avg'  # average volume weighted mid price
    P_VALUE = 'p'
    TRANSACTIONS = 'transactions'
    OTC = 'otc'
    VWAP = 'vwap'


SUPPORTED_COLUMN_NAME = Literal[
    COLUMN_NAME.TIMESTAMP,
    COLUMN_NAME.OPEN,
    COLUMN_NAME.HIGH,
    COLUMN_NAME.LOW,
    COLUMN_NAME.CLOSE,
    COLUMN_NAME.ASK,
    COLUMN_NAME.BID,
    COLUMN_NAME.VOLUME,
    COLUMN_NAME.P_VALUE,
    COLUMN_NAME.TRANSACTIONS,
    COLUMN_NAME.VWAP,
    COLUMN_NAME.VWMP_AVG
]


class DATA_COLUMN_NAMES:

    TICK_DATA = [
        COLUMN_NAME.TIMESTAMP,
        COLUMN_NAME.ASK,
        COLUMN_NAME.BID,
        COLUMN_NAME.ASK_VOLUME,
        COLUMN_NAME.BID_VOLUME,
        COLUMN_NAME.VWMP
    ]
    TF_DATA = [
        COLUMN_NAME.TIMESTAMP,
        COLUMN_NAME.OPEN,
        COLUMN_NAME.HIGH,
        COLUMN_NAME.LOW,
        COLUMN_NAME.CLOSE,
        COLUMN_NAME.ASK,
        COLUMN_NAME.BID,
        COLUMN_NAME.ASK_VOLUME,
        COLUMN_NAME.BID_VOLUME,
        COLUMN_NAME.VWMP,
        COLUMN_NAME.VWMP_AVG
    ]
    TICK_DATA_TIME_INDEX = [
        COLUMN_NAME.ASK,
        COLUMN_NAME.BID,
        COLUMN_NAME.ASK_VOLUME,
        COLUMN_NAME.BID_VOLUME,
        COLUMN_NAME.VWMP
    ]
    TF_DATA_TIME_INDEX = [
        COLUMN_NAME.OPEN,
        COLUMN_NAME.HIGH,
        COLUMN_NAME.LOW,
        COLUMN_NAME.CLOSE,
        COLUMN_NAME.ASK,
        COLUMN_NAME.BID,
        COLUMN_NAME.ASK_VOLUME,
        COLUMN_NAME.BID_VOLUME,
        COLUMN_NAME.VWMP,
        COLUMN_NAME.VWMP_AVG
    ]


class DB_MODE:

    FULL_MODE = 'FULL_MODE'
    HISTORICAL_MODE = 'HISTORICAL_MODE'
    REALTIME_MODE = 'REALTIME_MODE'


class ASSET_TYPE:

    STOCK = 'STOCK'
    ETF = 'ETF'
    FOREX = 'FOREX'


class SQL_COMPARISON_OPERATORS:

    GREATER_THAN = '>'
    LESS_THAN = '<'
    GREATER_THAN_OR_EQUAL = '>='
    LESS_THAN_OR_EQUAL = '<='
    EQUAL = '=='
    NOT_EQUAL = '!='


SUPPORTED_SQL_COMPARISON_OPERATORS = Literal[
    SQL_COMPARISON_OPERATORS.GREATER_THAN,
    SQL_COMPARISON_OPERATORS.LESS_THAN,
    SQL_COMPARISON_OPERATORS.GREATER_THAN_OR_EQUAL,
    SQL_COMPARISON_OPERATORS.LESS_THAN_OR_EQUAL,
    SQL_COMPARISON_OPERATORS.EQUAL,
    SQL_COMPARISON_OPERATORS.NOT_EQUAL
]


class SQL_CONDITION_AGGREGATION_MODES:

    AND = 'AND'
    OR = 'OR'


SUPPORTED_SQL_CONDITION_AGGREGATION_MODES = Literal[
    SQL_CONDITION_AGGREGATION_MODES.AND,
    SQL_CONDITION_AGGREGATION_MODES.OR
]


# auxiliary functions

# get elements from db key
def get_db_key_elements(key):

    res = fullmatch(DATA_KEY_TEMPLATE_STR, key)

    if res:

        return res.groups()

    else:

        logger.error(
            f'key {key} does not respect regex template {DATA_KEY_TEMPLATE_STR}')
        raise ValueError


# parse argument to get datetime object with date format as input
def infer_date_from_format_dt(s, date_format='ISO8601', unit=None, utc=False):

    if unit:

        return to_datetime(s,
                           unit=unit,
                           utc=utc)

    else:

        return to_datetime(s,
                           format=date_format,
                           utc=utc)


# parse timeframe as string and validate if it is valid
# following pandas DateOffset freqstr rules and 'TICK' (=lowest timeframe available)
# link to official pandas doc
# https://pandas.pydata.org/docs/user_guide/timeseries.html#dateoffset-objects
# add compatibility to polars frequency string
def check_timeframe_str(tf: str | Timedelta | DateOffset,
                        engine: Literal['pandas',
                                        'polars',
                                        'polars_lazy',
                                        'pyarrow'] = 'pandas'):

    if tf == TICK_TIMEFRAME:

        return tf

    elif isinstance(tf, Timedelta):

        '''
        Timedelta type is acceptd by all engines supported
        '''
        return tf

    elif engine == 'pandas':

        '''
        timeframe value check for pandas engine
        '''
        try:

            if isinstance(to_offset(tf), DateOffset):

                return tf

            else:

                logger.critical(f"Type check: Invalid timeframe for pandas: {tf}")
                raise ValueError

        except ValueError:

            logger.critical(f"Type check: Invalid timeframe for pandas: {tf}")
            raise

    elif (
            engine == 'polars' or
        engine == 'polars_lazy' or
        engine == 'pyarrow'
    ):

        '''
        timeframe value check for polars engine
        '''

        if isinstance(tf, str):

            if fullmatch(POLARS_DURATION_PATTERN_STR, tf, flags=IGNORECASE):

                return tf

            else:

                logger.critical(f"Type check: Invalid timeframe for polars: {tf}")
                raise ValueError

        elif isinstance(tf, timedelta):

            return tf

        else:

            logger.critical(f"Type check: Invalid timeframe for polars: {tf}")
            raise ValueError

    else:

        logger.critical(f"Type check: Invalid engine: {engine}")
        raise ValueError


# PAIR symbol functions
def get_pair_symbols(ticker):

    components = findall(SINGLE_CURRENCY_PATTERN_STR, ticker)

    if len(components) == 2:

        return components[0], components[1]

    else:

        return None


def to_source_symbol(ticker, source):

    to_symbol, from_symbol = get_pair_symbols(ticker)

    return PAIR_TWELVE_DATA_FORMAT.format(TO=to_symbol,
                                          FROM=from_symbol)


# TIMESTAMP RELATED FUNCTIONS

def timewindow_str_to_timedelta(time_window_str):

    if fullmatch(TIME_WINDOW_PATTERN_STR, time_window_str):

        return Timedelta(time_window_str)

    else:

        logger.error('time window pattern not match: '
                     '"<integer_multiplier><unit>" str')
        raise ValueError


def any_date_to_datetime64(any_date,
                           date_format='ISO8601',
                           unit=None,
                           to_pydatetime=False):

    try:

        any_date = infer_date_from_format_dt(any_date,
                                             date_format,
                                             unit=unit)

        if to_pydatetime:

            any_date = any_date.to_pydatetime()

    except Exception as e:

        logger.error(f'date {any_date} conversion failed, '
                     f'failed conversion to {date_format} '
                     'date format')
        raise

    return any_date


def normalize_to_naive_utc(date_val: Any, to_pydatetime: bool = False) -> Any:
    """
    Normalize any date/timestamp representation (str, int/float unix timestamp,
    datetime, pd.Timestamp, pl.Datetime) into a timezone-naive UTC timestamp.

    - If 'now', resolves to current UTC time stripped of tzinfo.
    - If already timezone-aware, converts to UTC and strips tzinfo.
    - If timezone-naive, retains the naive value assuming UTC.
    - If to_pydatetime=True, returns Python datetime instead of pd.Timestamp.
    """
    if date_val is None:
        return None

    if isinstance(date_val, str):
        cleaned = date_val.strip()
        if cleaned.lower() == 'now':
            dt_now = datetime.now(timezone.utc).replace(tzinfo=None)
            return dt_now if to_pydatetime else Timestamp(dt_now)

    if isinstance(date_val, (int, float)):
        sec = date_val / 1000.0 if date_val > 1e11 else float(date_val)
        dt_val = datetime.fromtimestamp(sec, tz=timezone.utc).replace(tzinfo=None)
        return dt_val if to_pydatetime else Timestamp(dt_val)

    if isinstance(date_val, date) and not isinstance(date_val, datetime):
        dt_val = datetime.combine(date_val, datetime.min.time())
        return dt_val if to_pydatetime else Timestamp(dt_val)

    if not isinstance(date_val, (datetime, Timestamp)):
        dt_val = any_date_to_datetime64(date_val)
    else:
        dt_val = date_val

    if hasattr(dt_val, 'tz') and dt_val.tz is not None:
        dt_val = dt_val.tz_convert('UTC').tz_localize(None)
    elif hasattr(dt_val, 'tzinfo') and dt_val.tzinfo is not None:
        dt_val = dt_val.astimezone(timezone.utc).replace(tzinfo=None)

    if to_pydatetime:
        if hasattr(dt_val, 'to_pydatetime'):
            return dt_val.to_pydatetime()
        elif isinstance(dt_val, datetime):
            return dt_val
    else:
        if not isinstance(dt_val, Timestamp):
            return Timestamp(dt_val)

    return dt_val


def get_date_interval(start=None,
                      end=None,
                      interval_start_mode=None,
                      interval_end_mode='now',
                      interval_timespan=None,
                      freq=None,
                      normalize=False,
                      bdays=False):

    # create start and end date as timestamp instances
    start_date = Timestamp(start)
    end_date = Timestamp(end)

    if interval_timespan:

        # a variety of interval mode could be implemented

        # 'now' - end of date interval is timestamp now
        if interval_end_mode == 'now':

            end_date = Timestamp.now()
            start_date = end_date - timewindow_str_to_timedelta(interval_timespan)

        if bdays:

            components = findall(TIME_WINDOW_COMPONENTS_PATTERN_STR,
                                 interval_timespan)

            # fixed days redundancy check available only with 'd' type requested
            # timespan
            if components[1] == 'd':

                days_list = list(
                    rrule(freq=DAILY,
                          dtstart=start_date,
                          until=end_date,
                          byweekday=(MO, TU, WE, TH, FR))
                )

                while len(days_list) < int(components[0]):

                    start_date = start_date - Timedelta(days=1)

                    days_list = list(
                        rrule(freq=DAILY,
                              dtstart=start_date,
                              until=end_date,
                              byweekday=(MO, TU, WE, TH, FR))
                    )

    # Timestamp() constructor ensures these are Timestamp objects
    if normalize:

        if not isnull(start_date):
            start_date = Timestamp.normalize(start_date)

        if not isnull(end_date):
            end_date = Timestamp.normalize(end_date)

    start_date = any_date_to_datetime64(start_date)
    end_date = any_date_to_datetime64(end_date)

    # generate DateTimeIndex if freq is set
    # otherwise return just start and end of interval
    if freq:

        bdate_dtindex = bdate_range(start=start_date,
                                    end=end_date,
                                    freq=freq,
                                    tz=None,
                                    normalize=normalize,
                                    name='timestamp'
                                    )

        return start_date, end_date, bdate_dtindex

    else:

        return start_date, end_date


def random_date_between(start_date, end_date):
    """
    Get a random datetime between two datetime objects.

    Args:
        start_date (datetime): The start date.
        end_date (datetime): The end date.

    Returns:
        datetime: A random datetime between start_date and end_date.
    """
    delta = end_date - start_date
    random_seconds = random.randint(0, int(delta.total_seconds()))
    return start_date + timedelta(seconds=random_seconds)


# BASE OPERATIONS WITH DATAFRAME
# depending on dataframe engine support
# for supported engines see var SUPPORTED_DATA_ENGINES


# DATA ENGINES TYPES DICTIONARY
class DTYPE_DICT:

    TICK_DTYPE = {
        COLUMN_NAME.ASK: 'float32',
        COLUMN_NAME.BID: 'float32',
        COLUMN_NAME.ASK_VOLUME: 'float32',
        COLUMN_NAME.BID_VOLUME: 'float32',
        COLUMN_NAME.VWMP: 'float32'
    }
    TF_DTYPE = {
        COLUMN_NAME.OPEN: 'float32',
        COLUMN_NAME.HIGH: 'float32',
        COLUMN_NAME.LOW: 'float32',
        COLUMN_NAME.CLOSE: 'float32',
        COLUMN_NAME.ASK: 'float32',
        COLUMN_NAME.BID: 'float32',
        COLUMN_NAME.ASK_VOLUME: 'float32',
        COLUMN_NAME.BID_VOLUME: 'float32',
        COLUMN_NAME.VWMP: 'float32',
        COLUMN_NAME.VWMP_AVG: 'float32'
    }
    TIME_TICK_DTYPE = {
        COLUMN_NAME.TIMESTAMP: 'datetime64[ms]',
        COLUMN_NAME.ASK: 'float32',
        COLUMN_NAME.BID: 'float32',
        COLUMN_NAME.ASK_VOLUME: 'float32',
        COLUMN_NAME.BID_VOLUME: 'float32',
        COLUMN_NAME.VWMP: 'float32'
    }
    TIME_TF_DTYPE = {
        COLUMN_NAME.TIMESTAMP: 'datetime64[ms]',
        COLUMN_NAME.OPEN: 'float32',
        COLUMN_NAME.HIGH: 'float32',
        COLUMN_NAME.LOW: 'float32',
        COLUMN_NAME.CLOSE: 'float32',
        COLUMN_NAME.ASK: 'float32',
        COLUMN_NAME.BID: 'float32',
        COLUMN_NAME.ASK_VOLUME: 'float32',
        COLUMN_NAME.BID_VOLUME: 'float32',
        COLUMN_NAME.VWMP: 'float32',
        COLUMN_NAME.VWMP_AVG: 'float32'
    }


class PYARROW_DTYPE_DICT:

    TICK_DTYPE = {
        COLUMN_NAME.ASK: pyarrow_float32(),
        COLUMN_NAME.BID: pyarrow_float32(),
        COLUMN_NAME.ASK_VOLUME: pyarrow_float32(),
        COLUMN_NAME.BID_VOLUME: pyarrow_float32(),
        COLUMN_NAME.VWMP: pyarrow_float32()
    }
    TF_DTYPE = {
        COLUMN_NAME.OPEN: pyarrow_float32(),
        COLUMN_NAME.HIGH: pyarrow_float32(),
        COLUMN_NAME.LOW: pyarrow_float32(),
        COLUMN_NAME.CLOSE: pyarrow_float32(),
        COLUMN_NAME.ASK: pyarrow_float32(),
        COLUMN_NAME.BID: pyarrow_float32(),
        COLUMN_NAME.ASK_VOLUME: pyarrow_float32(),
        COLUMN_NAME.BID_VOLUME: pyarrow_float32(),
        COLUMN_NAME.VWMP: pyarrow_float32(),
        COLUMN_NAME.VWMP_AVG: pyarrow_float32()
    }
    TIME_TICK_DTYPE = {
        COLUMN_NAME.TIMESTAMP: pyarrow_timestamp('ms'),
        COLUMN_NAME.ASK: pyarrow_float32(),
        COLUMN_NAME.BID: pyarrow_float32(),
        COLUMN_NAME.ASK_VOLUME: pyarrow_float32(),
        COLUMN_NAME.BID_VOLUME: pyarrow_float32(),
        COLUMN_NAME.VWMP: pyarrow_float32()
    }
    TIME_TF_DTYPE = {
        COLUMN_NAME.TIMESTAMP: pyarrow_timestamp('ms'),
        COLUMN_NAME.OPEN: pyarrow_float32(),
        COLUMN_NAME.HIGH: pyarrow_float32(),
        COLUMN_NAME.LOW: pyarrow_float32(),
        COLUMN_NAME.CLOSE: pyarrow_float32(),
        COLUMN_NAME.ASK: pyarrow_float32(),
        COLUMN_NAME.BID: pyarrow_float32(),
        COLUMN_NAME.ASK_VOLUME: pyarrow_float32(),
        COLUMN_NAME.BID_VOLUME: pyarrow_float32(),
        COLUMN_NAME.VWMP: pyarrow_float32(),
        COLUMN_NAME.VWMP_AVG: pyarrow_float32()
    }


class POLARS_DTYPE_DICT:

    TICK_DTYPE = {
        COLUMN_NAME.ASK: PolarsFloat32,
        COLUMN_NAME.BID: PolarsFloat32,
        COLUMN_NAME.ASK_VOLUME: PolarsFloat32,
        COLUMN_NAME.BID_VOLUME: PolarsFloat32,
        COLUMN_NAME.VWMP: PolarsFloat32
    }
    TF_DTYPE = {
        COLUMN_NAME.OPEN: PolarsFloat32,
        COLUMN_NAME.HIGH: PolarsFloat32,
        COLUMN_NAME.LOW: PolarsFloat32,
        COLUMN_NAME.CLOSE: PolarsFloat32,
        COLUMN_NAME.ASK: PolarsFloat32,
        COLUMN_NAME.BID: PolarsFloat32,
        COLUMN_NAME.ASK_VOLUME: PolarsFloat32,
        COLUMN_NAME.BID_VOLUME: PolarsFloat32,
        COLUMN_NAME.VWMP: PolarsFloat32,
        COLUMN_NAME.VWMP_AVG: PolarsFloat32
    }
    TIME_TICK_DTYPE = {
        COLUMN_NAME.TIMESTAMP: PolarsDatetime('ms'),
        COLUMN_NAME.ASK: PolarsFloat32,
        COLUMN_NAME.BID: PolarsFloat32,
        COLUMN_NAME.ASK_VOLUME: PolarsFloat32,
        COLUMN_NAME.BID_VOLUME: PolarsFloat32,
        COLUMN_NAME.VWMP: PolarsFloat32
    }
    TIME_TF_DTYPE = {
        COLUMN_NAME.TIMESTAMP: PolarsDatetime('ms'),
        COLUMN_NAME.OPEN: PolarsFloat32,
        COLUMN_NAME.HIGH: PolarsFloat32,
        COLUMN_NAME.LOW: PolarsFloat32,
        COLUMN_NAME.CLOSE: PolarsFloat32,
        COLUMN_NAME.ASK: PolarsFloat32,
        COLUMN_NAME.BID: PolarsFloat32,
        COLUMN_NAME.ASK_VOLUME: PolarsFloat32,
        COLUMN_NAME.BID_VOLUME: PolarsFloat32,
        COLUMN_NAME.VWMP: PolarsFloat32,
        COLUMN_NAME.VWMP_AVG: PolarsFloat32
    }

# DATA ENGINES FUNCTIONS


def empty_dataframe(engine):

    if engine == 'pandas':

        return pandas_dataframe()

    elif engine == 'pyarrow':

        return pyarrow_table([])

    elif engine == 'polars':

        return PolarsDataFrame()

    elif engine == 'polars_lazy':

        return PolarsLazyFrame()

    else:

        logger.error('function empty_dataframe not available'
                     f' for engine {engine}')
        raise ValueError


def is_empty_dataframe(dataframe):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe.empty

    elif isinstance(dataframe, Table):

        return (not bool(dataframe))

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe.is_empty()

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.collect().is_empty()

    else:

        logger.error('function is_empty_dataframe not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def shape_dataframe(dataframe):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe.shape

    elif isinstance(dataframe, Table):

        return dataframe.shape

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe.shape

    elif isinstance(dataframe, PolarsLazyFrame):

        return (
            dataframe.select(polars_len()).collect().item(0, 0),
            dataframe.collect_schema().len()
        )

    else:

        logger.error('function shape_dataframe not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def sort_dataframe(dataframe, column):

    if isinstance(dataframe, pandas_dataframe):
        if dataframe.empty and column not in dataframe.columns:
            return dataframe
        return dataframe.sort_values(by=[column])

    elif isinstance(dataframe, Table):
        if dataframe.num_rows == 0 and column not in dataframe.column_names:
            return dataframe
        return dataframe.sort_by(column)

    elif isinstance(dataframe, PolarsDataFrame):
        if len(dataframe.columns) == 0:
            return dataframe
        return dataframe.sort(column, nulls_last=True)

    elif isinstance(dataframe, PolarsLazyFrame):
        if len(dataframe.collect_schema().names()) == 0:
            return dataframe
        return dataframe.sort(column, nulls_last=True)

    else:

        logger.error('function sort_dataframe not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def get_dataframe_column(dataframe, column):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe[column]

    elif isinstance(dataframe, Table):

        return dataframe[column]

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe[column]

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.select(column).collect()

    else:

        logger.error('function get_dataframe_column not available'
                     ' for instance of type'
                     f' {type(dataframe)}')


def get_dataframe_row(dataframe, row):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe.loc[row]

    elif isinstance(dataframe, Table):

        return dataframe.slice(row, 1)

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe.slice(row, 1)

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.slice(row, 1)

    else:

        logger.error('function get_dataframe_row not available'
                     ' for instance of type'
                     f' {type(dataframe)}')


def get_dataframe_element(dataframe, column, row):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe[column][row]

    elif isinstance(dataframe, Table):

        return dataframe[column][row]

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe[column][row]

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.select(column).collect().item(row, 0)

    else:

        logger.error('function get_dataframe_element not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def dtype_dict_to_pyarrow_schema(dtype_dict):

    return pyarrow_schema(dtype_dict.items())


def astype(dataframe, dtype_dict):

    if isinstance(dataframe, pandas_dataframe):

        return dataframe.astype(dtype_dict)

    elif isinstance(dataframe, Table):

        return dataframe.cast(dtype_dict_to_pyarrow_schema(dtype_dict))

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe.cast(dtype_dict)

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.cast(dtype_dict)

    else:

        logger.error('function astype not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def read_parquet(engine, filepath):

    if engine == 'pandas':

        return pandas_read_parquet(filepath)

    elif engine == 'pyarrow':

        return read_table(filepath)

    elif engine == 'polars':

        return polars_read_parquet(filepath)

    elif engine == 'polars_lazy':

        return polars_scan_parquet(filepath)

    else:

        logger.error('function read_parquet not available'
                     f' for engine {engine}')
        raise ValueError


def write_parquet(dataframe, filepath):
    target_path = Path(filepath)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid4().hex}.tmp")

    try:
        if isinstance(dataframe, pandas_dataframe):
            try:
                dataframe.to_parquet(tmp_path, index=True)
            except Exception as e:
                logger.exception(f'pandas write parquet failed: {e}')
                raise

        elif isinstance(dataframe, Table):
            try:
                write_table(dataframe, tmp_path)
            except Exception as e:
                logger.exception(f'pyarrow write parquet failed: {e}')
                raise

        elif isinstance(dataframe, PolarsDataFrame):
            try:
                dataframe.write_parquet(tmp_path)
            except Exception as e:
                logger.exception(f'polars write parquet failed: {e}')
                raise

        elif isinstance(dataframe, PolarsLazyFrame):
            try:
                dataframe.sink_parquet(tmp_path)
            except Exception as e:
                logger.exception(f'polars lazyframe sink '
                                 'parquet failed: {e}')
                raise

        else:
            logger.error('function write_parquet not available'
                         ' for instance of type'
                         f' {type(dataframe)}')
            raise ValueError

        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def read_csv(engine, file, **kwargs):

    if engine == 'pandas':

        return pandas_read_csv(file, **kwargs)

    elif engine == 'pyarrow':

        return arrow_csv.read_csv(file, **kwargs)

    elif engine == 'polars':

        return polars_read_csv(file, **kwargs)

    elif engine == 'polars_lazy':

        return polars_scan_csv(file, **kwargs)

    else:

        logger.error('function read_csv not available'
                     f' for engine {engine}')
        raise ValueError


def write_csv(dataframe, file, **kwargs):

    if isinstance(dataframe, pandas_dataframe):

        try:

            # IMPORTANT
            # pandas dataframe case
            # avoid date_format parameter since it is reported that
            # it makes to_csv to be excessively long with column data
            # being datetime data type
            # see: https://github.com/pandas-dev/pandas/issues/37484
            #      https://stackoverflow.com/questions/65903287/pandas-1-2-1-to-csv-performance-with-datetime-as-the-index-and-setting-date-form

            dataframe.to_csv(file,
                             header=True,
                             **kwargs)

        except Exception as e:

            logger.exception(f'Error writing csv file {file}'
                             f' with data type {type(dataframe)}: {e}')
            raise IOError

    elif isinstance(dataframe, Table):

        try:

            arrow_csv.write_csv(dataframe, file, **kwargs)

        except Exception as e:

            logger.exception(f'Error writing csv file {file}'
                             f' with data type {type(dataframe)}: {e}')
            raise IOError

    elif isinstance(dataframe, PolarsDataFrame):

        try:

            dataframe.write_csv(file, **kwargs)

        except Exception as e:

            logger.exception(f'Error writing csv file {file}'
                             f' with data type {type(dataframe)}: {e}')
            raise IOError

    elif isinstance(dataframe, PolarsLazyFrame):

        try:

            dataframe.sink_csv(file, **kwargs)

        except Exception as e:

            logger.exception(f'Error writing csv file {file}'
                             f' with data type {type(dataframe)}: {e}')
            raise IOError

    else:

        logger.error('function write_csv not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def concat_data(data_list=field(validator=validators.instance_of(list))):

    if not isinstance(data_list, list):

        logger.error('required input as list')
        raise TypeError

    # assume data type is unique by input
    # get type from first element

    if isinstance(data_list[0], pandas_dataframe):

        return pandas_concat(data_list,
                             ignore_index=False,
                             copy=False)

    elif isinstance(data_list[0], Table):

        return concat_tables(data_list)

    elif isinstance(data_list[0], (PolarsDataFrame, PolarsLazyFrame)):
        if any(isinstance(x, PolarsLazyFrame) for x in data_list):
            data_list = [x.lazy() if isinstance(x, PolarsDataFrame) else x for x in data_list]
        return polars_concat(data_list, how='vertical')

    else:

        logger.error('function concat not available'
                     ' for instance of type'
                     f' {type(data_list[0])}')
        raise ValueError


def to_pandas_dataframe(dataframe):

    # convert to pandas dataframe
    # useful for those calls
    # requiring pandas as input
    # or pandas functions not covered
    # by other dataframe instance

    if isinstance(dataframe, pandas_dataframe):

        return dataframe

    elif isinstance(dataframe, Table):

        return dataframe.to_pandas()

    elif isinstance(dataframe, PolarsDataFrame):

        return dataframe.to_pandas(use_pyarrow_extension_array=True)

    elif isinstance(dataframe, PolarsLazyFrame):

        return dataframe.collect().to_pandas(use_pyarrow_extension_array=True)

    else:

        logger.error('function to_pandas() not available'
                     ' for instance of type'
                     f' {type(dataframe)}')
        raise ValueError


def reframe_data(dataframe, tf):
    '''


    Parameters
    ----------
    data : TYPE
        DESCRIPTION.
    tf : TYPE
        DESCRIPTION.

    Raises
    ------
    ValueError
        DESCRIPTION.

    Returns
    -------
    Dataframe
        DESCRIPTION.

    '''

    if is_empty_dataframe(dataframe):

        return dataframe

    if isinstance(dataframe, pandas_dataframe):

        # assert timeframe input value
        tf = check_timeframe_str(tf, engine='pandas')

        if tf == TICK_TIMEFRAME:

            logger.warning(f'reframe not possible with target {TICK_TIMEFRAME}')

            return dataframe

        if not is_datetime64_any_dtype(dataframe.index):

            if COLUMN_NAME.TIMESTAMP in dataframe.columns:

                if not is_datetime64_any_dtype(
                        dataframe[COLUMN_NAME.TIMESTAMP]):

                    try:

                        dataframe[COLUMN_NAME.TIMESTAMP] = any_date_to_datetime64(
                            dataframe[COLUMN_NAME.TIMESTAMP])

                    except Exception as e:

                        logger.exception('Pandas engine: '
                                         'Failed conversion of timestamp columns '
                                         'to DatetimeIndex')
                        raise

            else:

                logger.error('Pandas engine: required column with '
                             f'name {COLUMN_NAME.TIMESTAMP}')
                raise ValueError

        # use pandas functions to reframe data on pandas Dataframe

        dataframe = sort_dataframe(dataframe, COLUMN_NAME.TIMESTAMP)

        dataframe = dataframe.set_index(COLUMN_NAME.TIMESTAMP,
                                        inplace=False,
                                        drop=True
                                        )

        # resample based on TICK_DATA columns
        if all([col in DATA_COLUMN_NAMES.TICK_DATA_TIME_INDEX
                for col in dataframe.columns]):

            # resample vwmp to ohlc
            ohlc_df = dataframe[COLUMN_NAME.VWMP].resample(tf).ohlc().interpolate(method='nearest')
            # Sum the volumes
            ask_vol_df = dataframe[COLUMN_NAME.ASK_VOLUME].resample(tf).sum()
            bid_vol_df = dataframe[COLUMN_NAME.BID_VOLUME].resample(tf).sum()
            # Mean of vwmp for vwmp_avg
            vwmp_avg_df = dataframe[COLUMN_NAME.VWMP].resample(tf).mean()
            # Last values for ask, bid, vwmp
            ask_df = dataframe[COLUMN_NAME.ASK].resample(tf).last()
            bid_df = dataframe[COLUMN_NAME.BID].resample(tf).last()
            vwmp_df = dataframe[COLUMN_NAME.VWMP].resample(tf).last()

            # Combine them
            dataframe = pandas_concat([ohlc_df, ask_df, bid_df, ask_vol_df, bid_vol_df, vwmp_df, vwmp_avg_df], axis=1)
            dataframe.columns = DATA_COLUMN_NAMES.TF_DATA_TIME_INDEX

        elif all([col in DATA_COLUMN_NAMES.TF_DATA_TIME_INDEX
                  for col in dataframe.columns]):

            # resample along given data already in ohlc format
            dataframe = dataframe.resample(tf).interpolate(method='nearest')

        else:

            logger.error(f'data columns {dataframe.columns} invalid, '
                         f'required {DATA_COLUMN_NAMES.TICK_DATA_TIME_INDEX} '
                         f'or {DATA_COLUMN_NAMES.TF_DATA_TIME_INDEX}')
            raise ValueError

        return dataframe.reset_index(drop=False)

    elif isinstance(dataframe, Table):

        # assert timeframe input value
        tf = check_timeframe_str(tf, engine='pyarrow')

        if all([col in DATA_COLUMN_NAMES.TICK_DATA
                for col in dataframe.column_names]):

            # convert to polars dataframe
            dataframe = from_arrow(dataframe,
                                   schema=cast(Any, POLARS_DTYPE_DICT.TIME_TICK_DTYPE))

        elif all([col in DATA_COLUMN_NAMES.TF_DATA
                  for col in dataframe.column_names]):

            # convert to polars dataframe
            dataframe = from_arrow(dataframe,
                                   schema=cast(Any, POLARS_DTYPE_DICT.TIME_TF_DTYPE))

        # perform operation
        # convert to arrow Table and return
        return reframe_data(dataframe, tf).to_arrow()

    elif isinstance(dataframe, PolarsDataFrame):

        # assert timeframe input value
        tf = check_timeframe_str(tf, engine='polars')

        tf = tf.lower()

        dataframe = sort_dataframe(dataframe, COLUMN_NAME.TIMESTAMP)

        if all([col in DATA_COLUMN_NAMES.TICK_DATA
                for col in dataframe.columns]):

            return dataframe.group_by_dynamic(
                COLUMN_NAME.TIMESTAMP,
                every=tf).agg(col(COLUMN_NAME.VWMP).first().alias(COLUMN_NAME.OPEN),
                              col(COLUMN_NAME.VWMP).max().alias(COLUMN_NAME.HIGH),
                              col(COLUMN_NAME.VWMP).min().alias(COLUMN_NAME.LOW),
                              col(COLUMN_NAME.VWMP).last().alias(COLUMN_NAME.CLOSE),
                              col(COLUMN_NAME.ASK).last().alias(COLUMN_NAME.ASK),
                              col(COLUMN_NAME.BID).last().alias(COLUMN_NAME.BID),
                              col(COLUMN_NAME.ASK_VOLUME).sum().alias(COLUMN_NAME.ASK_VOLUME),
                              col(COLUMN_NAME.BID_VOLUME).sum().alias(COLUMN_NAME.BID_VOLUME),
                              col(COLUMN_NAME.VWMP).last().alias(COLUMN_NAME.VWMP),
                              col(COLUMN_NAME.VWMP).mean().alias(COLUMN_NAME.VWMP_AVG)
                              )

        elif all([col in DATA_COLUMN_NAMES.TF_DATA
                  for col in dataframe.columns]):

            return dataframe.group_by_dynamic(
                COLUMN_NAME.TIMESTAMP,
                every=tf).agg(col(COLUMN_NAME.OPEN).first(),
                              col(COLUMN_NAME.HIGH).max(),
                              col(COLUMN_NAME.LOW).min(),
                              col(COLUMN_NAME.CLOSE).last(),
                              col(COLUMN_NAME.ASK).last(),
                              col(COLUMN_NAME.BID).last(),
                              col(COLUMN_NAME.ASK_VOLUME).sum(),
                              col(COLUMN_NAME.BID_VOLUME).sum(),
                              col(COLUMN_NAME.VWMP).last(),
                              col(COLUMN_NAME.VWMP_AVG).mean()
                              )

        else:

            logger.error(f'data columns {dataframe.columns} invalid, '
                         f'required {DATA_COLUMN_NAMES.TICK_DATA} '
                         f'or {DATA_COLUMN_NAMES.TF_DATA}')
            raise ValueError

    elif isinstance(dataframe, PolarsLazyFrame):

        tf = tf.lower()

        dataframe = dataframe.sort(COLUMN_NAME.TIMESTAMP, nulls_last=True)

        if all([col in DATA_COLUMN_NAMES.TICK_DATA
                for col in dataframe.collect_schema().names()]):

            return dataframe.group_by_dynamic(
                COLUMN_NAME.TIMESTAMP,
                every=tf).agg(col(COLUMN_NAME.VWMP).first().alias(COLUMN_NAME.OPEN),
                              col(COLUMN_NAME.VWMP).max().alias(COLUMN_NAME.HIGH),
                              col(COLUMN_NAME.VWMP).min().alias(COLUMN_NAME.LOW),
                              col(COLUMN_NAME.VWMP).last().alias(COLUMN_NAME.CLOSE),
                              col(COLUMN_NAME.ASK).last().alias(COLUMN_NAME.ASK),
                              col(COLUMN_NAME.BID).last().alias(COLUMN_NAME.BID),
                              col(COLUMN_NAME.ASK_VOLUME).sum().alias(COLUMN_NAME.ASK_VOLUME),
                              col(COLUMN_NAME.BID_VOLUME).sum().alias(COLUMN_NAME.BID_VOLUME),
                              col(COLUMN_NAME.VWMP).last().alias(COLUMN_NAME.VWMP),
                              col(COLUMN_NAME.VWMP).mean().alias(COLUMN_NAME.VWMP_AVG)
                              )

        elif all([col in DATA_COLUMN_NAMES.TF_DATA
                  for col in dataframe.collect_schema().names()]):

            return dataframe.group_by_dynamic(
                COLUMN_NAME.TIMESTAMP,
                every=tf).agg(col(COLUMN_NAME.OPEN).first(),
                              col(COLUMN_NAME.HIGH).max(),
                              col(COLUMN_NAME.LOW).min(),
                              col(COLUMN_NAME.CLOSE).last(),
                              col(COLUMN_NAME.ASK).last(),
                              col(COLUMN_NAME.BID).last(),
                              col(COLUMN_NAME.ASK_VOLUME).sum(),
                              col(COLUMN_NAME.BID_VOLUME).sum(),
                              col(COLUMN_NAME.VWMP).last(),
                              col(COLUMN_NAME.VWMP_AVG).mean()
                              )

        else:

            logger.error(f'data columns {dataframe.columns} invalid, '
                         f'required {DATA_COLUMN_NAMES.TICK_DATA} '
                         f'or {DATA_COLUMN_NAMES.TF_DATA}')
            raise ValueError

# ATTRS

# ADDED VALIDATORS


def validator_file_path(file_ext=None):

    def validate_file_path(instance, attribute, value):

        try:

            filepath = Path(value)

        except Exception as e:

            logger.error(f'File {value} Path creation error: {e}')
            raise

        else:

            if not (

                    filepath.exists() or
                filepath.is_file()
            ):

                logger.error(f'file {value} not exists')
                raise FileExistsError

    return validate_file_path


def validator_dir_path(create_if_missing=False):

    def validate_or_create_dir(instance, attribute, value):

        if create_if_missing:

            try:
                Path(value).mkdir(parents=True, exist_ok=True)
            except FileExistsError:
                # A parallel process created the directory between the
                # exist_ok check and the actual os.mkdir syscall (TOCTOU
                # race on macOS). Safe to ignore if it is now a directory.
                if not Path(value).is_dir():
                    logger.error(
                        f'Path {value} exists but is not a directory')
                    raise

        else:

            if not (
                Path(value).exists() or
                Path(value).is_dir()
            ):

                logger.error(f'Directory {value} not valid')
                raise TypeError()

    return validate_or_create_dir


def validator_list_ge(min_value):

    def validator_list_values(instance, attribute, value):

        if not (
                isinstance(value, list) and
            all([isinstance(val, int)
                 for val in value])
        ):

            logger.error('Required list of int type for argument '
                         f'{attribute}')
            raise TypeError

        if any([
            val < min_value
            for val in value
        ]):

            fails = [
                val for val in value
                if val < min_value
            ]

            logger.error(f'Values in {attribute}: {fails} '
                         f'are not greater than {min_value}')
            raise ValueError


def validate_timedelta_str(instance, attribute, value):
    try:
        resolved_val = (
            DISCREPANCY_ONLY_DUKASCOPY
            if str(value).strip().upper() == "DISCREPANCY_ONLY_DUKASCOPY"
            else value
        )
        res = to_timedelta(resolved_val)
        if not isinstance(res, Timedelta):
            raise TypeError(
                f"'{attribute.name}' must be a valid timedelta representation, got {type(res).__name__}"
            )
        if str(value).strip().upper() == "DISCREPANCY_ONLY_DUKASCOPY":
            try:
                object.__setattr__(
                    instance, attribute.name, DISCREPANCY_ONLY_DUKASCOPY
                )
            except Exception:
                pass
    except Exception as e:
        raise ValueError(
            f"'{attribute.name}' must be a valid timedelta representation, error: {e}"
        ) from e


# ATTRIBUTES


def get_attrs_names(instance_object, **kwargs):

    if hasattr(instance_object, '__attrs_attrs__'):

        return [attr.name
                for attr in instance_object.__attrs_attrs__]

    else:

        logger.error('attribute "__attrs__attrs__" not found in '
                     f'object {instance_object}')
        raise KeyError

# GENERIC UTILITIES


def list_remove_duplicates(list_in):

    return list(dict.fromkeys(list_in))

# HISTDATA data provider utilities


# Analyze the Histdata Forex download base page
# https://www.histdata.com/download-free-forex-data/?/ascii/1-minute-bar-quotes
# and get a list of all avilable tickers in the form as the example "EURUSD"
def get_histdata_tickers(verify: bool = True) -> List[str]:
    """
    Get all available tickers from HistData.com.

    Parameters
    ----------
    verify : bool, optional
        Whether to verify SSL certificates. Default is True.

    Returns
    -------
    List[str]
        List of all available tickers (e.g., ['EURUSD', 'GBPUSD', ...]).
    """
    if not verify:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    url = "https://www.histdata.com/download-free-forex-data/?/ascii/1-minute-bar-quotes"

    try:
        requests.head(url, timeout=5, verify=verify)
    except requests.RequestException as e:
        logger.error(f'Failed to connect to {url}: {e}')
        return []

    try:
        response = requests.get(url, verify=verify)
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

        return sorted(list(set(tickers)))

    except Exception as e:
        logger.error(f"Failed to retrieve tickers from HistData: {e}")
        return []


# MARKETS FUNCTIONS

US_HOLIDAYS = country_holidays('US', years=YEARS)
# Convert US_HOLIDAYS to a list of date objects for efficient filtering
US_holiday_dates = [holiday_date for holiday_date in US_HOLIDAYS.keys()]


def get_forex_holidays(years: range):
    """
    Generates standard Global Forex closure dates (Dec 25 & Jan 1)
    for a range of years.
    """
    closure_dates = []
    for year in years:
        closure_dates.append(date(year, 1, 1))    # New Year's Day
        closure_dates.append(date(year, 12, 25))  # Christmas Day
    return sorted(closure_dates)


FOREX_HOLIDAYS = get_forex_holidays(range(2000, datetime.now().year + 1))


def business_days_data(dataframe: PolarsLazyFrame |
                       PolarsDataFrame) -> PolarsDataFrame | PolarsLazyFrame:
    '''
    Remove non-business days data from the input dataframe.
    Filter out weekends data: saturday and sunday.
    Use holidays to get list of country holidays.
    Consider dataframe always have a column named 'timestamp' of type datetime.
    '''

    # Filter out weekends (Saturday=6, Sunday=7) and holidays
    # Use Polars' dt.weekday() where Monday=1, Tuesday=2, ..., Saturday=6, Sunday=7
    return dataframe.filter(
        (col('timestamp').dt.weekday() < 6) &  # Keep Monday(1) through Friday(5)
        (~col('timestamp').dt.date().is_in(US_holiday_dates))  # Exclude holidays
    )


WEEKDAYS_ITERABLE = (True, True, True, True, True, False, False)


def add_business_days(
    date: date | Timestamp | datetime,
    business_days_to_add: int,
    holidays: list,
    direction: str = 'backward'
) -> datetime:
    """
    Add business days forward or backward from a given start date using Polars.
    """

    # convert date inputs in datetime obj
    if (
        isinstance(date, str)
        or
        isinstance(date, Timestamp)
    ):
        date = any_date_to_datetime64(date)

    if isinstance(date, datetime):
        date = date.date()

    if isinstance(date, PolarsDatetime):
        date = date.to_pandas().date()

    if direction not in ('backward', 'forward'):
        raise ValueError(
            f"direction must be 'backward' or 'forward', got '{direction}'"
        )

    # Determine sign based on direction
    sign = -1 if direction == 'backward' else 1

    # add business days using polars method
    df = PolarsDataFrame({
        "start": [date]
    })

    result = df.with_columns(
        new_start=col("start").dt.add_business_days(
            sign * business_days_to_add,
            week_mask=WEEKDAYS_ITERABLE,
            holidays=holidays,
            roll=direction
        )
    )

    # get the new start value
    new_date = result.select(col("new_start").first()).item()

    # if direction is backward, get the floor value
    if direction == 'backward':
        new_date = datetime.combine(new_date, datetime.min.time())
    # if direction is forward, get the ceil value
    else:
        new_date = datetime.combine(new_date, datetime.max.time())

    return new_date


def adjust_start_date_to_business_days(
    end: datetime | str | Timestamp | PolarsDatetime,
    timeframe: str | timedelta,
    periods: int,
    holidays: list,
    start: datetime | str | Timestamp | PolarsDatetime | None = None,
) -> Tuple[int, datetime]:
    """
    Calculate if timeframe con fit exactly periods times in the timespan
    between start and end dates.
    If not, recursively calculates a new start by advancing backwards
    with business days. End date remains always unmodified.
    """
    # Convert inputs to datetime objects
    if start is not None:
        start = normalize_to_naive_utc(start, to_pydatetime=True)
    if end is not None:
        end = normalize_to_naive_utc(end, to_pydatetime=True)

    # Convert timeframe to timedelta if it's a string
    if isinstance(timeframe, str):
        timeframe_td = Timedelta(timeframe).to_pytimedelta()
    else:
        timeframe_td = timeframe

    # Calculate total duration needed (timeframe * periods)
    total_duration_needed = timeframe_td * periods

    # if start is None, calculate it from end date
    if start is None:
        start = end - total_duration_needed

    # Recursive helper function to add business days backwards
    def add_business_days_backwards(
        current_start: datetime | date,
        current_end: datetime | date
    ) -> datetime | date:
        """
        Recursively adjust start date backwards.
        """
        # convert to date if datetime
        if isinstance(current_start, datetime):
            current_start = current_start.date()
        if isinstance(current_end, datetime):
            current_end = current_end.date()

        # count business days between current_start and current_end
        business_days = PolarsDataFrame({
            "start": [current_start],
            "end": [current_end]
        }).select(
            business_day_count(
                "start", "end",
                week_mask=WEEKDAYS_ITERABLE,
                holidays=holidays
            )
        ).item()

        # business days to timedelta
        business_days_td = timedelta(days=business_days)

        if business_days_td < total_duration_needed:
            # calculate how many business days to add backwards from start
            business_days_to_add = ceil(
                (total_duration_needed - business_days_td).days
            )

            if business_days_to_add == 0:
                business_days_to_add = 1

            # add business days using the helper function
            new_start = add_business_days(
                current_start,
                business_days_to_add,
                holidays,
                direction='backward'
            )

            return add_business_days_backwards(new_start, current_end)
        else:
            # have enough business days
            return current_start

    # Call the recursive function
    new_start = add_business_days_backwards(start, end)

    final_start = (
        new_start.date() if isinstance(new_start, datetime) else new_start
    )
    final_end = end.date() if isinstance(end, datetime) else end

    # Calculate how many complete timeframe periods fit in the business timespan
    df_final = PolarsDataFrame({
        "start": [final_start],
        "end": [final_end]
    })

    final_business_days = df_final.select(
        business_day_count(
            "start", "end",
            week_mask=WEEKDAYS_ITERABLE,
            holidays=holidays
        )
    ).item()

    final_business_days_td = timedelta(days=final_business_days)

    if timeframe_td.total_seconds() > 0:
        count = int(final_business_days_td // timeframe_td)
    else:
        count = 0

    # convert back to datetime if needed
    if isinstance(new_start, date):
        new_start = datetime.combine(new_start, datetime.min.time())

    return count, new_start


def adjust_end_date_to_business_days(
    start: datetime | str | Timestamp | PolarsDatetime,
    timeframe: str | timedelta,
    periods: int,
    holidays: list,
    end: datetime | str | Timestamp | PolarsDatetime | None = None
) -> Tuple[int, datetime]:
    """
    Calculate if timeframe can fit exactly periods times in the timespan
    between start and end dates.
    If not, recursively calculates a new end by advancing forwards
    with business days. Start date remains always unmodified.
    """
    # Convert inputs to datetime objects
    if start is not None:
        start = normalize_to_naive_utc(start, to_pydatetime=True)
    if end is not None:
        end = normalize_to_naive_utc(end, to_pydatetime=True)

    # Convert timeframe to timedelta if it's a string
    if isinstance(timeframe, str):
        timeframe_td = Timedelta(timeframe).to_pytimedelta()
    else:
        timeframe_td = timeframe

    # Calculate total duration needed (timeframe * periods)
    total_duration_needed = timeframe_td * periods

    # if end is None, calculate it from start date
    if end is None:
        end = start + total_duration_needed

    # Recursive helper function to add business days forwards
    def add_business_days_forwards(
        current_start: datetime | date,
        current_end: datetime | date
    ) -> datetime | date:
        """
        Recursively adjust end date forwards.
        """
        # convert to date if datetime
        if isinstance(current_start, datetime):
            current_start = current_start.date()
        if isinstance(current_end, datetime):
            current_end = current_end.date()

        # count business days between current_start and current_end
        business_days = PolarsDataFrame({
            "start": [current_start],
            "end": [current_end]
        }).select(
            business_day_count(
                "start", "end",
                week_mask=WEEKDAYS_ITERABLE,
                holidays=holidays
            )
        ).item()

        # business days to timedelta
        business_days_td = timedelta(days=business_days)

        if business_days_td < total_duration_needed:
            # calculate how many business days to add forwards from end
            business_days_to_add = ceil(
                (total_duration_needed - business_days_td).days
            )

            if business_days_to_add == 0:
                business_days_to_add = 1

            # add business days using the helper function
            new_end = add_business_days(
                current_end,
                business_days_to_add,
                holidays,
                direction='forward'
            )

            return add_business_days_forwards(current_start, new_end)
        else:
            # have enough business days
            return current_end

    # Call the recursive function
    new_end = add_business_days_forwards(start, end)

    final_start = start.date() if isinstance(start, datetime) else start
    final_end = (
        new_end.date() if isinstance(new_end, datetime) else new_end
    )

    # Calculate how many complete timeframe periods fit in the business timespan
    df_final = PolarsDataFrame({
        "start": [final_start],
        "end": [final_end]
    })

    final_business_days = df_final.select(
        business_day_count(
            "start", "end",
            week_mask=WEEKDAYS_ITERABLE,
            holidays=holidays
        )
    ).item()

    final_business_days_td = timedelta(days=final_business_days)

    if timeframe_td.total_seconds() > 0:
        count = int(final_business_days_td // timeframe_td)
    else:
        count = 0

    # convert back to datetime if needed
    if isinstance(new_end, date):
        new_end = datetime.combine(new_end, datetime.max.time())

    return count, new_end


def estimate_start_date_to_business_days(
    end_date: datetime | str | Timestamp | PolarsDatetime,
    timeframe: str | timedelta,
    window_size: int,
    holidays: list = []
) -> datetime:
    """
    Estimate start date needed to cover a window size of timeframe periods.
    """
    _, start_date = adjust_start_date_to_business_days(
        end=end_date,
        timeframe=timeframe,
        periods=window_size,
        holidays=holidays
    )
    return start_date


def estimate_end_date_to_business_days(
    start_date: datetime | str | Timestamp | PolarsDatetime,
    timeframe: str | timedelta,
    window_size: int,
    holidays: list = []
) -> datetime:
    """
    Estimate end date needed to cover a window size of timeframe periods.
    """
    _, end_date = adjust_end_date_to_business_days(
        start=start_date,
        timeframe=timeframe,
        periods=window_size,
        holidays=holidays
    )
    return end_date


def update_ticker_years_dict(
    ticker_years_dict: Dict[str, Dict[str, List[int]]],
    ticker: str,
    timeframe: str,
    years_to_add: List[int]
) -> bool:
    """
    Update a ticker years dictionary with new years for a specific ticker and timeframe.

    This function modifies the dictionary in place and returns whether any changes were made.

    Parameters
    ----------
    ticker_years_dict : Dict[str, Dict[str, List[int]]]
        Dictionary containing ticker years data, structured as:
        {ticker: {timeframe: [year1, year2, ...]}}
    ticker : str
        The ticker symbol to update
    timeframe : str
        The timeframe for the ticker data
    years_to_add : List[int]
        List of years to add to the years list

    Returns
    -------
    bool
        True if any changes were made, False otherwise
    """

    # convert to int years_to_add items
    years_to_add = [int(y) for y in years_to_add]

    # Initialize ticker if not present
    if ticker not in ticker_years_dict:
        ticker_years_dict[ticker] = {}

    # Initialize timeframe if not present
    if timeframe not in ticker_years_dict[ticker]:
        ticker_years_dict[ticker][timeframe] = []

    # Track if any changes were made
    changes_made = False

    # Add years if not already present
    for y in years_to_add:
        if y not in ticker_years_dict[ticker][timeframe]:
            ticker_years_dict[ticker][timeframe].append(y)
            changes_made = True

    # Keep years sorted if changes were made
    if changes_made:
        ticker_years_dict[ticker][timeframe].sort()

    return ticker_years_dict, changes_made


class YearMonthList(list):
    def __init__(self, years_dict=None):
        self.months = {}
        if years_dict:
            for y, m in years_dict.items():
                self.months[int(y)] = sorted(list(set(int(x) for x in m)))
            super().__init__(sorted(list(self.months.keys())))
        else:
            super().__init__()

    def add_month(self, year, month):
        year = int(year)
        month = int(month)
        if year not in self:
            self.append(year)
            self.sort()
        if year not in self.months:
            self.months[year] = []
        if month not in self.months[year]:
            self.months[year].append(month)
            self.months[year].sort()

    def remove(self, year):
        year = int(year)
        if year in self:
            super().remove(year)
        if year in self.months:
            del self.months[year]

    def append(self, year):
        year = int(year)
        if year not in self:
            super().append(year)
            self.sort()
        if year not in self.months:
            self.months[year] = list(range(1, 13))

    def extend(self, years):
        for y in years:
            self.append(y)


class NormalizedDict(dict):
    def __init__(self, *args, **kwargs):
        super().__init__()
        self.update(*args, **kwargs)

    def __setitem__(self, key, value):
        if isinstance(key, str):
            key = key.lower()
        if isinstance(value, dict) and not isinstance(value, NormalizedDict):
            value = NormalizedDict(value)
        super().__setitem__(key, value)

    def __getitem__(self, key):
        if isinstance(key, str):
            key = key.lower()
        return super().__getitem__(key)

    def __contains__(self, key):
        if isinstance(key, str):
            key = key.lower()
        return super().__contains__(key)

    def get(self, key, default=None):
        if isinstance(key, str):
            key = key.lower()
        return super().get(key, default)

    def setdefault(self, key, default=None):
        if isinstance(key, str):
            key = key.lower()
        if isinstance(default, dict) and not isinstance(default, NormalizedDict):
            default = NormalizedDict(default)
        return super().setdefault(key, default)

    def update(self, *args, **kwargs):
        for k, v in dict(*args, **kwargs).items():
            self[k] = v


'''
HISTORICAL DATA PROVIDERS
'''

HISTDATA_PROVIDER = 'Histdata'
DUKASCOPY_PROVIDER = 'Dukascopy'
DISCREPANCY_ONLY_DUKASCOPY = '2h'

SUPPORTED_HISTORICAL_DATA_PROVIDERS = [
    HISTDATA_PROVIDER,
    DUKASCOPY_PROVIDER
]


'''
REALTIME DATA PROVIDERS
'''

# TWELVE DATA
TWELVEDATA_PROVIDER = 'TwelveData'

PAIR_TWELVE_DATA_FORMAT = PAIR_GENERIC_FORMAT
PAIR_TWELVE_DATA_PATTERN = '^' + SINGLE_CURRENCY_PATTERN_STR + \
    SINGLE_CURRENCY_PATTERN_STR + '$'

TWELVE_DATA_CHUNK_SIZE = 5000

# LIST OF AVAILABLE PLANS ON TWELVE DATA
TWELVEDATA_PROVIDER_PLAN_LIST = ["free", "grow", "pro", "ultra"]

# FREE TIER CONSTANTS
TWELVE_DATA_FREE_TIER_MINUTE_RATE_LIMIT = 8  # api calls per minute
TWELVE_DATA_FREE_TIER_DAY_RATE_LIMIT = 800  # api calls per day

# PAID SUBSCRIPTION CONSTANTS
TWELVE_DATA_PRO_MINUTE_RATE_LIMIT = 55  # api calls per minute
TWELVE_DATA_PRO_DAY_RATE_LIMIT = 5000  # api calls per day

# TWELVE DATA LIMIT DATE
TWELVE_DATA_LIMIT_DATE = datetime(2020, 1, 1)

# TIMEFRAME e.g. interval admitted values
TWELVE_DATA_TIMEFRAMES = [
    "1min",
    "5min",
    "15min",
    "30min",
    "45min",
    "1h",
    "2h",
    "4h",
    "8h",
    "1day",
    "1week",
    "1month"
]

# TIINGO CONSTANTS
TIINGO_PROVIDER = 'Tiingo'
TIINGO_PROVIDER_PLAN_LIST = ["free", "starter", "power"]
TIINGO_CHUNK_SIZE = 1000
TIINGO_TIMEFRAMES = [
    "1min",
    "5min",
    "15min",
    "30min",
    "1hour",
    "2hour",
    "4hour",
    "1day"
]

# CTRADER CONSTANTS
CTRADER_PROVIDER = 'ctrader'
CTRADER_CHUNK_SIZE = 5000
CTRADER_PRICE_DIVISOR = 100_000.0
CTRADER_TICK_REQ_MIN_INTERVAL_SEC = 0.22
CTRADER_TICK_CACHE_MAX_HOURS = 24
CTRADER_RATE_LIMIT_MAX_RETRIES = 3
CTRADER_TIMEFRAMES = [
    "1m",
    "2m",
    "3m",
    "4m",
    "5m",
    "10m",
    "15m",
    "30m",
    "1h",
    "2h",
    "4h",
    "12h",
    "1d",
]

SUPPORTED_REALTIME_DATA_PROVIDERS = [
    CTRADER_PROVIDER,
    TWELVEDATA_PROVIDER,
    TIINGO_PROVIDER,
]


def collect_lazyframe(dataframe: PolarsLazyFrame, use_gpu: bool = False) -> PolarsDataFrame:
    if isinstance(dataframe, PolarsLazyFrame):
        if use_gpu:
            try:
                return dataframe.collect(engine="gpu")
            except Exception as e:
                logger.bind(target='env').debug(f"Polars GPU engine collect failed, falling back to CPU: {e}")
                return dataframe.collect()
        return dataframe.collect()
    return dataframe
