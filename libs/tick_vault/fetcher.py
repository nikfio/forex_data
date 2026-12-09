"""HTTP fetching module for Dukascopy data with comprehensive error handling."""

import asyncio
from typing import Any

from httpx import (
    AsyncClient,
    ConnectError,
    NetworkError,
    ProtocolError,
    RequestError,
    TimeoutException,
)

from .config import CONFIG
from .logger import logger
from .utils import get_real_date_str


# Custom exceptions for different error categories
class FetchError(Exception):
    """Base exception for fetch errors."""


class RateLimitError(FetchError):
    """Raised when rate limiting is detected (429, 503 with Retry-After)."""

    def __init__(self, message: str, retry_after: int | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class ForbiddenError(FetchError):
    """Raised when access is forbidden or blocked (401, 403, 451)."""


class RetryableError(FetchError):
    """Raised for transient errors that should be retried."""


async def _fetch(client: AsyncClient, url: str) -> bytes | None:
    """
    Fetch data from a URL with comprehensive error handling.

    Args:
        client: An httpx AsyncClient instance
        url: The URL to fetch

    Returns:
        bytes: The response content if successful (status 200 with data)
        None: If the resource doesn't exist (status 404)

    Raises:
        RateLimitError: When rate limiting is detected (429 or specific 503)
        ForbiddenError: When access is denied/blocked (401, 403, 451)
        RetryableError: For transient network/server errors
        RuntimeError: For unexpected status codes or errors
    """
    try:
        response = await client.get(url)

        # Success case with data
        if response.status_code == 200:
            logger.debug(
                f"Successfully fetched {len(response.content)} bytes from {url}"
            )
            if response.content:
                return response.content
            else:
                # Empty response with 200 - unexpected but treat as no data
                return None

        # Resource not found - legitimate "no data" case
        elif response.status_code == 404:
            logger.debug(f"No data found (404) for URL: {url}")
            return None

        # Rate limiting
        elif response.status_code == 429:
            retry_after = response.headers.get("Retry-After")
            retry_seconds = (
                int(retry_after) if retry_after and retry_after.isdigit() else None
            )
            logger.warning(
                f"Rate limited (429) for {url}, retry_after={retry_seconds}s"
            )
            raise RateLimitError(
                f"Rate limited (429) for URL: {url}", retry_after=retry_seconds
            )

        # Forbidden/blocked access
        elif response.status_code in (401, 403, 451):
            logger.error(f"Access forbidden ({response.status_code}) for {url}")
            raise ForbiddenError(
                f"Access forbidden (status {response.status_code}) for URL: {url}. "
                "Possible IP ban or authentication issue."
            )

        # Server errors that might indicate rate limiting or temporary issues
        elif response.status_code == 503:
            # 503 can be rate limiting or temporary unavailability
            retry_after = response.headers.get("Retry-After")
            logger.warning(
                f"Service unavailable (503) for {url}, retry_after={retry_after}"
            )
            if retry_after:
                retry_seconds = int(retry_after) if retry_after.isdigit() else None
                raise RateLimitError(
                    f"Service unavailable with Retry-After (503) for URL: {url}",
                    retry_after=retry_seconds,
                )
            else:
                raise RetryableError(
                    f"Service temporarily unavailable (503) for URL: {url}"
                )

        # Other server errors (500, 502, 504) - potentially retryable
        elif 500 <= response.status_code < 600:
            logger.warning(
                f"Server error ({response.status_code}) for {url}, will retry"
            )
            raise RetryableError(
                f"Server error (status {response.status_code}) for URL: {url}"
            )

        # Client errors (other 4xx) - unexpected, needs investigation
        elif 400 <= response.status_code < 500:
            raise RuntimeError(
                f"Unexpected client error (status {response.status_code}) "
                f"for URL: {url}"
            )

        # Any other unexpected status code
        else:
            raise RuntimeError(
                f"Unexpected status code {response.status_code} for URL: {url}"
            )

    # Network timeouts (includes ConnectTimeout, ReadTimeout, WriteTimeout, PoolTimeout)
    except TimeoutException as e:
        logger.warning(f"Timeout while fetching {url}")
        raise RetryableError(f"Request timeout for URL: {url}") from e

    # Connection errors and DNS failures - retryable
    except ConnectError as e:
        logger.warning(f"Network error for {url}: {type(e).__name__}")
        raise RetryableError(f"Connection error for URL: {url}") from e

    # Other network-level errors - retryable
    except NetworkError as e:
        logger.warning(f"Network error for {url}: {type(e).__name__}")
        raise RetryableError(f"Network error for URL: {url}") from e

    # Protocol errors - unexpected
    except ProtocolError as e:
        raise RuntimeError(f"Protocol error for URL: {url}") from e

    # Catch-all for any other httpx exceptions
    except RequestError as e:
        # If we haven't caught it above, treat as unexpected
        raise RuntimeError(f"Unexpected request error for URL: {url}: {e}") from e

    # Re-raise our own exception types – they must not be swallowed
    # by the generic handler below (e.g. RetryableError raised for 503)
    except FetchError:
        raise

    # Catch any other unexpected exceptions
    except Exception as e:
        raise RuntimeError(
            f"Unexpected exception while fetching URL: {url}: {type(e).__name__}: {e}"
        ) from e


def _compute_retry_delay(
    attempt_idx: int,
    is_503: bool,
    retry_after: int | None = None,
) -> float:
    """Return escalating backoff delay capped by fetch_max_retry_delay."""
    base_delay = 30.0 if is_503 else float(CONFIG.fetch_base_retry_delay)
    max_delay = float(getattr(CONFIG, "fetch_max_retry_delay", 1800.0))
    exp_delay = min(max_delay, base_delay * (2 ** min(attempt_idx, 20)))
    if retry_after is not None:
        return min(max_delay, max(float(retry_after), exp_delay))
    return exp_delay


async def _sleep_interruptible(delay: float, stop_event: Any, url: str) -> None:
    """Sleep ``delay`` seconds in 1s slices; abort if ``stop_event`` is set."""
    sleep_rem = float(delay)
    while sleep_rem > 0:
        if stop_event is not None and stop_event.is_set():
            raise RuntimeError(f"Download aborted by stop_event while waiting on {url}")
        await asyncio.sleep(min(1.0, sleep_rem))
        sleep_rem -= 1.0


async def fetch_with_retry(
    client: AsyncClient,
    url: str,
    stop_event: Any = None,
) -> bytes | None:
    """
    Fetch URL content with retry handling for transient failures.

    When ``fetch_infinite_retries`` is True (or ``fetch_cooldown_retries < 0``),
    transient errors (``503``, ``429``, ``5xx``, timeouts, network errors) retry
    indefinitely with escalating intervals capped at ``fetch_max_retry_delay``
    until data arrives or ``stop_event`` is set. Fatal errors raise immediately.
    """
    logger.debug(f"Fetching URL: {url}")

    infinite_mode = bool(getattr(CONFIG, "fetch_infinite_retries", True)) or (
        int(CONFIG.fetch_cooldown_retries) < 0
    )

    if infinite_mode:
        attempt_idx = 0
        while True:
            if stop_event is not None and stop_event.is_set():
                raise RuntimeError(
                    f"Download aborted by stop_event before fetching {url}"
                )
            try:
                return await _fetch(client, url)
            except RateLimitError as e:
                is_503 = "503" in str(e)
                delay = _compute_retry_delay(
                    attempt_idx, is_503, retry_after=e.retry_after
                )
                real_date = get_real_date_str(url)
                date_info = f" (real date: {real_date})" if real_date else ""
                logger.warning(
                    f"Rate limit hit (503={is_503}), waiting {delay:.1f}s "
                    f"(infinite retry #{attempt_idx + 1}): {url}{date_info}"
                )
                await _sleep_interruptible(delay, stop_event, url)
                attempt_idx += 1
            except RetryableError as e:
                is_503 = "503" in str(e)
                delay = _compute_retry_delay(attempt_idx, is_503)
                real_date = get_real_date_str(url)
                date_info = f" (real date: {real_date})" if real_date else ""
                logger.warning(
                    f"Transient error (503={is_503}), waiting {delay:.1f}s "
                    f"(infinite retry #{attempt_idx + 1}): {url}{date_info} - {e}"
                )
                await _sleep_interruptible(delay, stop_event, url)
                attempt_idx += 1

    last_error: Exception | None = None

    for cooldown in range(CONFIG.fetch_cooldown_retries + 1):
        if cooldown > 0:
            real_date = get_real_date_str(url)
            date_info = f" (real date: {real_date})" if real_date else ""
            logger.info(
                f"Cooldown retry {cooldown}/{CONFIG.fetch_cooldown_retries}, "
                f"waiting {CONFIG.fetch_cooldown_delay:.0f}s "
                f"before retrying: {url}{date_info}"
            )
            await _sleep_interruptible(
                float(CONFIG.fetch_cooldown_delay), stop_event, url
            )

        for attempt in range(CONFIG.fetch_max_retry_attempts + 1):
            if stop_event is not None and stop_event.is_set():
                raise RuntimeError(
                    f"Download aborted by stop_event before fetching {url}"
                )
            try:
                return await _fetch(client, url)

            except RateLimitError as e:
                last_error = e
                if attempt == CONFIG.fetch_max_retry_attempts:
                    break

                is_503 = "503" in str(e)
                delay = _compute_retry_delay(attempt, is_503, retry_after=e.retry_after)
                logger.info(
                    f"Rate limit hit (503={is_503}), retrying in {delay:.1f}s "
                    f"(attempt {attempt + 1}/{CONFIG.fetch_max_retry_attempts + 1})"
                )
                await _sleep_interruptible(delay, stop_event, url)

            except RetryableError as e:
                last_error = e
                if attempt == CONFIG.fetch_max_retry_attempts:
                    break

                is_503 = "503" in str(e)
                delay = _compute_retry_delay(attempt, is_503)
                logger.info(
                    f"Retryable error (503={is_503}), backing off {delay:.1f}s "
                    f"(attempt {attempt + 1}/{CONFIG.fetch_max_retry_attempts + 1})"
                )
                await _sleep_interruptible(delay, stop_event, url)

    logger.error(
        f"All retries exhausted ({CONFIG.fetch_max_retry_attempts} fast retries × "
        f"{CONFIG.fetch_cooldown_retries + 1} cycles) for {url}"
    )
    raise RuntimeError(
        f"All retries exhausted ({CONFIG.fetch_max_retry_attempts} fast + "
        f"{CONFIG.fetch_cooldown_retries} cooldown) for URL: {url}"
    ) from last_error
