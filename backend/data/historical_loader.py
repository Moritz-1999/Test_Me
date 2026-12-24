"""
backend/data/historical_loader.py
==================================
Async historical OHLCV data loader for the Indian Intraday Screener.

Responsibilities:
  - Cache check: load from Parquet if file is fresh (written today or after
    yesterday's market close).
  - Fetch: pull up to 520 calendar days of daily candles from the Upstox
    historical-candle REST API, convert to a numpy array of shape (N, 6):
        [unix_timestamp_ms, open, high, low, close, volume]
  - Persist: save / load each symbol's array as a Parquet file via pyarrow.
  - Batch loading: load_all_historical() fetches all symbols with 10-way
    concurrency and rate-limiting (~8 req/sec).
  - EOD refresh: refresh_eod() appends the latest 2 days after 15:35 IST.

Project layout (main.py lives in backend/):
    backend/
      main.py
      config.py        ← imported here via sys.path adjustment
      data/
        historical_loader.py   ← this file
        cache/                 ← Parquet files live here
"""

from __future__ import annotations

import asyncio
import logging
import sys
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING

import httpx
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Make backend/ importable when this module is executed directly or imported
# from within the data/ sub-package.
# ---------------------------------------------------------------------------
_BACKEND_DIR = Path(__file__).resolve().parent.parent  # backend/
if str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

from config import UPSTOX_ACCESS_TOKEN, CACHE_DIR  # noqa: E402  (after sys.path fix)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# IST offset — UTC+5:30
_IST = timezone(timedelta(hours=5, minutes=30))

# Upstox REST endpoint template
_HIST_URL = (
    "https://api.upstox.com/v2/historical-candle"
    "/{instrument_key}/{interval}/{to_date}/{from_date}"
)

# Number of calendar days to go back so we capture ~500 trading days
_CALENDAR_DAYS_BACK: int = 520

# Interval string recognised by the Upstox API
_INTERVAL: str = "day"

# Parquet column schema — keeps numpy dtype stable across reads/writes
_PARQUET_SCHEMA = pa.schema(
    [
        ("ts_ms", pa.int64()),    # unix timestamp in milliseconds
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
    ]
)

# Column indices in the numpy array (for external consumers)
COL_TS = 0
COL_OPEN = 1
COL_HIGH = 2
COL_LOW = 3
COL_CLOSE = 4
COL_VOLUME = 5

# Rate-limiting: sleep this many seconds between API requests inside a batch
# Upstox allows 50 req/sec; we use ~8 req/sec to be safe in concurrent batches
_INTER_REQUEST_SLEEP: float = 0.12

# Batch size for concurrent fetches
_BATCH_SIZE: int = 10

# Progress print interval
_PROGRESS_INTERVAL: int = 50

# Retry delay on API failure (seconds)
_RETRY_DELAY: float = 2.0

# Market close time in IST (15:30); we use 15:35 to allow data settlement
_MARKET_CLOSE_HOUR: int = 15
_MARKET_CLOSE_MINUTE: int = 35


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _now_ist() -> datetime:
    """Return current datetime in IST."""
    return datetime.now(_IST)


def _cache_path(symbol: str) -> Path:
    """
    Return the Parquet file path for *symbol*.

    ``|`` and ``/`` in instrument keys (e.g. ``NSE_EQ|INE009A01021``) are
    replaced with ``_`` to produce a valid filename.
    """
    safe = symbol.replace("|", "_").replace("/", "_")
    cache_dir = Path(CACHE_DIR)
    cache_dir.mkdir(parents=True, exist_ok=True)
    return cache_dir / f"{safe}.parquet"


def _is_cache_fresh(path: Path) -> bool:
    """
    Return True when the Parquet file at *path* should be used as-is.

    A file is considered fresh if it was last modified:
      - today (any time), OR
      - after yesterday's market close (15:35 IST) — handles the case where
        the screener restarts in the evening after the EOD refresh ran.
    """
    if not path.exists():
        return False

    mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=_IST)
    now = _now_ist()
    today = now.date()

    if mtime.date() == today:
        return True

    yesterday = today - timedelta(days=1)
    market_close_yesterday = datetime(
        yesterday.year,
        yesterday.month,
        yesterday.day,
        _MARKET_CLOSE_HOUR,
        _MARKET_CLOSE_MINUTE,
        tzinfo=_IST,
    )
    return mtime >= market_close_yesterday


# ---------------------------------------------------------------------------
# Parquet I/O
# ---------------------------------------------------------------------------


def _save_parquet(arr: np.ndarray, path: Path) -> None:
    """Persist *arr* (shape N×6) to *path* as a Parquet file."""
    if arr.ndim != 2 or arr.shape[1] != 6:
        raise ValueError(
            f"Expected array of shape (N, 6), got {arr.shape}"
        )
    table = pa.table(
        {
            "ts_ms": arr[:, COL_TS].astype(np.int64),
            "open": arr[:, COL_OPEN],
            "high": arr[:, COL_HIGH],
            "low": arr[:, COL_LOW],
            "close": arr[:, COL_CLOSE],
            "volume": arr[:, COL_VOLUME],
        },
        schema=_PARQUET_SCHEMA,
    )
    pq.write_table(table, path, compression="snappy")
    logger.debug("Saved %d rows to %s", len(arr), path)


def _load_parquet(path: Path) -> np.ndarray:
    """
    Load a Parquet file written by :func:`_save_parquet`.

    Returns a numpy array of shape (N, 6) with float64 dtype, EXCEPT the
    first column (ts_ms) which is int64 cast to float64 for uniformity.
    """
    table = pq.read_table(path, schema=_PARQUET_SCHEMA)
    arr = np.column_stack(
        [
            table["ts_ms"].to_pylist(),
            table["open"].to_pylist(),
            table["high"].to_pylist(),
            table["low"].to_pylist(),
            table["close"].to_pylist(),
            table["volume"].to_pylist(),
        ]
    ).astype(np.float64)
    logger.debug("Loaded %d rows from %s", len(arr), path)
    return arr


# ---------------------------------------------------------------------------
# Upstox API
# ---------------------------------------------------------------------------


def _build_request_url(symbol: str, from_date: date, to_date: date) -> str:
    """Construct the Upstox historical-candle URL for *symbol*."""
    return _HIST_URL.format(
        instrument_key=symbol,
        interval=_INTERVAL,
        to_date=to_date.isoformat(),
        from_date=from_date.isoformat(),
    )


def _parse_candles(candles_raw: list[list]) -> np.ndarray:
    """
    Convert the raw candle list from Upstox into a (N, 6) float64 array.

    Upstox returns candles newest-first; we reverse them so index 0 is the
    oldest row (chronological order expected by the indicator engine).

    Input row format:  [timestamp_str, open, high, low, close, volume, oi]
    Output columns:    [unix_ms, open, high, low, close, volume]
    """
    if not candles_raw:
        return np.empty((0, 6), dtype=np.float64)

    rows: list[list[float]] = []
    for candle in reversed(candles_raw):
        # Upstox timestamp: ISO-8601 string, e.g. "2024-01-15T00:00:00+05:30"
        ts_str: str = candle[0]
        try:
            dt = datetime.fromisoformat(ts_str)
            ts_ms = int(dt.timestamp() * 1000)
        except (ValueError, TypeError) as exc:
            logger.warning("Could not parse timestamp %r: %s", ts_str, exc)
            continue

        rows.append(
            [
                float(ts_ms),
                float(candle[1]),  # open
                float(candle[2]),  # high
                float(candle[3]),  # low
                float(candle[4]),  # close
                float(candle[5]),  # volume  (candle[6] is OI — dropped)
            ]
        )

    if not rows:
        return np.empty((0, 6), dtype=np.float64)

    return np.array(rows, dtype=np.float64)


async def _fetch_candles(
    client: httpx.AsyncClient,
    symbol: str,
    from_date: date,
    to_date: date,
) -> np.ndarray:
    """
    Fetch daily candles for *symbol* from the Upstox REST API.

    Retries once after :data:`_RETRY_DELAY` seconds on any error.
    Returns an empty (0, 6) array on persistent failure.
    """
    url = _build_request_url(symbol, from_date, to_date)
    headers = {
        "Authorization": f"Bearer {UPSTOX_ACCESS_TOKEN}",
        "Accept": "application/json",
    }

    for attempt in range(2):  # attempt 0 = first try, attempt 1 = retry
        try:
            resp = await client.get(url, headers=headers, timeout=30.0)
            resp.raise_for_status()
            payload: dict = resp.json()

            candles_raw: list[list] = (
                payload.get("data", {}).get("candles", [])
            )
            arr = _parse_candles(candles_raw)
            logger.debug(
                "Fetched %d candles for %s (attempt %d)",
                len(arr),
                symbol,
                attempt + 1,
            )
            return arr

        except httpx.HTTPStatusError as exc:
            logger.warning(
                "HTTP %d for symbol %s (attempt %d): %s",
                exc.response.status_code,
                symbol,
                attempt + 1,
                exc,
            )
        except httpx.RequestError as exc:
            logger.warning(
                "Request error for symbol %s (attempt %d): %s",
                symbol,
                attempt + 1,
                exc,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Unexpected error fetching %s (attempt %d): %s",
                symbol,
                attempt + 1,
                exc,
            )

        if attempt == 0:
            await asyncio.sleep(_RETRY_DELAY)

    logger.warning("Giving up on %s after 2 attempts; returning empty array.", symbol)
    return np.empty((0, 6), dtype=np.float64)


# ---------------------------------------------------------------------------
# Per-symbol load logic (cache-first)
# ---------------------------------------------------------------------------


async def _load_symbol(
    client: httpx.AsyncClient,
    symbol: str,
    from_date: date,
    to_date: date,
    *,
    force_fetch: bool = False,
) -> tuple[str, np.ndarray]:
    """
    Load historical OHLCV data for a single *symbol*.

    Returns ``(symbol, array)`` where array has shape (N, 6).

    Order of preference:
      1. Cache (if fresh and not *force_fetch*)
      2. Upstox REST API fetch → save to cache
    """
    path = _cache_path(symbol)

    if not force_fetch and _is_cache_fresh(path):
        try:
            arr = _load_parquet(path)
            return symbol, arr
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Cache load failed for %s (%s); falling back to API.", symbol, exc
            )

    # Rate-limit: sleep before each API request
    await asyncio.sleep(_INTER_REQUEST_SLEEP)

    arr = await _fetch_candles(client, symbol, from_date, to_date)

    # refresh_eod must merge its short fetch with the cache before writing.
    if arr.shape[0] > 0 and not force_fetch:
        try:
            _save_parquet(arr, path)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not save cache for %s: %s", symbol, exc)

    return symbol, arr


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


async def load_all_historical(
    symbols: list[str],
) -> dict[str, np.ndarray]:
    """
    Load up to 520 calendar days of daily OHLCV data for every symbol in
    *symbols*.

    - Checks the Parquet cache first; fetches from Upstox API on a miss.
    - Fetches in batches of :data:`_BATCH_SIZE` with per-request rate-limiting.
    - Prints progress every :data:`_PROGRESS_INTERVAL` symbols.

    Returns
    -------
    dict[str, np.ndarray]
        Mapping of instrument_key → ndarray of shape (N, 6).
        Symbols that failed entirely map to an empty (0, 6) array.
    """
    now = _now_ist()
    today = now.date()
    from_date = today - timedelta(days=_CALENDAR_DAYS_BACK)
    # During trading, today's developing bar comes from the live tick.
    before_close = (now.hour, now.minute) < (_MARKET_CLOSE_HOUR, _MARKET_CLOSE_MINUTE)
    to_date = today - timedelta(days=1) if before_close else today
    midnight_ms = now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000

    total = len(symbols)
    results: dict[str, np.ndarray] = {}

    logger.info(
        "Loading historical data for %d symbols (from %s to %s) …",
        total,
        from_date,
        to_date,
    )

    async with httpx.AsyncClient() as client:
        for batch_start in range(0, total, _BATCH_SIZE):
            batch = symbols[batch_start : batch_start + _BATCH_SIZE]

            tasks = [
                _load_symbol(client, sym, from_date, to_date)
                for sym in batch
            ]
            batch_results: list[tuple[str, np.ndarray]] = await asyncio.gather(
                *tasks, return_exceptions=False
            )

            for sym, arr in batch_results:
                # A same-day cache can also contain an unfinished bar.
                if before_close and len(arr) and arr[-1, COL_TS] >= midnight_ms:
                    arr = arr[arr[:, COL_TS] < midnight_ms]
                results[sym] = arr

            loaded_so_far = min(batch_start + _BATCH_SIZE, total)

            # Progress every _PROGRESS_INTERVAL symbols (and on the last batch)
            if (
                loaded_so_far % _PROGRESS_INTERVAL == 0
                or loaded_so_far == total
            ):
                print(f"Loaded {loaded_so_far}/{total} symbols")

    logger.info("Historical data load complete. %d symbols loaded.", len(results))
    return results


async def refresh_eod(symbols: list[str]) -> dict[str, np.ndarray]:
    """
    Append today's (and yesterday's) candle to the cached Parquet files.

    Intended to be called after 15:35 IST once the day's candle is finalised
    by Upstox.  Only fetches the last 2 calendar days to minimise API calls.

    For each symbol:
      1. Fetch 2 days from the API.
      2. Load the existing cache (if any).
      3. Merge: drop any rows whose timestamps overlap with the fresh data,
         append the fresh rows, deduplicate, sort by timestamp.
      4. Save the merged array back to Parquet.

    Returns
    -------
    dict[str, np.ndarray]
        Updated arrays (same shape convention as :func:`load_all_historical`).
    """
    today = _now_ist().date()
    from_date = today - timedelta(days=2)
    to_date = today

    total = len(symbols)
    results: dict[str, np.ndarray] = {}

    logger.info(
        "EOD refresh: updating %d symbols with last 2 days of candles …", total
    )

    async with httpx.AsyncClient() as client:
        for batch_start in range(0, total, _BATCH_SIZE):
            batch = symbols[batch_start : batch_start + _BATCH_SIZE]

            tasks = [
                _load_symbol(client, sym, from_date, to_date, force_fetch=True)
                for sym in batch
            ]
            batch_results: list[tuple[str, np.ndarray]] = await asyncio.gather(
                *tasks, return_exceptions=False
            )

            for sym, fresh_arr in batch_results:
                path = _cache_path(sym)
                merged = fresh_arr  # default: use fresh data only

                if path.exists() and fresh_arr.shape[0] > 0:
                    try:
                        existing = _load_parquet(path)
                        if existing.shape[0] > 0:
                            # Remove from existing any rows whose timestamp
                            # appears in the fresh data, then concatenate.
                            fresh_ts_set: set[int] = set(
                                fresh_arr[:, COL_TS].astype(np.int64).tolist()
                            )
                            mask = np.array(
                                [
                                    int(ts) not in fresh_ts_set
                                    for ts in existing[:, COL_TS]
                                ],
                                dtype=bool,
                            )
                            trimmed = existing[mask]
                            merged = np.vstack([trimmed, fresh_arr])
                            # Ensure chronological order
                            sort_idx = np.argsort(merged[:, COL_TS])
                            merged = merged[sort_idx]
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "Could not merge cache for %s during EOD refresh: %s",
                            sym,
                            exc,
                        )
                        merged = fresh_arr

                if merged.shape[0] > 0:
                    try:
                        _save_parquet(merged, path)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "Could not save refreshed cache for %s: %s", sym, exc
                        )

                results[sym] = merged

            loaded_so_far = min(batch_start + _BATCH_SIZE, total)
            if (
                loaded_so_far % _PROGRESS_INTERVAL == 0
                or loaded_so_far == total
            ):
                print(f"EOD refresh: {loaded_so_far}/{total} symbols")

    logger.info("EOD refresh complete.")
    return results


# ---------------------------------------------------------------------------
# CLI entry-point for manual testing / cache warm-up
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    parser = argparse.ArgumentParser(
        description="Warm up or refresh the historical OHLCV Parquet cache."
    )
    parser.add_argument(
        "symbols",
        nargs="*",
        help=(
            "Instrument keys to load (e.g. NSE_EQ|INE009A01021). "
            "If omitted, imports SYMBOLS from config.py."
        ),
    )
    parser.add_argument(
        "--eod",
        action="store_true",
        help="Run EOD refresh (append last 2 days) instead of full load.",
    )
    args = parser.parse_args()

    if args.symbols:
        sym_list: list[str] = args.symbols
    else:
        try:
            from config import SYMBOLS as sym_list  # type: ignore[assignment]
        except ImportError:
            parser.error(
                "No symbols provided and config.SYMBOLS is not defined. "
                "Pass instrument keys as positional arguments."
            )

    if args.eod:
        asyncio.run(refresh_eod(sym_list))
    else:
        asyncio.run(load_all_historical(sym_list))
