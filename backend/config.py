"""
backend/config.py
=================
Central configuration for the Indian intraday stock screener backend.

All secrets are loaded from environment variables (via python-dotenv).
Constants used across the application (intervals, resolutions, symbol
universes) are defined here and imported by every other module.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Load .env (no-op if file is absent; real env vars always take precedence)
# ---------------------------------------------------------------------------
load_dotenv(override=False)

# ---------------------------------------------------------------------------
# Broker credentials
# ---------------------------------------------------------------------------
UPSTOX_ACCESS_TOKEN: str = os.environ.get("UPSTOX_ACCESS_TOKEN", "")
UPSTOX_API_KEY: str = os.environ.get("UPSTOX_API_KEY", "")

FYERS_APP_ID: str = os.environ.get("FYERS_APP_ID", "")
FYERS_ACCESS_TOKEN: str = os.environ.get("FYERS_ACCESS_TOKEN", "")

# ---------------------------------------------------------------------------
# Filesystem
# ---------------------------------------------------------------------------
CACHE_DIR: Path = Path("backend/data/cache")
CACHE_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Data / history settings
# ---------------------------------------------------------------------------
HIST_DAYS: int = 500          # calendar days of OHLCV history to fetch

# ---------------------------------------------------------------------------
# Real-time / WebSocket settings
# ---------------------------------------------------------------------------
BROADCAST_INTERVAL_MS: int = 50      # how often the WS broadcaster fires (ms)
TICK_STALENESS_SECONDS: float = 5.0  # seconds before Fyers failover is triggered

# ---------------------------------------------------------------------------
# Candle resolutions to maintain in memory
# ---------------------------------------------------------------------------
CANDLE_RESOLUTIONS: list[int] = [1, 5, 15]  # minutes

# ---------------------------------------------------------------------------
# Market session (IST, 24-h format)
# ---------------------------------------------------------------------------
MARKET_OPEN: str = "09:15"
MARKET_CLOSE: str = "15:30"

# ---------------------------------------------------------------------------
# Nifty 50 — complete list in Upstox NSE_EQ instrument-key format
# (symbol universe subscribed via Upstox WebSocket)
# ---------------------------------------------------------------------------
SYMBOL_UNIVERSE: list[str] = [
    # --- Index heavyweights / Banking ---
    "NSE_EQ|HDFCBANK",
    "NSE_EQ|ICICIBANK",
    "NSE_EQ|KOTAKBANK",
    "NSE_EQ|AXISBANK",
    "NSE_EQ|SBIN",
    "NSE_EQ|INDUSINDBK",
    # --- IT ---
    "NSE_EQ|TCS",
    "NSE_EQ|INFY",
    "NSE_EQ|WIPRO",
    "NSE_EQ|HCLTECH",
    "NSE_EQ|TECHM",
    "NSE_EQ|LTIM",
    # --- Oil & Gas / Energy ---
    "NSE_EQ|RELIANCE",
    "NSE_EQ|ONGC",
    "NSE_EQ|BPCL",
    "NSE_EQ|IOC",
    "NSE_EQ|POWERGRID",
    "NSE_EQ|NTPC",
    # --- FMCG ---
    "NSE_EQ|HINDUNILVR",
    "NSE_EQ|NESTLEIND",
    "NSE_EQ|ITC",
    "NSE_EQ|BRITANNIA",
    "NSE_EQ|DABUR",
    "NSE_EQ|MARICO",
    # --- Auto ---
    "NSE_EQ|MARUTI",
    "NSE_EQ|TATAMOTORS",
    "NSE_EQ|M&M",
    "NSE_EQ|BAJAJ-AUTO",
    "NSE_EQ|HEROMOTOCO",
    "NSE_EQ|EICHERMOT",
    # --- Financials / NBFCs ---
    "NSE_EQ|BAJFINANCE",
    "NSE_EQ|BAJAJFINSV",
    "NSE_EQ|HDFCLIFE",
    "NSE_EQ|SBILIFE",
    "NSE_EQ|ICICIPRULI",
    # --- Pharma / Healthcare ---
    "NSE_EQ|SUNPHARMA",
    "NSE_EQ|DRREDDY",
    "NSE_EQ|CIPLA",
    "NSE_EQ|DIVISLAB",
    "NSE_EQ|APOLLOHOSP",
    # --- Cement / Infra / Materials ---
    "NSE_EQ|ULTRACEMCO",
    "NSE_EQ|GRASIM",
    "NSE_EQ|TATASTEEL",
    "NSE_EQ|JSWSTEEL",
    "NSE_EQ|HINDALCO",
    "NSE_EQ|COALINDIA",
    # --- Consumer / Diversified ---
    "NSE_EQ|ASIANPAINT",
    "NSE_EQ|TITAN",
    "NSE_EQ|LT",
    "NSE_EQ|ADANIENT",
    "NSE_EQ|ADANIPORTS",
    # --- Telecom ---
    "NSE_EQ|BHARTIARTL",
]

# ---------------------------------------------------------------------------
# Critical symbols — also subscribed via Fyers for redundancy / failover.
# Includes benchmark indices (using Upstox index key convention) plus the
# most-liquid large-cap equities.
# ---------------------------------------------------------------------------
CRITICAL_SYMBOLS: list[str] = [
    # Benchmark indices
    "NSE_INDEX|Nifty 50",
    "NSE_INDEX|Nifty Bank",
    # Large-cap equities (top 18 by market-cap / liquidity)
    "NSE_EQ|RELIANCE",
    "NSE_EQ|TCS",
    "NSE_EQ|HDFCBANK",
    "NSE_EQ|ICICIBANK",
    "NSE_EQ|INFY",
    "NSE_EQ|SBIN",
    "NSE_EQ|AXISBANK",
    "NSE_EQ|KOTAKBANK",
    "NSE_EQ|LT",
    "NSE_EQ|WIPRO",
    "NSE_EQ|TITAN",
    "NSE_EQ|BAJFINANCE",
    "NSE_EQ|MARUTI",
    "NSE_EQ|SUNPHARMA",
    "NSE_EQ|ULTRACEMCO",
    "NSE_EQ|NESTLEIND",
    "NSE_EQ|ASIANPAINT",
    "NSE_EQ|HINDUNILVR",
]

# ---------------------------------------------------------------------------
# Symbol-format conversion helpers
# ---------------------------------------------------------------------------

# Mapping of Upstox index keys → Fyers index symbols
_INDEX_KEY_TO_FYERS: dict[str, str] = {
    "NSE_INDEX|Nifty 50": "NSE:NIFTY50-INDEX",
    "NSE_INDEX|Nifty Bank": "NSE:NIFTYBANK-INDEX",
    "NSE_INDEX|NIFTY MID SELECT": "NSE:NIFTYMIDSELECT-INDEX",
    "NSE_INDEX|Nifty Fin Service": "NSE:NIFTYFINSERVICE-INDEX",
}


def get_fyers_symbols(upstox_keys: list[str] | None = None) -> list[str]:
    """Convert a list of Upstox instrument keys to Fyers symbol format.

    Conversion rules
    ----------------
    * ``NSE_INDEX|<name>``   → looked up in the explicit index map above;
                               unknown indices raise ``ValueError``.
    * ``NSE_EQ|<TICKER>``    → ``NSE:<TICKER>-EQ``
    * ``BSE_EQ|<TICKER>``    → ``BSE:<TICKER>-EQ``
    * ``NSE_FO|<TICKER>``    → ``NSE:<TICKER>``  (futures/options kept as-is)

    Parameters
    ----------
    upstox_keys:
        List of Upstox instrument keys to convert.  Defaults to
        ``CRITICAL_SYMBOLS`` when *None*.

    Returns
    -------
    list[str]
        Corresponding Fyers symbol strings, in the same order.

    Raises
    ------
    ValueError
        If an unsupported segment prefix or unknown index key is supplied.
    """
    if upstox_keys is None:
        upstox_keys = CRITICAL_SYMBOLS

    fyers_symbols: list[str] = []
    for key in upstox_keys:
        if "|" not in key:
            raise ValueError(
                f"Invalid Upstox instrument key (missing '|' separator): {key!r}"
            )

        segment, ticker = key.split("|", maxsplit=1)

        match segment:
            case "NSE_INDEX" | "BSE_INDEX":
                mapped = _INDEX_KEY_TO_FYERS.get(key)
                if mapped is None:
                    raise ValueError(
                        f"No Fyers mapping defined for index key {key!r}. "
                        "Add it to _INDEX_KEY_TO_FYERS in config.py."
                    )
                fyers_symbols.append(mapped)

            case "NSE_EQ":
                fyers_symbols.append(f"NSE:{ticker}-EQ")

            case "BSE_EQ":
                fyers_symbols.append(f"BSE:{ticker}-EQ")

            case "NSE_FO" | "BSE_FO":
                # Futures & options — ticker already contains expiry/strike info
                exchange = segment.split("_")[0]  # "NSE" or "BSE"
                fyers_symbols.append(f"{exchange}:{ticker}")

            case _:
                raise ValueError(
                    f"Unsupported segment prefix {segment!r} in key {key!r}."
                )

    return fyers_symbols
