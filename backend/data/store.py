"""
backend/data/store.py
=====================
In-memory data store for the Indian intraday stock screener.

Responsibilities
----------------
* Hold per-symbol OHLCV history, intraday candles, indicator state, and the
  most-recent tick in a single ``SymbolData`` dataclass.
* Pre-warm all incremental indicator states from historical data so that
  real-time updates require only O(1) work per tick.
* Expose ``get_snapshot()`` for the initial WebSocket payload sent to a
  newly-connected browser client.
* Expose ``build_delta()`` for the lightweight per-tick broadcast payload.

"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any

import numpy as np

if __package__ == "backend.data":
    from ..screener.indicators import init_indicators_from_history
else:
    from screener.indicators import init_indicators_from_history


# ---------------------------------------------------------------------------
# SymbolData
# ---------------------------------------------------------------------------

@dataclass
class SymbolData:
    """All state associated with a single instrument."""

    # ------------------------------------------------------------------
    # Identity
    # ------------------------------------------------------------------
    symbol: str

    # ------------------------------------------------------------------
    # Historical & intraday OHLCV
    # ------------------------------------------------------------------
    # Shape: (N, 6) — columns: [timestamp_unix, open, high, low, close, volume]
    ohlcv_hist: np.ndarray

    # Completed intraday candles, keyed by resolution in minutes.
    # Each candle is a plain dict: {ts, o, h, l, c, v}
    intraday_candles: dict[int, list[dict[str, float]]] = field(
        default_factory=dict
    )

    # The candle currently being built (not yet closed), one per resolution.
    partial_candles: dict[int, dict[str, float]] = field(default_factory=dict)

    # ------------------------------------------------------------------
    # Public values and private rolling state from init_indicators_from_history.
    indicators: dict[str, Any] = field(default_factory=dict)

    # ------------------------------------------------------------------
    # Latest market-data tick
    # ------------------------------------------------------------------
    # Keys: ltp, ltq, oi, bid, ask, bid_qty, ask_qty, timestamp,
    #       open, high, low, close, volume, prev_close
    last_tick: dict[str, float] = field(default_factory=dict)

    # ------------------------------------------------------------------
    # Screener signal state
    # ------------------------------------------------------------------
    screener_match: bool = False
    prev_screener_match: bool = False

    # ------------------------------------------------------------------
    # Staleness tracking (for Fyers failover)
    # ------------------------------------------------------------------
    last_tick_time: float = 0.0   # unix timestamp of the last received tick

    def public_indicators(self) -> dict[str, float | None]:
        """Expose only JSON-safe numeric values, never internal state."""
        return {
            key: _safe_float(value)
            for key, value in self.indicators.items()
            if not key.startswith("_")
        }


# ---------------------------------------------------------------------------
# Global stores
# ---------------------------------------------------------------------------

# Primary per-symbol data store.  Keyed by Upstox instrument key.
symbol_data: dict[str, SymbolData] = {}

# Pending WebSocket broadcast items.  The broadcaster drains this buffer
# at BROADCAST_INTERVAL_MS cadence and fans out to all connected clients.
delta_buffer: list[dict[str, Any]] = []


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def init_symbol(symbol: str, ohlcv_hist: np.ndarray) -> SymbolData:
    """Create and register a ``SymbolData`` object for *symbol*.

    Parameters
    ----------
    symbol:
        Upstox instrument key (e.g. ``"NSE_EQ|RELIANCE"``).
    ohlcv_hist:
        NumPy array of shape ``(N, 6)`` with columns
        ``[unix_timestamp, open, high, low, close, volume]``.
        Rows must be sorted in ascending chronological order.

    Returns
    -------
    SymbolData
        The initialised (and globally registered) object.
    """
    if ohlcv_hist.ndim != 2 or ohlcv_hist.shape[1] != 6:
        raise ValueError(
            f"ohlcv_hist must have shape (N, 6); got {ohlcv_hist.shape!r}"
        )

    data = SymbolData(
        symbol=symbol,
        ohlcv_hist=ohlcv_hist,
        indicators=init_indicators_from_history(ohlcv_hist),
    )

    symbol_data[symbol] = data
    return data


def get_snapshot() -> list[dict[str, Any]]:
    """Return a JSON-serialisable snapshot of all registered symbols.

    Sent to a browser client immediately after it establishes a WebSocket
    connection so that it can render the full screener table without waiting
    for the next broadcast cycle.

    Returns
    -------
    list[dict]
        One entry per symbol, containing all indicator values, the latest
        tick, intraday candles for every resolution, and screener state.
    """
    snapshot: list[dict[str, Any]] = []
    for sym, data in symbol_data.items():
        indicators = data.public_indicators()
        entry: dict[str, Any] = {
            **indicators,
            "symbol": sym,
            "indicators": indicators,
            "last_tick": _serialise_float_dict(data.last_tick),
            "screener_match": data.screener_match,
            "intraday_candles": {
                str(res): candles
                for res, candles in data.intraday_candles.items()
            },
            "partial_candles": {
                str(res): _serialise_float_dict(pc)
                for res, pc in data.partial_candles.items()
            },
        }
        snapshot.append(entry)
    return snapshot


def build_delta(data: SymbolData) -> dict[str, Any]:
    """Build a minimal tick-update payload for WebSocket broadcast.

    Only includes the fields a client needs to update its UI on every tick —
    omits the full OHLCV history to keep message sizes small.

    Parameters
    ----------
    data:
        The ``SymbolData`` object for the symbol that just received a tick.

    Returns
    -------
    dict
        ``{ symbol, ltp, volume, oi, bid, ask, indicators, screener_match,
             partial_candles, ts }``
    """
    tick = data.last_tick
    delta: dict[str, Any] = {
        "type": "tick",
        "symbol": data.symbol,
        "ltp": _safe_float(tick.get("ltp")),
        "ltq": _safe_float(tick.get("ltq")),
        "volume": _safe_float(tick.get("volume")),
        "oi": _safe_float(tick.get("oi")),
        "bid": _safe_float(tick.get("bid")),
        "ask": _safe_float(tick.get("ask")),
        "bid_qty": _safe_float(tick.get("bid_qty")),
        "ask_qty": _safe_float(tick.get("ask_qty")),
        "open": _safe_float(tick.get("open")),
        "high": _safe_float(tick.get("high")),
        "low": _safe_float(tick.get("low")),
        "close": _safe_float(tick.get("close")),
        "prev_close": _safe_float(tick.get("prev_close")),
        "tick_ts": tick.get("timestamp"),
        "indicators": data.public_indicators(),
        "screener_match": data.screener_match,
        "screener_changed": data.screener_match != data.prev_screener_match,
        "partial_candles": {
            str(res): _serialise_float_dict(pc)
            for res, pc in data.partial_candles.items()
        },
        "ts": time.time(),
    }
    return delta


# ---------------------------------------------------------------------------
# Serialisation helpers
# ---------------------------------------------------------------------------

def _safe_float(v: Any) -> float | None:
    """Convert *v* to a JSON-safe float (None if NaN/None)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) or math.isinf(f) else f


def _serialise_float_dict(d: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of *d* with every float value made JSON-safe."""
    return {k: _safe_float(v) if isinstance(v, (float, int, np.floating)) else v
            for k, v in d.items()}
