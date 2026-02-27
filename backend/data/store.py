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

Design notes
------------
* No external dependencies beyond ``numpy`` and the standard library.
* All incremental indicator algorithms use Wilder smoothing (RMA) — the
  industry standard for RSI, ATR, and ADX — matching TradingView behaviour.
* VWAP resets at market open and accumulates intraday.
* Bollinger Bands are computed from the last ``_BB_PERIOD`` 1-min candle
  closes and stored in ``indicators``; they are refreshed on every new
  completed 1-min candle.
"""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import numpy as np

# ---------------------------------------------------------------------------
# Internal constants
# ---------------------------------------------------------------------------
_EMA_PERIODS: tuple[int, ...] = (9, 21, 50, 200)
_RSI_PERIOD: int = 14
_ATR_PERIOD: int = 14
_ADX_PERIOD: int = 14
_BB_PERIOD: int = 20
_VOL_AVG_DAYS: int = 20

# Deque sizes — keep enough history for indicator warm-up without wasting RAM
_RSI_DEQUE_SIZE: int = _RSI_PERIOD + 1
_ATR_DEQUE_SIZE: int = _ATR_PERIOD + 1
_ADX_DEQUE_SIZE: int = _ADX_PERIOD * 3          # extra headroom for smoothing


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
    # Computed indicators (refreshed on every completed 1-min candle)
    # ------------------------------------------------------------------
    # Keys: ema9, ema21, ema50, ema200,
    #       rsi14, vwap,
    #       atr14, bb_upper, bb_lower, bb_mid,
    #       vol_20d_avg, vol_ratio,
    #       adx14
    indicators: dict[str, float] = field(default_factory=dict)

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

    # ------------------------------------------------------------------
    # Incremental indicator states
    # ------------------------------------------------------------------

    # VWAP — reset at market open each day
    # cum_tpv: cumulative (typical_price × volume)
    # cum_vol: cumulative volume
    vwap_state: dict[str, float] = field(
        default_factory=lambda: {"cum_tpv": 0.0, "cum_vol": 0.0}
    )

    # RSI (Wilder / RMA smoothing)
    # gains/losses: recent per-bar changes (deque for warm-up)
    # avg_gain, avg_loss: Wilder smoothed values
    rsi_state: dict[str, Any] = field(
        default_factory=lambda: {
            "gains": deque(maxlen=_RSI_DEQUE_SIZE),
            "losses": deque(maxlen=_RSI_DEQUE_SIZE),
            "avg_gain": 0.0,
            "avg_loss": 0.0,
            "prev_close": math.nan,
            "seeded": False,         # True once the first full RMA is computed
        }
    )

    # ATR (Wilder smoothing)
    # true_ranges: recent TR values (deque for warm-up)
    # atr: current Wilder ATR
    atr_state: dict[str, Any] = field(
        default_factory=lambda: {
            "true_ranges": deque(maxlen=_ATR_DEQUE_SIZE),
            "atr": math.nan,
            "prev_close": math.nan,
            "seeded": False,
        }
    )

    # ADX (Wilder smoothing on +DM, -DM, TR)
    adx_state: dict[str, Any] = field(
        default_factory=lambda: {
            "plus_dm": deque(maxlen=_ADX_DEQUE_SIZE),
            "minus_dm": deque(maxlen=_ADX_DEQUE_SIZE),
            "tr": deque(maxlen=_ADX_DEQUE_SIZE),
            "smooth_plus_dm": 0.0,
            "smooth_minus_dm": 0.0,
            "smooth_tr": 0.0,
            "dx_values": deque(maxlen=_ADX_PERIOD),
            "adx": math.nan,
            "prev_high": math.nan,
            "prev_low": math.nan,
            "prev_close": math.nan,
            "seeded": False,
        }
    )

    # EMA states — {period: current_ema_value}
    ema_state: dict[int, float] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Global stores
# ---------------------------------------------------------------------------

# Primary per-symbol data store.  Keyed by Upstox instrument key.
symbol_data: dict[str, SymbolData] = {}

# Pending WebSocket broadcast items.  The broadcaster drains this buffer
# at BROADCAST_INTERVAL_MS cadence and fans out to all connected clients.
delta_buffer: list[dict[str, Any]] = []


# ---------------------------------------------------------------------------
# Internal indicator helpers
# ---------------------------------------------------------------------------

def _ema(prices: np.ndarray, period: int) -> float:
    """Compute EMA of a 1-D price array, returning only the final value."""
    if len(prices) == 0:
        return math.nan
    k = 2.0 / (period + 1)
    ema = float(prices[0])
    for p in prices[1:]:
        ema = p * k + ema * (1.0 - k)
    return ema


def _wilder_rma(values: np.ndarray, period: int) -> float:
    """Wilder smoothed moving average (RMA) of the last ``period`` values.

    Equivalent to EMA with alpha = 1/period.
    """
    if len(values) < period:
        return math.nan
    rma = float(np.mean(values[:period]))
    alpha = 1.0 / period
    for v in values[period:]:
        rma = alpha * v + (1.0 - alpha) * rma
    return rma


def _seed_ema_states(data: SymbolData, closes: np.ndarray) -> None:
    """Prime all EMA states from historical close prices."""
    for period in _EMA_PERIODS:
        if len(closes) >= period:
            data.ema_state[period] = _ema(closes, period)
        else:
            data.ema_state[period] = float(closes[-1]) if len(closes) else math.nan


def _seed_rsi_state(data: SymbolData, closes: np.ndarray) -> None:
    """Prime RSI state using Wilder smoothing over historical closes."""
    state = data.rsi_state
    if len(closes) < _RSI_PERIOD + 1:
        state["prev_close"] = float(closes[-1]) if len(closes) else math.nan
        return

    changes = np.diff(closes.astype(np.float64))
    gains = np.where(changes > 0, changes, 0.0)
    losses = np.where(changes < 0, -changes, 0.0)

    # Seed with simple mean for the first period
    avg_gain: float = float(np.mean(gains[:_RSI_PERIOD]))
    avg_loss: float = float(np.mean(losses[:_RSI_PERIOD]))

    # Apply Wilder smoothing for any remaining bars
    alpha = 1.0 / _RSI_PERIOD
    for g, l in zip(gains[_RSI_PERIOD:], losses[_RSI_PERIOD:]):
        avg_gain = alpha * g + (1.0 - alpha) * avg_gain
        avg_loss = alpha * l + (1.0 - alpha) * avg_loss

    state["avg_gain"] = avg_gain
    state["avg_loss"] = avg_loss
    state["prev_close"] = float(closes[-1])
    state["seeded"] = True


def _seed_atr_state(data: SymbolData, highs: np.ndarray, lows: np.ndarray,
                    closes: np.ndarray) -> None:
    """Prime ATR state using Wilder smoothing over historical OHLCV bars."""
    state = data.atr_state
    if len(closes) < 2:
        state["prev_close"] = float(closes[-1]) if len(closes) else math.nan
        return

    prev_closes = closes[:-1].astype(np.float64)
    cur_highs = highs[1:].astype(np.float64)
    cur_lows = lows[1:].astype(np.float64)

    tr = np.maximum(
        cur_highs - cur_lows,
        np.maximum(
            np.abs(cur_highs - prev_closes),
            np.abs(cur_lows - prev_closes),
        ),
    )

    if len(tr) < _ATR_PERIOD:
        state["prev_close"] = float(closes[-1])
        return

    # Seed: simple mean of first period
    atr_val: float = float(np.mean(tr[:_ATR_PERIOD]))
    alpha = 1.0 / _ATR_PERIOD
    for t in tr[_ATR_PERIOD:]:
        atr_val = alpha * t + (1.0 - alpha) * atr_val

    state["atr"] = atr_val
    state["prev_close"] = float(closes[-1])
    state["seeded"] = True


def _seed_adx_state(data: SymbolData, highs: np.ndarray, lows: np.ndarray,
                    closes: np.ndarray) -> None:
    """Prime ADX (+DI / -DI) state from historical OHLCV bars."""
    state = data.adx_state
    n = len(closes)
    if n < _ADX_PERIOD * 2 + 1:
        if n >= 1:
            state["prev_high"] = float(highs[-1])
            state["prev_low"] = float(lows[-1])
            state["prev_close"] = float(closes[-1])
        return

    h = highs.astype(np.float64)
    l = lows.astype(np.float64)
    c = closes.astype(np.float64)

    up_move = np.diff(h)
    down_move = -np.diff(l)

    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)

    prev_c = c[:-1]
    cur_h = h[1:]
    cur_l = l[1:]
    tr = np.maximum(
        cur_h - cur_l,
        np.maximum(np.abs(cur_h - prev_c), np.abs(cur_l - prev_c)),
    )

    # Wilder-smooth +DM, -DM, TR
    def _rma_series(arr: np.ndarray, period: int) -> np.ndarray:
        out = np.empty_like(arr)
        out[0] = np.mean(arr[:period])
        alpha = 1.0 / period
        for i in range(1, len(arr)):
            out[i] = alpha * arr[i] + (1.0 - alpha) * out[i - 1]
        return out

    # Only process from index period-1 onward (need period bars for first RMA)
    if len(plus_dm) < _ADX_PERIOD:
        state["prev_high"] = float(highs[-1])
        state["prev_low"] = float(lows[-1])
        state["prev_close"] = float(closes[-1])
        return

    sm_pdm = _rma_series(plus_dm, _ADX_PERIOD)
    sm_mdm = _rma_series(minus_dm, _ADX_PERIOD)
    sm_tr = _rma_series(tr, _ADX_PERIOD)

    with np.errstate(invalid="ignore", divide="ignore"):
        plus_di = 100.0 * sm_pdm / np.where(sm_tr != 0, sm_tr, np.nan)
        minus_di = 100.0 * sm_mdm / np.where(sm_tr != 0, sm_tr, np.nan)
        di_sum = plus_di + minus_di
        dx = 100.0 * np.abs(plus_di - minus_di) / np.where(di_sum != 0, di_sum, np.nan)

    dx = np.nan_to_num(dx, nan=0.0)

    # ADX = RMA of DX values
    adx_val: float = math.nan
    if len(dx) >= _ADX_PERIOD:
        adx_val = float(np.mean(dx[:_ADX_PERIOD]))
        alpha = 1.0 / _ADX_PERIOD
        for d in dx[_ADX_PERIOD:]:
            adx_val = alpha * d + (1.0 - alpha) * adx_val

    state["smooth_plus_dm"] = float(sm_pdm[-1])
    state["smooth_minus_dm"] = float(sm_mdm[-1])
    state["smooth_tr"] = float(sm_tr[-1])
    state["adx"] = adx_val
    state["prev_high"] = float(highs[-1])
    state["prev_low"] = float(lows[-1])
    state["prev_close"] = float(closes[-1])
    state["seeded"] = True


def _compute_indicators_from_hist(data: SymbolData) -> None:
    """Populate ``data.indicators`` from ``data.ohlcv_hist``.

    Called once during ``init_symbol``; after that, indicators are updated
    incrementally on each new tick / completed candle.
    """
    hist = data.ohlcv_hist          # (N, 6): [ts, o, h, l, c, v]
    if hist.shape[0] == 0:
        return

    closes: np.ndarray = hist[:, 4].astype(np.float64)
    highs: np.ndarray = hist[:, 2].astype(np.float64)
    lows: np.ndarray = hist[:, 3].astype(np.float64)
    volumes: np.ndarray = hist[:, 5].astype(np.float64)

    ind = data.indicators

    # --- EMAs ---
    _seed_ema_states(data, closes)
    ind["ema9"] = data.ema_state.get(9, math.nan)
    ind["ema21"] = data.ema_state.get(21, math.nan)
    ind["ema50"] = data.ema_state.get(50, math.nan)
    ind["ema200"] = data.ema_state.get(200, math.nan)

    # --- RSI ---
    _seed_rsi_state(data, closes)
    _refresh_rsi(data)

    # --- ATR ---
    _seed_atr_state(data, highs, lows, closes)
    ind["atr14"] = data.atr_state["atr"]

    # --- ADX ---
    _seed_adx_state(data, highs, lows, closes)
    ind["adx14"] = data.adx_state["adx"]

    # --- Bollinger Bands (last _BB_PERIOD closes) ---
    _refresh_bb(data, closes)

    # --- Volume 20-day average ---
    vol_20d_avg = _compute_vol_20d_avg(volumes)
    ind["vol_20d_avg"] = vol_20d_avg
    last_vol = float(volumes[-1]) if len(volumes) else 0.0
    ind["vol_ratio"] = last_vol / vol_20d_avg if vol_20d_avg > 0 else math.nan

    # --- VWAP (historical context — real intraday VWAP resets at open) ---
    ind["vwap"] = math.nan   # populated by tick processor at market open


def _compute_vol_20d_avg(volumes: np.ndarray) -> float:
    """Return the average daily volume over the last ``_VOL_AVG_DAYS`` bars."""
    if len(volumes) == 0:
        return math.nan
    tail = volumes[-_VOL_AVG_DAYS:] if len(volumes) >= _VOL_AVG_DAYS else volumes
    return float(np.mean(tail))


def _refresh_rsi(data: SymbolData) -> None:
    """Write the current RSI value into ``data.indicators`` from rsi_state."""
    state = data.rsi_state
    avg_gain: float = state["avg_gain"]
    avg_loss: float = state["avg_loss"]
    if avg_loss == 0.0:
        data.indicators["rsi14"] = 100.0
    elif math.isnan(avg_gain) or math.isnan(avg_loss):
        data.indicators["rsi14"] = math.nan
    else:
        rs = avg_gain / avg_loss
        data.indicators["rsi14"] = 100.0 - (100.0 / (1.0 + rs))


def _refresh_bb(data: SymbolData, closes: np.ndarray) -> None:
    """Recompute Bollinger Bands from the most recent ``_BB_PERIOD`` closes."""
    ind = data.indicators
    if len(closes) < _BB_PERIOD:
        ind["bb_mid"] = math.nan
        ind["bb_upper"] = math.nan
        ind["bb_lower"] = math.nan
        return
    window = closes[-_BB_PERIOD:].astype(np.float64)
    mid = float(np.mean(window))
    std = float(np.std(window, ddof=0))
    ind["bb_mid"] = mid
    ind["bb_upper"] = mid + 2.0 * std
    ind["bb_lower"] = mid - 2.0 * std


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
        intraday_candles={},
        partial_candles={},
    )

    _compute_indicators_from_hist(data)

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
        entry: dict[str, Any] = {
            "symbol": sym,
            "indicators": _serialise_float_dict(data.indicators),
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
        "indicators": _serialise_float_dict(data.indicators),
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
