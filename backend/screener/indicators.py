"""
indicators.py
=============
Incremental technical indicator calculation module for Indian intraday stock screening.

All indicators update in O(1) per tick using rolling state — no full recalculation
on each tick. Designed for NSE/BSE intraday data fed via live tick streams.

Columns for OHLCV history arrays: [ts, open, high, low, close, volume]
  Index:                            0    1     2     3    4      5

Dependencies: numpy, collections (stdlib only — no pandas).
"""

from __future__ import annotations

import math
from collections import deque
from typing import Any

import numpy as np

# ---------------------------------------------------------------------------
# Column index constants for OHLCV history array
# ---------------------------------------------------------------------------
_TS, _OPEN, _HIGH, _LOW, _CLOSE, _VOLUME = 0, 1, 2, 3, 4, 5


# ---------------------------------------------------------------------------
# 1. Bootstrap: init_indicators_from_history
# ---------------------------------------------------------------------------

def init_indicators_from_history(ohlcv_hist: np.ndarray) -> dict[str, Any]:
    """Bootstrap all indicators from historical OHLCV data.

    Parameters
    ----------
    ohlcv_hist:
        2-D NumPy array with shape ``(n_bars, 6)``.
        Columns: ``[ts, open, high, low, close, volume]``.
        Rows must be in **chronological order** (oldest first).
        Minimum rows required: 200 (for EMA-200); indicators that need fewer
        bars are computed from whatever history is available up to that point.

    Returns
    -------
    dict
        Flat dict containing current indicator values **and** the mutable
        state objects needed for subsequent O(1) incremental updates:

        Values
        ------
        ``ema9``, ``ema21``, ``ema50``, ``ema200``  – current EMA floats
        ``rsi14``  – RSI value in [0, 100]
        ``atr14``  – Average True Range
        ``adx14``  – ADX value in [0, 100]
        ``bb_upper``, ``bb_mid``, ``bb_lower``  – Bollinger Band levels
        ``vol_20d_avg``  – 20-bar average volume
        ``vol_ratio``    – current volume / vol_20d_avg  (1.0 on init)
        ``vwap``         – 0.0 on init; reset each session at 09:15 IST

        States (prefix ``_``)
        ----------------------
        ``_ema9_state``, ``_ema21_state``, ``_ema50_state``, ``_ema200_state``
        ``_rsi_state``, ``_atr_state``, ``_adx_state``, ``_bb_state``,
        ``_vwap_state``
    """
    if ohlcv_hist.ndim != 2 or ohlcv_hist.shape[1] != 6:
        raise ValueError(
            "ohlcv_hist must be shape (n, 6): [ts, open, high, low, close, volume]"
        )

    closes = ohlcv_hist[:, _CLOSE].astype(float)
    highs = ohlcv_hist[:, _HIGH].astype(float)
    lows = ohlcv_hist[:, _LOW].astype(float)
    volumes = ohlcv_hist[:, _VOLUME].astype(float)
    n = len(closes)

    # ---- EMAs ---------------------------------------------------------------
    def _bootstrap_ema(series: np.ndarray, period: int) -> tuple[float, dict]:
        """Compute EMA over ``series`` using standard multiplier, return final
        value and state ready for incremental updates."""
        if len(series) == 0:
            return float("nan"), {"value": float("nan"), "period": period}
        if len(series) < period:
            # Seed with simple mean of available data
            val = float(np.mean(series))
            return val, {"value": val, "period": period}
        # Seed = SMA of first ``period`` bars, then apply EMA multiplier
        val = float(np.mean(series[:period]))
        k = 2.0 / (period + 1)
        for price in series[period:]:
            val = price * k + val * (1.0 - k)
        return val, {"value": val, "period": period}

    ema9,   ema9_state   = _bootstrap_ema(closes, 9)
    ema21,  ema21_state  = _bootstrap_ema(closes, 21)
    ema50,  ema50_state  = _bootstrap_ema(closes, 50)
    ema200, ema200_state = _bootstrap_ema(closes, 200)

    # ---- RSI-14 (Wilder's smoothed) -----------------------------------------
    rsi_period = 14
    if n >= rsi_period + 1:
        deltas = np.diff(closes)
        gains = np.where(deltas > 0, deltas, 0.0)
        losses = np.where(deltas < 0, -deltas, 0.0)
        # Seed: simple average of first rsi_period changes
        avg_gain = float(np.mean(gains[:rsi_period]))
        avg_loss = float(np.mean(losses[:rsi_period]))
        # Wilder smooth over remaining bars
        for g, l in zip(gains[rsi_period:], losses[rsi_period:]):
            avg_gain = (avg_gain * (rsi_period - 1) + g) / rsi_period
            avg_loss = (avg_loss * (rsi_period - 1) + l) / rsi_period
        rsi14 = _rsi_from_avgs(avg_gain, avg_loss)
        rsi_state: dict[str, Any] = {
            "avg_gain": avg_gain,
            "avg_loss": avg_loss,
            "prev_close": closes[-1],
            "period": rsi_period,
        }
    else:
        rsi14 = 50.0
        rsi_state = {
            "avg_gain": 0.0,
            "avg_loss": 0.0,
            "prev_close": closes[-1] if n > 0 else 0.0,
            "period": rsi_period,
        }

    # ---- ATR-14 (Wilder) ----------------------------------------------------
    atr_period = 14
    if n >= atr_period + 1:
        trs = _true_ranges(highs, lows, closes)
        atr14 = float(np.mean(trs[:atr_period]))          # seed = simple avg
        for tr in trs[atr_period:]:
            atr14 = (atr14 * (atr_period - 1) + tr) / atr_period
        atr_state: dict[str, Any] = {
            "atr": atr14,
            "period": atr_period,
            "prev_high": highs[-1],
            "prev_low": lows[-1],
            "prev_close": closes[-1],
        }
    else:
        atr14 = float("nan")
        atr_state = {
            "atr": atr14,
            "period": atr_period,
            "prev_high": highs[-1] if n > 0 else 0.0,
            "prev_low": lows[-1] if n > 0 else 0.0,
            "prev_close": closes[-1] if n > 0 else 0.0,
        }

    # ---- ADX-14 (Wilder) ----------------------------------------------------
    adx14, adx_state = _bootstrap_adx(highs, lows, closes, period=14)

    # ---- Bollinger Bands (20-period, 2 std) ---------------------------------
    bb_period = 20
    bb_prices: deque[float] = deque(maxlen=bb_period)
    tail = closes[max(0, n - bb_period):]
    for c in tail:
        bb_prices.append(float(c))

    bb_upper, bb_mid, bb_lower = _bb_from_deque(bb_prices, num_std=2.0)
    bb_state: dict[str, Any] = {
        "prices": bb_prices,
        "period": bb_period,
        "num_std": 2.0,
    }

    # ---- Volume 20-bar average ----------------------------------------------
    vol_tail = volumes[max(0, n - bb_period):]
    vol_20d_avg = float(np.mean(vol_tail)) if len(vol_tail) > 0 else 1.0
    if vol_20d_avg == 0.0:
        vol_20d_avg = 1.0  # guard against zero-volume history

    # ---- VWAP state (reset at session open) ---------------------------------
    vwap_state: dict[str, float] = {"cum_tpv": 0.0, "cum_vol": 0.0}

    return {
        # --- current values ---
        "ema9":        ema9,
        "ema21":       ema21,
        "ema50":       ema50,
        "ema200":      ema200,
        "rsi14":       rsi14,
        "atr14":       atr14,
        "adx14":       adx14,
        "bb_upper":    bb_upper,
        "bb_mid":      bb_mid,
        "bb_lower":    bb_lower,
        "vol_20d_avg": vol_20d_avg,
        "vol_ratio":   1.0,
        "vwap":        0.0,
        # --- mutable states ---
        "_ema9_state":   ema9_state,
        "_ema21_state":  ema21_state,
        "_ema50_state":  ema50_state,
        "_ema200_state": ema200_state,
        "_rsi_state":    rsi_state,
        "_atr_state":    atr_state,
        "_adx_state":    adx_state,
        "_bb_state":     bb_state,
        "_vwap_state":   vwap_state,
    }


# ---------------------------------------------------------------------------
# 2. EMA – Wilder's exponential moving average
# ---------------------------------------------------------------------------

def update_ema(state: dict[str, Any], price: float, period: int) -> float:
    """Wilder's EMA incremental update — O(1).

    Parameters
    ----------
    state:
        ``{"value": float, "period": int}``
        ``value`` is mutated in-place and returned.
    price:
        Latest close (or any price series value).
    period:
        EMA period (e.g. 9, 21, 50, 200).

    Returns
    -------
    float
        Updated EMA value.

    Notes
    -----
    Uses the standard multiplier ``k = 2 / (period + 1)``, consistent with
    most charting platforms (e.g. TradingView). Wilder's original smoothing
    uses ``k = 1 / period``; this implementation uses the more common form.
    Both are correct depending on convention — the key property is O(1) update.
    """
    if math.isnan(state["value"]):
        # Seed with first available price
        state["value"] = price
        return price
    k = 2.0 / (period + 1)
    val = price * k + state["value"] * (1.0 - k)
    state["value"] = val
    return val


# ---------------------------------------------------------------------------
# 3. RSI-14 – Wilder's smoothed RSI
# ---------------------------------------------------------------------------

def update_rsi(state: dict[str, Any], price: float, prev_close: float) -> float:
    """Wilder's RSI-14 incremental update — O(1).

    Parameters
    ----------
    state:
        ``{"avg_gain": float, "avg_loss": float, "prev_close": float,
           "period": int}``
        Mutated in-place.
    price:
        Current close price.
    prev_close:
        Previous bar's close price (used to compute the delta).

    Returns
    -------
    float
        RSI value in ``[0, 100]``.
    """
    period: int = state["period"]
    delta = price - prev_close
    gain = delta if delta > 0.0 else 0.0
    loss = -delta if delta < 0.0 else 0.0

    avg_gain = (state["avg_gain"] * (period - 1) + gain) / period
    avg_loss = (state["avg_loss"] * (period - 1) + loss) / period

    state["avg_gain"] = avg_gain
    state["avg_loss"] = avg_loss
    state["prev_close"] = price

    return _rsi_from_avgs(avg_gain, avg_loss)


# ---------------------------------------------------------------------------
# 4. VWAP – cumulative intraday VWAP
# ---------------------------------------------------------------------------

def update_vwap(state: dict[str, Any], ltp: float, volume: float) -> float:
    """Cumulative intraday VWAP — O(1).

    Accumulates ``(ltp * volume)`` and ``volume`` since session open.
    **Reset the state dict** at market open (09:15 IST) by zeroing
    ``cum_tpv`` and ``cum_vol`` before the first tick of each session.

    Parameters
    ----------
    state:
        ``{"cum_tpv": float, "cum_vol": float}``
        Mutated in-place.
    ltp:
        Last traded price (used as the "typical price" for tick-level VWAP).
        For candle-based VWAP, pass ``(high + low + close) / 3`` instead.
    volume:
        Traded volume for this tick (incremental, not cumulative).

    Returns
    -------
    float
        Current session VWAP. Returns ``ltp`` when cumulative volume is zero.
    """
    state["cum_tpv"] += ltp * volume
    state["cum_vol"] += volume
    if state["cum_vol"] == 0.0:
        return ltp
    return state["cum_tpv"] / state["cum_vol"]


# ---------------------------------------------------------------------------
# 5. ATR-14 – Wilder's Average True Range
# ---------------------------------------------------------------------------

def update_atr(
    state: dict[str, Any],
    high: float,
    low: float,
    prev_close: float,
) -> float:
    """Wilder's ATR-14 incremental update — O(1).

    True Range = max(high - low, |high - prev_close|, |low - prev_close|)

    Parameters
    ----------
    state:
        ``{"atr": float, "period": int, "prev_high": float,
           "prev_low": float, "prev_close": float}``
        Mutated in-place.
    high:
        Current bar high.
    low:
        Current bar low.
    prev_close:
        Previous bar close.

    Returns
    -------
    float
        Updated ATR.
    """
    period: int = state["period"]
    tr = _true_range(high, low, prev_close)

    if math.isnan(state["atr"]):
        state["atr"] = tr
    else:
        state["atr"] = (state["atr"] * (period - 1) + tr) / period

    state["prev_high"] = high
    state["prev_low"] = low
    state["prev_close"] = prev_close
    return state["atr"]


# ---------------------------------------------------------------------------
# 6. Bollinger Bands – 20-period, 2 std
# ---------------------------------------------------------------------------

def update_bollinger(
    state: dict[str, Any],
    price: float,
) -> tuple[float, float, float]:
    """Bollinger Bands (20-period, 2 std) incremental update.

    Uses a ``collections.deque(maxlen=20)`` so appending evicts the oldest
    value automatically, making the rolling window O(1) amortised.
    The std/mean computation is O(period) per call but ``period`` is a fixed
    constant (20), so the wall-clock cost is effectively O(1) for practical
    purposes.

    Parameters
    ----------
    state:
        ``{"prices": deque(maxlen=20), "period": int, "num_std": float}``
        Mutated in-place.
    price:
        Latest close price.

    Returns
    -------
    tuple[float, float, float]
        ``(upper_band, middle_band, lower_band)``
    """
    state["prices"].append(price)
    return _bb_from_deque(state["prices"], state["num_std"])


# ---------------------------------------------------------------------------
# 7. ADX-14 – Wilder's Average Directional Index
# ---------------------------------------------------------------------------

def update_adx(
    state: dict[str, Any],
    high: float,
    low: float,
    prev_high: float,
    prev_low: float,
    prev_close: float,
) -> float:
    """Wilder's ADX-14 incremental update — O(1).

    Computes +DM, -DM, TR for the current bar, then updates smoothed ATR,
    +DI14, -DI14, DX, and ADX using Wilder's smoothing.

    Parameters
    ----------
    state:
        ``{
            "plus_di": float,   # current +DI14
            "minus_di": float,  # current -DI14
            "adx": float,       # current ADX
            "atr14": float,     # smoothed ATR used internally by ADX
            "plus_dm14": float, # smoothed +DM14
            "minus_dm14": float,# smoothed -DM14
            "dx_values": deque(maxlen=14),  # DX history for ADX seed
            "seeded": bool,     # True once ADX has been seeded
            "prev_high": float,
            "prev_low": float,
            "prev_close": float,
        }``
        Mutated in-place.
    high:
        Current bar high.
    low:
        Current bar low.
    prev_high:
        Previous bar high.
    prev_low:
        Previous bar low.
    prev_close:
        Previous bar close.

    Returns
    -------
    float
        ADX value in ``[0, 100]``.
    """
    period = 14

    # Directional movement
    up_move   = high - prev_high
    down_move = prev_low - low

    plus_dm  = up_move   if (up_move > down_move and up_move > 0.0)   else 0.0
    minus_dm = down_move if (down_move > up_move and down_move > 0.0) else 0.0

    tr = _true_range(high, low, prev_close)

    # Wilder smooth ATR, +DM14, -DM14
    state["atr14"]      = (state["atr14"]      * (period - 1) + tr)       / period
    state["plus_dm14"]  = (state["plus_dm14"]  * (period - 1) + plus_dm)  / period
    state["minus_dm14"] = (state["minus_dm14"] * (period - 1) + minus_dm) / period

    atr14 = state["atr14"]
    if atr14 == 0.0:
        state["prev_high"]  = high
        state["prev_low"]   = low
        state["prev_close"] = prev_close
        return state["adx"]

    plus_di  = 100.0 * state["plus_dm14"]  / atr14
    minus_di = 100.0 * state["minus_dm14"] / atr14
    state["plus_di"]  = plus_di
    state["minus_di"] = minus_di

    di_sum  = plus_di + minus_di
    di_diff = abs(plus_di - minus_di)
    dx = 100.0 * di_diff / di_sum if di_sum != 0.0 else 0.0

    if not state["seeded"]:
        state["dx_values"].append(dx)
        if len(state["dx_values"]) >= period:
            state["adx"]    = float(np.mean(list(state["dx_values"])))
            state["seeded"] = True
    else:
        state["adx"] = (state["adx"] * (period - 1) + dx) / period

    state["prev_high"]  = high
    state["prev_low"]   = low
    state["prev_close"] = prev_close
    return state["adx"]


# ---------------------------------------------------------------------------
# 8. Master update: update_all_indicators
# ---------------------------------------------------------------------------

def update_all_indicators(
    indicators: dict[str, Any],
    tick: dict[str, Any],
    *,
    candle_close: bool = False,
) -> None:
    """Master indicator update function — called on every market tick.

    Mutates ``indicators`` **in-place**. All individual updaters are O(1).

    Parameters
    ----------
    indicators:
        The dict returned by :func:`init_indicators_from_history` (or a
        subsequent call to this function).
    tick:
        Dict with the following keys:

        ``ltp``         – last traded price
        ``ltq``         – last traded quantity (tick volume)
        ``high``        – day high so far
        ``low``         – day low so far
        ``open``        – day open price
        ``prev_close``  – previous session's close
        ``volume``      – **total** day volume accumulated up to this tick
                          (used to derive incremental tick volume for VWAP;
                          pass ``ltq`` directly if only tick vol is available)

    candle_close:
        ``False`` by default. Set to ``True`` when called at the close of a
        completed 1-minute candle to trigger ADX update (ADX is candle-based,
        not tick-based).

    Notes
    -----
    *   VWAP accumulates using ``ltq`` (tick quantity). If your feed delivers
        only cumulative day volume, compute the delta externally and store it
        in ``ltq``.
    *   ATR uses the intraday day-high / day-low (not a per-candle range). For
        candle-based ATR, call :func:`update_atr` separately.
    *   ``vol_ratio = ltq / vol_20d_avg``. Comparing a single tick's volume
        to a 20-bar average is a rough signal; many implementations use the
        cumulative day volume instead — adapt as required.
    """
    ltp        = float(tick["ltp"])
    ltq        = float(tick["ltq"])
    high       = float(tick["high"])
    low        = float(tick["low"])
    prev_close = float(tick["prev_close"])

    # ---- EMAs ---------------------------------------------------------------
    indicators["ema9"]   = update_ema(indicators["_ema9_state"],   ltp, 9)
    indicators["ema21"]  = update_ema(indicators["_ema21_state"],  ltp, 21)
    indicators["ema50"]  = update_ema(indicators["_ema50_state"],  ltp, 50)
    indicators["ema200"] = update_ema(indicators["_ema200_state"], ltp, 200)

    # ---- RSI ----------------------------------------------------------------
    indicators["rsi14"] = update_rsi(
        indicators["_rsi_state"],
        price=ltp,
        prev_close=indicators["_rsi_state"]["prev_close"],
    )

    # ---- VWAP ---------------------------------------------------------------
    indicators["vwap"] = update_vwap(indicators["_vwap_state"], ltp, ltq)

    # ---- ATR (intraday day-range based) ------------------------------------
    indicators["atr14"] = update_atr(
        indicators["_atr_state"],
        high=high,
        low=low,
        prev_close=prev_close,
    )

    # ---- Bollinger Bands ----------------------------------------------------
    bb_upper, bb_mid, bb_lower = update_bollinger(indicators["_bb_state"], ltp)
    indicators["bb_upper"] = bb_upper
    indicators["bb_mid"]   = bb_mid
    indicators["bb_lower"] = bb_lower

    # ---- Volume ratio -------------------------------------------------------
    vol_20d_avg = indicators["vol_20d_avg"]
    indicators["vol_ratio"] = ltq / vol_20d_avg if vol_20d_avg > 0.0 else 1.0

    # ---- ADX (only on candle close) ----------------------------------------
    if candle_close:
        adx_state = indicators["_adx_state"]
        indicators["adx14"] = update_adx(
            adx_state,
            high=high,
            low=low,
            prev_high=adx_state["prev_high"],
            prev_low=adx_state["prev_low"],
            prev_close=adx_state["prev_close"],
        )


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------

def _true_range(high: float, low: float, prev_close: float) -> float:
    """Compute single-bar True Range."""
    return max(high - low, abs(high - prev_close), abs(low - prev_close))


def _true_ranges(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
) -> np.ndarray:
    """Vectorised True Range computation over arrays.

    Returns array of length ``len(highs) - 1`` (needs a prior close).
    """
    prev_closes = closes[:-1]
    h = highs[1:]
    l = lows[1:]
    hl   = h - l
    hpc  = np.abs(h - prev_closes)
    lpc  = np.abs(l - prev_closes)
    return np.maximum(hl, np.maximum(hpc, lpc))


def _rsi_from_avgs(avg_gain: float, avg_loss: float) -> float:
    """Convert Wilder average gain/loss to RSI value."""
    if avg_loss == 0.0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _bb_from_deque(prices: deque[float], num_std: float) -> tuple[float, float, float]:
    """Compute Bollinger Bands from a price deque.

    Returns ``(upper, mid, lower)``. If fewer than 2 prices exist, std = 0.
    """
    arr = np.array(prices, dtype=float)
    mid = float(np.mean(arr))
    std = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
    return mid + num_std * std, mid, mid - num_std * std


def _bootstrap_adx(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    period: int = 14,
) -> tuple[float, dict[str, Any]]:
    """Bootstrap ADX state from historical arrays.

    Returns ``(adx_value, state_dict)``.
    Requires at least ``2 * period + 1`` bars for a meaningful ADX seed.
    """
    n = len(closes)

    # Defaults when not enough data
    empty_state: dict[str, Any] = {
        "plus_di":    0.0,
        "minus_di":   0.0,
        "adx":        0.0,
        "atr14":      0.0,
        "plus_dm14":  0.0,
        "minus_dm14": 0.0,
        "dx_values":  deque(maxlen=period),
        "seeded":     False,
        "prev_high":  highs[-1] if n > 0 else 0.0,
        "prev_low":   lows[-1]  if n > 0 else 0.0,
        "prev_close": closes[-1] if n > 0 else 0.0,
    }

    if n < period + 2:
        return 0.0, empty_state

    # Vectorised +DM, -DM, TR
    up_moves   = np.diff(highs)
    down_moves = -np.diff(lows)
    plus_dms  = np.where((up_moves > down_moves) & (up_moves > 0), up_moves, 0.0)
    minus_dms = np.where((down_moves > up_moves) & (down_moves > 0), down_moves, 0.0)
    trs = _true_ranges(highs, lows, closes)

    # Seed Wilder smoothing with SMA of first ``period`` bars
    atr14     = float(np.mean(trs[:period]))
    plus_dm14  = float(np.mean(plus_dms[:period]))
    minus_dm14 = float(np.mean(minus_dms[:period]))

    adx_val    = 0.0
    dx_buf: deque[float] = deque(maxlen=period)
    seeded     = False

    # Iterate remaining bars
    for i in range(period, len(trs)):
        atr14      = (atr14      * (period - 1) + trs[i])       / period
        plus_dm14  = (plus_dm14  * (period - 1) + plus_dms[i])  / period
        minus_dm14 = (minus_dm14 * (period - 1) + minus_dms[i]) / period

        if atr14 == 0.0:
            continue

        plus_di  = 100.0 * plus_dm14  / atr14
        minus_di = 100.0 * minus_dm14 / atr14

        di_sum  = plus_di + minus_di
        di_diff = abs(plus_di - minus_di)
        dx = 100.0 * di_diff / di_sum if di_sum != 0.0 else 0.0

        if not seeded:
            dx_buf.append(dx)
            if len(dx_buf) >= period:
                adx_val = float(np.mean(list(dx_buf)))
                seeded = True
        else:
            adx_val = (adx_val * (period - 1) + dx) / period

    state: dict[str, Any] = {
        "plus_di":    100.0 * plus_dm14  / atr14 if atr14 != 0.0 else 0.0,
        "minus_di":   100.0 * minus_dm14 / atr14 if atr14 != 0.0 else 0.0,
        "adx":        adx_val,
        "atr14":      atr14,
        "plus_dm14":  plus_dm14,
        "minus_dm14": minus_dm14,
        "dx_values":  dx_buf,
        "seeded":     seeded,
        "prev_high":  highs[-1],
        "prev_low":   lows[-1],
        "prev_close": closes[-1],
    }
    return adx_val, state
