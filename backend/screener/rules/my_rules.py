"""
backend/screener/rules/my_rules.py
===================================
High-quality example rules for Indian intraday stock screening.

``SymbolData`` field reference
-------------------------------
``data.indicators``  — dict[str, float] with keys:
    ema9, ema21, ema50, ema200
    rsi14
    atr14
    adx14
    bb_mid, bb_upper, bb_lower
    vol_20d_avg, vol_ratio
    vwap

``data.last_tick``   — dict[str, float] with keys:
    ltp, ltq, volume, oi, bid, ask, open, high, low, close, prev_close,
    timestamp

``data.ohlcv_hist``  — numpy.ndarray of shape (N, 6):
    columns: [unix_ts, open, high, low, close, volume], ascending order

Rule contract
-------------
* Signature: ``(data: SymbolData) -> bool``
* Return ``False`` — not raise — when a required value is absent/NaN.
* Pure computation only: no I/O, no network calls, no mutations.
* Must be fast: evaluated for every symbol on every tick.

Activating / deactivating rules
--------------------------------
Edit ``ACTIVE_RULES`` at the bottom of this file.  The ``ScreenerEngine``
singleton picks up changes after ``engine.reload_rules()`` is called (no
server restart required).
"""

from __future__ import annotations

import logging
import math
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from data.store import SymbolData

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _ind(data: "SymbolData", key: str) -> float | None:
    """Return ``data.indicators[key]``, or ``None`` if absent / NaN."""
    val = (data.indicators or {}).get(key)
    if val is None:
        return None
    try:
        f = float(val)
        return None if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return None


def _tick(data: "SymbolData", key: str) -> float | None:
    """Return ``data.last_tick[key]``, or ``None`` if absent / NaN."""
    val = (data.last_tick or {}).get(key)
    if val is None:
        return None
    try:
        f = float(val)
        return None if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Individual rules
# ---------------------------------------------------------------------------


def rule_ema_crossover_bullish(data: "SymbolData") -> bool:
    """Bullish EMA stack: EMA9 > EMA21 > EMA50.

    Checks that three trend-following EMAs are stacked in ascending order.
    This multi-timeframe alignment indicates a sustained bullish trend rather
    than a brief intraday spike.  All three values must be present and finite;
    any missing value causes the rule to return ``False``.
    """
    ema9 = _ind(data, "ema9")
    ema21 = _ind(data, "ema21")
    ema50 = _ind(data, "ema50")
    if ema9 is None or ema21 is None or ema50 is None:
        return False
    return ema9 > ema21 > ema50


def rule_volume_surge(data: "SymbolData") -> bool:
    """Current session volume is at least 1.5× the 20-day average.

    Uses the pre-computed ``vol_ratio`` indicator (current session volume /
    20-day average daily volume).  Falls back to computing the ratio from
    ``last_tick["volume"]`` and ``indicators["vol_20d_avg"]`` when the
    pre-computed key is absent.  Returns ``False`` if both paths fail.

    A volume surge confirms that institutional or large retail participation
    is backing the current directional move.
    """
    vol_ratio = _ind(data, "vol_ratio")
    if vol_ratio is not None:
        return vol_ratio > 1.5

    # Fallback: derive from raw tick volume and historical average
    session_vol = _tick(data, "volume")
    vol_20d_avg = _ind(data, "vol_20d_avg")
    if session_vol is None or vol_20d_avg is None or vol_20d_avg <= 0:
        return False
    return session_vol / vol_20d_avg > 1.5


def rule_near_52w_high(data: "SymbolData") -> bool:
    """LTP is within 3% below the 52-week high (last 252 daily sessions).

    Stocks trading near their annual high exhibit relative strength and are
    likely to continue higher once they break through resistance.  The 52-week
    high is derived from ``data.ohlcv_hist`` (column index 2 = high).
    Returns ``False`` when fewer than 2 rows of history are available.
    """
    ltp = _tick(data, "ltp")
    if ltp is None or ltp <= 0:
        return False

    ohlcv_hist = getattr(data, "ohlcv_hist", None)
    if ohlcv_hist is None or len(ohlcv_hist) < 2:
        return False

    try:
        rows = ohlcv_hist[-252:]          # up to the last 252 trading sessions
        high_52w = float(rows[:, 2].max())  # column 2 = daily high
    except Exception:
        logger.debug("rule_near_52w_high: could not compute 52w high", exc_info=True)
        return False

    if high_52w <= 0 or math.isnan(high_52w):
        return False
    return ltp >= high_52w * 0.97         # within 3 % of the 52-week high


def rule_rsi_momentum(data: "SymbolData") -> bool:
    """RSI(14) is between 55 and 75 — strong momentum, not yet overbought.

    The 55–75 band is the 'bull zone' for RSI: the security has decisively
    broken out of the neutral region (50) but has not entered the overbought
    zone (> 75) where mean-reversal probability increases sharply.
    Returns ``False`` if RSI14 is absent or outside the band.
    """
    rsi14 = _ind(data, "rsi14")
    if rsi14 is None:
        return False
    return 55.0 <= rsi14 <= 75.0


def rule_price_above_vwap(data: "SymbolData") -> bool:
    """LTP is above the intraday VWAP.

    VWAP (Volume-Weighted Average Price) is the intraday fair-value benchmark.
    A price above VWAP signals that buyers are in control and the stock is
    trading at a premium to the day's average — a straightforward bullish
    intraday signal favoured by institutional desks.
    Returns ``False`` if either LTP or VWAP is missing.
    """
    ltp = _tick(data, "ltp")
    vwap = _ind(data, "vwap")
    if ltp is None or vwap is None or vwap <= 0:
        return False
    return ltp > vwap


def rule_tight_bollinger(data: "SymbolData") -> bool:
    """Bollinger Band width < 4% of mid-band — consolidation squeeze.

    BB width = (upper − lower) / mid.  A width below 4% (0.04) indicates that
    price volatility has compressed into a tight range.  Such squeezes
    historically resolve into sharp directional breakouts, making them
    high-reward setups when combined with trend-confirmation signals.
    Returns ``False`` if any of the three BB values is missing or mid is zero.
    """
    bb_upper = _ind(data, "bb_upper")
    bb_lower = _ind(data, "bb_lower")
    bb_mid = _ind(data, "bb_mid")
    if bb_upper is None or bb_lower is None or bb_mid is None or bb_mid == 0:
        return False
    width = (bb_upper - bb_lower) / bb_mid
    return width < 0.04


def rule_atr_breakout(data: "SymbolData") -> bool:
    """Range expansion: (day_high − prev_close) / ATR14 > 0.5.

    When today's upward move from yesterday's close already exceeds half an
    ATR unit, it signals genuine bullish momentum relative to the instrument's
    own recent volatility — distinguishing a real breakout from random noise.
    ``day_high`` is read from ``last_tick["high"]``; ``prev_close`` from
    ``last_tick["prev_close"]``.  Returns ``False`` if any value is absent or
    ATR14 is zero.
    """
    day_high = _tick(data, "high")
    prev_close = _tick(data, "prev_close")
    atr14 = _ind(data, "atr14")
    if day_high is None or prev_close is None or atr14 is None or atr14 == 0:
        return False
    expansion = (day_high - prev_close) / atr14
    return expansion > 0.5


def rule_adx_trending(data: "SymbolData") -> bool:
    """ADX(14) > 25 — the market is in a trending (not choppy) state.

    The Average Directional Index quantifies trend strength irrespective of
    direction.  A reading above 25 confirms a meaningful directional trend is
    established, which improves the reliability of every other trend-following
    rule in the set.  Returns ``False`` if ADX14 is absent or ≤ 25.
    """
    adx14 = _ind(data, "adx14")
    if adx14 is None:
        return False
    return adx14 > 25.0


# ---------------------------------------------------------------------------
# Rule registry — comment/uncomment to enable/disable individual rules
# ---------------------------------------------------------------------------

ACTIVE_RULES = [
    rule_ema_crossover_bullish,
    rule_volume_surge,
    rule_price_above_vwap,
    rule_rsi_momentum,
    # rule_near_52w_high,     # uncomment to enable
    # rule_tight_bollinger,   # uncomment to enable
    # rule_atr_breakout,      # uncomment to enable
    # rule_adx_trending,      # uncomment to enable
]
