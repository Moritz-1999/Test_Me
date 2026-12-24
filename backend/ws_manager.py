"""
backend/ws_manager.py
=====================
Production-quality WebSocket manager for broadcasting real-time tick data
to browser clients.

Responsibilities
----------------
* Accept / disconnect browser WebSocket connections.
* Maintain an in-memory delta buffer that is flushed every 50 ms.
* Deduplicate tick updates per symbol before broadcasting.
* Run the hot-path ``tick_router`` coroutine that processes every raw tick:
    - updates the symbol's candle history (1-min, 5-min, 15-min)
    - updates technical indicators
    - runs the screener rule engine
    - pushes a delta to the broadcast buffer whenever the screener match
      state changes, or at most every 1 second for actively matched symbols.

Usage
-----
    from ws_manager import manager, tick_router
    asyncio.create_task(manager.broadcast_loop())
    asyncio.create_task(tick_router(tick_queue))
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING

from fastapi import WebSocket

# ---------------------------------------------------------------------------
# Optional imports — all wrapped so the module loads even if neighbouring
# modules are not yet available (e.g. during unit tests).
# ---------------------------------------------------------------------------

try:
    from data.store import get_snapshot, symbol_data  # type: ignore[import]
except ImportError:  # pragma: no cover
    logging.getLogger(__name__).warning(
        "data.store not available; snapshot/symbol_data will be empty stubs."
    )

    def get_snapshot() -> dict:  # type: ignore[misc]
        return {}

    symbol_data: dict = {}  # type: ignore[assignment]

try:
    from screener.indicators import update_all_indicators  # type: ignore[import]
except ImportError:  # pragma: no cover
    logging.getLogger(__name__).warning(
        "screener.indicators not available; indicator updates will be no-ops."
    )

    def update_all_indicators(indicators: object, tick: dict) -> None:  # type: ignore[misc]
        pass

try:
    from screener.engine import evaluate_rules  # type: ignore[import]
except ImportError:  # pragma: no cover
    logging.getLogger(__name__).warning(
        "screener.engine not available; screener evaluation will always return False."
    )

    def evaluate_rules(data: object) -> bool:  # type: ignore[misc]
        return False

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

#: Flush interval for the broadcast loop (seconds — matches BROADCAST_INTERVAL_MS)
_FLUSH_INTERVAL: float = 0.05  # 50 ms

#: Candle resolutions maintained in memory (minutes)
_CANDLE_RESOLUTIONS: list[int] = [1, 5, 15]

#: How often (seconds) a matched symbol must receive a delta even without a
#: state change, so the frontend sees live price updates.
_MATCHED_FORCE_PUSH_INTERVAL: float = 1.0


# ---------------------------------------------------------------------------
# WSManager
# ---------------------------------------------------------------------------


class WSManager:
    """Manages browser WebSocket connections and tick-data broadcasting."""

    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()
        self.delta_buffer: list[dict] = []
        self._lock: asyncio.Lock = asyncio.Lock()
        self.stats: dict[str, int] = {
            "total_ticks": 0,
            "broadcasts": 0,
            "connected_clients": 0,
        }

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self, websocket: WebSocket) -> None:
        """Accept *websocket* and immediately deliver a full snapshot."""
        await websocket.accept()
        self.clients.add(websocket)
        self.stats["connected_clients"] = len(self.clients)
        logger.info(
            "WebSocket connected. Total clients: %d", self.stats["connected_clients"]
        )

        try:
            snapshot = get_snapshot()
            await websocket.send_json({"type": "snapshot", "data": snapshot})
        except Exception:  # noqa: BLE001
            logger.exception("Failed to send initial snapshot to new client.")

    async def disconnect(self, websocket: WebSocket) -> None:
        """Remove *websocket* from the active client set gracefully."""
        self.clients.discard(websocket)
        self.stats["connected_clients"] = len(self.clients)
        logger.info(
            "WebSocket disconnected. Total clients: %d",
            self.stats["connected_clients"],
        )

    # ------------------------------------------------------------------
    # Delta buffering
    # ------------------------------------------------------------------

    async def push_delta(self, delta: dict) -> None:
        """Append *delta* to the pending broadcast buffer (thread-safe)."""
        async with self._lock:
            self.delta_buffer.append(delta)
            self.stats["total_ticks"] += 1

    # ------------------------------------------------------------------
    # Broadcast loop (runs forever as an asyncio task)
    # ------------------------------------------------------------------

    async def broadcast_loop(self) -> None:
        """Flush the delta buffer to all connected clients every 50 ms."""
        logger.info("Broadcast loop started.")
        while True:
            await asyncio.sleep(_FLUSH_INTERVAL)

            # Nothing to do if no clients or no pending deltas.
            if not self.clients or not self.delta_buffer:
                self.stats["broadcasts"] += 1
                continue

            # Snapshot and clear the buffer under the lock.
            async with self._lock:
                pending = self.delta_buffer.copy()
                self.delta_buffer.clear()

            # Deduplicate: last write per symbol wins.
            deduped: dict[str, dict] = {}
            for entry in pending:
                sym = entry.get("symbol", "")
                deduped[sym] = entry
            deltas = list(deduped.values())

            message = {"type": "tick_update", "data": deltas}

            # Send to all clients; collect and prune dead ones.
            dead: list[WebSocket] = []
            for ws in list(self.clients):
                try:
                    await ws.send_json(message)
                except Exception:  # noqa: BLE001
                    logger.warning("Dead WebSocket detected; scheduling removal.")
                    dead.append(ws)

            for ws in dead:
                self.clients.discard(ws)

            if dead:
                self.stats["connected_clients"] = len(self.clients)
                logger.info(
                    "Pruned %d dead client(s). Remaining: %d",
                    len(dead),
                    self.stats["connected_clients"],
                )

            self.stats["broadcasts"] += 1

    # ------------------------------------------------------------------
    # Arbitrary broadcast (system messages)
    # ------------------------------------------------------------------

    async def broadcast_all(self, message: dict) -> None:
        """Send *message* to every connected client (fire-and-forget per client)."""
        if not self.clients:
            return

        dead: list[WebSocket] = []
        for ws in list(self.clients):
            try:
                await ws.send_json(message)
            except Exception:  # noqa: BLE001
                logger.warning(
                    "broadcast_all: failed to send to a client; marking dead."
                )
                dead.append(ws)

        for ws in dead:
            self.clients.discard(ws)

        if dead:
            self.stats["connected_clients"] = len(self.clients)

    # ------------------------------------------------------------------
    # Stats
    # ------------------------------------------------------------------

    def get_stats(self) -> dict:
        """Return a copy of the current stats with a live client count."""
        return {
            **self.stats,
            "connected_clients": len(self.clients),
        }


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

manager: WSManager = WSManager()


# ---------------------------------------------------------------------------
# Candle builder
# ---------------------------------------------------------------------------


def update_candles(data: object, tick: dict) -> None:
    """Update intraday and partial candles for all configured resolutions.

    For each resolution in ``_CANDLE_RESOLUTIONS``:

    * Determine the candle period the tick belongs to (floor(minute / res)).
    * If the tick opens a new period:
        - Finalise the current partial candle and append it to
          ``data.intraday_candles[res]``.
        - Start a fresh partial candle.
    * Always update the partial candle's OHLCV values.

    Parameters
    ----------
    data:
        Symbol data object.  Must expose ``intraday_candles`` (dict keyed by
        resolution) and ``partial_candles`` (dict keyed by resolution) as
        mutable attributes.
    tick:
        Raw tick dict with at least the keys ``ltp`` (last traded price),
        ``volume`` (cumulative or incremental), and optionally ``timestamp``
        (ISO-8601 string or epoch seconds/milliseconds).
    """
    # ------------------------------------------------------------------ #
    # Extract timestamp → datetime in IST                                 #
    # ------------------------------------------------------------------ #
    import datetime
    from datetime import timezone, timedelta

    _IST = timezone(timedelta(hours=5, minutes=30))

    ts_raw = tick.get("timestamp") or tick.get("ts") or tick.get("exchange_timestamp")
    now_ist: datetime.datetime

    if ts_raw is None:
        now_ist = datetime.datetime.now(_IST)
    elif isinstance(ts_raw, (int, float)):
        # Milliseconds if > 1e10, else seconds
        if ts_raw > 1e10:
            now_ist = datetime.datetime.fromtimestamp(ts_raw / 1000, tz=_IST)
        else:
            now_ist = datetime.datetime.fromtimestamp(ts_raw, tz=_IST)
    else:
        try:
            now_ist = datetime.datetime.fromisoformat(str(ts_raw)).astimezone(_IST)
        except (ValueError, TypeError):
            now_ist = datetime.datetime.now(_IST)

    price: float = float(tick.get("ltp") or tick.get("last_price") or 0.0)
    volume: float = float(tick.get("volume") or tick.get("vol") or 0.0)

    # ------------------------------------------------------------------ #
    # Ensure containers exist on data                                      #
    # ------------------------------------------------------------------ #
    if not hasattr(data, "intraday_candles") or data.intraday_candles is None:
        data.intraday_candles = {res: [] for res in _CANDLE_RESOLUTIONS}  # type: ignore[union-attr]
    if not hasattr(data, "partial_candles") or data.partial_candles is None:
        data.partial_candles = {res: None for res in _CANDLE_RESOLUTIONS}  # type: ignore[union-attr]

    minute_of_day: int = now_ist.hour * 60 + now_ist.minute

    for res in _CANDLE_RESOLUTIONS:
        period: int = minute_of_day // res  # integer period index

        partial: dict | None = data.partial_candles.get(res)

        if partial is None:
            # First tick ever for this resolution — start fresh partial.
            data.partial_candles[res] = {
                "period": period,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": volume,
                "ts": now_ist.replace(
                    minute=(period * res) % 60,
                    second=0,
                    microsecond=0,
                ).timestamp(),
            }
            continue

        if period != partial["period"]:
            # New candle period — finalise the previous partial.
            finalised: dict = {
                "period": partial["period"],
                "open": partial["open"],
                "high": partial["high"],
                "low": partial["low"],
                "close": partial["close"],
                "volume": partial["volume"],
                "ts": partial["ts"],
            }
            data.intraday_candles.setdefault(res, []).append(finalised)

            # Start a new partial candle for the current period.
            candle_minute = (period * res) % 60
            candle_hour = (period * res) // 60
            data.partial_candles[res] = {
                "period": period,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": volume,
                "ts": now_ist.replace(
                    hour=candle_hour,
                    minute=candle_minute,
                    second=0,
                    microsecond=0,
                ).timestamp(),
            }
        else:
            # Same period — update OHLCV.
            partial["high"] = max(partial["high"], price)
            partial["low"] = min(partial["low"], price)
            partial["close"] = price
            partial["volume"] = volume  # treat as cumulative (last value wins)


# ---------------------------------------------------------------------------
# Tick router — hot-path processing loop
# ---------------------------------------------------------------------------


async def tick_router(tick_queue: asyncio.Queue) -> None:
    """Consume ticks from *tick_queue* and orchestrate all per-symbol updates.

    For each tick received:

    1. Resolve the symbol and look up its data object in ``symbol_data``.
       Unknown symbols are skipped.
    2. Update ``data.last_tick`` with the incoming tick fields and record
       the wall-clock time in ``data.last_tick_time``.
    3. Build / update intraday candles via :func:`update_candles`.
    4. Refresh technical indicators via ``update_all_indicators``.
    5. Evaluate screener rules via ``evaluate_rules``.
    6. Push a delta to the broadcast buffer when the screener match state
       changes, OR unconditionally at most every
       ``_MATCHED_FORCE_PUSH_INTERVAL`` seconds for matched symbols so the
       frontend receives live price updates.
    7. Track the previous match state for the next tick.
    """
    logger.info("Tick router started.")

    # last_push_time[sym] → float epoch time of last delta push
    last_push_time: dict[str, float] = {}

    while True:
        tick: dict = await tick_queue.get()

        try:
            sym: str = (
                tick.get("instrument_key")
                or tick.get("symbol")
                or tick.get("sym")
                or ""
            )
            if not sym:
                logger.debug("Tick missing symbol key; skipping: %r", tick)
                tick_queue.task_done()
                continue

            # ---------------------------------------------------------- #
            # 1. Look up symbol data                                       #
            # ---------------------------------------------------------- #
            data = symbol_data.get(sym)
            if data is None:
                logger.debug("Symbol %r not in store; skipping tick.", sym)
                tick_queue.task_done()
                continue

            # ---------------------------------------------------------- #
            # 2. Update last tick fields                                   #
            # ---------------------------------------------------------- #
            if not hasattr(data, "last_tick") or data.last_tick is None:
                data.last_tick = {}
            data.last_tick.update(tick)
            data.last_tick_time = time.time()

            # ---------------------------------------------------------- #
            # 3. Update candles                                            #
            # ---------------------------------------------------------- #
            update_candles(data, tick)

            # ---------------------------------------------------------- #
            # 4. Update indicators                                         #
            # ---------------------------------------------------------- #
            try:
                indicators = getattr(data, "indicators", None)
                update_all_indicators(indicators, tick)
            except Exception:  # noqa: BLE001
                logger.exception("Indicator update failed for %s.", sym)

            # ---------------------------------------------------------- #
            # 5. Evaluate screener rules                                   #
            # ---------------------------------------------------------- #
            screener_match: bool = False
            try:
                screener_match = bool(evaluate_rules(data))
            except Exception:  # noqa: BLE001
                logger.exception("Rule evaluation failed for %s.", sym)

            # ---------------------------------------------------------- #
            # 6. Push delta on state change or timed interval              #
            # ---------------------------------------------------------- #
            prev_match: bool = getattr(data, "prev_screener_match", False)
            now: float = time.time()
            state_changed: bool = screener_match != prev_match
            time_since_push: float = now - last_push_time.get(sym, 0.0)
            force_push: bool = (
                screener_match and time_since_push >= _MATCHED_FORCE_PUSH_INTERVAL
            )

            if state_changed or force_push:
                delta: dict = {
                    **data.public_indicators(),
                    "symbol": sym,
                    "ltp": tick.get("ltp") or tick.get("last_price"),
                    "volume": tick.get("volume") or tick.get("vol"),
                    "screener_match": screener_match,
                    "ts": data.last_tick_time,
                }
                await manager.push_delta(delta)
                last_push_time[sym] = now

            # ---------------------------------------------------------- #
            # 7. Persist match state for next tick                         #
            # ---------------------------------------------------------- #
            data.screener_match = screener_match
            data.prev_screener_match = screener_match

        except Exception:  # noqa: BLE001
            logger.exception("Unhandled error in tick_router for tick: %r", tick)
        finally:
            tick_queue.task_done()
