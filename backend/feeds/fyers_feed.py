"""
backend/feeds/fyers_feed.py
===========================
Full production-quality async Fyers TBT (Tick-by-Tick) WebSocket feed client.

Architecture overview
---------------------
* ``run_fyers_feed``      – primary coroutine; connects, subscribes, decodes
                            ticks and puts normalised dicts into *tick_queue*.
* ``run_fyers_failover``  – periodic helper (call every ~5 s); detects stale
                            Upstox symbols and migrates them to / from Fyers.
* ``decode_fyers_message``– binary / JSON decoder → list of normalised tick dicts.
* ``fyers_to_upstox_symbol``– converts a Fyers symbol string back to the
                              Upstox instrument-key format used everywhere else.

Symbol format conventions
-------------------------
  Fyers equity  : ``NSE:RELIANCE-EQ``
  Fyers index   : ``NSE:NIFTYBANK-INDEX``
  Fyers futures : ``NSE:BANKNIFTY25JANFUT``

  Upstox equity : ``NSE_EQ|RELIANCE``
  Upstox index  : ``NSE_INDEX|Nifty Bank``
  Upstox F&O    : ``NSE_FO|BANKNIFTY25JAN25F``  (kept as-is if no mapping)

Dependencies
------------
  websockets>=12, asyncio (stdlib), json (stdlib), logging (stdlib)
  Optional: FyersTBT_pb2  (protobuf generated from Fyers TBT .proto file)
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Any

import websockets
from websockets.exceptions import (
    ConnectionClosed,
    InvalidHandshake,
    WebSocketException,
)

# ---------------------------------------------------------------------------
# Optional protobuf support
# ---------------------------------------------------------------------------
try:
    import FyersTBT_pb2 as _fyers_pb2  # type: ignore[import]

    _PROTO_AVAILABLE = True
except ImportError:
    _fyers_pb2 = None  # type: ignore[assignment]
    _PROTO_AVAILABLE = False

# ---------------------------------------------------------------------------
# Module-level logger
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
FYERS_WS_URL: str = "wss://rtsocket-api.fyers.in/versova"

# Maximum symbols per channel (Fyers TBT limit)
CHANNEL_SYMBOL_LIMIT: int = 200

# Channel IDs are 1-based; Fyers supports up to 20
MAX_CHANNELS: int = 20

# Exponential back-off parameters (seconds)
_BACKOFF_BASE: float = 1.0
_BACKOFF_MAX: float = 60.0

# Reverse index map: Fyers index symbol → Upstox instrument key
# (kept in sync with config._INDEX_KEY_TO_FYERS)
_FYERS_INDEX_TO_UPSTOX: dict[str, str] = {
    "NSE:NIFTY50-INDEX": "NSE_INDEX|Nifty 50",
    "NSE:NIFTYBANK-INDEX": "NSE_INDEX|Nifty Bank",
    "NSE:NIFTYMIDSELECT-INDEX": "NSE_INDEX|NIFTY MID SELECT",
    "NSE:NIFTYFINSERVICE-INDEX": "NSE_INDEX|Nifty Fin Service",
    "BSE:SENSEX-INDEX": "BSE_INDEX|SENSEX",
}


# ---------------------------------------------------------------------------
# Symbol conversion helpers
# ---------------------------------------------------------------------------


def fyers_to_upstox_symbol(fyers_sym: str) -> str:
    """Convert a Fyers symbol string to the Upstox instrument-key format.

    Conversion rules
    ----------------
    ``NSE:RELIANCE-EQ``       → ``NSE_EQ|RELIANCE``
    ``BSE:TCS-EQ``            → ``BSE_EQ|TCS``
    ``NSE:NIFTYBANK-INDEX``   → ``NSE_INDEX|Nifty Bank``  (via lookup table)
    ``NSE:BANKNIFTY25JANFUT`` → ``NSE_FO|BANKNIFTY25JANFUT``  (F&O passthrough)

    Parameters
    ----------
    fyers_sym:
        A symbol string in Fyers format, e.g. ``"NSE:RELIANCE-EQ"``.

    Returns
    -------
    str
        The corresponding Upstox instrument key, e.g. ``"NSE_EQ|RELIANCE"``.

    Raises
    ------
    ValueError
        If the symbol cannot be parsed or the exchange prefix is unrecognised.
    """
    if ":" not in fyers_sym:
        raise ValueError(
            f"Invalid Fyers symbol (missing ':' separator): {fyers_sym!r}"
        )

    exchange, instrument = fyers_sym.split(":", maxsplit=1)

    # -- Known index symbols ------------------------------------------------
    if fyers_sym in _FYERS_INDEX_TO_UPSTOX:
        return _FYERS_INDEX_TO_UPSTOX[fyers_sym]

    # -- Generic index (ends with -INDEX but not in the explicit map) -------
    if instrument.endswith("-INDEX"):
        # Best-effort: return as-is with NSE_INDEX segment
        ticker = instrument[: -len("-INDEX")]
        return f"{exchange}_INDEX|{ticker}"

    # -- Equity (ends with -EQ) ---------------------------------------------
    if instrument.endswith("-EQ"):
        ticker = instrument[: -len("-EQ")]
        return f"{exchange}_EQ|{ticker}"

    # -- BSE equity (ends with -A or numeric suffix in some Fyers variants) -
    # Fyers sometimes uses BSE:RELIANCE (no suffix); treat as equity.
    # For NSE futures / options the instrument string contains expiry info.
    # We cannot reliably distinguish NSE_EQ from NSE_FO without the suffix,
    # so we fall back to NSE_FO which is the safer assumption for algo use.
    if exchange in ("NSE", "BSE"):
        return f"{exchange}_FO|{instrument}"

    raise ValueError(
        f"Cannot convert Fyers symbol to Upstox format: {fyers_sym!r}"
    )


def _upstox_to_fyers_symbol(upstox_key: str) -> str:
    """Inverse of :func:`fyers_to_upstox_symbol`.

    Used internally when converting the *symbols* list supplied to
    :func:`run_fyers_feed` / :func:`run_fyers_failover` (which uses Upstox
    keys throughout the rest of the application).

    Parameters
    ----------
    upstox_key:
        Upstox instrument key, e.g. ``"NSE_EQ|RELIANCE"``.

    Returns
    -------
    str
        Fyers symbol string, e.g. ``"NSE:RELIANCE-EQ"``.
    """
    # Lazy import to avoid circular dependency with config.py at module load
    from backend.config import get_fyers_symbols  # noqa: PLC0415

    return get_fyers_symbols([upstox_key])[0]


# ---------------------------------------------------------------------------
# Protobuf / JSON decoder
# ---------------------------------------------------------------------------

# Field names expected in the normalised tick dict
_TICK_FIELDS: tuple[str, ...] = (
    "symbol",
    "ltp",
    "ltq",
    "oi",
    "bid",
    "ask",
    "bid_qty",
    "ask_qty",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "prev_close",
    "timestamp",
)


def _empty_tick(symbol: str) -> dict[str, Any]:
    """Return a zero-filled tick dict for *symbol*."""
    return {
        "symbol": symbol,
        "ltp": 0.0,
        "ltq": 0,
        "oi": 0,
        "bid": 0.0,
        "ask": 0.0,
        "bid_qty": 0,
        "ask_qty": 0,
        "open": 0.0,
        "high": 0.0,
        "low": 0.0,
        "close": 0.0,
        "volume": 0,
        "prev_close": 0.0,
        "timestamp": 0,
        "source": "fyers",
    }


def _proto_tick_to_dict(msg: Any) -> dict[str, Any]:
    """Convert a deserialized FyersTBT protobuf message to a normalised dict.

    The field names here are best-effort based on Fyers TBT documentation.
    Adjust the attribute names if the actual .proto definition differs.
    """
    fyers_sym: str = getattr(msg, "symbol", "") or getattr(msg, "tk", "")
    try:
        upstox_sym = fyers_to_upstox_symbol(fyers_sym) if fyers_sym else ""
    except ValueError:
        upstox_sym = fyers_sym  # keep raw if conversion fails

    tick = _empty_tick(upstox_sym)
    tick["ltp"] = float(getattr(msg, "ltp", 0) or 0)
    tick["ltq"] = int(getattr(msg, "ltq", 0) or getattr(msg, "last_traded_qty", 0) or 0)
    tick["oi"] = int(getattr(msg, "oi", 0) or getattr(msg, "open_interest", 0) or 0)
    tick["bid"] = float(getattr(msg, "bid", 0) or getattr(msg, "best_bid_price", 0) or 0)
    tick["ask"] = float(getattr(msg, "ask", 0) or getattr(msg, "best_ask_price", 0) or 0)
    tick["bid_qty"] = int(getattr(msg, "bid_qty", 0) or getattr(msg, "best_bid_qty", 0) or 0)
    tick["ask_qty"] = int(getattr(msg, "ask_qty", 0) or getattr(msg, "best_ask_qty", 0) or 0)
    tick["open"] = float(getattr(msg, "open", 0) or getattr(msg, "open_price", 0) or 0)
    tick["high"] = float(getattr(msg, "high", 0) or getattr(msg, "high_price", 0) or 0)
    tick["low"] = float(getattr(msg, "low", 0) or getattr(msg, "low_price", 0) or 0)
    tick["close"] = float(getattr(msg, "close", 0) or getattr(msg, "close_price", 0) or 0)
    tick["volume"] = int(getattr(msg, "volume", 0) or getattr(msg, "vol_traded_today", 0) or 0)
    tick["prev_close"] = float(getattr(msg, "prev_close", 0) or getattr(msg, "prev_close_price", 0) or 0)
    tick["timestamp"] = int(getattr(msg, "timestamp", 0) or getattr(msg, "exchange_timestamp", 0) or 0)
    return tick


def _json_tick_to_dict(data: dict[str, Any]) -> dict[str, Any] | None:
    """Convert a JSON tick payload (some Fyers control/data messages use JSON).

    Returns *None* for non-data message types (e.g. acknowledgements).
    """
    # Fyers JSON data messages typically have a "type" field; data ticks
    # arrive with type == 0 or inside "data" key.
    msg_type = data.get("type")

    # Acknowledgement / subscription confirmation – not a tick
    if msg_type in (1, 2, 3, 10, 11, 12):
        logger.debug("Fyers control message: type=%s", msg_type)
        return None

    # Extract the actual tick payload
    payload: dict[str, Any] = data.get("data", data)

    # Resolve symbol
    fyers_sym: str = (
        payload.get("symbol")
        or payload.get("tk")
        or payload.get("n")
        or data.get("symbol", "")
    )
    if not fyers_sym:
        logger.debug("Fyers JSON message with no symbol: %s", data)
        return None

    try:
        upstox_sym = fyers_to_upstox_symbol(fyers_sym)
    except ValueError:
        logger.warning("Cannot convert Fyers symbol %r to Upstox format", fyers_sym)
        upstox_sym = fyers_sym  # keep raw

    tick = _empty_tick(upstox_sym)
    # Map common field name variants
    tick["ltp"] = float(payload.get("lp") or payload.get("ltp") or 0)
    tick["ltq"] = int(payload.get("ltq") or payload.get("last_traded_qty") or 0)
    tick["oi"] = int(payload.get("oi") or payload.get("open_interest") or 0)
    tick["bid"] = float(payload.get("bp1") or payload.get("bid") or 0)
    tick["ask"] = float(payload.get("sp1") or payload.get("ask") or 0)
    tick["bid_qty"] = int(payload.get("bq1") or payload.get("bid_qty") or 0)
    tick["ask_qty"] = int(payload.get("sq1") or payload.get("ask_qty") or 0)
    tick["open"] = float(payload.get("o") or payload.get("open") or 0)
    tick["high"] = float(payload.get("h") or payload.get("high") or 0)
    tick["low"] = float(payload.get("l") or payload.get("low") or 0)
    tick["close"] = float(payload.get("c") or payload.get("close") or 0)
    tick["volume"] = int(payload.get("v") or payload.get("volume") or 0)
    tick["prev_close"] = float(payload.get("pc") or payload.get("prev_close") or 0)
    tick["timestamp"] = int(payload.get("ts") or payload.get("timestamp") or 0)
    return tick


def decode_fyers_message(raw: bytes) -> list[dict[str, Any]]:
    """Decode a raw WebSocket frame from the Fyers TBT feed.

    Strategy
    --------
    1. Try UTF-8 decode → parse as JSON (Fyers sends control messages as JSON).
    2. If not valid JSON *and* protobuf is available, try protobuf decode.
    3. Log a warning and return ``[]`` if both fail.

    Parameters
    ----------
    raw:
        Raw bytes received from the WebSocket.

    Returns
    -------
    list[dict]
        Zero or more normalised tick dicts.  Each dict contains all fields
        listed in ``_TICK_FIELDS`` plus ``source: "fyers"``.
    """
    # -- Attempt JSON decode first -------------------------------------------
    try:
        text = raw.decode("utf-8")
        payload = json.loads(text)

        # Payload may be a list of ticks or a single object
        if isinstance(payload, list):
            ticks: list[dict[str, Any]] = []
            for item in payload:
                if isinstance(item, dict):
                    tick = _json_tick_to_dict(item)
                    if tick:
                        ticks.append(tick)
            return ticks

        if isinstance(payload, dict):
            tick = _json_tick_to_dict(payload)
            return [tick] if tick else []

    except (UnicodeDecodeError, json.JSONDecodeError):
        pass  # Binary frame – fall through to protobuf

    # -- Attempt protobuf decode ---------------------------------------------
    if _PROTO_AVAILABLE and _fyers_pb2 is not None:
        try:
            # Fyers TBT protobuf wraps multiple ticks in a container message.
            # Try the container first, then a single-tick message.
            container = _fyers_pb2.FyersTBTContainer()  # type: ignore[attr-defined]
            container.ParseFromString(raw)
            ticks = []
            for msg in getattr(container, "ticks", []):
                ticks.append(_proto_tick_to_dict(msg))
            if ticks:
                return ticks

            # Fallback: single tick message
            single = _fyers_pb2.FyersTBTTick()  # type: ignore[attr-defined]
            single.ParseFromString(raw)
            return [_proto_tick_to_dict(single)]
        except Exception as exc:  # noqa: BLE001
            logger.warning("Fyers protobuf decode failed: %s", exc)
            return []
    else:
        if not _PROTO_AVAILABLE:
            logger.warning(
                "FyersTBT_pb2 not available; cannot decode binary Fyers frame "
                "(%d bytes). Install the generated protobuf module.",
                len(raw),
            )
        return []


# ---------------------------------------------------------------------------
# Channel management
# ---------------------------------------------------------------------------


def _build_channel_subscriptions(symbols: list[str]) -> list[dict[str, Any]]:
    """Split *symbols* (Fyers format) into channel subscription messages.

    Fyers supports channels 1-20, each holding up to 200 symbols.

    Parameters
    ----------
    symbols:
        List of Fyers-format symbol strings.

    Returns
    -------
    list[dict]
        List of subscription message dicts ready to be JSON-serialised and
        sent over the WebSocket, one per channel.
    """
    messages: list[dict[str, Any]] = []
    for channel_idx, chunk_start in enumerate(
        range(0, len(symbols), CHANNEL_SYMBOL_LIMIT), start=1
    ):
        if channel_idx > MAX_CHANNELS:
            logger.error(
                "Symbol count %d exceeds Fyers channel capacity (%d channels × %d symbols). "
                "Symbols beyond position %d will be ignored.",
                len(symbols),
                MAX_CHANNELS,
                CHANNEL_SYMBOL_LIMIT,
                MAX_CHANNELS * CHANNEL_SYMBOL_LIMIT,
            )
            break

        chunk = symbols[chunk_start : chunk_start + CHANNEL_SYMBOL_LIMIT]
        messages.append(
            {
                "type": 1,
                "data": {
                    "channel": channel_idx,
                    "subs": 1,
                    "symbols": chunk,
                },
            }
        )
    return messages


def _build_unsubscribe_messages(
    symbols: list[str], channel_map: dict[str, int]
) -> list[dict[str, Any]]:
    """Build unsubscription messages for *symbols*, grouped by channel.

    Parameters
    ----------
    symbols:
        Fyers-format symbols to unsubscribe.
    channel_map:
        Mapping of fyers_symbol → channel_id, maintained by the caller.

    Returns
    -------
    list[dict]
        Unsubscription message dicts (``"subs": 0``).
    """
    # Group symbols by channel
    by_channel: dict[int, list[str]] = {}
    for sym in symbols:
        ch = channel_map.get(sym)
        if ch is not None:
            by_channel.setdefault(ch, []).append(sym)

    messages: list[dict[str, Any]] = []
    for channel_id, syms in by_channel.items():
        messages.append(
            {
                "type": 1,
                "data": {
                    "channel": channel_id,
                    "subs": 0,
                    "symbols": syms,
                },
            }
        )
    return messages


# ---------------------------------------------------------------------------
# Internal WebSocket session
# ---------------------------------------------------------------------------


async def _fyers_ws_session(
    tick_queue: asyncio.Queue[dict[str, Any]],
    fyers_symbols: list[str],
    app_id: str,
    access_token: str,
) -> None:
    """Open one WebSocket connection to Fyers, subscribe and stream ticks.

    This coroutine connects, sends subscription messages for all *fyers_symbols*
    (split across channels), then loops reading frames until the connection
    closes or an error occurs.  It does **not** implement reconnect logic –
    that responsibility lies with :func:`run_fyers_feed`.

    Parameters
    ----------
    tick_queue:
        Asyncio queue shared with the rest of the application; normalised tick
        dicts are put here.
    fyers_symbols:
        Symbols in Fyers format (``"NSE:RELIANCE-EQ"`` etc.).
    app_id:
        Fyers application ID (``FYERS_APP_ID`` from config).
    access_token:
        Fyers access token (``FYERS_ACCESS_TOKEN`` from config).
    """
    headers = {
        "appid": app_id,
        "token": access_token,
    }

    logger.info(
        "Fyers WS: connecting to %s with %d symbol(s)…",
        FYERS_WS_URL,
        len(fyers_symbols),
    )

    async with websockets.connect(  # type: ignore[attr-defined]
        FYERS_WS_URL,
        additional_headers=headers,
        ping_interval=20,
        ping_timeout=10,
        close_timeout=5,
    ) as ws:
        logger.info("Fyers WS: connection established.")

        # Send channel subscription messages
        sub_messages = _build_channel_subscriptions(fyers_symbols)
        for msg in sub_messages:
            await ws.send(json.dumps(msg))
            logger.debug("Fyers WS: sent subscription: %s", msg)

        logger.info(
            "Fyers WS: subscribed to %d symbol(s) across %d channel(s).",
            len(fyers_symbols),
            len(sub_messages),
        )

        # -- Main receive loop -----------------------------------------------
        async for raw_message in ws:
            try:
                if isinstance(raw_message, str):
                    raw_bytes = raw_message.encode("utf-8")
                else:
                    raw_bytes = raw_message

                ticks = decode_fyers_message(raw_bytes)
                for tick in ticks:
                    await tick_queue.put(tick)

            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Fyers WS: unexpected error processing frame: %s", exc
                )


# ---------------------------------------------------------------------------
# Public API – primary feed coroutine
# ---------------------------------------------------------------------------


async def run_fyers_feed(
    tick_queue: asyncio.Queue[dict[str, Any]],
    symbols: list[str],
    app_id: str,
    access_token: str,
) -> None:
    """Run the Fyers TBT WebSocket feed with infinite reconnect + backoff.

    This is the primary entry point for the Fyers feed.  It:

    * Converts *symbols* from Upstox instrument-key format to Fyers format.
    * Connects to the Fyers TBT endpoint.
    * Subscribes using channel-grouped messages.
    * Decodes incoming frames and puts normalised tick dicts on *tick_queue*.
    * Reconnects on any error with exponential back-off (1 s → 2 s → … → 60 s).
    * Each tick dict includes ``"source": "fyers"`` and uses Upstox symbol keys
      so that the tick_router can process Upstox and Fyers ticks uniformly.

    Parameters
    ----------
    tick_queue:
        Shared asyncio queue.  Consumers (e.g. ``tick_router``) read from here.
    symbols:
        List of **Upstox** instrument keys to subscribe (e.g. ``"NSE_EQ|RELIANCE"``).
        Conversion to Fyers format is handled internally.
    app_id:
        Fyers application / client ID.
    access_token:
        Fyers access token (obtained via OAuth flow).
    """
    if not symbols:
        logger.warning("run_fyers_feed: no symbols supplied – feed will not start.")
        return

    # Convert once; keep a parallel list so we can log both representations
    fyers_symbols: list[str] = []
    for sym in symbols:
        try:
            fyers_symbols.append(_upstox_to_fyers_symbol(sym))
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "run_fyers_feed: cannot convert symbol %r to Fyers format (%s); skipping.",
                sym,
                exc,
            )

    if not fyers_symbols:
        logger.error("run_fyers_feed: no convertible symbols – aborting.")
        return

    backoff: float = _BACKOFF_BASE
    attempt: int = 0

    while True:
        attempt += 1
        logger.info(
            "Fyers feed: connection attempt #%d (%d symbol(s)).", attempt, len(fyers_symbols)
        )
        try:
            await _fyers_ws_session(
                tick_queue=tick_queue,
                fyers_symbols=fyers_symbols,
                app_id=app_id,
                access_token=access_token,
            )
            # Clean exit from session (server closed connection gracefully)
            logger.warning(
                "Fyers WS: session ended cleanly – reconnecting in %.1f s.", backoff
            )

        except (ConnectionClosed, InvalidHandshake) as exc:
            logger.warning(
                "Fyers WS: connection closed/rejected (attempt #%d): %s – "
                "reconnecting in %.1f s.",
                attempt,
                exc,
                backoff,
            )

        except WebSocketException as exc:
            logger.error(
                "Fyers WS: WebSocket error (attempt #%d): %s – reconnecting in %.1f s.",
                attempt,
                exc,
                backoff,
            )

        except OSError as exc:
            logger.error(
                "Fyers WS: network error (attempt #%d): %s – reconnecting in %.1f s.",
                attempt,
                exc,
                backoff,
            )

        except asyncio.CancelledError:
            logger.info("Fyers feed: cancelled – shutting down.")
            raise  # Propagate cancellation; do not reconnect

        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "Fyers WS: unexpected error (attempt #%d): %s – reconnecting in %.1f s.",
                attempt,
                exc,
                backoff,
            )

        await asyncio.sleep(backoff)
        backoff = min(backoff * 2.0, _BACKOFF_MAX)


# ---------------------------------------------------------------------------
# Public API – dynamic failover helper
# ---------------------------------------------------------------------------


class _FyersFailoverState:
    """Internal mutable state shared across :func:`run_fyers_failover` calls.

    Using a class avoids module-level mutable globals and makes the state
    explicit and testable.
    """

    __slots__ = (
        "ws",
        "subscribed_fyers",  # set[str]  – currently subscribed Fyers symbols
        "channel_map",       # dict[str, int]  – fyers_sym → channel_id
        "_next_channel",     # int – next channel ID to allocate
    )

    def __init__(self) -> None:
        self.ws: Any = None  # websockets.WebSocketClientProtocol | None
        self.subscribed_fyers: set[str] = set()
        self.channel_map: dict[str, int] = {}
        self._next_channel: int = 1

    def allocate_channel(self) -> int | None:
        """Return the next available channel ID, or *None* if exhausted."""
        if self._next_channel > MAX_CHANNELS:
            return None
        ch = self._next_channel
        self._next_channel += 1
        return ch


# Module-level shared failover state (one instance per process)
_failover_state = _FyersFailoverState()


async def run_fyers_failover(
    tick_queue: asyncio.Queue[dict[str, Any]],
    upstox_last_times: dict[str, float],
    all_symbols: list[str],
    app_id: str,
    access_token: str,
    staleness_threshold: float = 5.0,
) -> None:
    """Periodic failover manager – migrate stale symbols to/from Fyers.

    Call this coroutine in a ``asyncio.create_task`` loop every 5 seconds.
    It inspects *upstox_last_times* to identify symbols whose last Upstox tick
    is older than *staleness_threshold* seconds, subscribes them via Fyers if
    not already subscribed, and un-subscribes symbols that have recovered on
    Upstox.

    The function maintains a *single* long-lived WebSocket connection in
    ``_failover_state.ws``; it reconnects transparently if that connection has
    been lost.

    Parameters
    ----------
    tick_queue:
        Shared asyncio queue for decoded ticks.
    upstox_last_times:
        Dict mapping Upstox instrument key → Unix timestamp (float) of the
        most recent tick received from Upstox for that symbol.
        Managed externally (e.g. by ``tick_router``).
    all_symbols:
        Full list of Upstox instrument keys the screener tracks.  Only symbols
        in this list are eligible for Fyers failover.
    app_id:
        Fyers application ID.
    access_token:
        Fyers access token.
    staleness_threshold:
        Seconds without an Upstox tick before a symbol is considered stale.
        Defaults to ``TICK_STALENESS_SECONDS`` from config (5.0 s).
    """
    now = time.monotonic()

    # --- Identify stale and recovered symbols --------------------------------
    stale_upstox: list[str] = []
    recovered_upstox: list[str] = []

    for sym in all_symbols:
        last_t = upstox_last_times.get(sym, 0.0)
        age = now - last_t if last_t > 0 else float("inf")
        try:
            fyers_sym = _upstox_to_fyers_symbol(sym)
        except Exception:  # noqa: BLE001
            continue  # skip symbols we can't convert

        if age > staleness_threshold:
            if fyers_sym not in _failover_state.subscribed_fyers:
                stale_upstox.append(sym)
        else:
            if fyers_sym in _failover_state.subscribed_fyers:
                recovered_upstox.append(sym)

    if not stale_upstox and not recovered_upstox:
        return  # nothing to do

    # --- Ensure a live WebSocket connection is available --------------------
    if _failover_state.ws is None or _failover_state.ws.closed:
        logger.info(
            "Fyers failover: (re)opening WebSocket for %d newly stale symbol(s).",
            len(stale_upstox),
        )
        try:
            headers = {"appid": app_id, "token": access_token}
            ws = await websockets.connect(  # type: ignore[attr-defined]
                FYERS_WS_URL,
                additional_headers=headers,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
            )
            _failover_state.ws = ws
            # Schedule the receive loop as a background task
            asyncio.get_event_loop().create_task(
                _failover_receive_loop(tick_queue),
                name="fyers_failover_recv",
            )
            logger.info("Fyers failover: WebSocket connection established.")
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Fyers failover: failed to open WebSocket: %s. Will retry next cycle.",
                exc,
            )
            return

    ws = _failover_state.ws

    # --- Subscribe newly stale symbols --------------------------------------
    if stale_upstox:
        # Convert to Fyers format
        new_fyers: list[str] = []
        for sym in stale_upstox:
            try:
                new_fyers.append(_upstox_to_fyers_symbol(sym))
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Fyers failover: cannot convert %r: %s – skipping.", sym, exc
                )

        # Split into channels (may need multiple if many symbols arrive at once)
        for chunk_start in range(0, len(new_fyers), CHANNEL_SYMBOL_LIMIT):
            chunk = new_fyers[chunk_start : chunk_start + CHANNEL_SYMBOL_LIMIT]
            channel_id = _failover_state.allocate_channel()
            if channel_id is None:
                logger.error(
                    "Fyers failover: all %d channels exhausted; cannot subscribe %d more symbol(s).",
                    MAX_CHANNELS,
                    len(chunk),
                )
                break
            sub_msg = {
                "type": 1,
                "data": {"channel": channel_id, "subs": 1, "symbols": chunk},
            }
            try:
                await ws.send(json.dumps(sub_msg))
                for sym in chunk:
                    _failover_state.subscribed_fyers.add(sym)
                    _failover_state.channel_map[sym] = channel_id
                logger.info(
                    "Fyers failover: subscribed %d symbol(s) on channel %d: %s…",
                    len(chunk),
                    channel_id,
                    chunk[:3],
                )
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Fyers failover: failed to send subscription: %s. "
                    "Will retry next cycle.",
                    exc,
                )
                # Invalidate connection so it is re-opened next cycle
                _failover_state.ws = None
                return

    # --- Unsubscribe recovered symbols --------------------------------------
    if recovered_upstox:
        recovered_fyers: list[str] = []
        for sym in recovered_upstox:
            try:
                recovered_fyers.append(_upstox_to_fyers_symbol(sym))
            except Exception:  # noqa: BLE001
                pass

        unsub_messages = _build_unsubscribe_messages(
            recovered_fyers, _failover_state.channel_map
        )
        for msg in unsub_messages:
            try:
                await ws.send(json.dumps(msg))
                for sym in msg["data"]["symbols"]:
                    _failover_state.subscribed_fyers.discard(sym)
                    _failover_state.channel_map.pop(sym, None)
                logger.info(
                    "Fyers failover: unsubscribed %d recovered symbol(s): %s…",
                    len(msg["data"]["symbols"]),
                    msg["data"]["symbols"][:3],
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Fyers failover: failed to send unsubscription: %s.", exc
                )


async def _failover_receive_loop(
    tick_queue: asyncio.Queue[dict[str, Any]],
) -> None:
    """Background task: drain incoming frames from the failover WebSocket.

    This task is spawned by :func:`run_fyers_failover` and runs until the
    WebSocket connection is closed.
    """
    ws = _failover_state.ws
    if ws is None:
        return

    logger.debug("Fyers failover receive loop started.")
    try:
        async for raw_message in ws:
            try:
                raw_bytes = (
                    raw_message.encode("utf-8")
                    if isinstance(raw_message, str)
                    else raw_message
                )
                ticks = decode_fyers_message(raw_bytes)
                for tick in ticks:
                    await tick_queue.put(tick)
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Fyers failover receive loop: error processing frame: %s", exc
                )
    except (ConnectionClosed, WebSocketException) as exc:
        logger.warning(
            "Fyers failover WebSocket closed: %s. "
            "Connection will be re-established on next failover check.",
            exc,
        )
    except asyncio.CancelledError:
        logger.info("Fyers failover receive loop: cancelled.")
        raise
    except Exception as exc:  # noqa: BLE001
        logger.exception("Fyers failover receive loop: unexpected error: %s", exc)
    finally:
        # Mark connection as dead so run_fyers_failover will reconnect
        if _failover_state.ws is ws:
            _failover_state.ws = None
        logger.debug("Fyers failover receive loop exited.")


# ---------------------------------------------------------------------------
# Convenience wrapper for running the failover check in a periodic task
# ---------------------------------------------------------------------------


async def fyers_failover_loop(
    tick_queue: asyncio.Queue[dict[str, Any]],
    upstox_last_times: dict[str, float],
    all_symbols: list[str],
    app_id: str,
    access_token: str,
    interval_seconds: float = 5.0,
    staleness_threshold: float = 5.0,
) -> None:
    """Infinite loop that calls :func:`run_fyers_failover` every *interval_seconds*.

    Intended to be launched as an ``asyncio.create_task`` alongside the main
    Upstox feed task.

    Parameters
    ----------
    tick_queue:
        Shared asyncio queue.
    upstox_last_times:
        Mutable dict updated by the tick_router with per-symbol last-seen times.
    all_symbols:
        Full Upstox instrument key list eligible for failover.
    app_id:
        Fyers application ID.
    access_token:
        Fyers access token.
    interval_seconds:
        How often to run the failover check (default: 5 s).
    staleness_threshold:
        Seconds of silence on Upstox before a symbol is handed off to Fyers.
    """
    logger.info(
        "Fyers failover loop started (interval=%.1fs, staleness=%.1fs).",
        interval_seconds,
        staleness_threshold,
    )
    while True:
        try:
            await run_fyers_failover(
                tick_queue=tick_queue,
                upstox_last_times=upstox_last_times,
                all_symbols=all_symbols,
                app_id=app_id,
                access_token=access_token,
                staleness_threshold=staleness_threshold,
            )
        except asyncio.CancelledError:
            logger.info("Fyers failover loop: cancelled.")
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("Fyers failover loop: unhandled error: %s", exc)

        await asyncio.sleep(interval_seconds)
