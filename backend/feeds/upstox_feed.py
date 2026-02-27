"""
backend/feeds/upstox_feed.py
============================
Production-quality async Upstox WebSocket V3 market-data feed client.

Flow
----
1. Authorise via REST → obtain the authenticated WSS redirect URI.
2. Connect to that URI using ``websockets`` with a proper TLS context.
3. Send a binary subscription message for all requested instrument keys.
4. Receive binary protobuf frames; decode them (with a graceful fallback if
   the compiled protobuf module is absent) and push normalised tick dicts
   onto ``tick_queue``.
5. Maintain per-symbol last-tick timestamps for staleness detection.
6. Reconnect automatically with exponential back-off on any error.

Normalised tick dict keys
--------------------------
symbol, ltp, ltq, oi, bid, ask, bid_qty, ask_qty,
open, high, low, close, volume, prev_close, timestamp

NOTE: Create an empty ``backend/feeds/__init__.py`` if it does not already
      exist so that the package is importable:
          touch backend/feeds/__init__.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import time
from typing import Any

import httpx
import websockets
import websockets.exceptions

# ---------------------------------------------------------------------------
# Module-level logger
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Upstox REST endpoint for feed authorisation
# ---------------------------------------------------------------------------
_AUTH_URL = "https://api.upstox.com/v2/feed/market-data-feed/authorize"

# ---------------------------------------------------------------------------
# Reconnection back-off parameters
# ---------------------------------------------------------------------------
_BACKOFF_INITIAL: float = 1.0   # seconds
_BACKOFF_FACTOR: float = 2.0
_BACKOFF_MAX: float = 60.0

# ---------------------------------------------------------------------------
# Keepalive interval
# ---------------------------------------------------------------------------
_PING_INTERVAL: float = 30.0    # seconds

# ---------------------------------------------------------------------------
# Protobuf import (optional — falls back gracefully)
# ---------------------------------------------------------------------------
try:
    # The generated module must sit in the same directory as this file and be
    # compiled from the official Upstox proto:
    #   https://assets.upstox.com/feed/market-data-feed/v3/MarketDataFeed.proto
    #   protoc --python_out=backend/feeds MarketDataFeed.proto
    from backend.feeds import MarketDataFeed_pb2 as _pb2  # type: ignore[import]

    _PROTOBUF_AVAILABLE = True
    logger.debug("MarketDataFeed_pb2 loaded — protobuf decoding enabled.")
except ImportError:
    _pb2 = None  # type: ignore[assignment]
    _PROTOBUF_AVAILABLE = False
    logger.warning(
        "MarketDataFeed_pb2 not found. Protobuf decoding disabled. "
        "To enable it: download MarketDataFeed.proto from Upstox "
        "(https://assets.upstox.com/feed/market-data-feed/v3/MarketDataFeed.proto) "
        "and compile with: protoc --python_out=backend/feeds MarketDataFeed.proto"
    )


# ---------------------------------------------------------------------------
# Tick normalisation helpers
# ---------------------------------------------------------------------------

def _safe_float(value: Any, default: float = 0.0) -> float:
    """Coerce *value* to float, returning *default* on failure."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    """Coerce *value* to int, returning *default* on failure."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalise_protobuf_feed(feed_msg: Any) -> list[dict[str, Any]]:
    """Extract and normalise ticks from a decoded protobuf ``FeedResponse``.

    The Upstox V3 protobuf ``FeedResponse`` contains a map field ``feeds``
    keyed by instrument key.  Each value is a ``Feed`` message that holds a
    ``FullFeed`` (or ``OptionGreeks`` etc.) sub-message.

    Parameters
    ----------
    feed_msg:
        A decoded ``MarketDataFeed_pb2.FeedResponse`` instance.

    Returns
    -------
    list[dict]
        One normalised tick dict per instrument key found in the message.
    """
    ticks: list[dict[str, Any]] = []

    for instrument_key, feed in feed_msg.feeds.items():
        try:
            # Prefer FullFeed; fall back to OHLCV if available
            if feed.HasField("ff"):
                mf = feed.ff.marketFF
                bid_ask = mf.bidAskQuote
                tick: dict[str, Any] = {
                    "symbol":     instrument_key,
                    "ltp":        _safe_float(mf.ltpc.ltp),
                    "ltq":        _safe_int(mf.ltpc.ltq),
                    "oi":         _safe_int(mf.eFeedDetails.oi if feed.ff.HasField("eFeedDetails") else 0),
                    "bid":        _safe_float(bid_ask.bp),
                    "ask":        _safe_float(bid_ask.sp),
                    "bid_qty":    _safe_int(bid_ask.bq),
                    "ask_qty":    _safe_int(bid_ask.sq),
                    "open":       _safe_float(mf.ohlc.open),
                    "high":       _safe_float(mf.ohlc.high),
                    "low":        _safe_float(mf.ohlc.low),
                    "close":      _safe_float(mf.ohlc.close),
                    "volume":     _safe_int(mf.vtt),
                    "prev_close": _safe_float(mf.ltpc.cp),
                    "timestamp":  _safe_float(mf.ltpc.ltt) / 1000.0
                    if mf.ltpc.ltt
                    else time.time(),
                }
                ticks.append(tick)
            # If the feed only carries index data or other feed types, skip
            # gracefully — additional field types can be added here.
        except Exception as exc:  # noqa: BLE001
            logger.debug(
                "Failed to normalise protobuf tick for %s: %s",
                instrument_key,
                exc,
                exc_info=True,
            )

    return ticks


def _normalise_json_feed(raw_data: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalise a single tick from a JSON/dict-based message.

    This handles the case where the upstream message is already JSON (e.g.
    during testing or if Upstox switches to a JSON sub-protocol).

    Parameters
    ----------
    raw_data:
        Parsed JSON dict from the WebSocket frame.

    Returns
    -------
    list[dict]
        Normalised tick dict(s).
    """
    ticks: list[dict[str, Any]] = []

    # Upstox may wrap multiple feeds in a top-level "feeds" dict
    feeds: dict[str, Any] = raw_data.get("feeds", {})
    if not feeds:
        # Try treating the whole message as a single tick
        feeds = {"unknown": raw_data}

    for instrument_key, feed in feeds.items():
        try:
            ff = feed.get("ff", feed)
            mf = ff.get("marketFF", ff)
            ltpc = mf.get("ltpc", {})
            ohlc = mf.get("ohlc", {})
            baq = mf.get("bidAskQuote", {})
            e_feed = ff.get("eFeedDetails", {})

            ltt_raw = ltpc.get("ltt", 0)
            ts = (
                float(ltt_raw) / 1000.0
                if ltt_raw and float(ltt_raw) > 1e10
                else float(ltt_raw) if ltt_raw
                else time.time()
            )

            tick: dict[str, Any] = {
                "symbol":     instrument_key,
                "ltp":        _safe_float(ltpc.get("ltp")),
                "ltq":        _safe_int(ltpc.get("ltq")),
                "oi":         _safe_int(e_feed.get("oi")),
                "bid":        _safe_float(baq.get("bp")),
                "ask":        _safe_float(baq.get("sp")),
                "bid_qty":    _safe_int(baq.get("bq")),
                "ask_qty":    _safe_int(baq.get("sq")),
                "open":       _safe_float(ohlc.get("open")),
                "high":       _safe_float(ohlc.get("high")),
                "low":        _safe_float(ohlc.get("low")),
                "close":      _safe_float(ohlc.get("close")),
                "volume":     _safe_int(mf.get("vtt")),
                "prev_close": _safe_float(ltpc.get("cp")),
                "timestamp":  ts,
            }
            ticks.append(tick)
        except Exception as exc:  # noqa: BLE001
            logger.debug(
                "Failed to normalise JSON tick for %s: %s",
                instrument_key,
                exc,
                exc_info=True,
            )

    return ticks


# ---------------------------------------------------------------------------
# Public decode entry-point
# ---------------------------------------------------------------------------

def decode_message(raw: bytes) -> list[dict[str, Any]]:
    """Decode a raw binary frame from the Upstox V3 WebSocket feed.

    Attempts protobuf decoding if ``MarketDataFeed_pb2`` is available;
    otherwise falls back to JSON decoding; finally returns an empty list
    (with a warning) if neither succeeds.

    Parameters
    ----------
    raw:
        Raw bytes received from the WebSocket.

    Returns
    -------
    list[dict]
        List of normalised tick dicts.  May be empty if the frame contains no
        marketable data (e.g. a server heartbeat).
    """
    # --- Protobuf path ---
    if _PROTOBUF_AVAILABLE and _pb2 is not None:
        try:
            feed_response = _pb2.FeedResponse()
            feed_response.ParseFromString(raw)
            ticks = _normalise_protobuf_feed(feed_response)
            if ticks:
                return ticks
            # Zero ticks is valid (heartbeat/ack frame) — fall through silently
            return []
        except Exception as exc:  # noqa: BLE001
            logger.debug(
                "Protobuf decode failed (%s); attempting JSON fallback.", exc
            )

    # --- JSON fallback path ---
    try:
        text = raw.decode("utf-8")
        data: dict[str, Any] = json.loads(text)
        return _normalise_json_feed(data)
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass

    # --- Unable to decode ---
    logger.warning(
        "Could not decode %d-byte frame. "
        "Install protobuf: download MarketDataFeed.proto from Upstox "
        "(https://assets.upstox.com/feed/market-data-feed/v3/MarketDataFeed.proto) "
        "and compile with: protoc --python_out=backend/feeds MarketDataFeed.proto",
        len(raw),
    )
    return []


# ---------------------------------------------------------------------------
# REST authorisation
# ---------------------------------------------------------------------------

async def _authorise(access_token: str) -> str:
    """Fetch the authenticated WSS redirect URI from Upstox.

    Parameters
    ----------
    access_token:
        A valid Upstox OAuth2 access token.

    Returns
    -------
    str
        The ``wss://`` URI to connect to.

    Raises
    ------
    RuntimeError
        If the HTTP request fails or the expected field is absent.
    """
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
    async with httpx.AsyncClient(timeout=15.0) as client:
        logger.debug("Requesting feed authorisation from %s", _AUTH_URL)
        response = await client.get(_AUTH_URL, headers=headers)
        response.raise_for_status()
        payload: dict[str, Any] = response.json()

    try:
        uri: str = payload["data"]["authorized_redirect_uri"]
    except (KeyError, TypeError) as exc:
        raise RuntimeError(
            f"Unexpected authorisation response — missing "
            f"'data.authorized_redirect_uri': {payload!r}"
        ) from exc

    logger.info("Feed authorisation successful. WSS URI obtained.")
    logger.debug("WSS URI: %s", uri)
    return uri


# ---------------------------------------------------------------------------
# Subscription message builder
# ---------------------------------------------------------------------------

def _build_subscription_message(instrument_keys: list[str]) -> bytes:
    """Serialise the subscription control message to UTF-8 encoded JSON bytes.

    Parameters
    ----------
    instrument_keys:
        List of Upstox instrument keys to subscribe to (e.g.
        ``["NSE_EQ|RELIANCE", "NSE_EQ|TCS"]``).

    Returns
    -------
    bytes
        Binary payload ready to be sent over the WebSocket.
    """
    msg = {
        "guid":   "screener-upstox-1",
        "method": "sub",
        "data": {
            "mode":           "full",
            "instrumentKeys": instrument_keys,
        },
    }
    return json.dumps(msg).encode("utf-8")


# ---------------------------------------------------------------------------
# Staleness tracker
# ---------------------------------------------------------------------------

def get_stale_symbols(
    last_tick_times: dict[str, float],
    threshold_seconds: float = 5.0,
) -> list[str]:
    """Return symbols that have not received a tick recently.

    Parameters
    ----------
    last_tick_times:
        Mapping of instrument key → ``time.time()`` of the last received tick.
    threshold_seconds:
        Age in seconds beyond which a symbol is considered stale.

    Returns
    -------
    list[str]
        Instrument keys whose last tick is older than *threshold_seconds*.
    """
    now = time.time()
    return [
        symbol
        for symbol, last_ts in last_tick_times.items()
        if now - last_ts > threshold_seconds
    ]


# ---------------------------------------------------------------------------
# Core feed coroutine
# ---------------------------------------------------------------------------

async def run_upstox_feed(
    tick_queue: asyncio.Queue[dict[str, Any]],
    symbols: list[str],
    access_token: str,
) -> None:
    """Run the Upstox V3 WebSocket market-data feed indefinitely.

    Connects, subscribes, and continuously pushes normalised tick dicts onto
    *tick_queue*.  Reconnects automatically with exponential back-off on any
    connection error or unexpected close.

    Parameters
    ----------
    tick_queue:
        Async queue shared with the rest of the application.  Each decoded
        tick is ``put`` onto this queue.
    symbols:
        List of Upstox instrument keys to subscribe to.
    access_token:
        Valid Upstox OAuth2 access token.

    Notes
    -----
    * This coroutine runs forever; cancel it to stop the feed.
    * ``last_tick_times`` is maintained as a closure variable and can be
      inspected externally via :func:`get_stale_symbols` if you keep a
      reference to it before starting the coroutine.  To expose it, consider
      wrapping this function in a class.
    """
    last_tick_times: dict[str, float] = {}
    backoff: float = _BACKOFF_INITIAL
    attempt: int = 0

    ssl_context = ssl.create_default_context()

    while True:
        attempt += 1
        logger.info(
            "Upstox feed: connection attempt #%d (back-off was %.1fs)",
            attempt,
            backoff if attempt > 1 else 0.0,
        )

        try:
            # ----------------------------------------------------------------
            # 1. Authorise and obtain the WSS URI
            # ----------------------------------------------------------------
            wss_uri = await _authorise(access_token)

            # ----------------------------------------------------------------
            # 2. Open the WebSocket connection
            # ----------------------------------------------------------------
            logger.info("Connecting to Upstox feed at %s", wss_uri)
            async with websockets.connect(
                wss_uri,
                ssl=ssl_context,
                ping_interval=None,   # we handle keepalives ourselves
                ping_timeout=None,
                close_timeout=5,
                max_size=10 * 1024 * 1024,  # 10 MiB — protobuf frames can be large
            ) as ws:
                logger.info(
                    "Upstox feed: WebSocket connected (attempt #%d).", attempt
                )
                # Reset back-off on successful connection
                backoff = _BACKOFF_INITIAL
                attempt = 0

                # ------------------------------------------------------------
                # 3. Subscribe
                # ------------------------------------------------------------
                await asyncio.sleep(1.0)  # brief pause per Upstox recommendation
                sub_payload = _build_subscription_message(symbols)
                await ws.send(sub_payload)
                logger.info(
                    "Upstox feed: subscribed to %d instrument(s) in 'full' mode.",
                    len(symbols),
                )

                # ------------------------------------------------------------
                # 4. Receive loop — interleaved with periodic pings
                # ------------------------------------------------------------
                last_ping_time = time.monotonic()

                while True:
                    now_mono = time.monotonic()

                    # Keepalive ping
                    if now_mono - last_ping_time >= _PING_INTERVAL:
                        try:
                            await ws.ping()
                            logger.debug("Upstox feed: sent keepalive ping.")
                        except Exception as ping_exc:  # noqa: BLE001
                            logger.warning(
                                "Upstox feed: ping failed: %s", ping_exc
                            )
                        last_ping_time = now_mono

                    # Wait for the next frame (with a timeout so we can ping)
                    try:
                        raw: bytes = await asyncio.wait_for(
                            ws.recv(),
                            timeout=min(
                                _PING_INTERVAL,
                                _PING_INTERVAL - (time.monotonic() - last_ping_time),
                            ),
                        )
                    except asyncio.TimeoutError:
                        # No message arrived before the ping deadline — loop
                        continue

                    if not isinstance(raw, bytes):
                        # Text frames are control/ack messages; log and skip
                        logger.debug(
                            "Upstox feed: received text frame: %r", raw[:200]
                        )
                        continue

                    # --------------------------------------------------------
                    # 5. Decode and enqueue ticks
                    # --------------------------------------------------------
                    ticks = decode_message(raw)

                    for tick in ticks:
                        symbol: str = tick.get("symbol", "")
                        if symbol:
                            last_tick_times[symbol] = time.time()

                        await tick_queue.put(tick)
                        logger.debug(
                            "Upstox feed: tick enqueued — %s ltp=%.2f",
                            symbol,
                            tick.get("ltp", 0.0),
                        )

        # --------------------------------------------------------------------
        # Error / disconnect handling
        # --------------------------------------------------------------------
        except websockets.exceptions.ConnectionClosedOK:
            logger.info(
                "Upstox feed: connection closed cleanly — reconnecting immediately."
            )
            backoff = _BACKOFF_INITIAL  # clean close → no back-off penalty
            continue

        except websockets.exceptions.ConnectionClosedError as exc:
            logger.warning(
                "Upstox feed: connection closed with error: %s — "
                "reconnecting in %.1fs.",
                exc,
                backoff,
            )

        except httpx.HTTPStatusError as exc:
            logger.error(
                "Upstox feed: authorisation HTTP error %s — "
                "reconnecting in %.1fs.",
                exc.response.status_code,
                backoff,
            )

        except httpx.RequestError as exc:
            logger.error(
                "Upstox feed: HTTP request error during authorisation: %s — "
                "reconnecting in %.1fs.",
                exc,
                backoff,
            )

        except asyncio.CancelledError:
            logger.info("Upstox feed: coroutine cancelled — shutting down.")
            raise  # propagate cancellation

        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "Upstox feed: unexpected error (%s) — reconnecting in %.1fs.",
                exc,
                backoff,
            )

        # --------------------------------------------------------------------
        # Wait before the next connection attempt
        # --------------------------------------------------------------------
        logger.info("Upstox feed: waiting %.1fs before reconnect.", backoff)
        await asyncio.sleep(backoff)
        backoff = min(backoff * _BACKOFF_FACTOR, _BACKOFF_MAX)
