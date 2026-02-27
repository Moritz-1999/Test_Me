"""
backend/main.py
===============
Main FastAPI application for the Indian Intraday Stock Screener.

Responsibilities
----------------
* Configure logging and CORS.
* On startup (lifespan): load historical data, initialise the in-memory
  symbol store, and launch all background tasks (tick router, WS broadcast
  loop, Upstox feed, Fyers feed, Fyers failover monitor, EOD refresh
  scheduler).
* Expose REST endpoints: /health, /symbols, /symbol/{symbol_key},
  /screener/matches, /screener/rules, /screener/reload-rules.
* Expose the WebSocket endpoint at /ws.
* Serve the React frontend build from ../frontend/dist (if present).
"""

from __future__ import annotations

import asyncio
import logging
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

# ---------------------------------------------------------------------------
# Ensure backend/ is on sys.path so all relative sibling imports work
# regardless of how the process was launched.
# ---------------------------------------------------------------------------
sys.path.insert(0, str(Path(__file__).parent))

# ---------------------------------------------------------------------------
# Logging — configure early so every downstream import can use getLogger()
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Application imports — each block is wrapped in try/except so the server
# still starts (with reduced functionality) even if a module is unavailable.
# ---------------------------------------------------------------------------

# --- config -----------------------------------------------------------------
try:
    from config import (  # type: ignore[import]
        SYMBOL_UNIVERSE,
        CRITICAL_SYMBOLS,
        UPSTOX_ACCESS_TOKEN,
        FYERS_APP_ID,
        FYERS_ACCESS_TOKEN,
        CACHE_DIR,
    )
except ImportError as exc:
    logger.error("Failed to import config: %s — using empty defaults.", exc)
    SYMBOL_UNIVERSE: list[str] = []
    CRITICAL_SYMBOLS: list[str] = []
    UPSTOX_ACCESS_TOKEN: str = ""
    FYERS_APP_ID: str = ""
    FYERS_ACCESS_TOKEN: str = ""
    CACHE_DIR: Path = Path("backend/data/cache")

# --- data.store -------------------------------------------------------------
try:
    from data.store import symbol_data, init_symbol, get_snapshot  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import data.store: %s — using stubs.", exc)
    symbol_data: dict[str, Any] = {}

    def init_symbol(symbol: str, ohlcv_hist: Any) -> Any:  # type: ignore[misc]
        return None

    def get_snapshot() -> list[dict]:  # type: ignore[misc]
        return []

# --- data.historical_loader -------------------------------------------------
try:
    from data.historical_loader import load_all_historical, refresh_eod  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import data.historical_loader: %s — using stubs.", exc)

    async def load_all_historical(symbols: list[str]) -> dict:  # type: ignore[misc]
        return {}

    async def refresh_eod(symbols: list[str]) -> dict:  # type: ignore[misc]
        return {}

# --- feeds.upstox_feed ------------------------------------------------------
try:
    from feeds.upstox_feed import run_upstox_feed, upstox_last_times  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import feeds.upstox_feed: %s — using stubs.", exc)
    upstox_last_times: dict[str, float] = {}

    async def run_upstox_feed(  # type: ignore[misc]
        tick_queue: asyncio.Queue,
        symbols: list[str],
        access_token: str,
    ) -> None:
        logger.warning("run_upstox_feed stub: doing nothing.")
        await asyncio.sleep(3600)

# --- feeds.fyers_feed -------------------------------------------------------
try:
    from feeds.fyers_feed import run_fyers_feed, fyers_failover_loop  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import feeds.fyers_feed: %s — using stubs.", exc)

    async def run_fyers_feed(  # type: ignore[misc]
        tick_queue: asyncio.Queue,
        symbols: list[str],
        app_id: str,
        access_token: str,
    ) -> None:
        logger.warning("run_fyers_feed stub: doing nothing.")
        await asyncio.sleep(3600)

    async def fyers_failover_loop(  # type: ignore[misc]
        tick_queue: asyncio.Queue,
        upstox_last_times: dict,
        symbols: list[str],
        app_id: str,
        access_token: str,
    ) -> None:
        logger.warning("fyers_failover_loop stub: doing nothing.")
        await asyncio.sleep(3600)

# --- ws_manager -------------------------------------------------------------
try:
    from ws_manager import manager, tick_router  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import ws_manager: %s — using stubs.", exc)

    class _StubManager:
        clients: set = set()
        stats: dict = {"total_ticks": 0, "broadcasts": 0, "connected_clients": 0}

        async def connect(self, websocket: WebSocket) -> None:
            await websocket.accept()

        async def disconnect(self, websocket: WebSocket) -> None:
            pass

        async def broadcast_loop(self) -> None:
            await asyncio.sleep(3600)

        def get_stats(self) -> dict:
            return self.stats

    manager = _StubManager()  # type: ignore[assignment]

    async def tick_router(tick_queue: asyncio.Queue) -> None:  # type: ignore[misc]
        logger.warning("tick_router stub: draining queue silently.")
        while True:
            await tick_queue.get()
            tick_queue.task_done()

# --- screener.engine --------------------------------------------------------
try:
    from screener.engine import engine  # type: ignore[import]
except ImportError as exc:
    logger.error("Failed to import screener.engine: %s — using stub.", exc)

    class _StubEngine:
        def evaluate(self, data: Any) -> bool:
            return False

        def get_rule_results(self, data: Any) -> dict:
            return {}

        def reload_rules(self) -> None:
            pass

        @property
        def rules(self) -> list:
            return []

    engine = _StubEngine()  # type: ignore[assignment]

# ---------------------------------------------------------------------------
# IST timezone helper
# ---------------------------------------------------------------------------
_IST = timezone(timedelta(hours=5, minutes=30))


def _now_ist() -> datetime:
    """Return the current wall-clock time in IST."""
    return datetime.now(_IST)


# ---------------------------------------------------------------------------
# EOD refresh scheduler
# ---------------------------------------------------------------------------

async def eod_refresh_scheduler() -> None:
    """Run forever; trigger EOD tasks at defined IST times.

    * 15:35 IST — refresh Parquet cache with today's completed candles.
    * 09:14 IST — reset intraday VWAP accumulators for all symbols.
    """
    _eod_refreshed_today: str = ""   # tracks the date string of the last EOD refresh
    _vwap_reset_today: str = ""      # tracks the date string of the last VWAP reset

    logger.info("EOD refresh scheduler started.")

    while True:
        await asyncio.sleep(60)  # check every minute

        try:
            now = _now_ist()
            date_str = now.strftime("%Y-%m-%d")
            hhmm = now.strftime("%H:%M")

            # ----------------------------------------------------------------
            # 15:35 IST — EOD Parquet cache refresh
            # ----------------------------------------------------------------
            if hhmm == "15:35" and _eod_refreshed_today != date_str:
                logger.info("EOD refresh triggered at %s IST.", hhmm)
                try:
                    await refresh_eod(list(symbol_data.keys()))
                    logger.info("EOD refresh completed for %d symbols.", len(symbol_data))
                except Exception:  # noqa: BLE001
                    logger.exception("EOD refresh failed.")
                _eod_refreshed_today = date_str

            # ----------------------------------------------------------------
            # 09:14 IST — Reset VWAP accumulators before market open
            # ----------------------------------------------------------------
            if hhmm == "09:14" and _vwap_reset_today != date_str:
                logger.info("Resetting VWAP states for all symbols at %s IST.", hhmm)
                reset_count = 0
                for data in symbol_data.values():
                    try:
                        if hasattr(data, "indicators") and data.indicators is not None:
                            data.indicators.cum_tpv = 0.0
                            data.indicators.cum_vol = 0.0
                        elif hasattr(data, "cum_tpv"):
                            data.cum_tpv = 0.0
                            data.cum_vol = 0.0
                        reset_count += 1
                    except Exception:  # noqa: BLE001
                        logger.exception("VWAP reset failed for a symbol.")
                logger.info("VWAP reset completed for %d symbols.", reset_count)
                _vwap_reset_today = date_str

        except Exception:  # noqa: BLE001
            logger.exception("Unhandled error in eod_refresh_scheduler.")


# ---------------------------------------------------------------------------
# Lifespan — startup / shutdown
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):  # type: ignore[type-arg]
    """Startup sequence and graceful shutdown for the screener."""

    # --- Step 1: announce ---------------------------------------------------
    logger.info("Starting Indian Intraday Screener...")

    # --- Step 2: ensure cache directory exists ------------------------------
    try:
        Path(CACHE_DIR).mkdir(parents=True, exist_ok=True)
        logger.info("Cache directory ready: %s", CACHE_DIR)
    except Exception:  # noqa: BLE001
        logger.exception("Failed to create CACHE_DIR %s.", CACHE_DIR)

    # --- Step 3: load historical OHLCV data ---------------------------------
    hist_data: dict[str, Any] = {}
    try:
        logger.info("Loading historical data for %d symbols...", len(SYMBOL_UNIVERSE))
        hist_data = await load_all_historical(SYMBOL_UNIVERSE)
        logger.info("Historical load complete. Got data for %d symbols.", len(hist_data))
    except Exception:  # noqa: BLE001
        logger.exception("Historical data load failed; starting with empty store.")

    # --- Step 4: initialise per-symbol in-memory store ----------------------
    for symbol, ohlcv_hist in hist_data.items():
        try:
            sym_obj = init_symbol(symbol, ohlcv_hist)
            if sym_obj is not None:
                symbol_data[symbol] = sym_obj
        except Exception:  # noqa: BLE001
            logger.exception("init_symbol failed for %s; skipping.", symbol)

    # --- Step 5: log how many symbols are ready -----------------------------
    logger.info("Initialized %d symbols in memory.", len(symbol_data))

    # --- Step 6: launch background tasks ------------------------------------
    tick_queue: asyncio.Queue = asyncio.Queue()

    tasks: list[asyncio.Task] = [
        asyncio.create_task(tick_router(tick_queue),            name="tick_router"),
        asyncio.create_task(manager.broadcast_loop(),           name="broadcast_loop"),
        asyncio.create_task(
            run_upstox_feed(tick_queue, SYMBOL_UNIVERSE, UPSTOX_ACCESS_TOKEN),
            name="upstox_feed",
        ),
        asyncio.create_task(
            run_fyers_feed(tick_queue, CRITICAL_SYMBOLS, FYERS_APP_ID, FYERS_ACCESS_TOKEN),
            name="fyers_feed",
        ),
        asyncio.create_task(
            fyers_failover_loop(
                tick_queue,
                upstox_last_times,
                SYMBOL_UNIVERSE,
                FYERS_APP_ID,
                FYERS_ACCESS_TOKEN,
            ),
            name="fyers_failover",
        ),
        asyncio.create_task(eod_refresh_scheduler(), name="eod_scheduler"),
    ]

    # --- Step 7: all systems go! --------------------------------------------
    logger.info("All systems online. Screener active.")

    yield  # ← application is running here

    # --- Shutdown: cancel every background task gracefully ------------------
    logger.info("Shutting down — cancelling %d background tasks...", len(tasks))
    for task in tasks:
        task.cancel()

    results = await asyncio.gather(*tasks, return_exceptions=True)
    for task, result in zip(tasks, results):
        if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
            logger.warning("Task %s raised on shutdown: %r", task.get_name(), result)

    logger.info("All background tasks stopped. Goodbye.")


# ---------------------------------------------------------------------------
# FastAPI application
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Indian Intraday Screener",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# REST endpoints
# ---------------------------------------------------------------------------

@app.get("/health", summary="Health check")
async def health() -> dict:
    """Return service status, symbol count, active WS clients, and stats."""
    return {
        "status": "ok",
        "symbols_loaded": len(symbol_data),
        "ws_clients": len(manager.clients),
        "stats": manager.get_stats(),
    }


@app.get("/symbols", summary="List all symbols in the universe")
async def list_symbols() -> list[str]:
    """Return the full configured symbol universe."""
    return SYMBOL_UNIVERSE


@app.get("/symbol/{symbol_key:path}", summary="Get data for a single symbol")
async def get_symbol(symbol_key: str) -> dict:
    """Return last tick, indicators, screener match status, and recent candles."""
    data = symbol_data.get(symbol_key)
    if data is None:
        raise HTTPException(status_code=404, detail=f"Symbol '{symbol_key}' not found.")

    # Collect last tick
    last_tick: dict = {}
    if hasattr(data, "last_tick") and data.last_tick:
        last_tick = dict(data.last_tick)

    # Collect indicators (convert dataclass/object to dict where possible)
    indicators: dict = {}
    if hasattr(data, "indicators") and data.indicators is not None:
        ind = data.indicators
        if hasattr(ind, "__dict__"):
            indicators = {
                k: v for k, v in ind.__dict__.items()
                if not k.startswith("_")
            }
        elif isinstance(ind, dict):
            indicators = ind

    # Recent intraday candles (last 30 of the 1-min resolution)
    recent_candles: list[dict] = []
    if hasattr(data, "intraday_candles") and data.intraday_candles:
        candles_1m = data.intraday_candles.get(1, [])
        recent_candles = list(candles_1m[-30:]) if candles_1m else []

    return {
        "symbol": symbol_key,
        "last_tick": last_tick,
        "indicators": indicators,
        "screener_match": bool(getattr(data, "screener_match", False)),
        "recent_candles": recent_candles,
    }


@app.get("/screener/matches", summary="Get currently matching symbols")
async def screener_matches() -> list[dict]:
    """Return all symbols whose screener state is currently True."""
    matches: list[dict] = []
    for symbol, data in symbol_data.items():
        if not getattr(data, "screener_match", False):
            continue

        last_tick = getattr(data, "last_tick", {}) or {}
        indicators: dict = {}
        ind = getattr(data, "indicators", None)
        if ind is not None:
            if hasattr(ind, "__dict__"):
                indicators = {k: v for k, v in ind.__dict__.items() if not k.startswith("_")}
            elif isinstance(ind, dict):
                indicators = ind

        matches.append(
            {
                "symbol": symbol,
                "ltp": last_tick.get("ltp") or last_tick.get("last_price"),
                "volume": last_tick.get("volume") or last_tick.get("vol"),
                "indicators": indicators,
            }
        )
    return matches


@app.get("/screener/rules", summary="List active screener rule names")
async def screener_rules() -> list[str]:
    """Return the names of all currently loaded screener rules."""
    try:
        return [getattr(r, "__name__", str(r)) for r in engine.rules]
    except Exception:  # noqa: BLE001
        logger.exception("Failed to retrieve rule list.")
        return []


@app.post("/screener/reload-rules", summary="Hot-reload screener rules")
async def reload_rules() -> dict:
    """Reload rules from disk without restarting the server."""
    try:
        engine.reload_rules()
        rule_names = [getattr(r, "__name__", str(r)) for r in engine.rules]
        logger.info("Rules reloaded: %s", rule_names)
        return {"status": "ok", "rules": rule_names}
    except Exception as exc:  # noqa: BLE001
        logger.exception("Rule reload failed.")
        raise HTTPException(status_code=500, detail=f"Rule reload failed: {exc}") from exc


# ---------------------------------------------------------------------------
# WebSocket endpoint
# ---------------------------------------------------------------------------

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    """Accept a browser WebSocket connection and stream tick deltas."""
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        await manager.disconnect(websocket)
    except Exception:  # noqa: BLE001
        logger.exception("Unexpected error in websocket_endpoint.")
        await manager.disconnect(websocket)


# ---------------------------------------------------------------------------
# Static file serving — React frontend build
# ---------------------------------------------------------------------------

_FRONTEND_DIST = Path(__file__).parent.parent / "frontend" / "dist"

if _FRONTEND_DIST.exists() and _FRONTEND_DIST.is_dir():
    app.mount(
        "/",
        StaticFiles(directory=str(_FRONTEND_DIST), html=True),
        name="frontend",
    )
    logger.info("Serving React frontend from %s", _FRONTEND_DIST)
else:
    logger.warning(
        "Frontend dist directory not found at %s — skipping static file mount. "
        "Run `npm run build` inside frontend/ to enable UI serving.",
        _FRONTEND_DIST,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info",
    )
