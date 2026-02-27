# Indian Intraday Screener — Complete Architecture & Implementation Plan

**Date:** February 2026  
**Scope:** Zero-lag, high-performance intraday screener for NSE/BSE equity, F&O, and indices  
**Primary Feed:** Upstox WebSocket V3 (TBT)  
**Secondary Feed:** Fyers TBT WebSocket (failover)

---

## 1. Overview

A real-time intraday screener that:

- Streams **tick-by-tick (TBT)** data from Upstox and Fyers WebSockets
- Screens **200–500 symbols** (equity, F&O, indices) against your custom Python rules
- Uses **500 days of historical OHLCV** data for indicator calculations
- Delivers results to the browser in **milliseconds** via a live-updating AG Grid table
- Runs with **zero lag** — pure in-memory processing, no database overhead during market hours

---

## 2. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     BROWSER (React)                          │
│   AG Grid (applyTransactionAsync) ← WebSocket Client        │
└──────────────────────────┬──────────────────────────────────┘
                           │ ws:// (JSON delta updates, 50ms batch)
┌──────────────────────────▼──────────────────────────────────┐
│               FastAPI Backend  (Python asyncio)              │
│                                                              │
│  ┌─────────────────┐   ┌──────────────────────────────────┐ │
│  │  WS Manager     │   │       Screener Engine            │ │
│  │  (broadcast     │   │  - Runs rules on each tick       │ │
│  │   deltas 50ms)  │   │  - Writes to in-memory store     │ │
│  └─────────────────┘   └──────────────────────────────────┘ │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │         In-Memory Data Store  (Python dict)           │   │
│  │  symbol_data[sym] = {                                 │   │
│  │    ohlcv_hist: np.ndarray,   # 500 days history       │   │
│  │    intraday_candles: [],     # built from live ticks  │   │
│  │    indicators: {},           # updated incrementally  │   │
│  │    last_tick: {},            # latest tick fields     │   │
│  │    screener_match: bool      # rule result            │   │
│  │  }                                                    │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Data Ingestion Layer                     │   │
│  │  ┌────────────────────┐  ┌─────────────────────────┐ │   │
│  │  │  Upstox WS V3      │  │  Fyers TBT WS           │ │   │
│  │  │  Full mode         │  │  200 syms/channel       │ │   │
│  │  │  Up to 2000 syms   │  │  Failover / extra feed  │ │   │
│  │  │  Protobuf binary   │  │  Protobuf binary        │ │   │
│  │  └────────────────────┘  └─────────────────────────┘ │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │       Historical Data Bootstrap  (Startup only)       │   │
│  │  Upstox REST API → 500 days OHLCV → Parquet cache    │   │
│  │  Loaded into RAM as numpy arrays at startup           │   │
│  └──────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────┘
```

---

## 3. Technology Stack

| Layer | Technology | Reason |
|---|---|---|
| Backend runtime | Python 3.12 + asyncio | Non-blocking I/O; handles hundreds of concurrent WS connections |
| Web framework | FastAPI + uvicorn | ASGI, async WebSocket support, fast startup |
| Live feed (primary) | Upstox SDK V3 | Full mode: up to 2000 symbols; TBT protobuf binary feed |
| Live feed (secondary) | fyers-apiv3 | 200 symbols/channel; TBT via `wss://rtsocket-api.fyers.in/versova` |
| Data processing | numpy + pandas | Vectorized indicator calculation on 500-day OHLCV arrays |
| In-memory store | Python dict (asyncio-safe) | Sub-microsecond reads; zero serialization overhead |
| Historical persistence | Apache Parquet (pyarrow) | Columnar format, 10–50x faster than CSV for OHLCV data |
| Protobuf decoding | google-protobuf | Binary protocol; ~10x smaller than JSON, faster parse |
| Frontend framework | React 18 + Vite | Fast HMR, small production bundle |
| Data grid | AG Grid Community | `applyTransactionAsync` — built for high-frequency tick updates |
| Styling | TailwindCSS | Rapid UI development |
| Optional chart | lightweight-charts | Canvas-based, zero DOM overhead |

---

## 4. WebSocket Feed Details

### 4.1 Upstox WebSocket V3 (Primary)

| Parameter | Value |
|---|---|
| Endpoint | Authorized redirect URI from REST API |
| Protocol | WSS + Protobuf binary |
| LTPC mode limit | 5000 instrument keys (single category) |
| Full mode limit | 2000 instrument keys |
| Max connections | 2 per user (5 with Upstox Plus) |
| Data includes | LTP, OHLC, volume, D5 depth, OI, 1m/30m candles |

### 4.2 Fyers TBT WebSocket (Secondary / Failover)

| Parameter | Value |
|---|---|
| Endpoint | `wss://rtsocket-api.fyers.in/versova` |
| Protocol | WSS + Protobuf binary |
| Symbols per channel | 200 |
| Authentication | App ID + Access Token in headers |
| Data includes | LTP, OHLC, volume, market depth |

### 4.3 Failover Strategy

- Upstox is primary for all symbols
- Fyers is connected in parallel for critical symbols (Nifty/BankNifty futures + top 50 stocks)
- If Upstox tick for a symbol is stale > 5 seconds, router switches to Fyers tick for that symbol
- Automatic reconnection with exponential backoff on both feeds

---

## 5. Project Structure

```
intraday-screener/
├── backend/
│   ├── main.py                    # FastAPI app + WebSocket endpoint
│   ├── config.py                  # Symbols universe, credentials, screener config
│   ├── data/
│   │   ├── historical_loader.py   # Fetch 500-day OHLCV via Upstox REST at startup
│   │   ├── store.py               # In-memory symbol data store
│   │   └── cache/                 # Parquet files (written EOD, read on restart)
│   ├── feeds/
│   │   ├── upstox_feed.py         # Upstox WS V3 client (asyncio, protobuf decode)
│   │   └── fyers_feed.py          # Fyers TBT WS client (asyncio, protobuf decode)
│   ├── screener/
│   │   ├── engine.py              # Main screening loop — evaluates rules on each tick
│   │   ├── indicators.py          # EMA, RSI, VWAP, ATR (numpy, incremental O(1) updates)
│   │   └── rules/
│   │       ├── __init__.py
│   │       └── my_rules.py        # YOUR custom rule definitions (Python functions)
│   └── ws_manager.py              # Manages browser WS connections, broadcasts deltas
├── frontend/
│   ├── src/
│   │   ├── App.jsx
│   │   ├── components/
│   │   │   ├── ScreenerGrid.jsx   # AG Grid with applyTransactionAsync
│   │   │   ├── SymbolDetail.jsx   # Tick chart + depth for selected symbol
│   │   │   └── Header.jsx         # Connection status, market clock
│   │   ├── hooks/
│   │   │   └── useScreenerWS.js   # WebSocket hook + message handler
│   │   └── utils/
│   │       └── formatters.js      # Price/volume formatters
│   └── index.html
├── requirements.txt
├── package.json
└── .env                           # UPSTOX_ACCESS_TOKEN, FYERS_ACCESS_TOKEN
```

---

## 6. Implementation Plan — Phase by Phase

### Phase 1 — Backend Core & Historical Data Bootstrap

**Step 1:** Set up FastAPI project with asyncio event loop and uvicorn

**Step 2:** Implement `historical_loader.py`
- On startup, check Parquet cache (`data/cache/`) for existing files
- If cache is stale (> 1 day old) or missing, fetch 500-day daily OHLCV for all symbols via Upstox REST API
- Save to Parquet files (one per symbol or batched by sector)
- Load all Parquet files into RAM as numpy arrays — typical load time < 2 seconds for 500 symbols

**Step 3:** Implement `store.py` — the central in-memory data structure

```python
# store.py
from dataclasses import dataclass, field
import numpy as np

@dataclass
class SymbolData:
    symbol: str
    ohlcv_hist: np.ndarray      # shape (500, 5): [open, high, low, close, volume]
    intraday_candles: list       # list of {ts, o, h, l, c, v} dicts
    indicators: dict             # {ema20: float, rsi14: float, vwap: float, ...}
    last_tick: dict              # {ltp, ltq, oi, bid, ask, timestamp}
    screener_match: bool = False
    prev_screener_match: bool = False

symbol_data: dict[str, SymbolData] = {}
```

**Step 4:** Implement `indicators.py` with incremental update pattern

```python
# Incremental EMA — O(1) per tick, no full recalculation
def update_ema(prev_ema: float, price: float, period: int) -> float:
    k = 2.0 / (period + 1)
    return price * k + prev_ema * (1 - k)

# VWAP — cumulative sum updated on each tick
def update_vwap(cum_tpv: float, cum_vol: float,
                price: float, qty: float) -> tuple[float, float, float]:
    cum_tpv += price * qty
    cum_vol += qty
    return cum_tpv / cum_vol, cum_tpv, cum_vol
```

---

### Phase 2 — Live Feed Integration

**Step 5:** Implement `upstox_feed.py`

```python
# upstox_feed.py (simplified structure)
async def run_upstox_feed(tick_queue: asyncio.Queue):
    configuration = upstox_client.Configuration()
    configuration.access_token = os.getenv("UPSTOX_ACCESS_TOKEN")
    
    auth = get_market_data_feed_authorize(api_version, configuration)
    
    async with websockets.connect(auth.data.authorized_redirect_uri,
                                  ssl=ssl_context) as ws:
        # Subscribe to full mode for all symbols
        await ws.send(json.dumps({
            "guid": "screener-1",
            "method": "sub",
            "data": {
                "mode": "full",
                "instrumentKeys": SYMBOL_LIST
            }
        }).encode())
        
        async for message in ws:
            tick = decode_protobuf(message)   # protobuf → dict
            await tick_queue.put(tick)         # non-blocking enqueue
```

**Step 6:** Implement `fyers_feed.py`

```python
# fyers_feed.py (simplified structure)
async def run_fyers_feed(tick_queue: asyncio.Queue, symbols: list):
    async with websockets.connect(
        "wss://rtsocket-api.fyers.in/versova",
        extra_headers={"appid": FYERS_APP_ID, "token": FYERS_TOKEN}
    ) as ws:
        await ws.send(json.dumps({
            "type": 1,
            "data": {"subs": 1, "symbols": symbols}
        }))
        async for message in ws:
            tick = decode_fyers_protobuf(message)
            await tick_queue.put(tick)
```

**Step 7:** Tick router — unified processing pipeline

```python
# Reads from the single asyncio.Queue, routes to store + screener
async def tick_router(tick_queue: asyncio.Queue):
    while True:
        tick = await tick_queue.get()
        sym = tick["symbol"]
        data = symbol_data[sym]
        
        # 1. Update last_tick
        data.last_tick = tick
        
        # 2. Update intraday candles (1m aggregation)
        update_candle(data, tick)
        
        # 3. Incremental indicator updates (O(1))
        update_indicators(data, tick)
        
        # 4. Run screener rules
        data.screener_match = evaluate_rules(data)
        
        # 5. If match state changed, notify WS manager
        if data.screener_match != data.prev_screener_match:
            await broadcast_queue.put(build_delta(data))
        data.prev_screener_match = data.screener_match
```

---

### Phase 3 — Screener Engine

**Step 8:** Implement `engine.py` — evaluates all active rules against a symbol's data

```python
# engine.py
from screener.rules.my_rules import ACTIVE_RULES

def evaluate_rules(data: SymbolData) -> bool:
    """Returns True if ALL active rules pass for this symbol."""
    return all(rule(data) for rule in ACTIVE_RULES)
```

**Step 9:** `my_rules.py` — your rule interface

```python
# my_rules.py — YOU fill these in
from data.store import SymbolData

def rule_ema_crossover(data: SymbolData) -> bool:
    """Example: EMA9 crosses above EMA21"""
    return (data.indicators.get("ema9", 0) >
            data.indicators.get("ema21", 0))

def rule_volume_surge(data: SymbolData) -> bool:
    """Example: Current volume > 2x 20-day average volume"""
    avg_vol = data.ohlcv_hist[-20:, 4].mean()
    today_vol = sum(c["v"] for c in data.intraday_candles)
    return today_vol > avg_vol * 2

def rule_near_52w_high(data: SymbolData) -> bool:
    """Example: LTP within 2% of 52-week high"""
    high_52w = data.ohlcv_hist[-252:, 1].max()
    ltp = data.last_tick.get("ltp", 0)
    return ltp >= high_52w * 0.98

# Register your rules here
ACTIVE_RULES = [
    rule_ema_crossover,
    rule_volume_surge,
    rule_near_52w_high,
    # add more rules...
]
```

---

### Phase 4 — WebSocket API (Backend → Browser)

**Step 10:** `ws_manager.py` — manages browser connections and batched broadcasting

```python
# ws_manager.py
import asyncio
from fastapi import WebSocket

class WSManager:
    def __init__(self):
        self.clients: set[WebSocket] = set()
        self.delta_buffer: list[dict] = []
        
    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.clients.add(ws)
        # Send full snapshot on connect
        await ws.send_json({"type": "snapshot", "data": get_full_snapshot()})
    
    async def broadcast_loop(self):
        """Flushes delta buffer every 50ms — matches AG Grid's async batch interval"""
        while True:
            await asyncio.sleep(0.05)   # 50ms
            if self.delta_buffer and self.clients:
                message = {"type": "tick_update", "data": self.delta_buffer[:]}
                self.delta_buffer.clear()
                dead = set()
                for client in self.clients:
                    try:
                        await client.send_json(message)
                    except Exception:
                        dead.add(client)
                self.clients -= dead
```

**Step 11:** FastAPI WebSocket endpoint

```python
# main.py
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()   # keep alive
    except WebSocketDisconnect:
        manager.clients.discard(websocket)
```

---

### Phase 5 — Frontend

**Step 12:** React app setup with Vite and TailwindCSS

**Step 13:** `useScreenerWS.js` — WebSocket hook

```javascript
// hooks/useScreenerWS.js
export function useScreenerWS(gridRef) {
  useEffect(() => {
    const ws = new WebSocket('ws://localhost:8000/ws');
    
    ws.onmessage = (event) => {
      const msg = JSON.parse(event.data);
      
      if (msg.type === 'snapshot') {
        gridRef.current.api.setGridOption('rowData', msg.data);
      }
      
      if (msg.type === 'tick_update') {
        // applyTransactionAsync batches DOM updates every 50ms
        // Only changed cells re-render — zero wasted repaints
        gridRef.current.api.applyTransactionAsync({
          update: msg.data
        });
      }
    };
    
    return () => ws.close();
  }, [gridRef]);
}
```

**Step 14:** `ScreenerGrid.jsx` — AG Grid configuration

```jsx
// components/ScreenerGrid.jsx
const columnDefs = [
  { field: 'symbol',    headerName: 'Symbol',    width: 120, pinned: 'left' },
  { field: 'ltp',       headerName: 'LTP',       width: 90,  cellRenderer: FlashCell },
  { field: 'change_pct',headerName: 'Chg%',      width: 80,
    cellStyle: params => ({ color: params.value >= 0 ? '#22c55e' : '#ef4444' }) },
  { field: 'volume',    headerName: 'Volume',    width: 110 },
  { field: 'vol_ratio', headerName: 'Vol Ratio', width: 90  },
  { field: 'vwap_dev',  headerName: 'VWAP Dev%', width: 100 },
  // Add your custom indicator columns here
];

export function ScreenerGrid() {
  const gridRef = useRef();
  useScreenerWS(gridRef);
  
  return (
    <AgGridReact
      ref={gridRef}
      columnDefs={columnDefs}
      getRowId={p => p.data.symbol}
      enableCellChangeFlash={true}      // built-in color flash on update
      asyncTransactionWaitMillis={50}   // batch interval matches WS flush
      rowHeight={32}
      theme="themeAlpine"
    />
  );
}
```

---

### Phase 6 — Performance & Zero-Lag Optimizations

| Optimization | Implementation | Impact |
|---|---|---|
| Pure asyncio, no threading | All hot-path code in single event loop | Eliminates GIL contention and lock overhead |
| Parquet historical cache | Load from disk on restart; only re-fetch if stale | Startup in < 2s vs 60s+ from API |
| Incremental indicator updates | Rolling window append, O(1) per tick | Handles 500 symbols × high TBT rate without CPU spikes |
| Delta-only WS messages | Only changed fields transmitted per symbol | Reduces bandwidth 80–90% vs full snapshot each tick |
| 50ms broadcast batching | Backend buffers, flushes every 50ms | Prevents WS message storm; matches human perception threshold |
| AG Grid applyTransactionAsync | Row-level delta updates, 50ms batch | Only changed cells repaint; handles 1000+ row updates/sec |
| numpy vectorized operations | OHLCV stored as ndarray, not list of dicts | 10–100x faster than pure Python loops for indicator calc |
| getRowId in AG Grid | Stable row identity by symbol | Prevents full grid re-render on data refresh |
| React.memo on non-grid components | Wrap Header, SymbolDetail | Prevents cascading re-renders from WS state updates |

---

## 7. Data Flow Diagram

```
Upstox WS V3 (protobuf)
        │
        ▼
  decode_protobuf()        Fyers TBT WS (protobuf)
        │                          │
        └──────────┬───────────────┘
                   ▼
           asyncio.Queue  (unified tick bus)
                   │
                   ▼
           tick_router()  ← runs for every tick
           ├── update last_tick in store
           ├── update intraday candles (1m/5m/15m)
           ├── update_indicators() — incremental O(1)
           ├── evaluate_rules()    — your Python functions
           └── if match changed → delta_buffer.append()
                                           │
                          broadcast_loop() │ (every 50ms)
                                           ▼
                                   Browser WebSocket
                                           │
                                           ▼
                              applyTransactionAsync()
                                           │
                                           ▼
                               AG Grid — only changed
                               cells repaint (~16ms)
```

---

## 8. Python Dependencies

```
fastapi>=0.115
uvicorn[standard]>=0.30
websockets>=13.0
upstox-python-sdk>=2.10
fyers-apiv3>=3.1
google-protobuf>=5.0
numpy>=2.0
pandas>=2.2
pyarrow>=17.0
httpx>=0.27
python-dotenv>=1.0
```

---

## 9. NPM Dependencies

```json
{
  "dependencies": {
    "react": "^18.3.0",
    "react-dom": "^18.3.0",
    "ag-grid-community": "^33.0.0",
    "@ag-grid-community/react": "^33.0.0",
    "lightweight-charts": "^5.0.0"
  },
  "devDependencies": {
    "vite": "^6.0.0",
    "@vitejs/plugin-react": "^4.3.0",
    "tailwindcss": "^3.4.0"
  }
}
```

---

## 10. Environment Variables

```bash
# .env
UPSTOX_ACCESS_TOKEN=your_upstox_token_here
UPSTOX_API_KEY=your_upstox_api_key
FYERS_APP_ID=your_fyers_app_id
FYERS_ACCESS_TOKEN=your_fyers_token_here
SYMBOL_UNIVERSE=nifty500   # or: custom, nifty50, fno
CACHE_DIR=./data/cache
HIST_DAYS=500
```

---

## 11. Startup Sequence

```
1. Load .env credentials
2. Check Parquet cache freshness
   ├── Cache fresh  → Load Parquet files into RAM (< 2 seconds)
   └── Cache stale  → Fetch 500-day OHLCV from Upstox REST API
                     → Save to Parquet → Load into RAM
3. Pre-calculate baseline indicators from historical data
4. Connect Upstox WS V3 → subscribe all symbols (Full mode)
5. Connect Fyers TBT WS → subscribe critical symbols
6. Start tick_router() coroutine
7. Start ws_manager.broadcast_loop() coroutine
8. Start FastAPI server on port 8000
9. Serve React frontend on port 5173 (Vite dev) / 8000 (prod)
```

---

## 12. Key Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| No Redis / DB during market hours | Pure in-memory Python dict | Eliminates serialization overhead; sub-microsecond reads |
| Single asyncio event loop | No threading for hot path | No GIL contention, no lock overhead, deterministic latency |
| Parquet for historical cache | pyarrow Parquet files | Columnar format survives restarts; no re-fetch every day |
| Incremental O(1) indicators | Rolling window update | Critical for 500+ symbols at TBT tick rates |
| 50ms broadcast batching | Backend buffer flush interval | Human eye threshold; prevents browser WS message storm |
| AG Grid applyTransactionAsync | Delta row updates | Only changed cells repaint; grid handles 1000+ updates/sec |
| Upstox V3 Full mode | Single WS connection | Covers full NSE F&O universe; includes depth + OI |
| Protobuf binary protocol | google-protobuf | ~10x smaller than JSON; significantly faster parse |
| Rules as pure Python functions | `my_rules.py` file | Maximum flexibility; easy to add/remove/modify rules |

---

## 13. Next Steps Before Implementation

Before building, please confirm:

1. **Your screener rules** — share 2–3 example rule conditions so the `SymbolData` object exposes exactly the fields your rules need

2. **Symbol universe source** — load from a static CSV (e.g., Nifty 500 list) or pull dynamically from Upstox instrument master JSON on startup?

3. **Historical cache refresh** — auto-refresh EOD (scheduled job) or manual trigger?

4. **Intraday candle timeframes** — which resolutions do your rules operate on? (1m, 5m, 15m, daily?)

---

*Plan prepared by Kilo — High-Performance Indian Intraday Screener*
