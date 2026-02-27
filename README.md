# Indian Intraday Stock Screener

A real-time intraday stock screener for NSE/BSE markets. Streams live market data via Upstox or Fyers WebSocket feeds, computes technical signals on the fly, and surfaces actionable setups through a low-latency browser UI.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                      Browser (Vite + React)              │
│  AG Grid live table  ·  Lightweight Charts  ·  Filters   │
└───────────────────────────┬─────────────────────────────┘
                            │ WebSocket (/ws)  +  REST (/api)
┌───────────────────────────▼─────────────────────────────┐
│                  FastAPI Backend (uvicorn)                │
│  ws_manager.py  ·  screener/  ·  feeds/  ·  data/        │
└──────────┬──────────────────────────┬────────────────────┘
           │ Upstox WS                │ Fyers WS
     ┌─────▼──────┐            ┌──────▼──────┐
     │  Upstox    │            │   Fyers     │
     │  Market    │            │   Market    │
     │  Feed      │            │   Feed      │
     └────────────┘            └─────────────┘
```

- **Backend** — Python 3.11+, FastAPI, async WebSocket fan-out, NumPy/Pandas signal computation, Parquet-cached historical data.
- **Frontend** — React 18, Vite 6, AG Grid 33 (live cell flashing), Lightweight Charts 5, Tailwind CSS 3.
- **Data feeds** — Upstox Protobuf stream or Fyers WebSocket stream (configurable via `.env`).

---

## Prerequisites

| Tool | Minimum version |
|------|----------------|
| Python | 3.11 |
| Node.js | 18 LTS |
| npm | 9+ |
| Git | any recent |

You also need an active broker API account with live-market access:
- **Upstox** — [developer.upstox.com](https://developer.upstox.com)
- **Fyers** — [myapi.fyers.in](https://myapi.fyers.in)

---

## Setup

### 1. Clone the repository

```bash
git clone <repo-url>
cd intraday-screener
```

### 2. Python backend

```bash
# Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Frontend

```bash
cd frontend
npm install
cd ..
```

### 4. Configure environment variables

```bash
cp .env.example .env
# Edit .env and fill in your broker credentials and preferences
```

| Variable | Description |
|----------|-------------|
| `UPSTOX_ACCESS_TOKEN` | OAuth access token from Upstox |
| `UPSTOX_API_KEY` | Upstox app API key |
| `FYERS_APP_ID` | Fyers app client ID |
| `FYERS_ACCESS_TOKEN` | Fyers access token |
| `SYMBOL_UNIVERSE` | Symbol list to screen (`nifty50`, `nifty100`, `fnobanned`, or comma-separated symbols) |
| `CACHE_DIR` | Directory for Parquet historical data cache |
| `HIST_DAYS` | Number of calendar days of history to pre-load |

### 5. Run the backend

```bash
# From project root, with .venv active
uvicorn backend.main:app --host 0.0.0.0 --port 8000 --reload
```

### 6. Run the frontend

```bash
cd frontend
npm run dev
# Opens at http://localhost:5173
```

---

## Adding Custom Screening Rules

All screening logic lives in `backend/screener/my_rules.py`. Each rule is a plain Python function that receives a snapshot dict for a symbol and returns `True` if the symbol passes.

```python
# backend/screener/my_rules.py

def rule_high_vol_breakout(snapshot: dict) -> bool:
    """Passes when volume ratio > 3x and price breaks above VWAP."""
    return (
        snapshot.get('vol_ratio', 0) > 3.0
        and snapshot.get('ltp', 0) > snapshot.get('vwap', float('inf'))
    )

# Register the rule by adding it to ACTIVE_RULES list at the bottom of the file:
ACTIVE_RULES = [
    rule_high_vol_breakout,
    # add more rules here ...
]
```

The screener engine picks up `ACTIVE_RULES` automatically on startup. No restart is needed if you run with `--reload`.

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/symbols` | List all tracked symbols with latest snapshot |
| `GET` | `/api/snapshot/{symbol}` | Full snapshot for a single symbol |
| `GET` | `/api/candles/{symbol}?tf=5m` | OHLCV candles (timeframe: `1m`, `5m`, `15m`) |
| `GET` | `/api/rules` | List active screening rules and their hit counts |
| `GET` | `/api/status` | Feed connection status and heartbeat |
| `WS` | `/ws` | Live screener updates (JSON stream) |

---

## Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Language | Python 3.11 | Backend runtime |
| Web framework | FastAPI 0.115 | REST + WebSocket server |
| ASGI server | Uvicorn | Production-grade async server |
| Data broker 1 | Upstox Python SDK | Live NSE/BSE market feed |
| Data broker 2 | Fyers API v3 | Alternative live market feed |
| Serialisation | Protobuf 5 / JSON | Upstox binary / Fyers JSON |
| Numerics | NumPy 2, Pandas 2.2 | Signal computation |
| Cache format | Parquet (PyArrow 17) | Fast historical data I/O |
| HTTP client | httpx | Async REST calls to broker APIs |
| UI framework | React 18 | Component tree |
| Build tool | Vite 6 | Dev server + production bundler |
| Grid | AG Grid 33 | Live-updating, sortable data table |
| Charts | Lightweight Charts 5 | Candlestick / volume charts |
| Styling | Tailwind CSS 3 | Utility-first dark theme |
