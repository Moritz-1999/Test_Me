"""Offline regressions for historical bootstrap, session updates and screening."""

import asyncio
import json
from contextlib import suppress
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import numpy as np
import pytest

import main
import ws_manager
from data import historical_loader as loader
from data import store
from screener.indicators import init_indicators_from_history, update_all_indicators

SYMBOL = "NSE_EQ|SYNTHETIC"
OPEN = datetime(2025, 2, 4, 9, 15, tzinfo=main._IST)
MIDNIGHT_MS = OPEN.replace(hour=0, minute=0).timestamp() * 1000


@pytest.fixture
def history():
    # Alternating gains and losses keep RSI in the momentum range.
    close = 100 + np.cumsum([2, -1] * 120)
    timestamps = MIDNIGHT_MS - np.arange(240, 0, -1) * 86_400_000
    return np.column_stack((timestamps, close, close + 1, close - 1, close,
                            np.full(240, 1000)))


@pytest.fixture
def stock(history):
    try:
        yield store.init_symbol(SYMBOL, history)
    finally:
        store.symbol_data.pop(SYMBOL, None)


def tick(price, volume, quantity=1, minute=0):
    return dict(symbol=SYMBOL, ltp=price, high=max(221, price), low=219,
                open=220, prev_close=220, volume=volume, ltq=quantity,
                timestamp=OPEN.timestamp() + 60 * minute)


def test_store_bootstrap_and_public_payloads(stock):
    update_all_indicators(stock.indicators, tick(221, 100))
    for payload in (store.get_snapshot()[0], store.build_delta(stock),
                    asyncio.run(main.get_symbol(SYMBOL))):
        assert payload["indicators"]["vwap"] == 221
        assert all(not key.startswith("_") for key in payload["indicators"])
        json.dumps(payload, allow_nan=False)


@pytest.mark.parametrize("bars", [0, 14, 22, 240])
def test_daily_indicators_equal_one_appended_bar(history, bars):
    history = history[len(history) - bars:]
    indicators = init_indicators_from_history(history)
    for price in [219, 220, 221] * 10:
        update_all_indicators(indicators, tick(price, 100), candle_close=True)
    update_all_indicators(indicators, tick(224, 1700))
    expected = init_indicators_from_history(
        np.vstack([history, [MIDNIGHT_MS, 220, 224, 219, 224, 1700]])
    )
    for key in ("ema9", "ema21", "ema50", "ema200", "rsi14", "atr14",
                "adx14", "bb_upper", "bb_mid", "bb_lower"):
        assert indicators[key] == pytest.approx(expected[key], nan_ok=True), key
    assert indicators["vol_20d_avg"] == (1000 if bars else 0)


def test_day_volume_and_incremental_vwap(stock):
    indicators = stock.indicators
    update_all_indicators(indicators, tick(220, 1500, 3))
    assert indicators["vol_ratio"] == 1.5
    update_all_indicators(indicators, tick(224, 1700, 1))
    assert indicators["vol_ratio"] == 1.7
    assert indicators["vwap"] == 221
    update_all_indicators(indicators, tick(224, 1700, 1))
    assert indicators["vwap"] == 221
    assert indicators["_vwap_state"]["cum_vol"] == 4


def test_zero_historical_volume_cannot_trigger_surge(history):
    history[:, 5] = 0
    indicators = init_indicators_from_history(history)
    update_all_indicators(indicators, tick(221, 100))
    assert indicators["vol_ratio"] == 0
    update_all_indicators(indicators, tick(221, 100))
    assert indicators["_vwap_state"]["cum_vol"] == 1


def run_scheduler(monkeypatch, *times):
    # Run one scheduler iteration for each synthetic clock reading.
    clock = iter(times)
    monkeypatch.setattr(main, "_now_ist", lambda: times[0] - timedelta(minutes=1))

    async def advance(_seconds):
        now = next(clock, None)
        if now is None:
            raise asyncio.CancelledError
        monkeypatch.setattr(main, "_now_ist", lambda: now)

    monkeypatch.setattr(main.asyncio, "sleep", advance)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(main.eod_refresh_scheduler())


@pytest.mark.parametrize("wake_minute", [14, 15])
def test_0914_resets_session_vwap(stock, monkeypatch, wake_minute):
    ws_manager.update_candles(stock, tick(220, 800))
    ws_manager.update_candles(stock, tick(220, 900, minute=1))
    assert stock.intraday_candles and stock.partial_candles
    update_all_indicators(stock.indicators, tick(220, 900, 100))
    run_scheduler(monkeypatch, OPEN.replace(minute=13), OPEN.replace(minute=wake_minute))
    assert stock.indicators["_vwap_state"] == {"cum_vol": 0, "cum_tpv": 0}
    assert stock.indicators["vwap"] == 0
    assert not stock.intraday_candles and not stock.partial_candles
    update_all_indicators(stock.indicators, tick(222, 2, 2))
    assert stock.indicators["vwap"] == 222


def test_partial_cache_and_overnight_rollover(stock, history, tmp_path, monkeypatch):
    monkeypatch.setattr(loader, "CACHE_DIR", tmp_path)
    monkeypatch.setattr(loader, "_now_ist", lambda: OPEN)
    monkeypatch.setattr(loader, "_is_cache_fresh", lambda path: True)
    monkeypatch.setattr(loader, "_INTER_REQUEST_SLEEP", 0)
    partial = [MIDNIGHT_MS, 220, 222, 219, 221, 100]
    loader._save_parquet(np.vstack([history, partial]), loader._cache_path(SYMBOL))
    final = [MIDNIGHT_MS, 220, 224, 219, 224, 2000]
    fresh = np.vstack([history[-1], final])
    monkeypatch.setattr(loader, "_fetch_candles", AsyncMock(return_value=fresh))
    loaded = asyncio.run(loader.load_all_historical([SYMBOL]))
    np.testing.assert_array_equal(loaded[SYMBOL], history)

    completed = asyncio.run(loader.refresh_eod([SYMBOL]))
    np.testing.assert_array_equal(completed[SYMBOL], np.vstack([history, final]))
    monkeypatch.setattr(main, "refresh_eod", AsyncMock(return_value=completed))
    run_scheduler(monkeypatch, OPEN.replace(hour=15, minute=35),
                  OPEN + timedelta(days=1, minutes=-1))
    assert stock.indicators["vol_20d_avg"] == 1050
    assert stock.indicators["_rsi_state"]["prev_close"] == 224


def test_router_matches_stock_across_minute_boundary(stock, monkeypatch):
    manager = ws_manager.WSManager()
    monkeypatch.setattr(ws_manager, "manager", manager)

    async def route():
        queue = asyncio.Queue()
        router = asyncio.create_task(ws_manager.tick_router(queue))
        try:
            await queue.put(tick(220, 1000))
            await asyncio.wait_for(queue.join(), timeout=2)
            assert not stock.screener_match
            await queue.put(tick(221, 1700, minute=1))
            await asyncio.wait_for(queue.join(), timeout=2)
            assert stock.screener_match
            delta = manager.delta_buffer[-1]
            assert delta["screener_match"] is True
            for row in (delta, store.get_snapshot()[0]):
                assert row["vol_ratio"] == 1.7
                assert row["vwap"] == 220.5
                assert row["rsi14"] == stock.indicators["rsi14"]
            matches = await main.screener_matches()
            assert [match["symbol"] for match in matches] == [SYMBOL]
            assert matches[0]["indicators"]["vol_ratio"] == 1.7
            json.dumps(matches, allow_nan=False)
        finally:
            router.cancel()
            with suppress(asyncio.CancelledError):
                await router

    asyncio.run(route())
