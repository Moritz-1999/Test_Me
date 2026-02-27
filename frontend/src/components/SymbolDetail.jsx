import React, { useEffect, useRef, useState, useCallback } from 'react'
import { createChart, CandlestickSeries } from 'lightweight-charts'

const BASE_URL = ''   // relative, proxied through Vite → FastAPI
const REFRESH_MS = 2_000
const CHART_CANDLE_COUNT = 50
const CHART_HEIGHT = 200

// ─── Loading Skeleton ────────────────────────────────────────────────────────

function Skeleton({ className = '' }) {
  return (
    <div
      className={`animate-pulse bg-slate-700 rounded ${className}`}
      aria-hidden="true"
    />
  )
}

// ─── Indicator Grid ──────────────────────────────────────────────────────────

function IndicatorCell({ label, value, color }) {
  return (
    <div className="flex flex-col px-2 py-1.5 bg-slate-800 rounded border border-slate-700">
      <span className="text-xs text-slate-500 mb-0.5">{label}</span>
      <span className={`text-sm font-mono font-medium ${color ?? 'text-slate-200'}`}>
        {value ?? '—'}
      </span>
    </div>
  )
}

function fmt(val, dp = 2) {
  if (val == null || isNaN(val)) return '—'
  return Number(val).toFixed(dp)
}

function fmtPct(val) {
  if (val == null || isNaN(val)) return '—'
  const n = Number(val)
  return `${n >= 0 ? '+' : ''}${n.toFixed(2)}%`
}

function changePctColor(val) {
  if (val == null) return 'text-slate-400'
  return Number(val) > 0 ? 'text-green-400' : Number(val) < 0 ? 'text-red-400' : 'text-slate-400'
}

function rsiColor(val) {
  if (val == null) return 'text-slate-400'
  const n = Number(val)
  if (n > 70) return 'text-red-400'
  if (n >= 50) return 'text-green-400'
  return 'text-slate-400'
}

function adxColor(val) {
  if (val == null) return 'text-slate-400'
  return Number(val) > 25 ? 'text-green-400' : 'text-slate-400'
}

function volRatioColor(val) {
  if (val == null) return 'text-slate-400'
  const n = Number(val)
  if (n >= 2) return 'text-green-400'
  if (n >= 1) return 'text-yellow-400'
  return 'text-slate-400'
}

// ─── Candle Table ─────────────────────────────────────────────────────────────

function CandleTable({ candles }) {
  if (!candles || candles.length === 0) {
    return <p className="text-slate-500 text-xs px-2">No candle data available.</p>
  }
  const rows = [...candles].reverse().slice(0, 10)
  return (
    <table className="w-full text-xs font-mono border-collapse">
      <thead>
        <tr className="text-slate-500 border-b border-slate-700">
          <th className="text-left py-1 px-1 font-medium">Time</th>
          <th className="text-right py-1 px-1 font-medium">O</th>
          <th className="text-right py-1 px-1 font-medium">H</th>
          <th className="text-right py-1 px-1 font-medium">L</th>
          <th className="text-right py-1 px-1 font-medium">C</th>
          <th className="text-right py-1 px-1 font-medium">Vol</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((c, i) => {
          const isGreen = c.close >= c.open
          return (
            <tr
              key={c.ts ?? i}
              className="border-b border-slate-800 hover:bg-slate-800 transition-colors"
            >
              <td className="py-0.5 px-1 text-slate-400">
                {c.ts ? new Date(c.ts * 1000).toLocaleTimeString('en-IN', {
                  hour: '2-digit', minute: '2-digit', hour12: false,
                  timeZone: 'Asia/Kolkata'
                }) : '—'}
              </td>
              <td className="py-0.5 px-1 text-right text-slate-300">{fmt(c.open)}</td>
              <td className="py-0.5 px-1 text-right text-green-400">{fmt(c.high)}</td>
              <td className="py-0.5 px-1 text-right text-red-400">{fmt(c.low)}</td>
              <td className={`py-0.5 px-1 text-right font-medium ${isGreen ? 'text-green-400' : 'text-red-400'}`}>
                {fmt(c.close)}
              </td>
              <td className="py-0.5 px-1 text-right text-slate-400">
                {c.volume >= 1_00_000
                  ? (c.volume / 1_00_000).toFixed(1) + 'L'
                  : c.volume >= 1_000
                  ? (c.volume / 1_000).toFixed(0) + 'K'
                  : c.volume}
              </td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

// ─── Lightweight Chart ────────────────────────────────────────────────────────

function PriceChart({ candles }) {
  const chartContainerRef = useRef(null)
  const chartRef = useRef(null)
  const seriesRef = useRef(null)

  useEffect(() => {
    if (!chartContainerRef.current) return

    const chart = createChart(chartContainerRef.current, {
      height: CHART_HEIGHT,
      layout: {
        background: { color: '#0f172a' },
        textColor: '#64748b',
      },
      grid: {
        vertLines: { color: '#1e293b' },
        horzLines: { color: '#1e293b' },
      },
      crosshair: {
        vertLine: { color: '#475569', width: 1 },
        horzLine: { color: '#475569', width: 1 },
      },
      rightPriceScale: {
        borderColor: '#334155',
        textColor: '#64748b',
      },
      timeScale: {
        borderColor: '#334155',
        timeVisible: true,
        secondsVisible: false,
      },
      handleScroll: true,
      handleScale: true,
    })

    const series = chart.addSeries(CandlestickSeries, {
      upColor: '#22c55e',
      downColor: '#ef4444',
      borderUpColor: '#22c55e',
      borderDownColor: '#ef4444',
      wickUpColor: '#22c55e',
      wickDownColor: '#ef4444',
    })

    chartRef.current = chart
    seriesRef.current = series

    return () => {
      chart.remove()
      chartRef.current = null
      seriesRef.current = null
    }
  }, [])

  // Update data when candles change
  useEffect(() => {
    if (!seriesRef.current || !candles || candles.length === 0) return
    const chartCandles = candles
      .slice(-CHART_CANDLE_COUNT)
      .map((c) => ({
        time: c.ts,
        open: c.open,
        high: c.high,
        low: c.low,
        close: c.close,
      }))
      .sort((a, b) => a.time - b.time)
    seriesRef.current.setData(chartCandles)
    chartRef.current?.timeScale().fitContent()
  }, [candles])

  // Resize observer
  useEffect(() => {
    if (!chartContainerRef.current || !chartRef.current) return
    const observer = new ResizeObserver((entries) => {
      const { width } = entries[0].contentRect
      chartRef.current?.applyOptions({ width })
    })
    observer.observe(chartContainerRef.current)
    return () => observer.disconnect()
  }, [])

  return (
    <div
      ref={chartContainerRef}
      style={{ height: CHART_HEIGHT, width: '100%' }}
      className="rounded overflow-hidden"
    />
  )
}

// ─── Rule Results ─────────────────────────────────────────────────────────────

function RuleResults({ rules, symbolData }) {
  if (!rules || rules.length === 0) {
    return <p className="text-slate-500 text-xs">No rules configured.</p>
  }
  return (
    <div className="flex flex-wrap gap-1.5">
      {rules.map((rule) => {
        // Backend may provide per-symbol rule pass/fail in `symbolData.rule_results`
        const result = symbolData?.rule_results?.[rule.id] ?? symbolData?.rule_results?.[rule.name]
        const passed = result === true || result === 1
        const failed = result === false || result === 0
        return (
          <div
            key={rule.id ?? rule.name}
            className={`flex items-center gap-1 px-2 py-0.5 rounded text-xs border ${
              passed
                ? 'border-green-700 bg-green-900/30 text-green-300'
                : failed
                ? 'border-red-700 bg-red-900/20 text-red-400'
                : 'border-slate-700 bg-slate-800 text-slate-400'
            }`}
          >
            <span>{passed ? '✓' : failed ? '✗' : '·'}</span>
            <span>{rule.name ?? rule.id ?? 'Unknown rule'}</span>
          </div>
        )
      })}
    </div>
  )
}

// ─── SymbolDetail ─────────────────────────────────────────────────────────────

/**
 * @param {{ symbol: string, onClose: () => void }} props
 */
export default function SymbolDetail({ symbol, onClose }) {
  const [data, setData] = useState(null)
  const [rules, setRules] = useState([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)
  const refreshTimerRef = useRef(null)
  const mountedRef = useRef(true)

  const fetchData = useCallback(async () => {
    if (!symbol) return
    try {
      const res = await fetch(`${BASE_URL}/symbol/${encodeURIComponent(symbol)}`)
      if (!res.ok) throw new Error(`HTTP ${res.status}`)
      const json = await res.json()
      if (mountedRef.current) {
        setData(json)
        setError(null)
        setLoading(false)
      }
    } catch (err) {
      if (mountedRef.current) {
        setError(err.message)
        setLoading(false)
      }
    }
  }, [symbol])

  const fetchRules = useCallback(async () => {
    try {
      const res = await fetch(`${BASE_URL}/screener/rules`)
      if (!res.ok) return
      const json = await res.json()
      if (mountedRef.current) {
        setRules(Array.isArray(json) ? json : (json.rules ?? []))
      }
    } catch {
      // rules are optional; silently ignore
    }
  }, [])

  useEffect(() => {
    mountedRef.current = true
    setLoading(true)
    setData(null)
    setError(null)

    fetchData()
    fetchRules()

    refreshTimerRef.current = setInterval(fetchData, REFRESH_MS)

    return () => {
      mountedRef.current = false
      clearInterval(refreshTimerRef.current)
    }
  }, [fetchData, fetchRules])

  // ── Render loading state ──
  if (loading) {
    return (
      <div className="flex flex-col h-full bg-slate-900 border-l border-slate-700 p-4 gap-3">
        <div className="flex items-center justify-between">
          <Skeleton className="h-5 w-24" />
          <button
            onClick={onClose}
            className="text-slate-400 hover:text-slate-200 transition-colors text-lg leading-none"
            aria-label="Close"
          >
            ✕
          </button>
        </div>
        <Skeleton className="h-10 w-full" />
        <div className="grid grid-cols-2 gap-2">
          {Array.from({ length: 12 }).map((_, i) => <Skeleton key={i} className="h-10 w-full" />)}
        </div>
        <Skeleton className="h-8 w-full" />
        <Skeleton className={`w-full`} style={{ height: CHART_HEIGHT }} />
      </div>
    )
  }

  // ── Render error state ──
  if (error) {
    return (
      <div className="flex flex-col h-full bg-slate-900 border-l border-slate-700 p-4">
        <div className="flex items-center justify-between mb-4">
          <span className="text-slate-300 font-semibold">{symbol}</span>
          <button
            onClick={onClose}
            className="text-slate-400 hover:text-slate-200 transition-colors text-lg"
            aria-label="Close"
          >
            ✕
          </button>
        </div>
        <div className="bg-red-900/20 border border-red-800 rounded p-3 text-red-400 text-sm">
          Failed to load data: {error}
        </div>
      </div>
    )
  }

  const candles = data?.candles ?? data?.intraday_candles ?? []
  const indicators = data?.indicators ?? data ?? {}

  return (
    <div className="flex flex-col h-full bg-slate-900 border-l border-slate-700 overflow-y-auto">
      {/* ── Header ── */}
      <div className="flex items-start justify-between px-4 pt-4 pb-2 border-b border-slate-700 sticky top-0 bg-slate-900 z-10">
        <div className="flex flex-col">
          <div className="flex items-center gap-2">
            <span className="text-slate-100 font-bold text-base tracking-wide">{symbol}</span>
            {data?.screener_match && (
              <span className="text-green-400 text-xs border border-green-700 rounded px-1 py-0.5 bg-green-900/30">
                ● Match
              </span>
            )}
          </div>
          <div className="flex items-baseline gap-2 mt-1">
            <span className="text-white font-mono text-2xl font-bold">
              ₹{fmt(indicators.ltp)}
            </span>
            <span className={`font-mono text-sm font-medium ${changePctColor(indicators.change_pct)}`}>
              {fmtPct(indicators.change_pct)}
            </span>
          </div>
          {indicators.prev_close != null && (
            <span className="text-slate-500 text-xs mt-0.5">
              Prev Close: ₹{fmt(indicators.prev_close)}
            </span>
          )}
        </div>
        <button
          onClick={onClose}
          className="text-slate-400 hover:text-slate-200 transition-colors text-xl leading-none mt-1 ml-2 flex-shrink-0"
          aria-label="Close detail panel"
        >
          ✕
        </button>
      </div>

      <div className="flex flex-col gap-4 px-4 py-3">
        {/* ── Price Chart ── */}
        {candles.length > 0 && (
          <div>
            <h3 className="text-slate-400 text-xs font-medium uppercase tracking-wider mb-2">
              Price Chart (1-min)
            </h3>
            <PriceChart candles={candles} />
          </div>
        )}

        {/* ── Indicators ── */}
        <div>
          <h3 className="text-slate-400 text-xs font-medium uppercase tracking-wider mb-2">
            Indicators
          </h3>
          <div className="grid grid-cols-2 gap-1.5">
            <IndicatorCell label="EMA9"     value={fmt(indicators.ema9)}     color="text-slate-200" />
            <IndicatorCell label="EMA21"    value={fmt(indicators.ema21)}    color="text-slate-200" />
            <IndicatorCell label="EMA50"    value={fmt(indicators.ema50)}    color="text-slate-200" />
            <IndicatorCell label="EMA200"   value={fmt(indicators.ema200)}   color="text-slate-400" />
            <IndicatorCell label="RSI 14"   value={fmt(indicators.rsi14, 1)} color={rsiColor(indicators.rsi14)} />
            <IndicatorCell label="VWAP"     value={fmt(indicators.vwap)}     color="text-slate-200" />
            <IndicatorCell label="ATR 14"   value={fmt(indicators.atr14)}    color="text-slate-200" />
            <IndicatorCell label="ADX 14"   value={fmt(indicators.adx14, 1)} color={adxColor(indicators.adx14)} />
            <IndicatorCell label="BB Upper" value={fmt(indicators.bb_upper ?? indicators.bbands_upper)} color="text-slate-200" />
            <IndicatorCell label="BB Mid"   value={fmt(indicators.bb_mid   ?? indicators.bbands_mid)}   color="text-slate-200" />
            <IndicatorCell label="BB Lower" value={fmt(indicators.bb_lower ?? indicators.bbands_lower)} color="text-slate-200" />
            <IndicatorCell label="Vol Ratio"
              value={indicators.vol_ratio != null ? fmt(indicators.vol_ratio, 1) + 'x' : '—'}
              color={volRatioColor(indicators.vol_ratio)}
            />
            <IndicatorCell
              label="Vol 20d Avg"
              value={
                indicators.vol_20d_avg != null
                  ? indicators.vol_20d_avg >= 1_00_000
                    ? (indicators.vol_20d_avg / 1_00_000).toFixed(1) + 'L'
                    : indicators.vol_20d_avg >= 1_000
                    ? (indicators.vol_20d_avg / 1_000).toFixed(0) + 'K'
                    : String(indicators.vol_20d_avg)
                  : '—'
              }
              color="text-slate-400"
            />
            <IndicatorCell
              label="VWAP Dev%"
              value={fmtPct(indicators.vwap_dev)}
              color={changePctColor(indicators.vwap_dev)}
            />
          </div>
        </div>

        {/* ── Rule Results ── */}
        {(rules.length > 0 || data?.rule_results) && (
          <div>
            <h3 className="text-slate-400 text-xs font-medium uppercase tracking-wider mb-2">
              Screener Rules
            </h3>
            <RuleResults rules={rules} symbolData={data} />
          </div>
        )}

        {/* ── Recent Candles Table ── */}
        <div>
          <h3 className="text-slate-400 text-xs font-medium uppercase tracking-wider mb-2">
            Recent Candles (1-min)
          </h3>
          <CandleTable candles={candles} />
        </div>
      </div>
    </div>
  )
}
