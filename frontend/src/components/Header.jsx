import React, { useState, useEffect } from 'react'

// IST offset: UTC+5:30
const IST_OFFSET_MS = 5.5 * 60 * 60 * 1000

/** Returns a Date object shifted to IST */
function nowIST() {
  const utc = Date.now()
  return new Date(utc + IST_OFFSET_MS)
}

/** Format HH:MM:SS in IST */
function formatIST(date) {
  const h = String(date.getUTCHours()).padStart(2, '0')
  const m = String(date.getUTCMinutes()).padStart(2, '0')
  const s = String(date.getUTCSeconds()).padStart(2, '0')
  return `${h}:${m}:${s}`
}

/** Format DD Mon YYYY */
function formatDateIST(date) {
  return date.toLocaleDateString('en-IN', {
    day: '2-digit', month: 'short', year: 'numeric', timeZone: 'UTC',
  })
}

/**
 * Determine market status based on IST time.
 * Pre-Open: 09:00–09:15
 * Market Open: 09:15–15:30
 * Closed: otherwise
 */
function getMarketStatus(istDate) {
  const totalMinutes = istDate.getUTCHours() * 60 + istDate.getUTCMinutes()
  const PREOPEN_START = 9 * 60        // 09:00
  const MARKET_OPEN   = 9 * 60 + 15  // 09:15
  const MARKET_CLOSE  = 15 * 60 + 30 // 15:30

  if (totalMinutes >= PREOPEN_START && totalMinutes < MARKET_OPEN) {
    return { label: 'PRE-OPEN', color: 'text-yellow-400', bg: 'bg-yellow-900/30 border-yellow-700' }
  }
  if (totalMinutes >= MARKET_OPEN && totalMinutes < MARKET_CLOSE) {
    return { label: 'MARKET OPEN', color: 'text-green-400', bg: 'bg-green-900/30 border-green-700' }
  }
  return { label: 'MARKET CLOSED', color: 'text-red-400', bg: 'bg-red-900/20 border-red-800' }
}

/** Format a large number compactly */
function formatCount(n) {
  if (n == null) return '0'
  if (n >= 1_00_00_000) return (n / 1_00_00_000).toFixed(1) + 'Cr'
  if (n >= 1_00_000) return (n / 1_00_000).toFixed(1) + 'L'
  if (n >= 1_000) return (n / 1_000).toFixed(0) + 'K'
  return String(n)
}

/**
 * Top navigation bar.
 *
 * @param {{
 *   connected: boolean,
 *   stats: { total_ticks: number, matched_symbols: number, total_symbols: number },
 *   reconnectCount: number,
 * }} props
 */
export default function Header({ connected, stats, reconnectCount }) {
  const [istDate, setIstDate] = useState(nowIST)

  useEffect(() => {
    const timer = setInterval(() => setIstDate(nowIST()), 1000)
    return () => clearInterval(timer)
  }, [])

  const marketStatus = getMarketStatus(istDate)
  const timeStr = formatIST(istDate)
  const dateStr = formatDateIST(istDate)

  const totalSymbols  = stats?.total_symbols  ?? 0
  const matchedSymbols = stats?.matched_symbols ?? 0
  const totalTicks    = stats?.total_ticks     ?? 0

  return (
    <header
      className="flex items-center justify-between px-4 h-12 bg-slate-900 border-b border-slate-700 flex-shrink-0"
      style={{ minWidth: 0 }}
    >
      {/* ── Left: App title ── */}
      <div className="flex items-center gap-2 flex-shrink-0">
        <span className="text-slate-100 font-bold text-base tracking-tight whitespace-nowrap">
          ⚡ Intraday Screener
        </span>
        <span className="hidden sm:block text-slate-600 text-xs">|</span>
        <span className="hidden sm:block text-slate-500 text-xs">NSE</span>
      </div>

      {/* ── Center: Clock + Market Status ── */}
      <div className="flex items-center gap-2 mx-4 min-w-0">
        <div className="flex flex-col items-center">
          <span className="font-mono text-slate-200 text-sm font-semibold tabular-nums leading-tight">
            {timeStr}
          </span>
          <span className="text-slate-600 text-xs leading-tight">{dateStr} IST</span>
        </div>
        <span
          className={`text-xs font-semibold px-2 py-0.5 rounded border whitespace-nowrap ${marketStatus.bg} ${marketStatus.color}`}
        >
          {marketStatus.label}
        </span>
      </div>

      {/* ── Right: Stats + WS status ── */}
      <div className="flex items-center gap-3 flex-shrink-0">
        {/* Symbols count */}
        <div className="flex flex-col items-end">
          <span className="text-slate-500 text-xs leading-none">Symbols</span>
          <span className="text-slate-200 font-mono font-semibold text-sm tabular-nums leading-tight">
            {totalSymbols}
          </span>
        </div>

        {/* Matched count */}
        <div className="flex flex-col items-end">
          <span className="text-slate-500 text-xs leading-none">Matched</span>
          <span className="text-green-400 font-mono font-semibold text-sm tabular-nums leading-tight">
            {matchedSymbols}
          </span>
        </div>

        {/* Total ticks */}
        <div className="flex flex-col items-end">
          <span className="text-slate-500 text-xs leading-none">Ticks</span>
          <span className="text-slate-300 font-mono font-semibold text-sm tabular-nums leading-tight">
            {formatCount(totalTicks)}
          </span>
        </div>

        {/* WS connection indicator */}
        <div className="flex items-center gap-1.5 ml-1">
          <span
            className={`inline-block w-2 h-2 rounded-full flex-shrink-0 ${
              connected ? 'bg-green-400 shadow-[0_0_6px_rgba(34,197,94,0.7)]' : 'bg-red-500'
            }`}
          />
          <span className={`text-xs font-medium ${connected ? 'text-green-400' : 'text-red-400'}`}>
            {connected ? 'Live' : `Reconnecting${reconnectCount > 0 ? ` #${reconnectCount}` : '…'}`}
          </span>
        </div>
      </div>
    </header>
  )
}
