import React, { useState, useCallback } from 'react'
import 'ag-grid-community/styles/ag-grid.css'
import 'ag-grid-community/styles/ag-theme-alpine.css'
import Header from './components/Header'
import ScreenerGrid from './components/ScreenerGrid'
import SymbolDetail from './components/SymbolDetail'

/**
 * Main application component.
 *
 * Layout:
 * ┌─────────────────────────────────────────────────┐
 * │  Header (fixed top, 48px)                       │
 * ├──────────────────────────────┬──────────────────┤
 * │  ScreenerGrid (fills rest)   │ SymbolDetail     │
 * │                              │ (380px, right,   │
 * │                              │  if selected)    │
 * └──────────────────────────────┴──────────────────┘
 *
 * ScreenerGrid owns the WebSocket via useScreenerWS hook,
 * but it needs to surface `connected` and `stats` up to Header.
 * We solve this by lifting WS state: ScreenerGrid accepts an optional
 * `onStatsUpdate` callback which it calls whenever stats change.
 */

const DETAIL_PANEL_WIDTH = 380

export default function App() {
  const [selectedSymbol, setSelectedSymbol] = useState(null)
  const [wsState, setWsState] = useState({
    connected: false,
    stats: { total_ticks: 0, matched_symbols: 0, total_symbols: 0 },
    reconnectCount: 0,
  })

  const handleSymbolSelect = useCallback((symbol) => {
    setSelectedSymbol(symbol)
  }, [])

  const handleDetailClose = useCallback(() => {
    setSelectedSymbol(null)
  }, [])

  const handleWsStateChange = useCallback((newState) => {
    setWsState(newState)
  }, [])

  return (
    <div className="flex flex-col h-screen bg-slate-900 text-slate-200 overflow-hidden">
      {/* ── Top Navigation Bar ── */}
      <Header
        connected={wsState.connected}
        stats={wsState.stats}
        reconnectCount={wsState.reconnectCount}
      />

      {/* ── Main Content Area ── */}
      <div className="flex flex-1 min-h-0 overflow-hidden">
        {/* ── Screener Grid (fills available width) ── */}
        <div
          className="flex-1 min-w-0 overflow-hidden"
          style={selectedSymbol ? { width: `calc(100% - ${DETAIL_PANEL_WIDTH}px)` } : {}}
        >
          <ScreenerGrid
            onSymbolSelect={handleSymbolSelect}
            onWsStateChange={handleWsStateChange}
          />
        </div>

        {/* ── Symbol Detail Panel (right side, conditional) ── */}
        {selectedSymbol && (
          <div
            className="flex-shrink-0 overflow-hidden border-l border-slate-700"
            style={{ width: DETAIL_PANEL_WIDTH }}
          >
            <SymbolDetail
              symbol={selectedSymbol}
              onClose={handleDetailClose}
            />
          </div>
        )}
      </div>
    </div>
  )
}
