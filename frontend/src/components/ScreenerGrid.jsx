import React, { useRef, useMemo, useCallback, useEffect } from 'react'
import { AgGridReact } from '@ag-grid-community/react'
import { ClientSideRowModelModule } from 'ag-grid-community'
import 'ag-grid-community/styles/ag-grid.css'
import 'ag-grid-community/styles/ag-theme-alpine.css'
import { useScreenerWS } from '../hooks/useScreenerWS'

// ─── Formatters ──────────────────────────────────────────────────────────────

/** Format a number in Indian lakh/crore notation */
function formatIndianVolume(val) {
  if (val == null || isNaN(val)) return '—'
  const n = Number(val)
  if (n >= 1_00_00_000) return (n / 1_00_00_000).toFixed(2) + ' Cr'
  if (n >= 1_00_000) return (n / 1_00_000).toFixed(2) + ' L'
  if (n >= 1_000) return (n / 1_000).toFixed(1) + 'K'
  return n.toFixed(0)
}

function fmt2dp(val) {
  if (val == null || isNaN(val)) return '—'
  return Number(val).toFixed(2)
}

// ─── Cell Renderers ──────────────────────────────────────────────────────────

/** Bold symbol name */
function SymbolRenderer({ value }) {
  return (
    <span style={{ fontWeight: 700, letterSpacing: '0.02em', color: '#e2e8f0' }}>
      {value ?? '—'}
    </span>
  )
}

/** Change % with arrow and color */
function ChangePctRenderer({ value }) {
  if (value == null || isNaN(value)) return <span style={{ color: '#64748b' }}>—</span>
  const n = Number(value)
  const color = n > 0 ? '#22c55e' : n < 0 ? '#ef4444' : '#94a3b8'
  const arrow = n > 0 ? '▲' : n < 0 ? '▼' : ''
  return (
    <span style={{ color, fontWeight: 600 }}>
      {arrow} {Math.abs(n).toFixed(2)}%
    </span>
  )
}

/** Volume in Indian lakhs/crores */
function VolumeRenderer({ value }) {
  return <span style={{ color: '#cbd5e1' }}>{formatIndianVolume(value)}</span>
}

/** Vol ratio: "2.4x" colored by thresholds */
function VolRatioRenderer({ value }) {
  if (value == null || isNaN(value)) return <span style={{ color: '#475569' }}>—</span>
  const n = Number(value)
  let color = '#64748b'
  if (n >= 2) color = '#22c55e'
  else if (n >= 1) color = '#f59e0b'
  return (
    <span style={{ color, fontWeight: 600 }}>
      {n.toFixed(1)}x
    </span>
  )
}

/** VWAP deviation % with +/- color */
function VwapDevRenderer({ value }) {
  if (value == null || isNaN(value)) return <span style={{ color: '#64748b' }}>—</span>
  const n = Number(value)
  const color = n > 0 ? '#22c55e' : n < 0 ? '#ef4444' : '#94a3b8'
  return (
    <span style={{ color }}>
      {n > 0 ? '+' : ''}{n.toFixed(2)}%
    </span>
  )
}

/** RSI colored by zone */
function RsiRenderer({ value }) {
  if (value == null || isNaN(value)) return <span style={{ color: '#64748b' }}>—</span>
  const n = Number(value)
  let color = '#64748b'
  if (n > 70) color = '#ef4444'
  else if (n >= 50) color = '#22c55e'
  return <span style={{ color, fontWeight: 600 }}>{n.toFixed(1)}</span>
}

/** ADX colored: >25 green, else gray */
function AdxRenderer({ value }) {
  if (value == null || isNaN(value)) return <span style={{ color: '#64748b' }}>—</span>
  const n = Number(value)
  const color = n > 25 ? '#22c55e' : '#64748b'
  return <span style={{ color, fontWeight: 600 }}>{n.toFixed(1)}</span>
}

/** Screener match: green dot or empty */
function MatchRenderer({ value }) {
  if (!value) return null
  return (
    <span
      style={{
        color: '#22c55e',
        fontSize: '18px',
        lineHeight: 1,
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        height: '100%',
      }}
      title="Screener match"
    >
      ●
    </span>
  )
}

// ─── Column Definitions ──────────────────────────────────────────────────────

function buildColumnDefs() {
  return [
    {
      field: 'symbol',
      headerName: 'Symbol',
      width: 130,
      pinned: 'left',
      cellRenderer: SymbolRenderer,
      sort: 'asc',
    },
    {
      field: 'ltp',
      headerName: 'LTP ₹',
      width: 90,
      valueFormatter: (p) => fmt2dp(p.value),
      enableCellChangeFlash: true,
      cellStyle: { color: '#e2e8f0', textAlign: 'right' },
      type: 'numericColumn',
    },
    {
      field: 'change_pct',
      headerName: 'Chg%',
      width: 80,
      cellRenderer: ChangePctRenderer,
      type: 'numericColumn',
    },
    {
      field: 'volume',
      headerName: 'Volume',
      width: 100,
      cellRenderer: VolumeRenderer,
      type: 'numericColumn',
    },
    {
      field: 'vol_ratio',
      headerName: 'Vol Ratio',
      width: 85,
      cellRenderer: VolRatioRenderer,
      type: 'numericColumn',
    },
    {
      field: 'vwap',
      headerName: 'VWAP',
      width: 80,
      valueFormatter: (p) => fmt2dp(p.value),
      cellStyle: { color: '#94a3b8', textAlign: 'right' },
      type: 'numericColumn',
    },
    {
      field: 'vwap_dev',
      headerName: 'VWAP Dev%',
      width: 95,
      cellRenderer: VwapDevRenderer,
      type: 'numericColumn',
    },
    {
      field: 'ema9',
      headerName: 'EMA9',
      width: 80,
      valueFormatter: (p) => fmt2dp(p.value),
      cellStyle: { color: '#94a3b8', textAlign: 'right' },
      type: 'numericColumn',
    },
    {
      field: 'ema21',
      headerName: 'EMA21',
      width: 80,
      valueFormatter: (p) => fmt2dp(p.value),
      cellStyle: { color: '#94a3b8', textAlign: 'right' },
      type: 'numericColumn',
    },
    {
      field: 'rsi14',
      headerName: 'RSI',
      width: 65,
      cellRenderer: RsiRenderer,
      type: 'numericColumn',
    },
    {
      field: 'atr14',
      headerName: 'ATR',
      width: 70,
      valueFormatter: (p) => fmt2dp(p.value),
      cellStyle: { color: '#94a3b8', textAlign: 'right' },
      type: 'numericColumn',
    },
    {
      field: 'adx14',
      headerName: 'ADX',
      width: 65,
      cellRenderer: AdxRenderer,
      type: 'numericColumn',
    },
    {
      field: 'screener_match',
      headerName: '✓ Match',
      width: 70,
      cellRenderer: MatchRenderer,
      sortable: true,
      filter: false,
      cellStyle: { display: 'flex', alignItems: 'center', justifyContent: 'center' },
    },
  ]
}

// ─── Row Class Rules ──────────────────────────────────────────────────────────

const ROW_CLASS_RULES = {
  'screener-matched-row': (params) => params.data && params.data.screener_match === true,
}

// ─── ScreenerGrid ─────────────────────────────────────────────────────────────

/**
 * @param {{
 *   onSymbolSelect: (symbol: string) => void,
 *   onWsStateChange?: (state: { connected: boolean, stats: object, reconnectCount: number }) => void,
 * }} props
 */
export default function ScreenerGrid({ onSymbolSelect, onWsStateChange }) {
  const gridRef = useRef(null)
  const { connected, stats, reconnectCount } = useScreenerWS(gridRef)

  // Lift WS state up to App when it changes
  useEffect(() => {
    if (onWsStateChange) {
      onWsStateChange({ connected, stats, reconnectCount })
    }
  }, [connected, stats, reconnectCount, onWsStateChange])

  const columnDefs = useMemo(() => buildColumnDefs(), [])

  const defaultColDef = useMemo(
    () => ({
      sortable: true,
      resizable: true,
      filter: true,
      suppressMovable: false,
      cellStyle: { display: 'flex', alignItems: 'center' },
    }),
    []
  )

  const getRowId = useCallback((params) => params.data.symbol, [])

  const onRowClicked = useCallback(
    (event) => {
      if (event.data && event.data.symbol && onSymbolSelect) {
        onSymbolSelect(event.data.symbol)
      }
    },
    [onSymbolSelect]
  )

  const rowCount = stats.total_symbols ?? 0
  const matchedCount = stats.matched_symbols ?? 0

  return (
    <div className="flex flex-col h-full bg-slate-900">
      {/* Grid */}
      <div className="flex-1 ag-theme-alpine" style={{ width: '100%', minHeight: 0 }}>
        <style>{`
          .screener-matched-row {
            border-left: 3px solid #22c55e !important;
            background-color: rgba(34, 197, 94, 0.05) !important;
          }
          .screener-matched-row:hover {
            background-color: rgba(34, 197, 94, 0.10) !important;
          }
          .ag-row {
            cursor: pointer;
          }
        `}</style>
        <AgGridReact
          ref={gridRef}
          modules={[ClientSideRowModelModule]}
          columnDefs={columnDefs}
          defaultColDef={defaultColDef}
          getRowId={getRowId}
          enableCellChangeFlash
          asyncTransactionWaitMillis={50}
          rowHeight={32}
          headerHeight={36}
          rowClassRules={ROW_CLASS_RULES}
          onRowClicked={onRowClicked}
          suppressCellFocus
          animateRows
          rowBuffer={20}
          domLayout="normal"
          style={{ height: '100%', width: '100%' }}
        />
      </div>

      {/* Footer row count */}
      <div className="flex items-center justify-between px-3 py-1 bg-slate-800 border-t border-slate-700 text-xs text-slate-400 flex-shrink-0">
        <span>
          Showing <span className="text-slate-200 font-medium">{rowCount}</span> symbols
          {' · '}
          <span className="text-green-400 font-medium">{matchedCount}</span> matched
        </span>
        <span className={`text-xs ${connected ? 'text-green-400' : 'text-red-400'}`}>
          {connected ? '● Live' : '○ Disconnected'}
        </span>
      </div>
    </div>
  )
}
