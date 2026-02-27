import { useEffect, useRef, useState, useCallback } from 'react'

const WS_URL =
  typeof window !== 'undefined' && window.location.protocol === 'https:'
    ? `wss://${window.location.host}/ws`
    : window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1'
    ? 'ws://localhost:8000/ws'
    : `ws://${window.location.host}/ws`

const PING_INTERVAL_MS = 30_000
const MAX_BACKOFF_MS = 30_000
const BASE_BACKOFF_MS = 1_000

/**
 * Production-quality WebSocket hook for the intraday screener.
 *
 * @param {React.RefObject} gridRef - Ref to the AG Grid component (AgGridReact)
 * @returns {{ connected: boolean, stats: object, reconnectCount: number }}
 */
export function useScreenerWS(gridRef) {
  const [connected, setConnected] = useState(false)
  const [stats, setStats] = useState({
    total_ticks: 0,
    matched_symbols: 0,
    total_symbols: 0,
    last_update: null,
  })
  const [reconnectCount, setReconnectCount] = useState(0)

  // Use refs for mutable values that should NOT cause re-renders
  const wsRef = useRef(null)
  const pingTimerRef = useRef(null)
  const reconnectTimerRef = useRef(null)
  const reconnectAttemptsRef = useRef(0)
  const unmountedRef = useRef(false)
  const statsRef = useRef(stats)

  // Keep statsRef in sync so closures always see current stats
  useEffect(() => {
    statsRef.current = stats
  }, [stats])

  /** Return the AG Grid API if grid is ready, else null */
  const getGridApi = useCallback(() => {
    if (!gridRef || !gridRef.current) return null
    // AgGridReact exposes `.api` directly (v32+)
    const api = gridRef.current.api
    if (!api || api.isDestroyed?.()) return null
    return api
  }, [gridRef])

  const clearPingTimer = useCallback(() => {
    if (pingTimerRef.current) {
      clearInterval(pingTimerRef.current)
      pingTimerRef.current = null
    }
  }, [])

  const clearReconnectTimer = useCallback(() => {
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current)
      reconnectTimerRef.current = null
    }
  }, [])

  const startPing = useCallback((ws) => {
    clearPingTimer()
    pingTimerRef.current = setInterval(() => {
      if (ws && ws.readyState === WebSocket.OPEN) {
        try {
          ws.send(JSON.stringify({ type: 'ping' }))
        } catch (_) {
          // ignore send errors; reconnect logic will handle them
        }
      }
    }, PING_INTERVAL_MS)
  }, [clearPingTimer])

  const scheduleReconnect = useCallback((connectFn) => {
    if (unmountedRef.current) return
    clearReconnectTimer()
    const attempt = reconnectAttemptsRef.current
    const delay = Math.min(BASE_BACKOFF_MS * Math.pow(2, attempt), MAX_BACKOFF_MS)
    reconnectTimerRef.current = setTimeout(() => {
      if (!unmountedRef.current) {
        connectFn()
      }
    }, delay)
  }, [clearReconnectTimer])

  const connect = useCallback(() => {
    if (unmountedRef.current) return

    // Close any existing socket cleanly
    if (wsRef.current) {
      wsRef.current.onclose = null // prevent recursive reconnect
      wsRef.current.onerror = null
      wsRef.current.close()
      wsRef.current = null
    }
    clearPingTimer()

    let ws
    try {
      ws = new WebSocket(WS_URL)
    } catch (err) {
      console.error('[WS] Failed to create WebSocket:', err)
      reconnectAttemptsRef.current += 1
      setReconnectCount(reconnectAttemptsRef.current)
      scheduleReconnect(connect)
      return
    }

    wsRef.current = ws

    ws.onopen = () => {
      if (unmountedRef.current) {
        ws.close()
        return
      }
      reconnectAttemptsRef.current = 0
      setReconnectCount(0)
      setConnected(true)
      startPing(ws)
    }

    ws.onmessage = (event) => {
      if (unmountedRef.current) return
      let msg
      try {
        msg = JSON.parse(event.data)
      } catch {
        return
      }

      if (msg.type === 'pong') return

      if (msg.type === 'snapshot') {
        // msg.data is the full list of symbol rows
        const rows = Array.isArray(msg.data) ? msg.data : []
        const api = getGridApi()
        if (api) {
          api.setGridOption('rowData', rows)
        }
        const matchedCount = rows.filter((r) => r.screener_match === true).length
        setStats({
          total_ticks: msg.total_ticks ?? statsRef.current.total_ticks,
          matched_symbols: matchedCount,
          total_symbols: rows.length,
          last_update: Date.now(),
        })
        return
      }

      if (msg.type === 'tick_update') {
        // msg.data is an array of updated rows
        const updates = Array.isArray(msg.data) ? msg.data : []
        const api = getGridApi()
        if (api) {
          api.applyTransactionAsync({ update: updates })
        }
        // Recount matched symbols from the grid if possible
        if (api) {
          let matched = 0
          let total = 0
          api.forEachNode((node) => {
            total++
            if (node.data && node.data.screener_match === true) matched++
          })
          setStats((prev) => ({
            ...prev,
            total_ticks: msg.total_ticks ?? (prev.total_ticks + updates.length),
            matched_symbols: matched,
            total_symbols: total,
            last_update: Date.now(),
          }))
        } else {
          // Grid not ready yet – just increment tick counter
          setStats((prev) => ({
            ...prev,
            total_ticks: msg.total_ticks ?? (prev.total_ticks + updates.length),
            last_update: Date.now(),
          }))
        }
        return
      }

      // Handle stats-only messages
      if (msg.type === 'stats') {
        setStats((prev) => ({
          ...prev,
          total_ticks: msg.total_ticks ?? prev.total_ticks,
          matched_symbols: msg.matched_symbols ?? prev.matched_symbols,
          total_symbols: msg.total_symbols ?? prev.total_symbols,
          last_update: Date.now(),
        }))
      }
    }

    ws.onclose = (event) => {
      if (unmountedRef.current) return
      setConnected(false)
      clearPingTimer()
      if (!event.wasClean) {
        reconnectAttemptsRef.current += 1
        setReconnectCount(reconnectAttemptsRef.current)
        scheduleReconnect(connect)
      }
    }

    ws.onerror = () => {
      if (unmountedRef.current) return
      // onerror is always followed by onclose; let onclose handle reconnect
      setConnected(false)
    }
  }, [clearPingTimer, getGridApi, scheduleReconnect, startPing])

  useEffect(() => {
    unmountedRef.current = false
    connect()

    return () => {
      unmountedRef.current = true
      clearPingTimer()
      clearReconnectTimer()
      if (wsRef.current) {
        wsRef.current.onclose = null
        wsRef.current.onerror = null
        wsRef.current.close()
        wsRef.current = null
      }
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []) // connect is stable (no deps change), only run once on mount

  return { connected, stats, reconnectCount }
}
