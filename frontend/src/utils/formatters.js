/**
 * formatters.js
 * Utility functions for formatting market data values
 * for the Indian intraday stock screener.
 */

/**
 * Formats a price value to 2 decimal places.
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatPrice(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  return Number(value).toFixed(2)
}

/**
 * Formats a change value with + or - sign and 2 decimal places + %.
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatChange(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  const num = Number(value)
  const sign = num >= 0 ? '+' : ''
  return `${sign}${num.toFixed(2)}%`
}

/**
 * Formats large volume numbers using the Indian number system.
 * Values >= 1 Crore (10,000,000) → "1.23Cr"
 * Values >= 1 Lakh (100,000)     → "12.3L"
 * Values >= 1000                 → "1.2K"
 * Values < 1000                  → raw integer
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatVolume(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  const num = Number(value)
  if (num >= 10_000_000) {
    // Crore: 1 Cr = 10,000,000
    return `${(num / 10_000_000).toFixed(2)}Cr`
  }
  if (num >= 100_000) {
    // Lakh: 1 L = 100,000
    return `${(num / 100_000).toFixed(1)}L`
  }
  if (num >= 1_000) {
    return `${(num / 1_000).toFixed(1)}K`
  }
  return `${Math.round(num)}`
}

/**
 * Formats a volume ratio as "2.4x".
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatVolRatio(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  return `${Number(value).toFixed(1)}x`
}

/**
 * Formats a VWAP deviation as a signed percentage string.
 * e.g. 1.234 → "+1.23%", -0.456 → "-0.46%"
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatVwapDev(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  const num = Number(value)
  const sign = num >= 0 ? '+' : ''
  return `${sign}${num.toFixed(2)}%`
}

/**
 * Formats Open Interest values using the Indian number system.
 * Same scale rules as formatVolume.
 * Returns "—" for null/undefined/NaN values.
 * @param {number|null|undefined} value
 * @returns {string}
 */
export function formatOI(value) {
  if (value === null || value === undefined || isNaN(value)) return '—'
  const num = Number(value)
  if (num >= 10_000_000) {
    return `${(num / 10_000_000).toFixed(2)}Cr`
  }
  if (num >= 100_000) {
    return `${(num / 100_000).toFixed(1)}L`
  }
  if (num >= 1_000) {
    return `${(num / 1_000).toFixed(1)}K`
  }
  return `${Math.round(num)}`
}

/**
 * Converts a Unix timestamp in milliseconds to an IST time string.
 * Format: "HH:MM:SS" (24-hour, IST = UTC+5:30)
 * Returns "—" for null/undefined/NaN/invalid values.
 * @param {number|null|undefined} ts - Unix timestamp in milliseconds
 * @returns {string}
 */
export function formatTimestamp(ts) {
  if (ts === null || ts === undefined || isNaN(ts)) return '—'
  const date = new Date(Number(ts))
  if (isNaN(date.getTime())) return '—'
  // Convert to IST (UTC+5:30)
  const istOffset = 5.5 * 60 * 60 * 1000 // 5h 30m in ms
  const istDate = new Date(date.getTime() + istOffset)
  const hh = String(istDate.getUTCHours()).padStart(2, '0')
  const mm = String(istDate.getUTCMinutes()).padStart(2, '0')
  const ss = String(istDate.getUTCSeconds()).padStart(2, '0')
  return `${hh}:${mm}:${ss}`
}

/**
 * Returns the appropriate color hex for a numeric change value.
 * Positive → market green, Negative → market red, Zero/null → neutral grey.
 * @param {number|null|undefined} value
 * @returns {string} hex color code
 */
export function getChangeColor(value) {
  if (value === null || value === undefined || isNaN(value)) return '#94a3b8'
  const num = Number(value)
  if (num > 0) return '#22c55e'
  if (num < 0) return '#ef4444'
  return '#94a3b8'
}

/**
 * Returns a subtle background color for a numeric change value.
 * Positive → transparent green tint
 * Negative → transparent red tint
 * Zero/null → transparent neutral tint
 * @param {number|null|undefined} value
 * @returns {string} rgba color string
 */
export function getChangeBg(value) {
  if (value === null || value === undefined || isNaN(value)) {
    return 'rgba(148, 163, 184, 0.08)'
  }
  const num = Number(value)
  if (num > 0) return 'rgba(34, 197, 94, 0.12)'
  if (num < 0) return 'rgba(239, 68, 68, 0.12)'
  return 'rgba(148, 163, 184, 0.08)'
}
