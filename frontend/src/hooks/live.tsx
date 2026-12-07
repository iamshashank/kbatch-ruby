import { createContext, useCallback, useContext, useEffect, useRef, useState, type ReactNode } from 'react'
import { apiGet } from '../api/client'

const LIVE_KEY = 'kbatch_live'
const INTERVAL_MS = 5000

type LiveState = { live: boolean; toggle: () => void; tick: number; lastRefresh: number }

const LiveContext = createContext<LiveState>({ live: true, toggle: () => {}, tick: 0, lastRefresh: 0 })

export function LiveProvider({ children }: { children: ReactNode }) {
  const [live, setLive] = useState(() => {
    try {
      return localStorage.getItem(LIVE_KEY) !== '0'
    } catch {
      return true
    }
  })
  const [tick, setTick] = useState(0)
  const [lastRefresh, setLastRefresh] = useState(() => Date.now())

  const toggle = useCallback(() => {
    setLive((prev) => {
      const next = !prev
      try {
        localStorage.setItem(LIVE_KEY, next ? '1' : '0')
      } catch {
        /* ignore */
      }
      return next
    })
  }, [])

  useEffect(() => {
    if (!live) return
    const id = window.setInterval(() => {
      if (document.visibilityState === 'visible') {
        setTick((t) => t + 1)
        setLastRefresh(Date.now())
      }
    }, INTERVAL_MS)
    return () => window.clearInterval(id)
  }, [live])

  return <LiveContext.Provider value={{ live, toggle, tick, lastRefresh }}>{children}</LiveContext.Provider>
}

export function useLive() {
  return useContext(LiveContext)
}

/**
 * Fetches `path` on mount, whenever it changes, and on every live tick. Keeps showing the last
 * good data while a refresh is in flight so tables never flash empty.
 */
export function usePoll<T>(path: string | null, { live = true }: { live?: boolean } = {}) {
  const { tick } = useLive()
  const [data, setData] = useState<T | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const seq = useRef(0)

  const load = useCallback(async () => {
    if (!path) return
    const my = ++seq.current
    try {
      const d = await apiGet<T>(path)
      if (my === seq.current) {
        setData(d)
        setError(null)
      }
    } catch (e) {
      if (my === seq.current) setError((e as Error).message)
    } finally {
      if (my === seq.current) setLoading(false)
    }
  }, [path])

  useEffect(() => {
    setLoading(true)
    void load()
  }, [load])

  useEffect(() => {
    if (live && tick > 0) void load()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [tick])

  return { data, error, loading: loading && data == null, refresh: load }
}
