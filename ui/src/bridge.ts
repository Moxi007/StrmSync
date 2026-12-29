import type { ThemeMode } from './types'

export type ToastKind = 'success' | 'error' | 'info' | 'warning'

export interface RequestOptions {
  method?: string
  body?: unknown
  timeoutMs?: number
}

export interface ApiResult<T> {
  data: T
  message: string
}

export interface PluginBridge {
  mode: 'iframe' | 'shadow'
  request<T>(subPath: string, init?: RequestOptions): Promise<ApiResult<T>>
  toast(kind: ToastKind, message: string): void
  openLogModal(opts?: { scope?: string }): void
  getTheme(): ThemeMode
  onThemeChange(cb: (theme: ThemeMode) => void): () => void
  reportHeight?(height: number): void
}

export interface HostMountContext {
  pluginId?: string
  trustLevel?: string
  proxyBaseUrl?: string
  portalRoot?: HTMLElement | string | null
  theme?: ThemeMode
  getTheme?: () => ThemeMode
  onThemeChange?: (cb: (theme: ThemeMode) => void) => () => void
  fetch: (subPath: string, init?: RequestInit) => Promise<Response>
  toast?: {
    success?: (msg: string) => void
    error?: (msg: string) => void
    info?: (msg: string) => void
    warning?: (msg: string) => void
  }
  openLogModal?: (opts?: { scope?: string; traceId?: string; search?: string }) => void
}

interface BridgeFetchResponse {
  status: number
  ok: boolean
  text(): Promise<string>
}

interface MPPluginBridgeClient {
  channel?: string
  version?: number
  fetch: (
    path: string,
    init?: { method?: string; headers?: Record<string, string>; body?: string; timeoutMs?: number },
  ) => Promise<BridgeFetchResponse>
  toast?: {
    success?: (title: string, description?: string) => unknown
    error?: (title: string, description?: string) => unknown
    info?: (title: string, description?: string) => unknown
    warning?: (title: string, description?: string) => unknown
  }
  openLogModal?: (opts?: { scope?: string; traceId?: string; search?: string }) => unknown
  getTheme?: () => Promise<ThemeMode>
  onThemeChange?: (listener: (theme: ThemeMode) => void) => () => void
  reportHeight?: (height?: number) => void
}

declare global {
  interface Window {
    mpPluginBridge?: MPPluginBridgeClient
    mpBridge?: MPPluginBridgeClient
  }
}

interface Envelope {
  success?: boolean
  message?: string
  detail?: string
  data?: unknown
}

function parsePayload(text: string): Envelope | null {
  if (!text) return null
  try {
    const parsed: unknown = JSON.parse(text)
    if (parsed && typeof parsed === 'object') return parsed as Envelope
    return null
  } catch {
    return null
  }
}

function unwrapEnvelope<T>(payload: Envelope | null, status: number): ApiResult<T> {
  if (!payload) {
    if (status >= 400) throw new Error(`HTTP ${status}`)
    throw new Error('响应不是有效的 JSON')
  }
  if (status >= 400 || payload.success === false) {
    throw new Error(payload.message || payload.detail || `HTTP ${status}`)
  }
  const hasEnvelope = typeof payload.success === 'boolean' || 'data' in payload
  const data = (hasEnvelope ? payload.data : payload) as T
  return { data, message: typeof payload.message === 'string' ? payload.message : '' }
}

function cleanSub(subPath: string): string {
  return subPath.startsWith('/') ? subPath : `/${subPath}`
}

function prepareBody(body: unknown): { headers: Record<string, string>; body?: string } {
  if (body === undefined) return { headers: {} }
  return {
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }
}

function errorMessage(err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err)
}

function resolveIframePluginId(explicit?: string): string {
  const direct = explicit?.trim()
  if (direct) return direct
  if (typeof window !== 'undefined') {
    try {
      const params = new URLSearchParams(window.location.search)
      const fromQuery = (params.get('plugin_id') || params.get('pluginId') || '').trim()
      if (fromQuery) return fromQuery
      const match = window.location.pathname.match(/\/plugins?\/(?:ui|assets|static|proxy)\/([^/]+)/i)
      if (match?.[1]) return decodeURIComponent(match[1])
    } catch {
      // fallthrough
    }
  }
  const fromEnv = (import.meta.env?.VITE_PLUGIN_ID as string | undefined)?.trim()
  return fromEnv || 'StrmSync'
}

/** community 沙箱 iframe 桥：优先复用宿主 /api/v1/plugin/bridge.js */
export function createIframeBridge(pluginId?: string): PluginBridge {
  const resolvedPluginId = resolveIframePluginId(pluginId)
  const defaultLogScope = `plugin:${resolvedPluginId}`
  const getClient = (): MPPluginBridgeClient | undefined => {
    if (typeof window === 'undefined') return undefined
    return window.mpPluginBridge || window.mpBridge
  }
  const proxyBase = `/api/v1/plugin/proxy/${encodeURIComponent(resolvedPluginId)}`

  const getTheme = (): ThemeMode => {
    if (typeof document !== 'undefined' && document.documentElement.dataset.theme === 'light') {
      return 'light'
    }
    return 'dark'
  }

  return {
    mode: 'iframe',
    async request<T>(subPath: string, init?: RequestOptions): Promise<ApiResult<T>> {
      const path = cleanSub(subPath)
      const method = (init?.method || 'GET').toUpperCase()
      const prepared = prepareBody(init?.body)
      const client = getClient()
      if (client) {
        const res = await client.fetch(path, {
          method,
          headers: prepared.headers,
          body: prepared.body,
          timeoutMs: init?.timeoutMs,
        })
        const text = await res.text()
        return unwrapEnvelope<T>(parsePayload(text), res.status)
      }
      // 降级：宿主未加载 bridge.js 时直接请求代理入口（仅可用于同源调试）
      const res = await fetch(proxyBase + path, {
        method,
        headers: prepared.headers,
        body: prepared.body,
      })
      const text = await res.text()
      return unwrapEnvelope<T>(parsePayload(text), res.status)
    },
    toast(kind, message) {
      const client = getClient()
      if (client?.toast) {
        const fn = client.toast[kind] || client.toast.info
        try {
          void Promise.resolve(fn?.(message)).catch(() => {})
          return
        } catch {
          // fallthrough
        }
      }
      console.info(`[${resolvedPluginId}:${kind}] ${message}`)
    },
    openLogModal(opts) {
      const client = getClient()
      if (client?.openLogModal) {
        try {
          void Promise.resolve(client.openLogModal({ scope: opts?.scope || defaultLogScope })).catch(() => {})
          return
        } catch {
          // fallthrough
        }
      }
      console.info(`[${resolvedPluginId}] 打开插件日志`, opts?.scope || defaultLogScope)
    },
    getTheme,
    onThemeChange(cb) {
      const client = getClient()
      if (client?.onThemeChange) {
        return client.onThemeChange(cb)
      }
      return () => {}
    },
    reportHeight(height) {
      const client = getClient()
      if (client?.reportHeight && Number.isFinite(height) && height > 0) {
        client.reportHeight(Math.ceil(height))
      }
    },
  }
}

/** official / verified 同源 Shadow DOM 挂载桥 */
export function createShadowBridge(ctx: HostMountContext): PluginBridge {
  const resolvedPluginId = (ctx.pluginId || '').trim() || 'StrmSync'
  const defaultLogScope = `plugin:${resolvedPluginId}`
  let currentTheme: ThemeMode = (ctx.getTheme?.() ?? ctx.theme) === 'light' ? 'light' : 'dark'

  return {
    mode: 'shadow',
    async request<T>(subPath: string, init?: RequestOptions): Promise<ApiResult<T>> {
      const path = cleanSub(subPath)
      const method = (init?.method || 'GET').toUpperCase()
      const prepared = prepareBody(init?.body)
      const res = await ctx.fetch(path, {
        method,
        headers: prepared.headers,
        body: prepared.body,
      })
      const text = await res.text()
      if (!res.ok && !text) throw new Error(`HTTP ${res.status}`)
      return unwrapEnvelope<T>(parsePayload(text), res.status)
    },
    toast(kind, message) {
      const t = ctx.toast
      if (!t) {
        console.info(`[${resolvedPluginId}:${kind}] ${message}`)
        return
      }
      const fn = t[kind] || t.info
      try {
        fn?.(message)
      } catch (err) {
        console.warn(`[${resolvedPluginId}] toast 调用失败`, errorMessage(err))
      }
    },
    openLogModal(opts) {
      if (ctx.openLogModal) {
        try {
          ctx.openLogModal({ scope: opts?.scope || defaultLogScope })
          return
        } catch {
          // fallthrough
        }
      }
      ctx.toast?.info?.(`请在 MoviePilot 插件日志中查看 ${resolvedPluginId} 日志`)
    },
    getTheme: () => currentTheme,
    onThemeChange(cb) {
      if (!ctx.onThemeChange) return () => {}
      return ctx.onThemeChange((theme) => {
        currentTheme = theme === 'light' ? 'light' : 'dark'
        cb(currentTheme)
      })
    },
  }
}
