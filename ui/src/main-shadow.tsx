import { createRoot } from 'react-dom/client'
import App from './App'
import { createShadowBridge, type HostMountContext } from './bridge'
import './styles.css'

function resolvePortalTarget(ctx: HostMountContext, fallback: HTMLElement): HTMLElement {
  const raw = ctx.portalRoot
  if (raw instanceof HTMLElement) return raw
  if (typeof raw === 'string' && raw) {
    const el = document.querySelector(raw)
    if (el instanceof HTMLElement) return el
  }
  return fallback
}

/**
 * 同源 Shadow DOM 挂载入口。
 * 宿主创建 open ShadowRoot、注入 esm_css 并传入受限 ctx。
 */
export function mount(container: HTMLElement, ctx: HostMountContext): () => void {
  const bridge = createShadowBridge(ctx)
  const root = createRoot(container)
  const portalTarget = resolvePortalTarget(ctx, container)
  const applyTheme = (theme: 'dark' | 'light') => {
    container.dataset.theme = theme
  }
  applyTheme(bridge.getTheme())
  const unsubTheme = bridge.onThemeChange(applyTheme)

  root.render(<App bridge={bridge} portalTarget={portalTarget} />)

  return () => {
    unsubTheme()
    root.unmount()
  }
}
