import { useCallback, useEffect, useRef, useState } from 'react'
import {
  AlertTriangle,
  Cloud,
  History,
  ListTodo,
  Loader2,
  RefreshCw,
  Server,
} from 'lucide-react'
import type { PluginBridge } from './bridge'
import type { Config, Overview, ProgressResponse, TaskConfig, TaskView, ThemeMode } from './types'
import { cloneTask, errText, newTaskDraft } from './utils'
import DirectProvidersTab from './components/DirectProvidersTab'
import GDriveTab from './components/GDriveTab'
import HistorySettingsTab from './components/HistorySettingsTab'
import TaskModal from './components/TaskModal'
import TasksTab from './components/TasksTab'

type TabKey = 'tasks' | 'gdrive' | 'direct' | 'history'

const TABS: Array<{ key: TabKey; label: string; icon: typeof ListTodo }> = [
  { key: 'tasks', label: '任务管理', icon: ListTodo },
  { key: 'gdrive', label: 'Google Drive', icon: Cloud },
  { key: 'direct', label: '直连源', icon: Server },
  { key: 'history', label: '历史与设置', icon: History },
]

export default function App({
  bridge,
  portalTarget,
}: {
  bridge: PluginBridge
  portalTarget?: HTMLElement | null
}) {
  const [tab, setTab] = useState<TabKey>('tasks')
  const [historySection, setHistorySection] = useState<'history' | 'settings'>('history')
  const [overview, setOverview] = useState<Overview | null>(null)
  const [config, setConfig] = useState<Config | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [editingTask, setEditingTask] = useState<TaskConfig | null>(null)
  const [theme, setTheme] = useState<ThemeMode>(() => bridge.getTheme())
  const pollBusy = useRef(false)
  const rootRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    const unsub = bridge.onThemeChange((next) => setTheme(next))
    return unsub
  }, [bridge])

  // 精确向宿主汇报内容高度，破解 bridge.js 使用 documentElement.scrollHeight 导致的 iframe 只涨不缩死锁
  useEffect(() => {
    if (bridge.mode !== 'iframe' || !bridge.reportHeight) return
    const el = rootRef.current
    if (!el) return

    let rafId = 0
    let settleTimer = 0
    const measureAndReport = () => {
      const rootHeight = Math.ceil(el.getBoundingClientRect().height)
      let modalHeight = 0
      const modal = document.querySelector<HTMLElement>('.ss-modal')
      if (modal) {
        modalHeight = Math.min(820, Math.ceil(modal.getBoundingClientRect().height) + 40)
      }
      let menuBottom = 0
      document.querySelectorAll<HTMLElement>('.ss-menu-popover.is-open').forEach((menuEl) => {
        const rect = menuEl.getBoundingClientRect()
        if (rect.width > 0 && rect.height > 0) {
          menuBottom = Math.max(menuBottom, Math.ceil(rect.bottom) + 12)
        }
      })
      const next = Math.max(220, rootHeight, modalHeight, menuBottom)
      bridge.reportHeight?.(next)
    }
    const schedule = () => {
      if (rafId) window.cancelAnimationFrame(rafId)
      rafId = window.requestAnimationFrame(() => {
        rafId = 0
        measureAndReport()
      })
      if (settleTimer) window.clearTimeout(settleTimer)
      settleTimer = window.setTimeout(measureAndReport, 80)
    }

    schedule()
    const ro = typeof ResizeObserver === 'function' ? new ResizeObserver(schedule) : null
    ro?.observe(el)
    const mo =
      typeof MutationObserver === 'function'
        ? new MutationObserver(schedule)
        : null
    mo?.observe(document.body, { childList: true, subtree: true, attributes: true, attributeFilter: ['open', 'class'] })
    window.addEventListener('resize', schedule)

    return () => {
      if (rafId) window.cancelAnimationFrame(rafId)
      if (settleTimer) window.clearTimeout(settleTimer)
      ro?.disconnect()
      mo?.disconnect()
      window.removeEventListener('resize', schedule)
    }
  }, [bridge, tab, loading, editingTask])

  useEffect(() => {
    let alive = true
    setLoading(true)
    Promise.all([
      bridge.request<Overview>('/overview'),
      bridge.request<Config>('/config'),
    ])
      .then(([ov, cfg]) => {
        if (!alive) return
        setOverview(ov.data)
        setConfig(cfg.data)
        setError('')
      })
      .catch((err) => {
        if (!alive) return
        setError(errText(err))
      })
      .finally(() => {
        if (alive) setLoading(false)
      })
    return () => {
      alive = false
    }
  }, [bridge])

  const refreshOverview = useCallback(async () => {
    const res = await bridge.request<Overview>('/overview')
    setOverview(res.data)
  }, [bridge])

  const refreshAll = useCallback(async () => {
    const [ov, cfg] = await Promise.all([
      bridge.request<Overview>('/overview'),
      bridge.request<Config>('/config'),
    ])
    setOverview(ov.data)
    setConfig(cfg.data)
    setError('')
  }, [bridge])

  const handleRetry = async () => {
    setLoading(true)
    try {
      await refreshAll()
    } catch (err) {
      setError(errText(err))
    } finally {
      setLoading(false)
    }
  }

  const anyActive = Boolean(
    overview &&
      ((overview.active_count || 0) > 0 || (overview.tasks || []).some((t) => Boolean(t.active))),
  )

  useEffect(() => {
    if (!anyActive) return
    let alive = true
    const timer = window.setInterval(() => {
      if (pollBusy.current) return
      pollBusy.current = true
      bridge
        .request<ProgressResponse>('/progress')
        .then(async (res) => {
          if (!alive) return
          const active = res.data.active || {}
          const activeCount = res.data.active_count || 0
          if (activeCount === 0) {
            const full = await bridge.request<Overview>('/overview')
            if (alive) {
              setOverview(full.data)
            }
            return
          }
          setOverview((prev) => {
            if (!prev) return prev
            return {
              ...prev,
              active_count: activeCount,
              tasks: (prev.tasks || []).map((t) => ({ ...t, active: active[t.id] })),
            }
          })
        })
        .catch(() => {})
        .finally(() => {
          pollBusy.current = false
        })
    }, 1500)
    return () => {
      alive = false
      window.clearInterval(timer)
    }
  }, [anyActive, bridge])

  const saveConfig = useCallback(
    async (next: Config): Promise<Config> => {
      const res = await bridge.request<Config>('/config', { method: 'PUT', body: next })
      setConfig(res.data)
      bridge.toast('success', res.message || '配置已保存并热生效')
      await refreshOverview().catch(() => {})
      return res.data
    },
    [bridge, refreshOverview],
  )

  const handleNewTask = () => {
    setEditingTask(newTaskDraft())
  }

  const handleEditTask = (taskId: string) => {
    const source = config?.tasks.find((t) => t.id === taskId)
    if (!source) {
      bridge.toast('error', '未找到任务配置，请刷新后重试')
      return
    }
    setEditingTask(cloneTask(source))
  }

  const handleSaveTask = async (task: TaskConfig) => {
    if (!config) throw new Error('配置尚未加载')
    const exists = Boolean(task.id) && config.tasks.some((t) => t.id === task.id)
    const tasks = exists
      ? config.tasks.map((t) => (t.id === task.id ? task : t))
      : [...config.tasks, task]
    await saveConfig({ ...config, tasks })
    setEditingTask(null)
  }

  const handleDeleteTask = async (task: TaskView) => {
    if (!config) throw new Error('配置尚未加载')
    await saveConfig({ ...config, tasks: config.tasks.filter((t) => t.id !== task.id) })
  }

  const ready = overview !== null && config !== null

  return (
    <div ref={rootRef} className="ss-root" data-theme={theme}>
      <div className="ss-shell">
        <div className="ss-topbar">
          <div className="ss-seg" role="tablist" aria-label="StrmSync 导航">
            {TABS.map((item) => {
              const Icon = item.icon
              return (
                <button
                  key={item.key}
                  type="button"
                  role="tab"
                  aria-selected={tab === item.key}
                  className={`ss-seg-item${tab === item.key ? ' is-active' : ''}`}
                  onClick={() => {
                    setTab(item.key)
                    setEditingTask(null)
                  }}
                >
                  <Icon size={15} />
                  {item.label}
                </button>
              )
            })}
          </div>
        </div>

        {error ? (
          <div className="ss-note ss-note--err" role="alert">
            <AlertTriangle size={16} className="ss-note-icon" />
            <div className="ss-note-body">
              读取 StrmSync 状态失败：{error}
              <button type="button" className="ss-link" onClick={() => void handleRetry()} disabled={loading}>
                <RefreshCw size={12} />
                重试
              </button>
            </div>
          </div>
        ) : null}

        {ready && overview && overview.enabled === false ? (
          <div className="ss-note ss-note--warn" role="status">
            <AlertTriangle size={16} className="ss-note-icon" />
            <div className="ss-note-body">
              插件总开关已关闭，定时调度、事件联动与媒体服刷新不会执行。
              <button
                type="button"
                className="ss-link"
                onClick={() => {
                  setHistorySection('settings')
                  setTab('history')
                  setEditingTask(null)
                }}
              >
                前往设置开启
              </button>
            </div>
          </div>
        ) : null}

        {!ready ? (
          loading || !error ? (
            <div className="ss-loading">
              <Loader2 size={16} className="ss-spin" />
              正在读取 StrmSync 状态…
            </div>
          ) : null
        ) : tab === 'tasks' && overview && config ? (
          editingTask ? (
            <TaskModal
              key={editingTask.id || 'new-task'}
              bridge={bridge}
              task={editingTask}
              config={config}
              onClose={() => setEditingTask(null)}
              onSave={handleSaveTask}
            />
          ) : (
            <TasksTab
              bridge={bridge}
              overview={overview}
              config={config}
              portalTarget={portalTarget}
              onRefresh={refreshAll}
              onNewTask={handleNewTask}
              onEditTask={handleEditTask}
              onDeleteTask={handleDeleteTask}
            />
          )
        ) : tab === 'gdrive' && overview && config ? (
          <GDriveTab
            bridge={bridge}
            config={config}
            overview={overview}
            portalTarget={portalTarget}
            onSaveConfig={saveConfig}
            onConfigChange={setConfig}
            onRefreshOverview={refreshOverview}
          />
        ) : tab === 'direct' && config ? (
          <DirectProvidersTab bridge={bridge} config={config} onSaveConfig={saveConfig} />
        ) : tab === 'history' && overview && config ? (
          <HistorySettingsTab
            bridge={bridge}
            config={config}
            overview={overview}
            portalTarget={portalTarget}
            initialSection={historySection}
            onSaveConfig={saveConfig}
            onRefreshOverview={refreshOverview}
          />
        ) : null}
      </div>
    </div>
  )
}
