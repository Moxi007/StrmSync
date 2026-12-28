import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  ArrowRight,
  ChevronLeft,
  ChevronRight,
  Loader2,
  Plus,
  RefreshCw,
  Save,
  Trash2,
} from 'lucide-react'
import type { PluginBridge } from '../bridge'
import type {
  Config,
  EventSyncConfig,
  HistoryResponse,
  Overview,
  PathMapping,
} from '../types'
import {
  errText,
  formatDateTime,
  formatDuration,
  historyStatusLabel,
  scanModeLabel,
  triggerLabel,
  truncate,
} from '../utils'
import { ConfirmDialog, Field, SectionHead, SettingRow, Switch } from './ui'

interface HistorySettingsTabProps {
  bridge: PluginBridge
  config: Config
  overview: Overview
  portalTarget?: HTMLElement | null
  initialSection?: 'history' | 'settings'
  onSaveConfig: (next: Config) => Promise<Config>
  onRefreshOverview?: () => Promise<void>
}

interface MediaRefreshForm {
  enabled: boolean
  server: string
  debounce_sec: string
  path_mappings: PathMapping[]
}

const EMPTY_HISTORY: HistoryResponse = { items: [], total: 0, page: 1, page_size: 10 }

const NOTIFY_OPTIONS: Array<{ value: string; label: string }> = [
  { value: 'off', label: '关闭通知' },
  { value: 'error_only', label: '仅错误时通知' },
  { value: 'all', label: '全部执行 / 异常通知' },
]

function toMediaForm(cfg: Config): MediaRefreshForm {
  return {
    enabled: Boolean(cfg.media_refresh?.enabled),
    server: cfg.media_refresh?.server || '',
    debounce_sec: String(cfg.media_refresh?.debounce_sec ?? 5),
    path_mappings: (cfg.media_refresh?.path_mappings || []).map((pm) => ({ ...pm })),
  }
}

export default function HistorySettingsTab({
  bridge,
  config,
  overview,
  portalTarget,
  initialSection = 'history',
  onSaveConfig,
  onRefreshOverview,
}: HistorySettingsTabProps) {
  const [section, setSection] = useState<'history' | 'settings'>(initialSection)
  const [enabled, setEnabled] = useState(Boolean(config.enabled))
  const [confirmClear, setConfirmClear] = useState(false)
  const [clearing, setClearing] = useState(false)

  useEffect(() => {
    setSection(initialSection)
  }, [initialSection])
  const [workers, setWorkers] = useState(String(config.workers ?? 8))
  const [rateLimit, setRateLimit] = useState(String(config.rate_limit ?? 0))
  const [eventSync, setEventSync] = useState<EventSyncConfig>(() => ({ ...config.event_sync }))
  const [mediaRefresh, setMediaRefresh] = useState<MediaRefreshForm>(() => toMediaForm(config))
  const [notifyMode, setNotifyMode] = useState(config.notify?.mode || 'error_only')
  const [saving, setSaving] = useState(false)
  const configRef = useRef(config)
  configRef.current = config

  const [filterTask, setFilterTask] = useState('')
  const [page, setPage] = useState(1)
  const pageSize = 10
  const [history, setHistory] = useState<HistoryResponse>(EMPTY_HISTORY)
  const [histLoading, setHistLoading] = useState(false)
  const [histError, setHistError] = useState('')
  const histSeq = useRef(0)

  const applySaved = (cfg: Config) => {
    setEnabled(Boolean(cfg.enabled))
    setWorkers(String(cfg.workers || 8))
    setRateLimit(String(cfg.rate_limit ?? 0))
    setEventSync({ ...cfg.event_sync })
    setMediaRefresh(toMediaForm(cfg))
    setNotifyMode(cfg.notify?.mode || 'error_only')
  }

  const handleSave = async () => {
    const mappings = mediaRefresh.path_mappings
      .map((pm) => ({ from: pm.from.trim(), to: pm.to.trim() }))
      .filter((pm) => pm.from || pm.to)
    if (mappings.some((pm) => !pm.from || !pm.to)) {
      bridge.toast('error', '媒体服刷新路径映射的 From 与 To 均不能为空')
      return
    }
    const parsedWorkers = Math.max(1, Math.min(32, Math.round(Number(workers) || 8)))
    const parsedRate = Math.max(0, Math.round(Number(rateLimit) || 0))
    const debounce = Math.max(1, Math.min(120, Math.round(Number(mediaRefresh.debounce_sec) || 5)))
    const next: Config = {
      ...configRef.current,
      enabled,
      workers: parsedWorkers,
      rate_limit: parsedRate,
      event_sync: { ...eventSync },
      media_refresh: {
        enabled: mediaRefresh.enabled,
        server: mediaRefresh.server.trim(),
        debounce_sec: debounce,
        path_mappings: mappings,
      },
      notify: { mode: notifyMode },
    }
    setSaving(true)
    try {
      const saved = await onSaveConfig(next)
      applySaved(saved)
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setSaving(false)
    }
  }

  const updateRefreshMapping = (idx: number, key: keyof PathMapping, value: string) => {
    setMediaRefresh((prev) => ({
      ...prev,
      path_mappings: prev.path_mappings.map((pm, i) => (i === idx ? { ...pm, [key]: value } : pm)),
    }))
  }

  const addRefreshMapping = () => {
    setMediaRefresh((prev) => ({
      ...prev,
      path_mappings: [...prev.path_mappings, { from: '', to: '' }],
    }))
  }

  const removeRefreshMapping = (idx: number) => {
    setMediaRefresh((prev) => ({
      ...prev,
      path_mappings: prev.path_mappings.filter((_, i) => i !== idx),
    }))
  }

  const loadHistory = useCallback(
    async (taskId: string, targetPage: number) => {
      histSeq.current += 1
      const seq = histSeq.current
      setHistLoading(true)
      setHistError('')
      try {
        const qs = new URLSearchParams({
          page: String(targetPage),
          page_size: String(pageSize),
        })
        if (taskId) qs.set('task_id', taskId)
        const res = await bridge.request<HistoryResponse>(`/history?${qs.toString()}`)
        if (seq !== histSeq.current) return
        const data = res.data
        const items = data && Array.isArray(data.items) ? data.items : []
        const total = data && Number.isFinite(data.total) ? Number(data.total) : items.length
        const returnedPage = data && Number.isFinite(data.page) && data.page > 0 ? Number(data.page) : targetPage
        const returnedSize = data && Number.isFinite(data.page_size) && data.page_size > 0 ? Number(data.page_size) : pageSize
        setHistory({ items, total, page: returnedPage, page_size: returnedSize })
      } catch (err) {
        if (seq !== histSeq.current) return
        setHistError(errText(err))
        setHistory((prev) => ({ ...prev, items: [], total: 0 }))
      } finally {
        if (seq === histSeq.current) setHistLoading(false)
      }
    },
    [bridge, pageSize],
  )

  useEffect(() => {
    void loadHistory(filterTask, page)
  }, [filterTask, page, loadHistory])

  const taskOptions = useMemo(() => {
    const map = new Map<string, string>()
    for (const t of config.tasks || []) {
      if (t.id) map.set(t.id, t.name || t.id)
    }
    for (const t of overview.tasks || []) {
      if (t.id && !map.has(t.id)) map.set(t.id, t.name || t.id)
    }
    if (filterTask && !map.has(filterTask)) {
      map.set(filterTask, `${filterTask}（已不在当前任务列表）`)
    }
    return Array.from(map.entries()).map(([id, name]) => ({ id, name }))
  }, [config.tasks, overview.tasks, filterTask])

  const items = history.items || []
  const totalPages = Math.max(1, Math.ceil((history.total || 0) / (history.page_size || pageSize)))
  const selectedTaskName = filterTask
    ? taskOptions.find((opt) => opt.id === filterTask)?.name || filterTask
    : ''

  const handleClearHistory = async () => {
    setClearing(true)
    try {
      const qs = filterTask ? `?task_id=${encodeURIComponent(filterTask)}` : ''
      const res = await bridge.request<{ deleted?: number }>(`/history${qs}`, { method: 'DELETE' })
      setConfirmClear(false)
      setPage(1)
      bridge.toast('success', res.message || '执行历史已清空')
      await loadHistory(filterTask, 1)
      void onRefreshOverview?.().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setClearing(false)
    }
  }

  return (
    <div className="ss-stack">
      <div className="ss-subbar">
        <div className="ss-seg ss-seg--sub" role="tablist" aria-label="历史与设置子视图">
          <button
            type="button"
            role="tab"
            aria-selected={section === 'history'}
            className={`ss-seg-item${section === 'history' ? ' is-active' : ''}`}
            onClick={() => setSection('history')}
          >
            执行历史{history.total > 0 ? ` (${history.total})` : ''}
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={section === 'settings'}
            className={`ss-seg-item${section === 'settings' ? ' is-active' : ''}`}
            onClick={() => setSection('settings')}
          >
            全局设置
          </button>
        </div>
      </div>

      {section === 'settings' ? (
      <section className="ss-surface">
        <SectionHead
          title="全局运行设置"
          description="插件总开关、扫描并发限速、宿主事件联动、媒体服刷新与通知策略"
          actions={
            <button
              type="button"
              className="ss-btn ss-btn--primary ss-btn--sm"
              onClick={() => void handleSave()}
              disabled={saving}
            >
              {saving ? <Loader2 size={14} className="ss-spin" /> : <Save size={14} />}
              保存配置
            </button>
          }
        />

        <SettingRow
          title="启用 StrmSync 插件"
          description="关闭后定时调度、事件联动与媒体服刷新全部暂停，手动操作仍可用于调试"
          control={<Switch checked={enabled} onChange={setEnabled} label="启用 StrmSync 插件" />}
        />

        <div className="ss-grid-3">
          <Field label="并发工作线程（workers）" hint="1–32，默认 8；控制扫描与写盘并发度">
            <input
              className="ss-input ss-num"
              type="number"
              min={1}
              max={32}
              step={1}
              value={workers}
              onChange={(e) => setWorkers(e.target.value)}
            />
          </Field>
          <Field label="速率限制（rate_limit）" hint="每秒最多处理文件数，0 表示不限速">
            <input
              className="ss-input ss-num"
              type="number"
              min={0}
              step={1}
              value={rateLimit}
              onChange={(e) => setRateLimit(e.target.value)}
            />
          </Field>
          <Field label="通知策略（notify.mode）" hint="经宿主通知渠道发送执行摘要与异常告警">
            <select className="ss-select" value={notifyMode} onChange={(e) => setNotifyMode(e.target.value)}>
              {NOTIFY_OPTIONS.map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </select>
          </Field>
        </div>

        <div className="ss-form-section">
          <h4 className="ss-form-section-title">MoviePilot 事件联动</h4>
          <SettingRow
            title="整理入库联动（transfer.complete）"
            description="本地挂载盘入库完成后秒级生成 STRM；自动跳过 115 / 139 原生记录"
            control={
              <Switch
                checked={eventSync.on_transfer_complete}
                onChange={(v) => setEventSync((prev) => ({ ...prev, on_transfer_complete: v }))}
                label="整理入库联动"
              />
            }
          />
          <SettingRow
            title="刮削完成联动（media.scraped）"
            description="刮削完成后为对应本地任务同步新增伴生元数据"
            control={
              <Switch
                checked={eventSync.on_media_scraped}
                onChange={(v) => setEventSync((prev) => ({ ...prev, on_media_scraped: v }))}
                label="刮削完成联动"
              />
            }
          />
          <SettingRow
            title="文件删除联动（download.file_deleted）"
            description="源文件删除后同步清理对应 STRM"
            control={
              <Switch
                checked={eventSync.on_file_deleted}
                onChange={(v) => setEventSync((prev) => ({ ...prev, on_file_deleted: v }))}
                label="文件删除联动"
              />
            }
          />
        </div>

        <div className="ss-form-section">
          <h4 className="ss-form-section-title">宿主媒体服刷新</h4>
          <SettingRow
            title="启用媒体服局部刷新"
            description="STRM / 伴生文件变更后经宿主 /host/v1/mediaserver/refresh 触发局部刷新"
            control={
              <Switch
                checked={mediaRefresh.enabled}
                onChange={(v) => setMediaRefresh((prev) => ({ ...prev, enabled: v }))}
                label="启用媒体服局部刷新"
              />
            }
          />
          {mediaRefresh.enabled ? (
            <>
              <div className="ss-grid-2">
                <Field label="指定媒体服名称（server）" hint="留空表示刷新宿主配置的全部媒体服">
                  <input
                    className="ss-input"
                    value={mediaRefresh.server}
                    onChange={(e) => setMediaRefresh((prev) => ({ ...prev, server: e.target.value }))}
                    placeholder="留空 = 全部媒体服"
                  />
                </Field>
                <Field label="刷新防抖秒数（debounce_sec）" hint="1–120 秒，合并短时间内的多次文件变更">
                  <input
                    className="ss-input ss-num"
                    type="number"
                    min={1}
                    max={120}
                    step={1}
                    value={mediaRefresh.debounce_sec}
                    onChange={(e) => setMediaRefresh((prev) => ({ ...prev, debounce_sec: e.target.value }))}
                  />
                </Field>
              </div>
              <div className="ss-field">
                <span className="ss-label">可选路径映射（From → To）</span>
                <span className="ss-hint">将本地路径前缀替换为媒体服内可识别的路径前缀；留空则不替换</span>
                <div className="ss-map-list">
                  {mediaRefresh.path_mappings.map((pm, idx) => (
                    <div className="ss-inline-row" key={idx}>
                      <input
                        className="ss-input ss-mono"
                        value={pm.from}
                        onChange={(e) => updateRefreshMapping(idx, 'from', e.target.value)}
                        placeholder="/strm/movies"
                        aria-label={`媒体服路径映射 ${idx + 1} 的 From`}
                      />
                      <ArrowRight size={14} className="ss-inline-arrow" />
                      <input
                        className="ss-input ss-mono"
                        value={pm.to}
                        onChange={(e) => updateRefreshMapping(idx, 'to', e.target.value)}
                        placeholder="/media/movies"
                        aria-label={`媒体服路径映射 ${idx + 1} 的 To`}
                      />
                      <button
                        type="button"
                        className="ss-btn ss-btn--ghost ss-btn--icon ss-btn--sm ss-btn--danger-text"
                        onClick={() => removeRefreshMapping(idx)}
                        aria-label="删除媒体服路径映射"
                      >
                        <Trash2 size={14} />
                      </button>
                    </div>
                  ))}
                  <button type="button" className="ss-btn ss-btn--outline ss-btn--sm ss-add-btn" onClick={addRefreshMapping}>
                    <Plus size={13} />
                    添加路径映射
                  </button>
                </div>
              </div>
            </>
          ) : null}
        </div>
      </section>
      ) : (
      <section className="ss-surface">
        <SectionHead
          title="执行历史"
          description="记录扫描 / 重写 / 演练与有变更的定时增量（无变更定时空跑自动跳过，最多保留 500 条）"
          actions={
            <>
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => void loadHistory(filterTask, page)}
                disabled={histLoading}
              >
                <RefreshCw size={13} className={histLoading ? 'ss-spin' : undefined} />
                刷新历史
              </button>
              <button
                type="button"
                className="ss-btn ss-btn--ghost ss-btn--sm ss-btn--danger-text"
                onClick={() => setConfirmClear(true)}
                disabled={histLoading || clearing || history.total === 0}
              >
                <Trash2 size={13} />
                清空历史
              </button>
            </>
          }
        />

        <div className="ss-history-filters">
          <label className="ss-filter-label" htmlFor="ss-history-task-filter">
            按任务筛选
          </label>
          <select
            id="ss-history-task-filter"
            className="ss-select ss-filter-select"
            value={filterTask}
            onChange={(e) => {
              setFilterTask(e.target.value)
              setPage(1)
            }}
          >
            <option value="">全部任务</option>
            {taskOptions.map((opt) => (
              <option key={opt.id} value={opt.id}>
                {opt.name}
              </option>
            ))}
          </select>
        </div>

        {histError ? (
          <div className="ss-note ss-note--err" role="alert">
            <span className="ss-note-body">读取执行历史失败：{histError}</span>
          </div>
        ) : null}

        <div className="ss-table-wrap" tabIndex={0} role="region" aria-label="STRM 同步执行历史">
          <table className="ss-table">
            <thead>
              <tr>
                <th>时间</th>
                <th>任务</th>
                <th>触发</th>
                <th>模式 / 演练</th>
                <th>状态</th>
                <th className="ss-th-num">处理</th>
                <th className="ss-th-num">跳过</th>
                <th className="ss-th-num">伴生</th>
                <th className="ss-th-num">GC</th>
                <th className="ss-th-num">错误</th>
                <th className="ss-th-num">耗时</th>
                <th>摘要</th>
              </tr>
            </thead>
            <tbody>
              {histLoading && items.length === 0 ? (
                <tr className="ss-table-empty-row">
                  <td colSpan={12} className="ss-table-empty">
                    <Loader2 size={14} className="ss-spin" />
                    正在加载执行历史…
                  </td>
                </tr>
              ) : items.length === 0 ? (
                <tr className="ss-table-empty-row">
                  <td colSpan={12} className="ss-table-empty">
                    {histError ? '加载失败' : '暂无执行记录'}
                  </td>
                </tr>
              ) : (
                items.map((item, idx) => {
                  const st = historyStatusLabel(item.status)
                  const gcText =
                    item.gc_dirs_deleted > 0
                      ? `${item.gc_deleted} (+${item.gc_dirs_deleted} 目录)`
                      : String(item.gc_deleted ?? 0)
                  return (
                    <tr key={`${item.id}-${item.started_at}-${idx}`}>
                      <td data-label="时间" className="ss-nowrap ss-num" title={`结束时间 ${formatDateTime(item.finished_at)}`}>
                        {formatDateTime(item.started_at)}
                      </td>
                      <th scope="row" data-label="任务" className="ss-nowrap ss-td-task">
                        {item.task_name || item.task_id || '—'}
                      </th>
                      <td data-label="触发" className="ss-nowrap">{triggerLabel(item.trigger_type)}</td>
                      <td data-label="模式" className="ss-nowrap">
                        <span className="ss-badge-group">
                          <span className="ss-badge">{scanModeLabel(item.scan_mode)}</span>
                          {item.dry_run ? <span className="ss-badge ss-badge--warn">演练</span> : null}
                        </span>
                      </td>
                      <td data-label="状态" className="ss-nowrap">
                        <span className={`ss-badge ss-badge--${st.tone}`}>{st.label}</span>
                      </td>
                      <td data-label="处理" className="ss-td-num ss-num">{item.processed ?? 0}</td>
                      <td data-label="跳过" className="ss-td-num ss-num">{item.skipped ?? 0}</td>
                      <td data-label="伴生" className="ss-td-num ss-num">{item.metadata_synced ?? 0}</td>
                      <td data-label="GC" className="ss-td-num ss-num">{gcText}</td>
                      <td data-label="错误" className={`ss-td-num ss-num${item.errors > 0 ? ' ss-text-err' : ''}`}>{item.errors ?? 0}</td>
                      <td data-label="耗时" className="ss-td-num ss-num">{formatDuration(item.duration_ms)}</td>
                      <td data-label="摘要" className="ss-summary-cell" title={item.summary || ''}>
                        {item.summary ? truncate(item.summary, 80) : '—'}
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>

        <div className="ss-pagination">
          <span className="ss-hint ss-num">
            共 {history.total} 条 · 第 {page} / {totalPages} 页
          </span>
          <div className="ss-actions">
            <button
              type="button"
              className="ss-btn ss-btn--secondary ss-btn--sm"
              onClick={() => setPage((p) => Math.max(1, p - 1))}
              disabled={histLoading || page <= 1}
            >
              <ChevronLeft size={14} />
              上一页
            </button>
            <button
              type="button"
              className="ss-btn ss-btn--secondary ss-btn--sm"
              onClick={() => setPage((p) => p + 1)}
              disabled={histLoading || page >= totalPages}
            >
              下一页
              <ChevronRight size={14} />
            </button>
          </div>
        </div>
      </section>
      )}

      {confirmClear ? (
        <ConfirmDialog
          title={selectedTaskName ? `清空「${selectedTaskName}」执行历史` : '清空全部执行历史'}
          danger
          confirmLabel="确认清空"
          busy={clearing}
          portalTarget={portalTarget}
          onCancel={() => setConfirmClear(false)}
          onConfirm={() => void handleClearHistory()}
          message={
            selectedTaskName
              ? `确认清空任务「${selectedTaskName}」的 ${history.total} 条执行历史？仅删除历史日志，不会影响已生成的 STRM 文件或状态库索引。`
              : `确认清空全部 ${history.total} 条执行历史？仅删除历史日志，不会影响已生成的 STRM 文件或状态库索引。`
          }
        />
      ) : null}
    </div>
  )
}
