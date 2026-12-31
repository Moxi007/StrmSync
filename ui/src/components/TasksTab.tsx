import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type KeyboardEvent as ReactKeyboardEvent,
  type SyntheticEvent,
} from 'react'
import {
  AlertTriangle,
  ArrowRight,
  Clock,
  Cloud,
  Database,
  FlaskConical,
  FolderOpen,
  FolderSync,
  HardDrive,
  History,
  Link2,
  Loader2,
  MoreHorizontal,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  ScrollText,
  Server,
  Square,
  Trash2,
  Zap,
} from 'lucide-react'
import type { PluginBridge } from '../bridge'
import type { Config, GDriveAuthStatus, Overview, TaskView } from '../types'
import {
  activeRunElapsed,
  errText,
  formatBytes,
  formatDateTime,
  formatDuration,
  gdriveExpiryMs,
  gdriveIsExpired,
  historyStatusLabel,
  isGDriveAuthorized,
  scanModeLabel,
  sourceTypeLabel,
  triggerLabel,
  truncate,
} from '../utils'
import { ConfirmDialog } from './ui'

interface TasksTabProps {
  bridge: PluginBridge
  overview: Overview
  config: Config
  portalTarget?: HTMLElement | null
  onRefresh: () => Promise<void>
  onNewTask: () => void
  onEditTask: (taskId: string) => void
  onDeleteTask: (task: TaskView) => Promise<void>
}

interface StatusBandProps {
  overview: Overview
  config: Config
  refreshing: boolean
  onRefresh: () => void
  onOpenLogs: () => void
  onNewTask: () => void
}

function eventSyncSummary(
  eventSync: Overview['event_sync'] | undefined,
  fallback: Config['event_sync'] | undefined,
): { label: string; tone: 'ok' | 'warn' | 'muted'; hint: string } {
  const es = eventSync || fallback
  if (!es) return { label: '未知', tone: 'muted', hint: '未返回事件联动配置' }
  const flags: Array<[string, boolean]> = [
    ['入库', es.on_transfer_complete],
    ['刮削', es.on_media_scraped],
    ['删除', es.on_file_deleted],
  ]
  const on = flags.filter(([, v]) => v).map(([k]) => k)
  if (on.length === 0) return { label: '已关闭', tone: 'muted', hint: '入库 · 刮削 · 删除均未开启' }
  if (on.length === flags.length) return { label: '全部开启', tone: 'ok', hint: '入库 · 刮削 · 删除联动中' }
  return { label: `部分开启 (${on.length}/3)`, tone: 'warn', hint: `已开启：${on.join(' · ')}` }
}

function gdriveSummary(status?: GDriveAuthStatus | null): { label: string; tone: 'ok' | 'warn' | 'err' | 'muted'; hint: string } {
  if (!status) return { label: '未配置', tone: 'muted', hint: 'GDrive 提供器未就绪' }
  if (!isGDriveAuthorized(status)) {
    return {
      label: '未授权',
      tone: status.enabled === false ? 'muted' : 'warn',
      hint: status.enabled === false ? 'GDrive 模块未启用' : '请前往 Google Drive 页完成 OAuth',
    }
  }
  const exp = gdriveExpiryMs(status)
  if (gdriveIsExpired(status)) {
    return { label: '已过期', tone: 'err', hint: exp ? `过期于 ${formatDateTime(exp)}` : '令牌已过期，请重新授权' }
  }
  return {
    label: '已授权',
    tone: 'ok',
    hint: exp ? `过期时间 ${formatDateTime(exp)}` : (status.message || 'OAuth 令牌有效'),
  }
}

function StatusBand({ overview, config, refreshing, onRefresh, onOpenLogs, onNewTask }: StatusBandProps) {
  const tasks = overview.tasks || []
  const enabledCount = tasks.filter((t) => t.enabled).length
  const indexed = overview.stats?.total_files ?? tasks.reduce((sum, t) => sum + (t.indexed_count || 0), 0)
  const dbBytes = overview.stats?.db_bytes ?? 0
  const ev = eventSyncSummary(overview.event_sync, config.event_sync)
  const gd = gdriveSummary(overview.gdrive)

  return (
    <section className="ss-surface ss-band">
      <div className="ss-stats">
        <div className="ss-stat">
          <div className="ss-stat-label">已启用任务</div>
          <div className="ss-stat-value ss-num">
            {enabledCount}
            <span className="ss-stat-sub"> / {tasks.length}</span>
          </div>
          <div className="ss-stat-hint">{overview.active_count > 0 ? `${overview.active_count} 个运行中` : '共配置任务数'}</div>
        </div>
        <div className="ss-stat">
          <div className="ss-stat-label">已索引 STRM</div>
          <div className="ss-stat-value ss-num">{indexed}</div>
          <div className="ss-stat-hint">{dbBytes > 0 ? `状态库 ${formatBytes(dbBytes)}` : '状态库索引总数'}</div>
        </div>
        <div className="ss-stat">
          <div className="ss-stat-label">联动入库态</div>
          <div className="ss-stat-value ss-stat-value--row">
            <span className={`ss-dot ss-dot--${ev.tone}`} />
            <span>{ev.label}</span>
          </div>
          <div className="ss-stat-hint">{ev.hint}</div>
        </div>
        <div className="ss-stat">
          <div className="ss-stat-label">GDrive 授权态</div>
          <div className="ss-stat-value ss-stat-value--row">
            <span className={`ss-dot ss-dot--${gd.tone}`} />
            <span>{gd.label}</span>
          </div>
          <div className="ss-stat-hint">{gd.hint}</div>
        </div>
      </div>
      <div className="ss-band-actions">
        <button type="button" className="ss-btn ss-btn--ghost ss-btn--sm" onClick={onOpenLogs}>
          <ScrollText size={14} />
          查看插件日志
        </button>
        <button type="button" className="ss-btn ss-btn--secondary ss-btn--sm" onClick={onRefresh} disabled={refreshing}>
          {refreshing ? <Loader2 size={14} className="ss-spin" /> : <RefreshCw size={14} />}
          刷新
        </button>
        <button type="button" className="ss-btn ss-btn--primary ss-btn--sm" onClick={onNewTask}>
          <Plus size={14} />
          新增任务
        </button>
      </div>
    </section>
  )
}

const SUPPORTS_POPOVER =
  typeof HTMLElement !== 'undefined' &&
  Object.prototype.hasOwnProperty.call(HTMLElement.prototype, 'popover')
const SUPPORTS_COMMAND =
  typeof HTMLButtonElement !== 'undefined' && 'commandForElement' in HTMLButtonElement.prototype
const SUPPORTS_ANCHOR_AREA =
  SUPPORTS_POPOVER &&
  typeof CSS !== 'undefined' &&
  typeof CSS.supports === 'function' &&
  CSS.supports('position-area', 'block-end') &&
  CSS.supports('anchor-name', '--a')
const SUPPORTS_FOCUSGROUP =
  typeof HTMLElement !== 'undefined' && 'focusGroup' in HTMLElement.prototype

function TaskCard({
  task,
  bridgeMode,
  busyAction,
  onRun,
  onStop,
  onResetToken,
  onEdit,
  onAskDelete,
}: {
  task: TaskView
  bridgeMode: PluginBridge['mode']
  busyAction?: string
  onRun: (task: TaskView, opts: { dry_run?: boolean; rewrite_only?: boolean }, action: string) => void
  onStop: (task: TaskView) => void
  onResetToken: (task: TaskView) => void
  onEdit: (task: TaskView) => void
  onAskDelete: (task: TaskView) => void
}) {
  const active = task.active
  const running = Boolean(active && (active.running || active.task_id))
  const busy = Boolean(busyAction)
  const disabled = !task.enabled
  const sourceType = (task.source_type || 'local').toLowerCase()
  const isGDrive = sourceType === 'gdrive'
  const isLocal = sourceType === 'local'
  const metadataLabel = task.metadata_mode === 'symlink' ? '软链' : '复制'
  const subtitleLabel = task.subtitle_mode === 'symlink' ? '软链' : '复制'
  const lastStatus = task.last_run ? historyStatusLabel(task.last_run.status) : null
  const [menuOpen, setMenuOpen] = useState(false)
  const rawId = useId()
  const safeId = rawId.replace(/[^a-zA-Z0-9_-]/g, '')
  const triggerId = `ss-task-menu-trigger-${safeId}`
  const menuId = `ss-task-menu-${safeId}`
  const anchorName = `--${menuId}`
  const wrapRef = useRef<HTMLDivElement | null>(null)
  const triggerRef = useRef<HTMLButtonElement | null>(null)
  const popoverRef = useRef<HTMLDivElement | null>(null)
  const menuListRef = useRef<HTMLDivElement | null>(null)
  const pointerOpenRef = useRef(false)
  const enterOnOpenRef = useRef(false)

  const getEnabledItems = useCallback((): HTMLButtonElement[] => {
    const list = menuListRef.current
    if (!list) return []
    return Array.from(list.querySelectorAll<HTMLButtonElement>('button')).filter(
      (btn) => !btn.disabled && btn.getAttribute('aria-disabled') !== 'true',
    )
  }, [])

  const focusFirstMenuItem = useCallback(() => {
    const items = getEnabledItems()
    items[0]?.focus({ preventScroll: true })
  }, [getEnabledItems])

  const clearFallbackPosition = useCallback(() => {
    const el = popoverRef.current
    if (!el) return
    el.style.left = ''
    el.style.top = ''
  }, [])

  const positionFallbackMenu = useCallback(() => {
    const triggerEl = triggerRef.current
    const popoverEl = popoverRef.current
    if (!triggerEl || !popoverEl) return
    const triggerRect = triggerEl.getBoundingClientRect()
    const menuRect = popoverEl.getBoundingClientRect()
    const vw = document.documentElement.clientWidth || window.innerWidth
    const vh = document.documentElement.clientHeight || window.innerHeight
    const gap = 6
    const pad = 8

    const spaceBelow = vh - triggerRect.bottom - gap - pad
    const spaceAbove = triggerRect.top - gap - pad
    let top: number
    if (menuRect.height <= spaceBelow) {
      top = triggerRect.bottom + gap
    } else if (menuRect.height <= spaceAbove) {
      top = triggerRect.top - gap - menuRect.height
    } else if (bridgeMode === 'iframe') {
      top = triggerRect.bottom + gap
    } else {
      const preferred =
        spaceAbove > spaceBelow
          ? triggerRect.top - gap - menuRect.height
          : triggerRect.bottom + gap
      top = Math.min(Math.max(pad, preferred), Math.max(pad, vh - menuRect.height - pad))
    }

    let left = triggerRect.right - menuRect.width
    if (left < pad) left = triggerRect.left
    left = Math.min(Math.max(pad, left), Math.max(pad, vw - menuRect.width - pad))

    popoverEl.style.left = `${Math.round(left)}px`
    popoverEl.style.top = `${Math.round(top)}px`
  }, [bridgeMode])

  const closeMenu = useCallback(
    (restoreFocus = false) => {
      const popoverEl = popoverRef.current
      if (SUPPORTS_POPOVER && popoverEl?.matches(':popover-open')) {
        popoverEl.hidePopover()
      }
      setMenuOpen(false)
      pointerOpenRef.current = false
      enterOnOpenRef.current = false
      if (!SUPPORTS_ANCHOR_AREA) clearFallbackPosition()
      if (restoreFocus && !SUPPORTS_POPOVER) {
        triggerRef.current?.focus({ preventScroll: true })
      }
    },
    [clearFallbackPosition],
  )

  useEffect(() => {
    if (busy && menuOpen) closeMenu(false)
  }, [busy, menuOpen, closeMenu])

  useLayoutEffect(() => {
    if (!menuOpen) return
    if (!SUPPORTS_ANCHOR_AREA) {
      positionFallbackMenu()
      const onViewportChange = () => positionFallbackMenu()
      window.addEventListener('resize', onViewportChange)
      window.addEventListener('scroll', onViewportChange, true)
      if (!SUPPORTS_POPOVER && enterOnOpenRef.current) {
        enterOnOpenRef.current = false
        focusFirstMenuItem()
      }
      return () => {
        window.removeEventListener('resize', onViewportChange)
        window.removeEventListener('scroll', onViewportChange, true)
      }
    }
    if (!SUPPORTS_POPOVER && enterOnOpenRef.current) {
      enterOnOpenRef.current = false
      focusFirstMenuItem()
    }
  }, [menuOpen, positionFallbackMenu, focusFirstMenuItem])

  useEffect(() => {
    if (SUPPORTS_POPOVER || !menuOpen) return
    const onPointerDown = (ev: PointerEvent) => {
      const wrapEl = wrapRef.current
      if (!wrapEl) return
      const path = typeof ev.composedPath === 'function' ? ev.composedPath() : []
      if (!path.includes(wrapEl) && !wrapEl.contains(ev.target as Node)) {
        closeMenu(false)
      }
    }
    const onKeyDown = (ev: KeyboardEvent) => {
      if (ev.key === 'Escape') {
        ev.preventDefault()
        closeMenu(true)
      }
    }
    document.addEventListener('pointerdown', onPointerDown)
    window.addEventListener('keydown', onKeyDown)
    return () => {
      document.removeEventListener('pointerdown', onPointerDown)
      window.removeEventListener('keydown', onKeyDown)
    }
  }, [menuOpen, closeMenu])

  const handlePopoverToggle = useCallback(
    (ev: SyntheticEvent<HTMLDivElement>) => {
      const newState = (ev.nativeEvent as ToggleEvent).newState
      if (newState === 'open') {
        setMenuOpen(true)
        if (!SUPPORTS_ANCHOR_AREA) positionFallbackMenu()
        if (enterOnOpenRef.current) {
          enterOnOpenRef.current = false
          pointerOpenRef.current = false
          focusFirstMenuItem()
        } else if (pointerOpenRef.current) {
          pointerOpenRef.current = false
          triggerRef.current?.focus({ preventScroll: true })
        }
      } else {
        setMenuOpen(false)
        pointerOpenRef.current = false
        enterOnOpenRef.current = false
        if (!SUPPORTS_ANCHOR_AREA) clearFallbackPosition()
      }
    },
    [positionFallbackMenu, focusFirstMenuItem, clearFallbackPosition],
  )

  const handleTriggerKeyDown = useCallback(
    (ev: ReactKeyboardEvent<HTMLButtonElement>) => {
      if (ev.key === 'ArrowDown') {
        ev.preventDefault()
        if (menuOpen) {
          focusFirstMenuItem()
        } else {
          enterOnOpenRef.current = true
          pointerOpenRef.current = false
          triggerRef.current?.click()
        }
      } else if ((ev.key === 'Enter' || ev.key === ' ') && !menuOpen) {
        enterOnOpenRef.current = true
        pointerOpenRef.current = false
      }
    },
    [menuOpen, focusFirstMenuItem],
  )

  const handleMenuKeyDown = useCallback(
    (ev: ReactKeyboardEvent<HTMLDivElement>) => {
      if (ev.key === 'Tab') {
        closeMenu(false)
        return
      }
      if (ev.key === 'Escape' && !SUPPORTS_POPOVER) {
        ev.preventDefault()
        closeMenu(true)
        return
      }
      const items = getEnabledItems()
      if (items.length === 0) return
      if (ev.key === 'Home') {
        ev.preventDefault()
        items[0].focus({ preventScroll: true })
        return
      }
      if (ev.key === 'End') {
        ev.preventDefault()
        items[items.length - 1].focus({ preventScroll: true })
        return
      }
      if (!SUPPORTS_FOCUSGROUP && (ev.key === 'ArrowDown' || ev.key === 'ArrowUp')) {
        ev.preventDefault()
        const root = menuListRef.current?.getRootNode() as Document | ShadowRoot | undefined
        const activeEl = root?.activeElement
        const current = activeEl instanceof HTMLButtonElement ? items.indexOf(activeEl) : -1
        const delta = ev.key === 'ArrowUp' ? -1 : 1
        const nextIdx = current < 0 ? (delta > 0 ? 0 : items.length - 1) : (current + delta + items.length) % items.length
        items[nextIdx].focus({ preventScroll: true })
      }
    },
    [closeMenu, getEnabledItems],
  )

  const triggerMenuAction = (fn: () => void) => {
    closeMenu(false)
    fn()
  }

  const triggerInvokerProps: Record<string, unknown> = SUPPORTS_COMMAND
    ? { commandfor: menuId, command: 'toggle-popover' }
    : SUPPORTS_POPOVER
      ? { popoverTarget: menuId }
      : { onClick: () => setMenuOpen((prev) => !prev) }
  const menuItemRoleProps = SUPPORTS_FOCUSGROUP ? {} : { role: 'menuitem' as const }

  return (
    <article className={`ss-task${disabled ? ' is-disabled' : ''}`}>
      <div className="ss-task-head">
        <div className="ss-task-title">
          <h2 className="ss-task-name">{task.name || '未命名任务'}</h2>
          <span className={`ss-badge ${task.enabled ? 'ss-badge--ok' : ''}`}>{task.enabled ? '已启用' : '已停用'}</span>
          <span className="ss-badge ss-badge--accent">
            {isGDrive ? (
              <Cloud size={11} />
            ) : isLocal ? (
              <HardDrive size={11} />
            ) : (
              <Server size={11} />
            )}
            {sourceTypeLabel(sourceType)}
          </span>
          <span className="ss-badge">{task.mode === 'url' ? 'URL 模式' : '本地路径'}</span>
          {task.sync_metadata ? <span className="ss-badge">元数据 · {metadataLabel}</span> : null}
          {task.sync_subtitles ? <span className="ss-badge">字幕 · {subtitleLabel}</span> : null}
          {running ? (
            <span className="ss-badge ss-badge--accent">
              <Loader2 size={11} className="ss-spin" />
              运行中
            </span>
          ) : null}
        </div>
        <div className="ss-actions ss-task-actions">
          {running ? (
            <button
              type="button"
              className="ss-btn ss-btn--danger ss-btn--sm"
              disabled={busy}
              onClick={() => onStop(task)}
            >
              {busyAction === 'stop' ? <Loader2 size={13} className="ss-spin" /> : <Square size={13} />}
              停止
            </button>
          ) : (
            <button
              type="button"
              className="ss-btn ss-btn--primary ss-btn--sm"
              disabled={busy}
              onClick={() => onRun(task, {}, 'run')}
              title="增量扫描并生成 STRM"
            >
              {busyAction === 'run' ? <Loader2 size={13} className="ss-spin" /> : <Play size={13} />}
              扫描
            </button>
          )}
          <button
            type="button"
            className="ss-btn ss-btn--secondary ss-btn--sm"
            disabled={busy}
            onClick={() => onEdit(task)}
          >
            <Pencil size={13} />
            编辑
          </button>
          <div className="ss-menu-wrap" ref={wrapRef}>
            <button
              ref={triggerRef}
              id={triggerId}
              type="button"
              className="ss-btn ss-btn--outline ss-btn--sm"
              aria-haspopup="menu"
              aria-expanded={menuOpen}
              aria-label={`任务 ${task.name || '未命名任务'} 更多操作`}
              disabled={busy}
              style={SUPPORTS_ANCHOR_AREA ? ({ anchorName } as CSSProperties) : undefined}
              onPointerDown={() => {
                pointerOpenRef.current = true
                enterOnOpenRef.current = false
              }}
              onKeyDown={handleTriggerKeyDown}
              {...triggerInvokerProps}
            >
              {busyAction && busyAction !== 'run' && busyAction !== 'stop' ? (
                <Loader2 size={13} className="ss-spin" />
              ) : (
                <MoreHorizontal size={14} />
              )}
              更多
            </button>
            <div
              ref={popoverRef}
              id={menuId}
              className={`ss-menu-popover${menuOpen ? ' is-open' : ''}${SUPPORTS_POPOVER ? '' : ' is-fallback'}`}
              style={SUPPORTS_ANCHOR_AREA ? ({ positionAnchor: anchorName } as CSSProperties) : undefined}
              {...(SUPPORTS_POPOVER ? { popover: 'auto' as const } : {})}
              onToggle={SUPPORTS_POPOVER ? handlePopoverToggle : undefined}
            >
              <div
                ref={menuListRef}
                className="ss-menu"
                aria-labelledby={triggerId}
                {...({ focusgroup: 'menu nomemory' } as Record<string, unknown>)}
                {...(!SUPPORTS_FOCUSGROUP ? { role: 'menu' } : {})}
                onKeyDown={handleMenuKeyDown}
              >
                <button
                  type="button"
                  {...menuItemRoleProps}
                  className="ss-menu-item"
                  disabled={busy}
                  onClick={() => triggerMenuAction(() => onRun(task, { dry_run: true }, 'dry'))}
                >
                  <FlaskConical size={13} />
                  <span>演练（不写入磁盘）</span>
                </button>
                <button
                  type="button"
                  {...menuItemRoleProps}
                  className="ss-menu-item"
                  disabled={busy}
                  onClick={() => triggerMenuAction(() => onRun(task, { rewrite_only: true }, 'rewrite'))}
                >
                  <RefreshCw size={13} />
                  <span>重写已有 STRM</span>
                </button>
                {isGDrive ? (
                  <button
                    type="button"
                    {...menuItemRoleProps}
                    className="ss-menu-item"
                    disabled={busy}
                    onClick={() => triggerMenuAction(() => onResetToken(task))}
                  >
                    <RotateCcw size={13} />
                    <span>重置增量游标</span>
                  </button>
                ) : null}
                <hr aria-hidden="true" className="ss-menu-sep" />
                <button
                  type="button"
                  {...menuItemRoleProps}
                  className="ss-menu-item ss-menu-item--danger"
                  disabled={busy || running}
                  onClick={() => triggerMenuAction(() => onAskDelete(task))}
                >
                  <Trash2 size={13} />
                  <span>{running ? '删除（请先停止任务）' : '删除任务'}</span>
                </button>
              </div>
            </div>
          </div>
        </div>
      </div>

      <div className="ss-path">
        <FolderOpen size={14} className="ss-path-icon" />
        <code className="ss-path-text">{task.src || '未填写源路径'}</code>
        <ArrowRight size={14} className="ss-path-arrow" />
        <code className="ss-path-text">{task.dst || '未填写输出路径'}</code>
      </div>

      <div className="ss-task-meta">
        <span className="ss-meta-item">
          <Clock size={13} />
          {task.schedule ? (
            <>
              计划 <code className="ss-inline-code">{task.schedule}</code>
            </>
          ) : (
            '仅手动触发'
          )}
        </span>
        <span className="ss-meta-item">
          <Database size={13} />
          已索引 <strong className="ss-num">{task.indexed_count ?? 0}</strong>
        </span>
        {task.mode === 'url' && task.url_prefix ? (
          <span className="ss-meta-item" title={task.url_prefix}>
            <Link2 size={13} />
            URL 前缀 {truncate(task.url_prefix, 42)}
          </span>
        ) : null}
        {isGDrive ? (
          <span className="ss-meta-item">
            <Cloud size={13} />
            扫描策略 {task.gdrive_scan_mode === 'full' ? '每次全量' : task.gdrive_scan_mode === 'incremental' ? '仅增量' : '自动'}
          </span>
        ) : null}
      </div>

      <div className="ss-task-meta">
        <span className="ss-meta-item">
          <History size={13} />
          {task.last_run && lastStatus ? (
            <>
              上次执行
              <span className={`ss-badge ss-badge--${lastStatus.tone}`}>{lastStatus.label}</span>
              <span>{formatDateTime(task.last_run.started_at)}</span>
              <span className="ss-num">{formatDuration(task.last_run.duration_ms)}</span>
              <span className="ss-num">
                处理 {task.last_run.processed} · 跳过 {task.last_run.skipped} · 伴生 {task.last_run.metadata_synced} · 错误{' '}
                {task.last_run.errors}
              </span>
            </>
          ) : (
            '尚未执行'
          )}
        </span>
        {task.last_run?.summary ? (
          <span className="ss-meta-item ss-meta-summary" title={task.last_run.summary}>
            摘要：{truncate(task.last_run.summary, 72)}
          </span>
        ) : null}
        {isGDrive && task.gdrive_state ? (
          <span className="ss-meta-item">
            <Zap size={13} />
            增量游标 {task.gdrive_state.change_token ? '已建立' : '未建立'} · 上次全量{' '}
            {formatDateTime(task.gdrive_state.last_full_scan)} · 上次增量{' '}
            {formatDateTime(task.gdrive_state.last_incr_scan)}
          </span>
        ) : null}
      </div>

      {active && running ? (
        <div className="ss-progress" aria-live="polite">
          <div className="ss-progress-head">
            <span className="ss-progress-running">
              <Loader2 size={14} className="ss-spin" />
              正在执行
            </span>
            <span className="ss-meta-item">
              触发 {triggerLabel(active.trigger)} · 模式 {scanModeLabel(active.scan_mode)}
              {active.dry_run ? ' · 演练' : ''} · 已运行 <span className="ss-num">{activeRunElapsed(active.started_at)}</span>
            </span>
          </div>
          <div className="ss-progress-stats">
            <div className="ss-progress-stat">
              <span className="ss-progress-label">已扫描</span>
              <span className="ss-progress-value ss-num">{active.scanned}</span>
            </div>
            <div className="ss-progress-stat">
              <span className="ss-progress-label">{active.dry_run ? '将新建' : '新建'}</span>
              <span className="ss-progress-value ss-num">{active.processed}</span>
            </div>
            <div className="ss-progress-stat">
              <span className="ss-progress-label">跳过</span>
              <span className="ss-progress-value ss-num">{active.skipped}</span>
            </div>
            <div className="ss-progress-stat">
              <span className="ss-progress-label">伴生</span>
              <span className="ss-progress-value ss-num">{active.metadata_synced}</span>
            </div>
            <div className="ss-progress-stat">
              <span className="ss-progress-label">错误</span>
              <span className={`ss-progress-value ss-num${active.errors > 0 ? ' is-err' : ''}`}>{active.errors}</span>
            </div>
          </div>
          {active.current_file ? (
            <div className="ss-progress-file" title={active.current_file}>
              <FolderOpen size={13} />
              <span className="ss-mono">{active.current_file}</span>
            </div>
          ) : null}
        </div>
      ) : null}
    </article>
  )
}

export default function TasksTab({
  bridge,
  overview,
  config,
  portalTarget,
  onRefresh,
  onNewTask,
  onEditTask,
  onDeleteTask,
}: TasksTabProps) {
  const [refreshing, setRefreshing] = useState(false)
  const [busyMap, setBusyMap] = useState<Record<string, string>>({})
  const [deleteTarget, setDeleteTarget] = useState<TaskView | null>(null)
  const [deleting, setDeleting] = useState(false)

  const tasks = overview.tasks || []
  const conflicts = overview.conflicts || []

  const setTaskBusy = (taskId: string, action?: string) => {
    setBusyMap((prev) => {
      const next = { ...prev }
      if (action) next[taskId] = action
      else delete next[taskId]
      return next
    })
  }

  const handleRefresh = async () => {
    setRefreshing(true)
    try {
      await onRefresh()
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setRefreshing(false)
    }
  }

  const handleRun = async (
    task: TaskView,
    opts: { dry_run?: boolean; rewrite_only?: boolean },
    action: string,
  ) => {
    if (!task.id) {
      bridge.toast('error', '任务缺少 ID，无法执行')
      return
    }
    setTaskBusy(task.id, action)
    try {
      const res = await bridge.request<unknown>(`/tasks/${encodeURIComponent(task.id)}/run`, {
        method: 'POST',
        body: opts,
      })
      const fallback = opts.dry_run ? '演练已启动' : opts.rewrite_only ? 'STRM 重写已启动' : '扫描已启动'
      bridge.toast('success', res.message || fallback)
      void onRefresh().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setTaskBusy(task.id)
    }
  }

  const handleStop = async (task: TaskView) => {
    setTaskBusy(task.id, 'stop')
    try {
      const res = await bridge.request<unknown>(`/tasks/${encodeURIComponent(task.id)}/stop`, {
        method: 'POST',
        body: {},
      })
      bridge.toast('success', res.message || '已发送停止信号')
      void onRefresh().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setTaskBusy(task.id)
    }
  }

  const handleResetToken = async (task: TaskView) => {
    setTaskBusy(task.id, 'reset')
    try {
      const res = await bridge.request<unknown>(`/tasks/${encodeURIComponent(task.id)}/reset-token`, {
        method: 'POST',
        body: {},
      })
      bridge.toast('success', res.message || '已清空增量游标')
      void onRefresh().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setTaskBusy(task.id)
    }
  }

  const confirmDelete = async () => {
    if (!deleteTarget) return
    setDeleting(true)
    setTaskBusy(deleteTarget.id, 'delete')
    try {
      await onDeleteTask(deleteTarget)
      setDeleteTarget(null)
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setDeleting(false)
      if (deleteTarget?.id) setTaskBusy(deleteTarget.id)
    }
  }

  const conflictItems = useMemo(() => conflicts, [conflicts])

  return (
    <div className="ss-stack">
      <StatusBand
        overview={overview}
        config={config}
        refreshing={refreshing}
        onRefresh={() => void handleRefresh()}
        onOpenLogs={() => bridge.openLogModal()}
        onNewTask={onNewTask}
      />

      {conflictItems.length > 0 ? (
        <div className="ss-note ss-note--err" role="alert">
          <AlertTriangle size={16} className="ss-note-icon" />
          <div className="ss-note-body">
            <strong>与 MoviePilot 原生 STRM 目录存在 {conflictItems.length} 处冲突</strong>
            <ul className="ss-conflict-list">
              {conflictItems.map((c, idx) => (
                <li key={`${c.task_id}-${c.native_strm_path}-${idx}`}>
                  任务「{c.task_name}」的输出目录 <code className="ss-inline-code">{c.task_dst}</code> 与原生目录「
                  {c.native_dir_name}」(<code className="ss-inline-code">{c.native_strm_path}</code>
                  {c.native_storage ? ` · ${c.native_storage}` : ''}) 重叠或嵌套；执行会被拦截，请修改输出目录。
                </li>
              ))}
            </ul>
          </div>
        </div>
      ) : null}

      {tasks.length === 0 ? (
        <section className="ss-surface ss-empty">
          <FolderSync size={30} className="ss-empty-icon" />
          <h3 className="ss-empty-title">还没有同步任务</h3>
          <p className="ss-empty-desc">创建第一条任务，将挂载盘、Google Drive 或直连数据源的媒体目录生成为 STRM 索引。</p>
          <button type="button" className="ss-btn ss-btn--primary" onClick={onNewTask}>
            <Plus size={15} />
            新增任务
          </button>
        </section>
      ) : (
        <div className="ss-task-list">
          {tasks.map((task) => (
            <TaskCard
              key={task.id || task.name}
              task={task}
              bridgeMode={bridge.mode}
              busyAction={busyMap[task.id]}
              onRun={(t, opts, action) => void handleRun(t, opts, action)}
              onStop={(t) => void handleStop(t)}
              onResetToken={(t) => void handleResetToken(t)}
              onEdit={(t) => onEditTask(t.id)}
              onAskDelete={(t) => setDeleteTarget(t)}
            />
          ))}
        </div>
      )}

      {deleteTarget ? (
        <ConfirmDialog
          title="删除任务"
          danger
          confirmLabel="删除任务"
          busy={deleting}
          portalTarget={portalTarget}
          onCancel={() => setDeleteTarget(null)}
          onConfirm={() => void confirmDelete()}
          message={
            <div className="ss-stack ss-stack--sm">
              <p>
                确认删除任务「<strong>{deleteTarget.name || deleteTarget.id}</strong>」？
              </p>
              <p className="ss-hint">
                任务配置与其索引数据（{deleteTarget.indexed_count ?? 0} 条 STRM 记录）将一并清理，已生成的 STRM 文件不会被删除。
              </p>
            </div>
          }
        />
      ) : null}
    </div>
  )
}
