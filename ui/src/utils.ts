import type { GDriveAuthStatus, ScanHistory, TaskConfig } from './types'

export const DEFAULT_VIDEO_EXTENSIONS = [
  '.mp4', '.mkv', '.avi', '.ts', '.m2ts', '.iso',
  '.mov', '.wmv', '.flv', '.rmvb', '.webm', '.m4v', '.mpg', '.mpeg',
]

export const DEFAULT_METADATA_EXTENSIONS = [
  '.nfo', '.jpg', '.jpeg', '.png', '.webp',
]

export const DEFAULT_SUBTITLE_EXTENSIONS = [
  '.srt', '.ass', '.ssa', '.sub', '.idx', '.vtt', '.sup',
]

export function errText(err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err ?? '未知错误')
}

export function toMillis(raw: unknown): number | null {
  if (raw === null || raw === undefined || raw === '') return null
  if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) {
    return raw > 1e12 ? raw : raw * 1000
  }
  if (typeof raw === 'string') {
    const trimmed = raw.trim()
    if (!trimmed) return null
    const numeric = Number(trimmed)
    if (Number.isFinite(numeric) && numeric > 0) {
      return numeric > 1e12 ? numeric : numeric * 1000
    }
    const parsed = Date.parse(trimmed)
    if (!Number.isNaN(parsed)) return parsed
  }
  return null
}

export function formatDateTime(raw: unknown): string {
  const ms = toMillis(raw)
  if (ms === null) return '—'
  const d = new Date(ms)
  if (Number.isNaN(d.getTime())) return '—'
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

export function formatDuration(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0s'
  if (ms < 1000) return `${Math.round(ms)}ms`
  const totalSec = ms / 1000
  if (totalSec < 60) return `${totalSec.toFixed(totalSec < 10 ? 1 : 0)}s`
  const min = Math.floor(totalSec / 60)
  const sec = Math.round(totalSec % 60)
  if (min < 60) return `${min}m ${sec}s`
  const hour = Math.floor(min / 60)
  return `${hour}h ${min % 60}m`
}

export function formatBytes(bytes?: number | null): string {
  if (!bytes || bytes <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let value = bytes
  let idx = 0
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024
    idx += 1
  }
  return `${value.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`
}

export function parseList(text: string): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const part of text.split(/[,，\s]+/)) {
    const val = part.trim()
    if (!val) continue
    const key = val.toLowerCase()
    if (seen.has(key)) continue
    seen.add(key)
    out.push(val)
  }
  return out
}

export function joinList(items?: string[] | null): string {
  return (items || []).join(', ')
}

export function triggerLabel(raw?: string): string {
  switch ((raw || '').toLowerCase()) {
    case 'manual': return '手动'
    case 'cron': return '定时'
    case 'event': return '事件'
    case 'workflow': return '工作流'
    case 'mcp': return 'MCP'
    default: return raw || '—'
  }
}

export function sourceTypeLabel(raw?: string): string {
  switch ((raw || '').toLowerCase()) {
    case 'local': return '挂载盘'
    case 'gdrive': return 'GDrive'
    case 'rclone': return 'rclone RC'
    case 'openlist': return 'OpenList'
    case 'clouddrive2': return 'CloudDrive2'
    default: return raw || '未知'
  }
}

export function scanModeLabel(raw?: string): string {
  switch ((raw || '').toLowerCase()) {
    case 'full': return '全量'
    case 'incremental': return '增量'
    case 'rewrite': return '重写'
    case 'event': return '事件'
    default: return raw || '—'
  }
}

export function historyStatusLabel(raw?: string): { label: string; tone: 'ok' | 'warn' | 'err' | 'muted' } {
  switch ((raw || '').toLowerCase()) {
    case 'success': return { label: '成功', tone: 'ok' }
    case 'warning': return { label: '警告', tone: 'warn' }
    case 'failed': return { label: '失败', tone: 'err' }
    case 'canceled': return { label: '已取消', tone: 'muted' }
    default: return { label: raw || '未知', tone: 'muted' }
  }
}

export function lastRunSummary(hist?: ScanHistory): string {
  if (!hist) return '尚未执行'
  const st = historyStatusLabel(hist.status).label
  const parts = [st, formatDateTime(hist.started_at), formatDuration(hist.duration_ms)]
  return parts.join(' · ')
}

export function activeRunElapsed(startedAt: number): string {
  const startMs = toMillis(startedAt)
  if (startMs === null) return '0s'
  return formatDuration(Math.max(0, Date.now() - startMs))
}

export function isGDriveAuthorized(status?: GDriveAuthStatus | null): boolean {
  return Boolean(status && status.authorized)
}

export function gdriveExpiryMs(status?: GDriveAuthStatus | null): number | null {
  if (!status) return null
  return toMillis(status.expires_at ?? status.token_expiry ?? status.expiry)
}

export function gdriveIsExpired(status?: GDriveAuthStatus | null): boolean {
  if (!status) return false
  if (status.expired === true) return true
  const exp = gdriveExpiryMs(status)
  return exp !== null && exp <= Date.now()
}

export function cloneTask(task: TaskConfig): TaskConfig {
  return {
    ...task,
    sync_subtitles: Boolean(task.sync_subtitles),
    path_mappings: (task.path_mappings || []).map((m) => ({ ...m })),
    extensions: [...(task.extensions || [])],
    exclude_keywords: [...(task.exclude_keywords || [])],
    metadata_extensions: [...(task.metadata_extensions || [])],
    subtitle_extensions: [...(task.subtitle_extensions || [])],
    subtitle_mode: task.subtitle_mode === 'symlink' ? 'symlink' : 'copy',
    metadata_blacklist: [...(task.metadata_blacklist || [])],
    gc: { ...task.gc },
  }
}

export function newTaskDraft(): TaskConfig {
  return {
    id: '',
    name: '',
    enabled: true,
    source_type: 'local',
    src: '',
    dst: '',
    mode: 'local',
    url_prefix: '',
    path_mappings: [],
    extensions: [...DEFAULT_VIDEO_EXTENSIONS],
    exclude_keywords: [],
    min_file_size: '',
    follow_symlinks: false,
    schedule: '',
    gdrive_scan_mode: 'auto',
    overwrite_existing: false,
    sync_metadata: false,
    metadata_extensions: [...DEFAULT_METADATA_EXTENSIONS],
    metadata_mode: 'copy',
    sync_subtitles: false,
    subtitle_extensions: [...DEFAULT_SUBTITLE_EXTENSIONS],
    subtitle_mode: 'copy',
    metadata_overwrite: false,
    metadata_blacklist: [],
    gc: {
      delete_invalid_strm: false,
      delete_invalid_metadata: false,
      clean_empty_dirs: false,
      miss_threshold: 3,
      max_delete_ratio: 0.1,
    },
  }
}

export function truncate(text: string, max = 64): string {
  if (text.length <= max) return text
  return `${text.slice(0, max - 1)}…`
}
