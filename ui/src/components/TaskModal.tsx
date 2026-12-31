import { useEffect, useMemo, useState } from 'react'
import {
  AlertTriangle,
  ArrowLeft,
  ArrowRight,
  CheckCircle2,
  Loader2,
  Plus,
  ShieldCheck,
  Trash2,
} from 'lucide-react'
import type { PluginBridge } from '../bridge'
import type {
  Config,
  DirectoryMapping,
  PathCheckResult,
  PathMapping,
  TaskConfig,
} from '../types'
import {
  DEFAULT_METADATA_EXTENSIONS,
  DEFAULT_SUBTITLE_EXTENSIONS,
  DEFAULT_VIDEO_EXTENSIONS,
  cloneTask,
  errText,
  joinList,
  parseList,
  sourceTypeLabel,
} from '../utils'
import { Field, SettingRow, Switch } from './ui'

interface TaskModalProps {
  bridge: PluginBridge
  task: TaskConfig
  config: Config
  onClose: () => void
  onSave: (task: TaskConfig) => Promise<void>
}

interface CheckState {
  tone: 'ok' | 'err' | 'pending'
  message: string
}

const CRON_PRESETS: Array<{ label: string; expr: string }> = [
  { label: '每分钟', expr: '* * * * *' },
  { label: '每 5 分钟', expr: '*/5 * * * *' },
  { label: '每小时', expr: '0 * * * *' },
  { label: '每天 03:00', expr: '0 3 * * *' },
  { label: '每周日 03:00', expr: '0 3 * * 0' },
]

const SOURCE_TYPES = ['local', 'gdrive', 'rclone', 'openlist', 'clouddrive2']

export default function TaskModal({
  bridge,
  task,
  config,
  onClose,
  onSave,
}: TaskModalProps) {
  const base = useMemo(() => cloneTask(task), [task])
  const isNew = !base.id
  const [draft, setDraft] = useState<TaskConfig>(base)
  const [extensionsText, setExtensionsText] = useState(
    joinList(base.extensions && base.extensions.length ? base.extensions : DEFAULT_VIDEO_EXTENSIONS),
  )
  const [excludeText, setExcludeText] = useState(joinList(base.exclude_keywords))
  const [minFileSize, setMinFileSize] = useState(base.min_file_size || '')
  const [schedule, setSchedule] = useState(base.schedule || '')
  const [metaExtText, setMetaExtText] = useState(
    joinList(
      base.metadata_extensions && base.metadata_extensions.length
        ? base.metadata_extensions
        : DEFAULT_METADATA_EXTENSIONS,
    ),
  )
  const [subExtText, setSubExtText] = useState(
    joinList(
      base.subtitle_extensions && base.subtitle_extensions.length
        ? base.subtitle_extensions
        : DEFAULT_SUBTITLE_EXTENSIONS,
    ),
  )
  const [metaBlacklistText, setMetaBlacklistText] = useState(joinList(base.metadata_blacklist))
  const [missText, setMissText] = useState(String(base.gc?.miss_threshold ?? 3))
  const [ratioText, setRatioText] = useState(String(base.gc?.max_delete_ratio ?? 0.1))
  const [hostDirs, setHostDirs] = useState<DirectoryMapping[]>([])
  const [srcCheck, setSrcCheck] = useState<CheckState | null>(null)
  const [dstCheck, setDstCheck] = useState<CheckState | null>(null)
  const [saving, setSaving] = useState(false)
  const [formError, setFormError] = useState('')

  const sourceType = (draft.source_type || 'local').toLowerCase()
  const isLocal = sourceType === 'local'
  const isGDrive = sourceType === 'gdrive'
  const isRclone = sourceType === 'rclone'
  const isOpenList = sourceType === 'openlist'
  const isCloudDrive2 = sourceType === 'clouddrive2'
  const isDirect = isRclone || isOpenList || isCloudDrive2
  const isUrlMode = draft.mode === 'url'

  useEffect(() => {
    let alive = true
    bridge
      .request<{ directories?: DirectoryMapping[] }>('/host/directories')
      .then(({ data }) => {
        if (alive && data && Array.isArray(data.directories)) {
          setHostDirs(data.directories)
        }
      })
      .catch(() => {})
    return () => {
      alive = false
    }
  }, [bridge])

  const localSourceOptions = useMemo(() => {
    const out: Array<{ path: string; label: string }> = []
    const seen = new Set<string>()
    for (const dir of hostDirs) {
      const entries: Array<[string | undefined, string]> = [
        [dir.download_path, '下载'],
        [dir.library_path, '媒体库'],
      ]
      for (const [raw, tag] of entries) {
        const value = typeof raw === 'string' ? raw.trim() : ''
        if (!value || seen.has(value)) continue
        seen.add(value)
        out.push({ path: value, label: `${tag} · ${dir.name || '目录'} · ${value}` })
      }
    }
    return out
  }, [hostDirs])

  const rootMappings = useMemo(
    () => (config.gdrive?.root_mappings || []).filter((rm) => rm.local_path),
    [config.gdrive],
  )

  const directRootMappings = useMemo(() => {
    if (isRclone) {
      return (config.rclone?.root_mappings || [])
        .filter((rm) => rm.local_path)
        .map((rm, idx) => ({
          key: rm.id || `${rm.local_path}-${idx}`,
          local_path: rm.local_path,
          label: `${rm.name || rm.local_path} · ${rm.remote_name || '未填 remote'}:${rm.remote_path || '/'}`,
        }))
    }
    if (isOpenList) {
      return (config.openlist?.root_mappings || [])
        .filter((rm) => rm.local_path)
        .map((rm, idx) => ({
          key: rm.id || `${rm.local_path}-${idx}`,
          local_path: rm.local_path,
          label: `${rm.name || rm.local_path} · ${rm.remote_path || '/'}`,
        }))
    }
    if (isCloudDrive2) {
      return (config.clouddrive2?.root_mappings || [])
        .filter((rm) => rm.local_path)
        .map((rm, idx) => ({
          key: rm.id || `${rm.local_path}-${idx}`,
          local_path: rm.local_path,
          label: `${rm.name || rm.local_path} · ${rm.remote_path || '/'}`,
        }))
    }
    return []
  }, [config.rclone, config.openlist, config.clouddrive2, isRclone, isOpenList, isCloudDrive2])

  const directProviderEnabled = isRclone
    ? Boolean(config.rclone?.enabled)
    : isOpenList
      ? Boolean(config.openlist?.enabled)
      : isCloudDrive2
        ? Boolean(config.clouddrive2?.enabled)
        : true

  const patch = (updates: Partial<TaskConfig>) => {
    setDraft((prev) => ({ ...prev, ...updates }))
  }

  const handleSourceTypeChange = (next: string) => {
    patch({
      source_type: next,
      follow_symlinks: next === 'local' ? draft.follow_symlinks : false,
      gdrive_scan_mode: next === 'gdrive' ? draft.gdrive_scan_mode || 'auto' : 'auto',
    })
    setSrcCheck(null)
  }

  const patchGc = (updates: Partial<TaskConfig['gc']>) => {
    setDraft((prev) => ({ ...prev, gc: { ...prev.gc, ...updates } }))
  }

  const updateMapping = (idx: number, key: keyof PathMapping, value: string) => {
    setDraft((prev) => ({
      ...prev,
      path_mappings: (prev.path_mappings || []).map((item, i) =>
        i === idx ? { ...item, [key]: value } : item,
      ),
    }))
  }

  const addMapping = () => {
    setDraft((prev) => ({
      ...prev,
      path_mappings: [...(prev.path_mappings || []), { from: '', to: '' }],
    }))
  }

  const removeMapping = (idx: number) => {
    setDraft((prev) => ({
      ...prev,
      path_mappings: (prev.path_mappings || []).filter((_, i) => i !== idx),
    }))
  }

  const checkPath = async (role: 'src' | 'dst') => {
    const rawPath = (role === 'src' ? draft.src : draft.dst).trim()
    const setter = role === 'src' ? setSrcCheck : setDstCheck
    if (!rawPath) {
      setter({ tone: 'err', message: role === 'src' ? '请先填写源目录' : '请先填写输出目录' })
      return
    }
    setter({ tone: 'pending', message: '正在检测路径可达性与冲突…' })
    try {
      const res = await bridge.request<PathCheckResult>('/paths/check', {
        method: 'POST',
        body: { path: rawPath, role },
      })
      const data = res.data
      if (data && data.ok) {
        setter({ tone: 'ok', message: data.message || res.message || '路径可用' })
      } else {
        setter({ tone: 'err', message: (data && data.message) || res.message || '路径不可用' })
      }
    } catch (err) {
      setter({ tone: 'err', message: errText(err) })
    }
  }

  const handleSave = async () => {
    setFormError('')
    if (!draft.name.trim()) {
      setFormError('请填写任务名称')
      return
    }
    if (!draft.src.trim() || !draft.dst.trim()) {
      setFormError('请填写源目录与输出目录')
      return
    }
    if (draft.mode === 'url' && !(draft.url_prefix || '').trim()) {
      setFormError('URL 模式必须填写 url_prefix')
      return
    }
    if (schedule.trim() && schedule.trim().split(/\s+/).length !== 5) {
      setFormError('Cron 计划需要标准 5 段表达式（分 时 日 月 周），留空表示仅手动触发')
      return
    }
    const mappings = (draft.path_mappings || [])
      .map((pm) => ({ from: pm.from.trim(), to: pm.to.trim() }))
      .filter((pm) => pm.from || pm.to)
    if (mappings.some((pm) => !pm.from || !pm.to)) {
      setFormError('路径映射的 From 与 To 均不能为空')
      return
    }
    const miss = Number(missText)
    if (!Number.isInteger(miss) || miss < 0) {
      setFormError('连续未见阈值必须为非负整数')
      return
    }
    const ratio = Number(ratioText)
    if (!Number.isFinite(ratio) || ratio <= 0 || ratio > 1) {
      setFormError('最大删除比例需位于 (0, 1] 之间，例如 0.1 表示最多删除 10%')
      return
    }

    const metaExts = parseList(metaExtText)
    const subExts = parseList(subExtText)
    if (draft.sync_metadata && draft.sync_subtitles) {
      const normExt = (raw: string) => {
        const s = raw.trim().toLowerCase()
        return s.startsWith('.') ? s : `.${s}`
      }
      const effMeta = (metaExts.length ? metaExts : DEFAULT_METADATA_EXTENSIONS).map(normExt)
      const effSub = (subExts.length ? subExts : DEFAULT_SUBTITLE_EXTENSIONS).map(normExt)
      const metaSet = new Set(effMeta)
      const overlaps = effSub.filter((ext) => metaSet.has(ext))
      if (overlaps.length > 0) {
        setFormError(`元数据扩展名与字幕扩展名存在重叠（${overlaps.join(', ')}），请移除重复项以明确同步方式`)
        return
      }
    }

    const payload: TaskConfig = {
      ...draft,
      source_type: sourceType,
      name: draft.name.trim(),
      src: draft.src.trim(),
      dst: draft.dst.trim(),
      url_prefix: draft.mode === 'url' ? (draft.url_prefix || '').trim() : '',
      path_mappings: mappings,
      extensions: parseList(extensionsText),
      exclude_keywords: parseList(excludeText),
      min_file_size: minFileSize.trim(),
      follow_symlinks: isLocal ? draft.follow_symlinks : false,
      schedule: schedule.trim(),
      gdrive_scan_mode: isGDrive ? draft.gdrive_scan_mode || 'auto' : 'auto',
      metadata_extensions: metaExts,
      metadata_mode: draft.metadata_mode === 'symlink' ? 'symlink' : 'copy',
      sync_subtitles: Boolean(draft.sync_subtitles),
      subtitle_extensions: subExts,
      subtitle_mode: draft.subtitle_mode === 'symlink' ? 'symlink' : 'copy',
      metadata_blacklist: parseList(metaBlacklistText),
      gc: {
        ...draft.gc,
        miss_threshold: miss,
        max_delete_ratio: ratio,
      },
    }
    setSaving(true)
    try {
      await onSave(payload)
    } catch (err) {
      setFormError(errText(err))
    } finally {
      setSaving(false)
    }
  }

  const renderCheck = (state: CheckState | null) => {
    if (!state) return null
    if (state.tone === 'pending') {
      return (
        <div className="ss-inline-result ss-inline-result--pending">
          <Loader2 size={13} className="ss-spin" />
          {state.message}
        </div>
      )
    }
    const Icon = state.tone === 'ok' ? CheckCircle2 : AlertTriangle
    return (
      <div className={`ss-inline-result ss-inline-result--${state.tone}`}>
        <Icon size={13} />
        {state.message}
      </div>
    )
  }

  const title = isNew ? '新增同步任务' : `编辑任务 · ${base.name || '未命名'}`

  return (
    <section className="ss-surface ss-editor" aria-label={title}>
      <div className="ss-editor-head">
        <div className="ss-editor-title-row">
          <button
            type="button"
            className="ss-btn ss-btn--ghost ss-btn--sm"
            onClick={onClose}
            disabled={saving}
          >
            <ArrowLeft size={14} />
            返回列表
          </button>
          <h2 className="ss-editor-title">{title}</h2>
        </div>
        <div className="ss-actions">
          <button
            type="button"
            className="ss-btn ss-btn--secondary ss-btn--sm"
            onClick={onClose}
            disabled={saving}
          >
            取消
          </button>
          <button
            type="button"
            className="ss-btn ss-btn--primary ss-btn--sm"
            onClick={() => void handleSave()}
            disabled={saving}
          >
            {saving ? <Loader2 size={14} className="ss-spin" /> : null}
            {isNew ? '创建任务' : '保存任务'}
          </button>
        </div>
      </div>

      {formError ? (
        <div className="ss-note ss-note--err" role="alert">
          <AlertTriangle size={16} className="ss-note-icon" />
          <div className="ss-note-body">{formError}</div>
        </div>
      ) : null}

      <div className="ss-editor-body">
      <section className="ss-form-section">
        <h4 className="ss-form-section-title">基础</h4>
        <div className="ss-grid-2">
          <Field label="任务名称">
            <input
              className="ss-input"
              value={draft.name}
              onChange={(e) => patch({ name: e.target.value })}
              placeholder="如：电影挂载盘"
            />
          </Field>
          <Field label="数据源类型">
            <select
              className="ss-select"
              value={sourceType}
              onChange={(e) => handleSourceTypeChange(e.target.value)}
              aria-label="数据源类型"
            >
              {!SOURCE_TYPES.includes(sourceType) ? (
                <option value={sourceType}>{sourceType || '未知类型'}</option>
              ) : null}
              <option value="local">挂载盘（local）</option>
              <option value="gdrive">Google Drive（gdrive）</option>
              <option value="rclone">rclone RC（rclone）</option>
              <option value="openlist">OpenList / AList（openlist）</option>
              <option value="clouddrive2">CloudDrive2 gRPC（clouddrive2）</option>
            </select>
          </Field>
        </div>
        <SettingRow
          title="启用任务"
          description="停用后不参与定时调度、事件联动与全部任务执行"
          control={<Switch checked={draft.enabled} onChange={(v) => patch({ enabled: v })} label="启用任务" />}
        />
      </section>

      <section className="ss-form-section">
        <h4 className="ss-form-section-title">路径</h4>
        <Field
          label={
            isGDrive
              ? '源目录（本地虚拟映射路径 src）'
              : isDirect
                ? `源目录（${sourceTypeLabel(sourceType)} 虚拟映射路径 src）`
                : '源目录（src）'
          }
          hint={
            isGDrive
              ? '需能在 root_mappings.local_path 中匹配到对应 Google Drive 文件夹'
              : isRclone
                ? '需能在 rclone 根路径映射的 local_path 中匹配到对应 remote 路径'
                : isOpenList
                  ? '需能在 OpenList 根路径映射的 local_path 中匹配到对应远端路径'
                  : isCloudDrive2
                    ? '需能在 CloudDrive2 根路径映射的 local_path 中匹配到对应远端路径'
                    : '容器内可读取的挂载盘路径，不能与输出目录相同或嵌套'
          }
        >
          <div className="ss-input-row">
            <input
              className="ss-input ss-mono"
              value={draft.src}
              onChange={(e) => {
                patch({ src: e.target.value })
                setSrcCheck(null)
              }}
              placeholder={
                isGDrive
                  ? '/strm/gdrive/media'
                  : isRclone
                    ? '/strm/rclone/media'
                    : isOpenList
                      ? '/strm/openlist/media'
                      : isCloudDrive2
                        ? '/strm/clouddrive2/media'
                        : '/media/movies'
              }
            />
            {isLocal ? (
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => void checkPath('src')}
                disabled={srcCheck?.tone === 'pending'}
              >
                {srcCheck?.tone === 'pending' ? (
                  <Loader2 size={13} className="ss-spin" />
                ) : (
                  <ShieldCheck size={13} />
                )}
                检测路径
              </button>
            ) : null}
          </div>
          {isDirect && !directProviderEnabled ? (
            <span className="ss-hint">该直连源尚未在「直连源」页启用，任务执行前请先配置并启用</span>
          ) : null}
          {isGDrive ? (
            <select
              className="ss-select"
              value=""
              disabled={rootMappings.length === 0}
              onChange={(e) => {
                if (!e.target.value) return
                patch({ src: e.target.value })
                setSrcCheck(null)
              }}
              aria-label="从根映射快捷填入源目录"
            >
              <option value="">
                {rootMappings.length === 0 ? '尚未配置 GDrive 根路径映射' : '从根路径映射快捷填入…'}
              </option>
              {rootMappings.map((rm, idx) => (
                <option key={rm.id || `${rm.local_path}-${idx}`} value={rm.local_path}>
                  {rm.name || rm.local_path} · {rm.drive_name || 'My Drive'}:{rm.folder_path}
                </option>
              ))}
            </select>
          ) : isDirect ? (
            <select
              className="ss-select"
              value=""
              disabled={directRootMappings.length === 0}
              onChange={(e) => {
                if (!e.target.value) return
                patch({ src: e.target.value })
                setSrcCheck(null)
              }}
              aria-label="从根路径映射快捷填入源目录"
            >
              <option value="">
                {directRootMappings.length === 0
                  ? `尚未配置 ${sourceTypeLabel(sourceType)} 根路径映射`
                  : '从根路径映射快捷填入…'}
              </option>
              {directRootMappings.map((rm) => (
                <option key={rm.key} value={rm.local_path}>
                  {rm.label}
                </option>
              ))}
            </select>
          ) : isLocal ? (
            <select
              className="ss-select"
              value=""
              disabled={localSourceOptions.length === 0}
              onChange={(e) => {
                if (!e.target.value) return
                patch({ src: e.target.value })
                setSrcCheck(null)
              }}
              aria-label="从宿主目录快捷填入源目录"
            >
              <option value="">
                {localSourceOptions.length === 0 ? '宿主未提供可用目录' : '从宿主目录快捷填入…'}
              </option>
              {localSourceOptions.map((opt) => (
                <option key={opt.path} value={opt.path}>
                  {opt.label}
                </option>
              ))}
            </select>
          ) : null}
          {renderCheck(srcCheck)}
        </Field>

        <Field label="输出目录（dst）" hint="STRM 与伴生元数据写入位置；不能与 MP 原生 115/139 STRM 目录重叠或嵌套">
          <div className="ss-input-row">
            <input
              className="ss-input ss-mono"
              value={draft.dst}
              onChange={(e) => {
                patch({ dst: e.target.value })
                setDstCheck(null)
              }}
              placeholder="/strm/movies"
            />
            <button
              type="button"
              className="ss-btn ss-btn--secondary ss-btn--sm"
              onClick={() => void checkPath('dst')}
              disabled={dstCheck?.tone === 'pending'}
            >
              {dstCheck?.tone === 'pending' ? (
                <Loader2 size={13} className="ss-spin" />
              ) : (
                <ShieldCheck size={13} />
              )}
              检测路径/防冲突
            </button>
          </div>
          {renderCheck(dstCheck)}
        </Field>
      </section>

      <section className="ss-form-section">
        <h4 className="ss-form-section-title">生成规则</h4>
        <Field label="STRM 生成模式">
          <div className="ss-choice-group" role="group" aria-label="STRM 生成模式">
            <button
              type="button"
              className={`ss-choice${!isUrlMode ? ' is-active' : ''}`}
              onClick={() => patch({ mode: 'local' })}
            >
              本地文件路径 (local)
            </button>
            <button
              type="button"
              className={`ss-choice${isUrlMode ? ' is-active' : ''}`}
              onClick={() => patch({ mode: 'url' })}
            >
              URL 模板 (url)
            </button>
          </div>
        </Field>
        {isUrlMode ? (
          <Field label="URL 前缀（url_prefix）" hint="必须以 http:// 或 https:// 开头；STRM 内容为 url_prefix + 相对路径（RFC 3986 编码）">
            <input
              className="ss-input ss-mono"
              value={draft.url_prefix || ''}
              onChange={(e) => patch({ url_prefix: e.target.value })}
              placeholder="https://emby.example.com/strm"
            />
          </Field>
        ) : null}
        <Field label="路径映射（From → To）" hint="按前缀替换源路径后再写入 STRM；按配置顺序匹配">
          <div className="ss-map-list">
            {(draft.path_mappings || []).map((pm, idx) => (
              <div className="ss-inline-row" key={idx}>
                <input
                  className="ss-input ss-mono"
                  value={pm.from}
                  onChange={(e) => updateMapping(idx, 'from', e.target.value)}
                  placeholder="/源路径前缀"
                  aria-label={`路径映射 ${idx + 1} 的 From`}
                />
                <ArrowRight size={14} className="ss-inline-arrow" />
                <input
                  className="ss-input ss-mono"
                  value={pm.to}
                  onChange={(e) => updateMapping(idx, 'to', e.target.value)}
                  placeholder="/目标路径前缀"
                  aria-label={`路径映射 ${idx + 1} 的 To`}
                />
                <button
                  type="button"
                  className="ss-btn ss-btn--ghost ss-btn--icon ss-btn--sm ss-btn--danger-text"
                  onClick={() => removeMapping(idx)}
                  aria-label="删除路径映射"
                >
                  <Trash2 size={14} />
                </button>
              </div>
            ))}
            <button type="button" className="ss-btn ss-btn--outline ss-btn--sm ss-add-btn" onClick={addMapping}>
              <Plus size={13} />
              添加路径映射
            </button>
          </div>
        </Field>
        <SettingRow
          title="覆盖已存在 STRM"
          description="关闭时仅更新内容发生变化的 STRM，保留未变化文件的 mtime"
          control={
            <Switch
              checked={draft.overwrite_existing}
              onChange={(v) => patch({ overwrite_existing: v })}
              label="覆盖已存在 STRM"
            />
          }
        />
      </section>

      <section className="ss-form-section">
        <h4 className="ss-form-section-title">过滤与调度</h4>
        <div className="ss-grid-2">
          <Field label="视频扩展名（逗号分隔）" hint="留空使用默认视频扩展名">
            <input
              className="ss-input ss-mono"
              value={extensionsText}
              onChange={(e) => setExtensionsText(e.target.value)}
              placeholder=".mp4, .mkv, .avi"
            />
          </Field>
          <Field label="排除关键词（逗号分隔）" hint="路径或文件名包含任一关键词时跳过">
            <input
              className="ss-input"
              value={excludeText}
              onChange={(e) => setExcludeText(e.target.value)}
              placeholder="sample, trailer, 预告"
            />
          </Field>
          <Field label="最小文件大小" hint="如 50MB、1.5GB；留空或 0 表示不过滤">
            <input
              className="ss-input ss-mono"
              value={minFileSize}
              onChange={(e) => setMinFileSize(e.target.value)}
              placeholder="50MB"
            />
          </Field>
          {isGDrive ? (
            <Field label="GDrive 扫描模式" hint="首次扫描始终全量；增量使用 Changes API 游标">
              <select
                className="ss-select"
                value={draft.gdrive_scan_mode || 'auto'}
                onChange={(e) => patch({ gdrive_scan_mode: e.target.value })}
              >
                <option value="auto">自动（首次全量，之后增量）</option>
                <option value="incremental">仅增量（Changes 游标）</option>
                <option value="full">每次全量 BFS</option>
              </select>
            </Field>
          ) : isLocal ? (
            <SettingRow
              title="跟随符号链接（follow_symlinks）"
              description="扫描时跟随目录内的符号链接"
              control={
                <Switch
                  checked={draft.follow_symlinks}
                  onChange={(v) => patch({ follow_symlinks: v })}
                  label="跟随符号链接"
                />
              }
            />
          ) : null}
        </div>
        <Field
          label="Cron 计划（标准 5 段：分 时 日 月 周）"
          hint="留空表示仅手动 / 事件触发；由 MoviePilot 宿主动态 Cron 调度"
        >
          <div className="ss-input-row">
            <input
              className="ss-input ss-mono"
              value={schedule}
              onChange={(e) => setSchedule(e.target.value)}
              placeholder="0 3 * * *"
              aria-label="Cron 计划"
            />
            <button type="button" className="ss-btn ss-btn--ghost ss-btn--sm" onClick={() => setSchedule('')}>
              清空（仅手动）
            </button>
          </div>
          <div className="ss-chip-row">
            {CRON_PRESETS.map((preset) => (
              <button
                key={preset.expr}
                type="button"
                className={`ss-chip${schedule === preset.expr ? ' is-active' : ''}`}
                onClick={() => setSchedule(preset.expr)}
                title={preset.expr}
              >
                {preset.label}
              </button>
            ))}
          </div>
        </Field>
      </section>

      <section className="ss-form-section">
        <h4 className="ss-form-section-title">伴生元数据与字幕</h4>
        <SettingRow
          title="同步元数据"
          description="随视频同步 NFO、海报、封面等元数据文件"
          control={
            <Switch
              checked={draft.sync_metadata}
              onChange={(v) => patch({ sync_metadata: v })}
              label="同步元数据"
            />
          }
        />
        {draft.sync_metadata ? (
          <div className="ss-grid-2">
            <Field label="元数据扩展名（逗号分隔）" hint="留空使用默认 NFO / 图片扩展名">
              <input
                className="ss-input ss-mono"
                value={metaExtText}
                onChange={(e) => setMetaExtText(e.target.value)}
                placeholder=".nfo, .jpg, .png, .webp"
              />
            </Field>
            <Field label="元数据同步方式">
              <select
                className="ss-select"
                value={draft.metadata_mode === 'symlink' ? 'symlink' : 'copy'}
                onChange={(e) => patch({ metadata_mode: e.target.value })}
              >
                <option value="copy">copy（复制文件）</option>
                <option value="symlink">symlink（创建软链接）</option>
              </select>
            </Field>
          </div>
        ) : null}

        <SettingRow
          title="同步字幕"
          description="随视频同步外挂字幕文件，可独立选择复制或软链接"
          control={
            <Switch
              checked={Boolean(draft.sync_subtitles)}
              onChange={(v) => patch({ sync_subtitles: v })}
              label="同步字幕"
            />
          }
        />
        {draft.sync_subtitles ? (
          <div className="ss-grid-2">
            <Field label="字幕扩展名（逗号分隔）" hint="留空使用默认字幕扩展名">
              <input
                className="ss-input ss-mono"
                value={subExtText}
                onChange={(e) => setSubExtText(e.target.value)}
                placeholder=".srt, .ass, .ssa, .sub, .idx, .vtt, .sup"
              />
            </Field>
            <Field label="字幕同步方式">
              <select
                className="ss-select"
                value={draft.subtitle_mode === 'symlink' ? 'symlink' : 'copy'}
                onChange={(e) => patch({ subtitle_mode: e.target.value })}
              >
                <option value="copy">copy（复制文件）</option>
                <option value="symlink">symlink（创建软链接）</option>
              </select>
            </Field>
          </div>
        ) : null}

        {(draft.sync_metadata || draft.sync_subtitles) ? (
          <>
            {!isLocal &&
            ((draft.sync_metadata && draft.metadata_mode === 'symlink') ||
              (draft.sync_subtitles && draft.subtitle_mode === 'symlink')) ? (
              <div className="ss-note">
                <AlertTriangle size={16} className="ss-note-icon" />
                <div className="ss-note-body">
                  直连源使用软链接时，链接将指向任务源路径（应用路径映射后），需确保 Emby / Jellyfin
                  容器能以相同路径访问挂载盘；目标盘不支持软链接时将自动回退复制。
                </div>
              </div>
            ) : null}
            <SettingRow
              title="覆盖已存在伴生文件"
              description="元数据与字幕共用；关闭时跳过目标位置已存在的文件"
              control={
                <Switch
                  checked={draft.metadata_overwrite}
                  onChange={(v) => patch({ metadata_overwrite: v })}
                  label="覆盖已存在伴生文件"
                />
              }
            />
            <Field label="伴生黑名单关键词（逗号分隔）" hint="元数据与字幕共用；文件名包含关键词时不处理">
              <input
                className="ss-input"
                value={metaBlacklistText}
                onChange={(e) => setMetaBlacklistText(e.target.value)}
                placeholder="sample, .tmp"
              />
            </Field>
          </>
        ) : null}
      </section>

      <section className="ss-form-section">
        <h4 className="ss-form-section-title">安全 GC</h4>
        <SettingRow
          title="清理失效 STRM"
          description="源文件连续未见达到阈值后删除对应 STRM（MP 原生 /redirect/ STRM 受硬保护）"
          control={
            <Switch
              checked={draft.gc.delete_invalid_strm}
              onChange={(v) => patchGc({ delete_invalid_strm: v })}
              label="清理失效 STRM"
            />
          }
        />
        <SettingRow
          title="清理失效伴生元数据"
          description="随失效 STRM 一并清理对应伴生文件"
          control={
            <Switch
              checked={draft.gc.delete_invalid_metadata}
              onChange={(v) => patchGc({ delete_invalid_metadata: v })}
              label="清理失效伴生元数据"
            />
          }
        />
        <SettingRow
          title="清理空目录"
          description="GC 后移除输出目录下产生的空目录"
          control={
            <Switch
              checked={draft.gc.clean_empty_dirs}
              onChange={(v) => patchGc({ clean_empty_dirs: v })}
              label="清理空目录"
            />
          }
        />
        <div className="ss-grid-2">
          <Field label="连续未见阈值（miss_threshold）" hint="连续多少次扫描未见到源文件才判定失效">
            <input
              className="ss-input ss-num"
              type="number"
              min={0}
              step={1}
              value={missText}
              onChange={(e) => setMissText(e.target.value)}
            />
          </Field>
          <Field label="最大删除比例（max_delete_ratio）" hint="0.1 表示单次 GC 最多删除索引的 10%，超过则熔断">
            <input
              className="ss-input ss-num"
              type="number"
              min={0.01}
              max={1}
              step={0.01}
              value={ratioText}
              onChange={(e) => setRatioText(e.target.value)}
            />
          </Field>
        </div>
      </section>
      </div>

      <div className="ss-editor-foot">
        <div className="ss-modal-foot-error">{formError || (saving ? '正在保存配置…' : '')}</div>
        <div className="ss-actions">
          <button type="button" className="ss-btn ss-btn--secondary" onClick={onClose} disabled={saving}>
            取消
          </button>
          <button type="button" className="ss-btn ss-btn--primary" onClick={() => void handleSave()} disabled={saving}>
            {saving ? <Loader2 size={14} className="ss-spin" /> : null}
            {isNew ? '创建任务' : '保存任务'}
          </button>
        </div>
      </div>
    </section>
  )
}
