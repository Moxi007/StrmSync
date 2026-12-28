import { useEffect, useRef, useState } from 'react'
import {
  AlertTriangle,
  CheckCircle2,
  CloudDownload,
  Copy,
  ExternalLink,
  KeyRound,
  Link2,
  Loader2,
  Plus,
  RefreshCw,
  Save,
  ShieldOff,
  Trash2,
  Upload,
} from 'lucide-react'
import type { PluginBridge } from '../bridge'
import type {
  Config,
  DriveInfo,
  GDriveAuthStatus,
  GDriveConfig,
  GDriveRootMapping,
  Overview,
  ResolveResult,
} from '../types'
import {
  errText,
  formatDateTime,
  gdriveExpiryMs,
  gdriveIsExpired,
  isGDriveAuthorized,
} from '../utils'
import { ConfirmDialog, Field, SectionHead, SettingRow, Switch } from './ui'

interface GDriveTabProps {
  bridge: PluginBridge
  config: Config
  overview: Overview
  portalTarget?: HTMLElement | null
  onSaveConfig: (next: Config) => Promise<Config>
  onConfigChange?: (next: Config) => void
  onRefreshOverview: () => Promise<void>
}

interface MappingRow extends GDriveRootMapping {
  _key: string
}

interface GDriveForm {
  enabled: boolean
  auth_type: 'oauth' | 'service_account'
  client_id: string
  client_secret: string
  has_client_secret: boolean
  has_service_account: boolean
  service_account_email: string
  redirect_url: string
  proxy_url: string
  parallel_workers: number
  request_timeout_sec: number
  max_retries: number
  root_mappings: MappingRow[]
}

interface TestState {
  loading?: boolean
  ok?: boolean
  message?: string
}

let mappingKeySeq = 0
function nextMappingKey(): string {
  mappingKeySeq += 1
  return `rm-${Date.now()}-${mappingKeySeq}`
}

function toForm(g?: GDriveConfig | null): GDriveForm {
  return {
    enabled: Boolean(g?.enabled),
    auth_type: g?.auth_type === 'service_account' ? 'service_account' : 'oauth',
    client_id: g?.client_id || '',
    client_secret: '',
    has_client_secret: Boolean(g?.has_client_secret),
    has_service_account: Boolean(g?.has_service_account),
    service_account_email: g?.service_account_email || '',
    redirect_url: g?.redirect_url || '',
    proxy_url: g?.proxy_url || '',
    parallel_workers: g?.parallel_workers || 8,
    request_timeout_sec: g?.request_timeout_sec || 30,
    max_retries: g?.max_retries ?? 3,
    root_mappings: (g?.root_mappings || []).map((rm, idx) => ({
      id: rm.id || '',
      name: rm.name || '',
      local_path: rm.local_path || '',
      drive_name: rm.drive_name || '',
      folder_path: rm.folder_path || '',
      _key: rm.id || `rm-init-${idx}`,
    })),
  }
}

function buildGDriveConfig(form: GDriveForm): GDriveConfig {
  const gd: GDriveConfig = {
    enabled: form.enabled,
    auth_type: form.auth_type,
    client_id: form.client_id.trim(),
    redirect_url: form.redirect_url.trim(),
    proxy_url: form.proxy_url.trim(),
    parallel_workers: Number(form.parallel_workers) || 8,
    request_timeout_sec: Number(form.request_timeout_sec) || 30,
    max_retries: Math.max(0, Number(form.max_retries) || 0),
    root_mappings: form.root_mappings.map((rm) => ({
      id: rm.id || '',
      name: rm.name.trim(),
      local_path: rm.local_path.trim(),
      drive_name: rm.drive_name.trim(),
      folder_path: rm.folder_path.trim(),
    })),
  }
  const secret = form.client_secret.trim()
  if (secret) gd.client_secret = secret
  return gd
}

function driveValue(d: DriveInfo): string {
  const raw = d.name ?? d.drive_name ?? d.id ?? d.drive_id ?? ''
  return String(raw)
}

function driveLabel(d: DriveInfo): string {
  const name = String(d.name ?? d.drive_name ?? '')
  const id = String(d.id ?? d.drive_id ?? '')
  if (name && id) return `${name} (${id})`
  return name || id || '未命名共享硬盘'
}

function describeResolve(res: ResolveResult | null | undefined): string {
  if (!res || typeof res !== 'object') return '解析成功，但未返回详细信息'
  const parts: string[] = []
  if (res.drive_id) parts.push(`DriveID: ${String(res.drive_id)}`)
  if (res.folder_id) parts.push(`FolderID: ${String(res.folder_id)}`)
  if (res.drive_name) parts.push(`硬盘: ${String(res.drive_name)}`)
  if (res.folder_path) parts.push(`路径: ${String(res.folder_path)}`)
  if (res.relative_path) parts.push(`相对路径: ${String(res.relative_path)}`)
  if (parts.length > 0) return parts.join(' · ')
  const msg = (res as Record<string, unknown>).message
  if (typeof msg === 'string' && msg) return msg
  return JSON.stringify(res)
}

async function copyText(text: string, target?: HTMLElement | null): Promise<boolean> {
  try {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      await navigator.clipboard.writeText(text)
      return true
    }
  } catch {
    // 沙箱 iframe 可能拒绝 Clipboard API，走 execCommand 兜底
  }
  try {
    const ta = document.createElement('textarea')
    ta.value = text
    ta.setAttribute('readonly', '')
    ta.style.position = 'fixed'
    ta.style.top = '0'
    ta.style.left = '-9999px'
    ta.style.opacity = '0'
    const host = target || document.body
    host.appendChild(ta)
    ta.focus()
    ta.select()
    const ok = document.execCommand('copy')
    ta.remove()
    return ok
  } catch {
    return false
  }
}

export default function GDriveTab({
  bridge,
  config,
  overview,
  portalTarget,
  onSaveConfig,
  onConfigChange,
  onRefreshOverview,
}: GDriveTabProps) {
  const [form, setForm] = useState<GDriveForm>(() => toForm(config.gdrive))
  const [authStatus, setAuthStatus] = useState<GDriveAuthStatus | null>(() => overview.gdrive ?? null)
  const [authUrl, setAuthUrl] = useState('')
  const [authCode, setAuthCode] = useState('')
  const [generatingUrl, setGeneratingUrl] = useState(false)
  const [submittingCode, setSubmittingCode] = useState(false)
  const [importingJson, setImportingJson] = useState(false)
  const [revoking, setRevoking] = useState(false)
  const [confirmRevoke, setConfirmRevoke] = useState(false)
  const [saving, setSaving] = useState(false)
  const [drives, setDrives] = useState<DriveInfo[]>([])
  const [drivesLoaded, setDrivesLoaded] = useState(false)
  const [loadingDrives, setLoadingDrives] = useState(false)
  const [testMap, setTestMap] = useState<Record<string, TestState>>({})
  const fileInputRef = useRef<HTMLInputElement | null>(null)
  const configRef = useRef(config)
  configRef.current = config

  useEffect(() => {
    let alive = true
    bridge
      .request<GDriveAuthStatus>('/gdrive/status')
      .then(({ data }) => {
        if (alive && data) setAuthStatus(data)
      })
      .catch(() => {})
    return () => {
      alive = false
    }
  }, [bridge])

  useEffect(() => {
    if (overview.gdrive) setAuthStatus(overview.gdrive)
  }, [overview.gdrive])

  const patch = (updates: Partial<GDriveForm>) => {
    setForm((prev) => ({ ...prev, ...updates }))
  }

  const updateMapping = (key: string, updates: Partial<MappingRow>) => {
    setForm((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.map((rm) => (rm._key === key ? { ...rm, ...updates } : rm)),
    }))
    setTestMap((prev) => {
      if (!prev[key]) return prev
      const next = { ...prev }
      delete next[key]
      return next
    })
  }

  const addMapping = () => {
    setForm((prev) => ({
      ...prev,
      root_mappings: [
        ...prev.root_mappings,
        {
          _key: nextMappingKey(),
          id: '',
          name: '',
          local_path: '',
          drive_name: '',
          folder_path: '',
        },
      ],
    }))
  }

  const removeMapping = (key: string) => {
    setForm((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.filter((rm) => rm._key !== key),
    }))
    setTestMap((prev) => {
      if (!prev[key]) return prev
      const next = { ...prev }
      delete next[key]
      return next
    })
  }

  const refreshStatus = async () => {
    try {
      const res = await bridge.request<GDriveAuthStatus>('/gdrive/status')
      if (res.data) setAuthStatus(res.data)
    } catch {
      // 保留已有授权态展示
    }
  }

  const handleSave = async () => {
    setSaving(true)
    try {
      const current = configRef.current
      const saved = await onSaveConfig({ ...current, gdrive: buildGDriveConfig(form) })
      setForm(toForm(saved.gdrive))
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setSaving(false)
    }
  }

  const handleGenerateUrl = async () => {
    setGeneratingUrl(true)
    try {
      const res = await bridge.request<{ auth_url?: string; url?: string }>('/gdrive/auth/url', {
        timeoutMs: 60000,
      })
      const url = res.data?.auth_url || res.data?.url || ''
      if (!url) throw new Error('宿主未返回授权链接')
      setAuthUrl(url)
      bridge.toast('success', res.message || '授权链接已生成，请在新窗口打开并完成授权')
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setGeneratingUrl(false)
    }
  }

  const handleCopyUrl = async () => {
    if (!authUrl) return
    const ok = await copyText(authUrl, portalTarget)
    bridge.toast(ok ? 'success' : 'info', ok ? '授权链接已复制' : '复制失败，请手动选中链接复制')
  }

  const handleSubmitCode = async () => {
    const code = authCode.trim()
    if (!code) {
      bridge.toast('info', '请先粘贴 Google OAuth 授权码')
      return
    }
    setSubmittingCode(true)
    try {
      const res = await bridge.request<GDriveAuthStatus>('/gdrive/auth/code', {
        method: 'POST',
        body: { code },
        timeoutMs: 60000,
      })
      if (res.data && typeof res.data === 'object') setAuthStatus(res.data)
      setAuthCode('')
      bridge.toast('success', res.message || 'Google Drive 授权成功')
      await refreshStatus()
      void onRefreshOverview().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setSubmittingCode(false)
    }
  }

  const handleImportJsonFile = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0]
    e.target.value = ''
    if (!file) return
    if (file.size > 128 * 1024) {
      bridge.toast('error', 'JSON 文件过大，请选择 Google Cloud 下载的标准凭据 JSON（< 128 KB）')
      return
    }
    setImportingJson(true)
    try {
      const text = await file.text()
      const res = await bridge.request<{
        auth_type?: string
        config?: Config
        status?: GDriveAuthStatus
        auth_url?: string
      }>('/gdrive/credentials/import', {
        method: 'POST',
        body: { json: text },
        timeoutMs: 60000,
      })
      if (res.data?.config) {
        onConfigChange?.(res.data.config)
        setForm(toForm(res.data.config.gdrive))
      }
      if (res.data?.status) setAuthStatus(res.data.status)
      setAuthUrl(res.data?.auth_url || '')
      bridge.toast('success', res.message || 'Google 凭据 JSON 导入成功')
      void onRefreshOverview().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setImportingJson(false)
    }
  }

  const handleCopySAEmail = async () => {
    const email = form.service_account_email || status?.email || ''
    if (!email) return
    const ok = await copyText(email, portalTarget)
    bridge.toast(ok ? 'success' : 'info', ok ? '服务账号邮箱已复制' : '复制失败，请手动复制')
  }

  const handleRevoke = async () => {
    setRevoking(true)
    try {
      const res = await bridge.request<GDriveAuthStatus>('/gdrive/auth/revoke', {
        method: 'POST',
        body: { clear_service_account: form.auth_type === 'service_account' },
        timeoutMs: 60000,
      })
      if (res.data && typeof res.data === 'object') setAuthStatus(res.data)
      if (form.auth_type === 'service_account') {
        patch({ has_service_account: false, service_account_email: '' })
      }
      setAuthUrl('')
      setConfirmRevoke(false)
      bridge.toast('success', res.message || '已清除本地 GDrive 授权凭据')
      await refreshStatus()
      void onRefreshOverview().catch(() => {})
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setRevoking(false)
    }
  }

  const handleLoadDrives = async () => {
    setLoadingDrives(true)
    try {
      const res = await bridge.request<{ drives?: unknown }>('/gdrive/drives', { timeoutMs: 60000 })
      const raw: unknown[] = res.data && Array.isArray(res.data.drives) ? res.data.drives : []
      const list: DriveInfo[] = raw
        .map((item) => (typeof item === 'string' ? { name: item } : item))
        .filter((item): item is DriveInfo => Boolean(item) && typeof item === 'object')
      setDrives(list)
      setDrivesLoaded(true)
      if (list.length > 0) {
        bridge.toast('success', `已拉取 ${list.length} 个共享硬盘`)
      } else {
        bridge.toast('info', '当前授权账号下没有可访问的共享硬盘')
      }
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setLoadingDrives(false)
    }
  }

  const handleTestMapping = async (row: MappingRow) => {
    const key = row._key
    const folderPath = row.folder_path.trim()
    if (!folderPath) {
      setTestMap((prev) => ({ ...prev, [key]: { ok: false, message: '请先填写 folder_path' } }))
      return
    }
    setTestMap((prev) => ({ ...prev, [key]: { loading: true, message: '正在解析 DriveID / FolderID…' } }))
    try {
      const res = await bridge.request<ResolveResult>('/gdrive/mappings/test', {
        method: 'POST',
        body: { drive_name: row.drive_name.trim(), folder_path: folderPath },
        timeoutMs: 60000,
      })
      setTestMap((prev) => ({
        ...prev,
        [key]: { ok: true, message: describeResolve(res.data) },
      }))
    } catch (err) {
      setTestMap((prev) => ({
        ...prev,
        [key]: { ok: false, message: errText(err) },
      }))
    }
  }

  const status = authStatus ?? overview.gdrive ?? null
  const authorized = isGDriveAuthorized(status)
  const expired = authorized && gdriveIsExpired(status)
  const expiryMs = gdriveExpiryMs(status)
  const account = status?.email || status?.account || ''
  const secretSaved = form.has_client_secret
  const statusLabel = authorized ? (expired ? '已授权（令牌已过期）' : '已授权') : '未授权'
  const rawStatusMessage = typeof status?.message === 'string' ? status.message.trim() : ''
  const statusHint =
    rawStatusMessage &&
    rawStatusMessage !== statusLabel &&
    rawStatusMessage !== '已授权' &&
    rawStatusMessage !== '未授权'
      ? rawStatusMessage
      : ''

  const credentialsReady =
    form.enabled &&
    (form.auth_type === 'service_account'
      ? form.has_service_account
      : Boolean(form.client_id.trim()) && secretSaved)
  const [showApiConfig, setShowApiConfig] = useState<boolean>(() => !credentialsReady || !authorized)
  const isLoopbackRedirect =
    !form.redirect_url.trim() || /^http:\/\/(localhost|127\.0\.0\.1)(:|\/|$)/i.test(form.redirect_url.trim())

  return (
    <div className="ss-stack">
      <input
        ref={fileInputRef}
        type="file"
        accept=".json,application/json"
        style={{ display: 'none' }}
        onChange={(e) => void handleImportJsonFile(e)}
      />

      {/* 区块 1：置顶展示授权状态与快速操作 */}
      <section className="ss-surface">
        <SectionHead
          title={form.auth_type === 'service_account' ? 'Google Drive 服务账号' : 'Google Drive 账号授权'}
          description={
            form.auth_type === 'service_account'
              ? '免浏览器登录，按需自动签发访问令牌'
              : '授权后跳转至回调地址时，直接复制地址栏整条 URL 粘贴提交即可'
          }
          actions={
            <>
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => fileInputRef.current?.click()}
                disabled={importingJson}
              >
                {importingJson ? <Loader2 size={14} className="ss-spin" /> : <Upload size={14} />}
                导入 JSON
              </button>
              <button
                type="button"
                className="ss-btn ss-btn--ghost ss-btn--sm"
                onClick={() => void refreshStatus()}
              >
                <RefreshCw size={13} />
                刷新
              </button>
              <button
                type="button"
                className="ss-btn ss-btn--primary ss-btn--sm"
                onClick={() => void handleSave()}
                disabled={saving}
              >
                {saving ? <Loader2 size={14} className="ss-spin" /> : <Save size={14} />}
                保存配置
              </button>
            </>
          }
        />

        <div className="ss-auth-box">
          <div className="ss-auth-line">
            <span className={`ss-dot ss-dot--${authorized ? (expired ? 'err' : 'ok') : 'muted'}`} />
            <strong>{statusLabel}</strong>
            {status?.enabled === false ? <span className="ss-badge">模块未启用</span> : null}
            {status?.auth_type === 'service_account' ? <span className="ss-badge">Service Account</span> : null}
            {statusHint ? <span className="ss-hint">{statusHint}</span> : null}
          </div>
          <div className="ss-auth-meta">
            <span>
              过期时间：
              <span className="ss-num">
                {status?.auth_type === 'service_account'
                  ? '自动签发（永不过期）'
                  : expiryMs
                    ? formatDateTime(expiryMs)
                    : authorized
                      ? '未知 / 长期有效'
                      : '—'}
              </span>
            </span>
            {account ? <span className="ss-break">授权账号：{account}</span> : null}
            {expired ? <span className="ss-text-err">令牌已过期，请重新生成授权链接并提交授权码</span> : null}
          </div>
        </div>

        {!authorized || expired ? (
          <div className="ss-note" role="note">
            <div className="ss-note-body">
              仅使用共享硬盘推荐导入 <strong>Service Account JSON</strong>（免浏览器登录、永不过期，将服务账号邮箱加为共享盘查看者即可）；使用个人云盘或无加人权限时，导入{' '}
              <strong>桌面应用 OAuth JSON</strong>。
            </div>
          </div>
        ) : null}

        {form.auth_type === 'service_account' ? (
          <div className="ss-auth-actions">
            <button
              type="button"
              className="ss-btn ss-btn--secondary ss-btn--sm"
              onClick={() => fileInputRef.current?.click()}
              disabled={importingJson}
            >
              {importingJson ? <Loader2 size={14} className="ss-spin" /> : <Upload size={14} />}
              {form.has_service_account ? '更换 Service Account JSON' : '上传 Service Account JSON'}
            </button>
            {form.has_service_account ? (
              <button
                type="button"
                className="ss-btn ss-btn--danger ss-btn--sm"
                onClick={() => setConfirmRevoke(true)}
                disabled={revoking}
              >
                <ShieldOff size={14} />
                清除服务账号
              </button>
            ) : null}
          </div>
        ) : (
          <>
            <div className="ss-auth-actions">
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => void handleGenerateUrl()}
                disabled={generatingUrl}
              >
                {generatingUrl ? <Loader2 size={14} className="ss-spin" /> : <Link2 size={14} />}
                {authorized && !expired ? '重新授权' : '生成授权链接'}
              </button>
              {authorized ? (
                <button
                  type="button"
                  className="ss-btn ss-btn--danger ss-btn--sm"
                  onClick={() => setConfirmRevoke(true)}
                  disabled={revoking}
                >
                  <ShieldOff size={14} />
                  吊销授权
                </button>
              ) : null}
            </div>

            {authUrl ? (
              <div className="ss-url-box">
                <ol className="ss-steps">
                  <li>
                    点击下方 <strong>打开授权页</strong> 登录 Google 账号并同意授权；
                  </li>
                  <li>
                    {isLoopbackRedirect ? (
                      <>
                        跳转后会看到 <code className="ss-inline-code">localhost</code>{' '}
                        <strong>「无法访问此网站」——这代表授权已成功</strong>，请不要关闭页面；
                      </>
                    ) : (
                      <>完成同意后页面将跳转至已配置的回调地址；</>
                    )}
                  </li>
                  <li>
                    复制该页面浏览器顶部<strong>地址栏整条网址</strong>，粘贴到下方输入框并点 <strong>提交授权码</strong>。
                  </li>
                </ol>
                <div className="ss-url-row">
                  <a
                    className="ss-btn ss-btn--primary ss-btn--sm"
                    href={authUrl}
                    target="_blank"
                    rel="noopener noreferrer"
                  >
                    <ExternalLink size={13} />
                    打开授权页
                  </a>
                  <button type="button" className="ss-btn ss-btn--secondary ss-btn--sm" onClick={() => void handleCopyUrl()}>
                    <Copy size={13} />
                    复制授权链接
                  </button>
                  <input
                    className="ss-input ss-mono ss-url-input"
                    readOnly
                    value={authUrl}
                    onFocus={(e) => e.target.select()}
                    aria-label="Google OAuth 授权链接"
                  />
                </div>
              </div>
            ) : null}

            {!authorized || expired || authUrl || authCode ? (
              <div className="ss-input-row ss-code-row">
                <input
                  className="ss-input ss-mono"
                  value={authCode}
                  onChange={(e) => setAuthCode(e.target.value)}
                  placeholder="粘贴完整回调 URL（如 http://localhost/?code=...）或授权码"
                  aria-label="OAuth 授权码"
                  autoComplete="off"
                />
                <button
                  type="button"
                  className="ss-btn ss-btn--primary ss-btn--sm"
                  onClick={() => void handleSubmitCode()}
                  disabled={submittingCode || !authCode.trim()}
                >
                  {submittingCode ? <Loader2 size={14} className="ss-spin" /> : <KeyRound size={14} />}
                  提交授权码
                </button>
              </div>
            ) : null}
          </>
        )}
      </section>

      {/* 区块 2：共享硬盘根路径映射（紧凑折叠卡片，彻底移除超宽随机 ID） */}
      <section className="ss-surface">
        <SectionHead
          title="共享硬盘根路径映射"
          description="按 local_path 最长前缀匹配到共享硬盘或个人云盘文件夹"
          actions={
            <>
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => void handleLoadDrives()}
                disabled={loadingDrives}
              >
                {loadingDrives ? <Loader2 size={13} className="ss-spin" /> : <CloudDownload size={13} />}
                拉取硬盘
              </button>
              <button type="button" className="ss-btn ss-btn--outline ss-btn--sm" onClick={addMapping}>
                <Plus size={13} />
                新增映射
              </button>
              <button
                type="button"
                className="ss-btn ss-btn--secondary ss-btn--sm"
                onClick={() => void handleSave()}
                disabled={saving}
              >
                {saving ? <Loader2 size={13} className="ss-spin" /> : <Save size={13} />}
                保存映射
              </button>
            </>
          }
        />

        {form.root_mappings.length === 0 ? (
          <div className="ss-empty-inline">
            <p className="ss-hint">
              尚未配置根路径映射。授权后可拉取共享硬盘，或手动新增映射（drive_name 留空表示个人云盘 My Drive）。
            </p>
            <button type="button" className="ss-btn ss-btn--outline ss-btn--sm" onClick={addMapping}>
              <Plus size={13} />
              添加第一条映射
            </button>
          </div>
        ) : (
          <div className="ss-mapping-list">
            {form.root_mappings.map((row, idx) => {
              const test = testMap[row._key]
              const isIncomplete = !row.local_path.trim() || !row.folder_path.trim()
              const driveLabelText = row.drive_name.trim() || 'My Drive'
              return (
                <details
                  className="ss-disclosure ss-mapping-item"
                  key={row._key}
                  open={isIncomplete || undefined}
                >
                  <summary className="ss-disclosure-summary">
                    <span className="ss-disclosure-main">
                      <span className="ss-disclosure-title">{row.name.trim() || `映射 #${idx + 1}`}</span>
                      <span className="ss-disclosure-sub ss-mono ss-break">
                        {row.local_path.trim() || '未填本地路径'} → {driveLabelText}
                        {row.folder_path.trim() || '/'}
                      </span>
                    </span>
                  </summary>
                  <div className="ss-disclosure-body">
                    <div className="ss-grid-2">
                      <Field label="映射名称（name）">
                        <input
                          className="ss-input"
                          value={row.name}
                          onChange={(e) => updateMapping(row._key, { name: e.target.value })}
                          placeholder="如：共享盘影视"
                        />
                      </Field>
                      <Field label="本地路径前缀（local_path）" hint="绝对路径，任务 src 将按此前缀匹配">
                        <input
                          className="ss-input ss-mono"
                          value={row.local_path}
                          onChange={(e) => updateMapping(row._key, { local_path: e.target.value })}
                          placeholder="/rclone/SharedDrive/Media"
                        />
                      </Field>
                      <Field label="共享硬盘名称（drive_name）" hint="留空或 My Drive 表示个人云盘">
                        <input
                          className="ss-input"
                          value={row.drive_name}
                          onChange={(e) => updateMapping(row._key, { drive_name: e.target.value })}
                          placeholder="My Drive 或共享硬盘名称"
                        />
                        {drivesLoaded && drives.length > 0 ? (
                          <select
                            className="ss-select"
                            value=""
                            onChange={(e) => {
                              if (!e.target.value) return
                              updateMapping(row._key, { drive_name: e.target.value })
                            }}
                            aria-label="从共享硬盘列表选择"
                          >
                            <option value="">从已拉取的共享硬盘选择…</option>
                            {drives.map((d, dIdx) => (
                              <option key={`${driveValue(d)}-${dIdx}`} value={driveValue(d)}>
                                {driveLabel(d)}
                              </option>
                            ))}
                          </select>
                        ) : null}
                      </Field>
                      <Field label="网盘内文件夹路径（folder_path）" hint="以 / 开头，相对硬盘或云盘根目录">
                        <input
                          className="ss-input ss-mono"
                          value={row.folder_path}
                          onChange={(e) => updateMapping(row._key, { folder_path: e.target.value })}
                          placeholder="/Movies"
                        />
                      </Field>
                    </div>
                    <div className="ss-mapping-foot">
                      <button
                        type="button"
                        className="ss-btn ss-btn--outline ss-btn--sm"
                        onClick={() => void handleTestMapping(row)}
                        disabled={test?.loading}
                      >
                        {test?.loading ? <Loader2 size={13} className="ss-spin" /> : <KeyRound size={13} />}
                        测试解析
                      </button>
                      <button
                        type="button"
                        className="ss-btn ss-btn--ghost ss-btn--sm ss-btn--danger-text"
                        onClick={() => removeMapping(row._key)}
                      >
                        <Trash2 size={13} />
                        删除映射
                      </button>
                      {test && !test.loading && test.message ? (
                        <div className={`ss-inline-result ss-inline-result--${test.ok ? 'ok' : 'err'}`}>
                          {test.ok ? <CheckCircle2 size={13} /> : <AlertTriangle size={13} />}
                          <span className="ss-mono ss-break">{test.message}</span>
                        </div>
                      ) : null}
                    </div>
                  </div>
                </details>
              )
            })}
          </div>
        )}
      </section>

      {/* 区块 3：接口凭据与高级参数（已授权后默认折叠，按需展开修改） */}
      <details
        className="ss-surface ss-disclosure ss-disclosure--surface"
        open={showApiConfig}
        onToggle={(e) => setShowApiConfig(e.currentTarget.open)}
      >
        <summary className="ss-disclosure-summary">
          <span className="ss-disclosure-main">
            <span className="ss-disclosure-title">接口凭据与高级参数</span>
            <span className="ss-disclosure-sub">
              {form.enabled ? '已启用' : '未启用'} · {form.auth_type === 'service_account' ? 'Service Account' : 'OAuth 2.0'} · 并发{' '}
              {form.parallel_workers} · 超时 {form.request_timeout_sec}s
              {form.proxy_url.trim() ? ' · 已配代理' : ''}
            </span>
          </span>
        </summary>
        <div className="ss-disclosure-body">
          <SettingRow
            title="启用 Google Drive 模块"
            description="关闭后不初始化 GDrive 客户端，已有授权凭据保留"
            control={
              <Switch
                checked={form.enabled}
                onChange={(v) => patch({ enabled: v })}
                label="启用 Google Drive 模块"
              />
            }
          />
          <SettingRow
            title="认证方式"
            description={
              form.auth_type === 'service_account'
                ? 'Service Account：免浏览器登录、永不过期，将服务账号邮箱加入共享硬盘查看者即可'
                : 'OAuth 2.0：支持个人云盘与全部共享硬盘；推荐在 Google Cloud 创建「桌面应用」客户端（免配回调地址）'
            }
            control={
              <div className="ss-seg" role="radiogroup" aria-label="Google Drive 认证方式">
                <button
                  type="button"
                  role="radio"
                  aria-checked={form.auth_type === 'service_account'}
                  className={`ss-seg-item${form.auth_type === 'service_account' ? ' is-active' : ''}`}
                  onClick={() => patch({ auth_type: 'service_account' })}
                >
                  Service Account（推荐）
                </button>
                <button
                  type="button"
                  role="radio"
                  aria-checked={form.auth_type === 'oauth'}
                  className={`ss-seg-item${form.auth_type === 'oauth' ? ' is-active' : ''}`}
                  onClick={() => patch({ auth_type: 'oauth' })}
                >
                  OAuth 授权
                </button>
              </div>
            }
          />
          <div className="ss-grid-2">
            {form.auth_type === 'oauth' ? (
              <>
                <Field label="OAuth Client ID">
                  <input
                    className="ss-input ss-mono"
                    value={form.client_id}
                    onChange={(e) => patch({ client_id: e.target.value })}
                    placeholder="xxxxx.apps.googleusercontent.com"
                    autoComplete="off"
                  />
                </Field>
                <Field
                  label="OAuth Client Secret"
                  hint={secretSaved ? '已安全保存，留空不修改' : '尚未保存 Client Secret，首次需填写或导入 JSON'}
                >
                  <input
                    className="ss-input ss-mono"
                    type="password"
                    value={form.client_secret}
                    onChange={(e) => patch({ client_secret: e.target.value })}
                    placeholder={secretSaved ? '已安全保存，留空不修改' : '输入 OAuth Client Secret'}
                    autoComplete="new-password"
                  />
                </Field>
                <Field
                  label="OAuth 回调地址（redirect_url）"
                  hint="桌面应用客户端留空即可（默认 http://localhost）；Web 应用请填已登记回调 URI"
                >
                  <input
                    className="ss-input ss-mono"
                    value={form.redirect_url}
                    onChange={(e) => patch({ redirect_url: e.target.value })}
                    placeholder="http://localhost"
                  />
                </Field>
              </>
            ) : (
              <Field
                label="Service Account 邮箱"
                hint={
                  form.has_service_account
                    ? '私钥已安全保存（0600）；把该邮箱加为共享硬盘「查看者」即可拉取'
                    : '请点击上方「导入 JSON」上传服务账号密钥文件'
                }
              >
                <div className="ss-url-row">
                  <input
                    className="ss-input ss-mono"
                    readOnly
                    value={form.service_account_email || '尚未导入 Service Account JSON'}
                  />
                  {form.service_account_email ? (
                    <button
                      type="button"
                      className="ss-btn ss-btn--secondary ss-btn--sm"
                      onClick={() => void handleCopySAEmail()}
                    >
                      <Copy size={13} />
                      复制邮箱
                    </button>
                  ) : null}
                </div>
              </Field>
            )}
            <Field label="网络代理（proxy_url）" hint="可选，支持 http://、https:// 或 socks5://">
              <input
                className="ss-input ss-mono"
                value={form.proxy_url}
                onChange={(e) => patch({ proxy_url: e.target.value })}
                placeholder="http://127.0.0.1:7890"
              />
            </Field>
            <Field label="API 并发数（parallel_workers）" hint="1–32，控制 GDrive 并发请求数量">
              <input
                className="ss-input ss-num"
                type="number"
                min={1}
                max={32}
                step={1}
                value={form.parallel_workers}
                onChange={(e) => patch({ parallel_workers: Number(e.target.value) })}
              />
            </Field>
            <Field label="请求超时（秒）" hint="单次 Google API 请求超时时间">
              <input
                className="ss-input ss-num"
                type="number"
                min={1}
                max={600}
                step={1}
                value={form.request_timeout_sec}
                onChange={(e) => patch({ request_timeout_sec: Number(e.target.value) })}
              />
            </Field>
            <Field label="最大重试次数（max_retries）" hint="网络抖动或 5xx 时的自动重试次数">
              <input
                className="ss-input ss-num"
                type="number"
                min={0}
                max={10}
                step={1}
                value={form.max_retries}
                onChange={(e) => patch({ max_retries: Number(e.target.value) })}
              />
            </Field>
          </div>
          <div className="ss-actions">
            <button
              type="button"
              className="ss-btn ss-btn--primary ss-btn--sm"
              onClick={() => void handleSave()}
              disabled={saving}
            >
              {saving ? <Loader2 size={14} className="ss-spin" /> : <Save size={14} />}
              保存接口配置
            </button>
          </div>
        </div>
      </details>

      {confirmRevoke ? (
        <ConfirmDialog
          title="吊销 Google Drive 授权"
          danger
          confirmLabel="吊销授权"
          busy={revoking}
          portalTarget={portalTarget}
          onCancel={() => setConfirmRevoke(false)}
          onConfirm={() => void handleRevoke()}
          message="吊销后将清除本地保存的 OAuth 令牌，所有 GDrive 源任务与共享硬盘解析会停止工作，直到重新授权。"
        />
      ) : null}
    </div>
  )
}
