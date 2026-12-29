import { useRef, useState, type Dispatch, type SetStateAction } from 'react'
import {
  AlertTriangle,
  CheckCircle2,
  Loader2,
  Plus,
  Save,
  Server,
  Trash2,
} from 'lucide-react'
import type { PluginBridge } from '../bridge'
import type {
  CloudDrive2Config,
  CloudDrive2RootMapping,
  Config,
  OpenListConfig,
  OpenListRootMapping,
  RcloneConfig,
  RcloneRootMapping,
} from '../types'
import { errText } from '../utils'
import { Field, SectionHead, SettingRow, Switch } from './ui'

interface DirectProvidersTabProps {
  bridge: PluginBridge
  config: Config
  onSaveConfig: (next: Config) => Promise<Config>
}

type ProviderKey = 'rclone' | 'openlist' | 'clouddrive2'
type DirectAuthType = 'token' | 'password'

const PROVIDERS: Array<{ key: ProviderKey; label: string; description: string }> = [
  {
    key: 'rclone',
    label: 'rclone RC',
    description: '直连 rclone rcd 的 RC API，支持递归列表与 RC Serve 伴生文件读取',
  },
  {
    key: 'openlist',
    label: 'OpenList / AList',
    description: '直连 OpenList / AList v3 HTTP API，支持令牌或账号密码登录',
  },
  {
    key: 'clouddrive2',
    label: 'CloudDrive2 gRPC',
    description: '直连 CloudDrive2 原生 gRPC 服务，支持令牌或账号密码登录',
  },
]

const TEST_PATH: Record<ProviderKey, string> = {
  rclone: '/providers/rclone/test',
  openlist: '/providers/openlist/test',
  clouddrive2: '/providers/clouddrive2/test',
}

interface RcloneMappingRow extends RcloneRootMapping {
  _key: string
}

interface AccessMappingRow {
  _key: string
  id: string
  name: string
  local_path: string
  remote_path: string
}

interface RcloneForm {
  enabled: boolean
  endpoint: string
  username: string
  password: string
  has_password: boolean
  serve_enabled: boolean
  fast_list: boolean
  parallel_workers: number
  request_timeout_sec: number
  max_retries: number
  root_mappings: RcloneMappingRow[]
}

interface AccessForm {
  enabled: boolean
  endpoint: string
  auth_type: DirectAuthType
  username: string
  password: string
  has_password: boolean
  token: string
  has_token: boolean
  cache_flag: boolean
  per_page: number
  parallel_workers: number
  request_timeout_sec: number
  max_retries: number
  root_mappings: AccessMappingRow[]
}

interface TestState {
  loading?: boolean
  ok?: boolean
  message?: string
}

interface RcloneTestData {
  version?: string
  remotes?: string[]
  entry_count?: number
}

interface OpenListTestData {
  username?: string
  entry_count?: number
  provider?: string
}

interface CloudDrive2TestData {
  is_login?: boolean
  user_name?: string
  system_ready?: boolean
  entry_count?: number
}

let mappingKeySeq = 0
function nextMappingKey(prefix: string): string {
  mappingKeySeq += 1
  return `${prefix}-${Date.now()}-${mappingKeySeq}`
}

function clampInt(value: number, min: number, max: number, fallback: number): number {
  const n = Number(value)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, Math.round(n)))
}

function toRcloneForm(c?: RcloneConfig | null): RcloneForm {
  return {
    enabled: Boolean(c?.enabled),
    endpoint: c?.endpoint || '',
    username: c?.username || '',
    password: '',
    has_password: Boolean(c?.has_password),
    serve_enabled: Boolean(c?.serve_enabled),
    fast_list: c?.fast_list ?? true,
    parallel_workers: c?.parallel_workers || 8,
    request_timeout_sec: c?.request_timeout_sec || 60,
    max_retries: c?.max_retries ?? 3,
    root_mappings: (c?.root_mappings || []).map((rm, idx) => ({
      id: rm.id || '',
      name: rm.name || '',
      local_path: rm.local_path || '',
      remote_name: rm.remote_name || '',
      remote_path: rm.remote_path || '',
      _key: rm.id || `rc-init-${idx}`,
    })),
  }
}

function toAccessMappings(
  mappings?: Array<OpenListRootMapping | CloudDrive2RootMapping>,
): AccessMappingRow[] {
  return (mappings || []).map((rm, idx) => ({
    id: rm.id || '',
    name: rm.name || '',
    local_path: rm.local_path || '',
    remote_path: rm.remote_path || '',
    _key: rm.id || `ac-init-${idx}`,
  }))
}

function toOpenListForm(c?: OpenListConfig | null): AccessForm {
  return {
    enabled: Boolean(c?.enabled),
    endpoint: c?.endpoint || '',
    auth_type: c?.auth_type === 'password' ? 'password' : 'token',
    username: c?.username || '',
    password: '',
    has_password: Boolean(c?.has_password),
    token: '',
    has_token: Boolean(c?.has_token),
    cache_flag: Boolean(c?.refresh_cache),
    per_page: c?.per_page ?? 0,
    parallel_workers: c?.parallel_workers || 8,
    request_timeout_sec: c?.request_timeout_sec || 30,
    max_retries: c?.max_retries ?? 3,
    root_mappings: toAccessMappings(c?.root_mappings),
  }
}

function toCloudDrive2Form(c?: CloudDrive2Config | null): AccessForm {
  return {
    enabled: Boolean(c?.enabled),
    endpoint: c?.endpoint || '',
    auth_type: c?.auth_type === 'password' ? 'password' : 'token',
    username: c?.username || '',
    password: '',
    has_password: Boolean(c?.has_password),
    token: '',
    has_token: Boolean(c?.has_token),
    cache_flag: Boolean(c?.force_refresh),
    per_page: 0,
    parallel_workers: c?.parallel_workers || 8,
    request_timeout_sec: c?.request_timeout_sec || 30,
    max_retries: c?.max_retries ?? 3,
    root_mappings: toAccessMappings(c?.root_mappings),
  }
}

function buildRcloneConfig(form: RcloneForm): RcloneConfig {
  const cfg: RcloneConfig = {
    enabled: form.enabled,
    endpoint: form.endpoint.trim(),
    username: form.username.trim(),
    serve_enabled: form.serve_enabled,
    fast_list: form.fast_list,
    parallel_workers: clampInt(form.parallel_workers, 1, 32, 8),
    request_timeout_sec: clampInt(form.request_timeout_sec, 1, 600, 60),
    max_retries: clampInt(form.max_retries, 0, 10, 3),
    root_mappings: form.root_mappings.map((rm) => ({
      id: rm.id.trim(),
      name: rm.name.trim(),
      local_path: rm.local_path.trim(),
      remote_name: rm.remote_name.trim(),
      remote_path: rm.remote_path,
    })),
  }
  if (form.password !== '') cfg.password = form.password
  return cfg
}

function buildAccessMappings(rows: AccessMappingRow[]) {
  return rows.map((rm) => ({
    id: rm.id.trim(),
    name: rm.name.trim(),
    local_path: rm.local_path.trim(),
    remote_path: rm.remote_path,
  }))
}

function buildOpenListConfig(form: AccessForm): OpenListConfig {
  const cfg: OpenListConfig = {
    enabled: form.enabled,
    endpoint: form.endpoint.trim(),
    auth_type: form.auth_type,
    username: form.username.trim(),
    refresh_cache: form.cache_flag,
    per_page: clampInt(form.per_page, 0, 100000, 0),
    parallel_workers: clampInt(form.parallel_workers, 1, 32, 8),
    request_timeout_sec: clampInt(form.request_timeout_sec, 1, 600, 30),
    max_retries: clampInt(form.max_retries, 0, 10, 3),
    root_mappings: buildAccessMappings(form.root_mappings),
  }
  if (form.password !== '') cfg.password = form.password
  if (form.token !== '') cfg.token = form.token
  return cfg
}

function buildCloudDrive2Config(form: AccessForm): CloudDrive2Config {
  const cfg: CloudDrive2Config = {
    enabled: form.enabled,
    endpoint: form.endpoint.trim(),
    auth_type: form.auth_type,
    username: form.username.trim(),
    force_refresh: form.cache_flag,
    parallel_workers: clampInt(form.parallel_workers, 1, 32, 8),
    request_timeout_sec: clampInt(form.request_timeout_sec, 1, 600, 30),
    max_retries: clampInt(form.max_retries, 0, 10, 3),
    root_mappings: buildAccessMappings(form.root_mappings),
  }
  if (form.password !== '') cfg.password = form.password
  if (form.token !== '') cfg.token = form.token
  return cfg
}

function describeRcloneTest(data?: RcloneTestData): { message: string; remotes: string[] } {
  const remotes = Array.isArray(data?.remotes)
    ? data.remotes.map((item) => String(item).trim()).filter(Boolean)
    : []
  const parts: string[] = []
  if (data?.version) parts.push(`rclone ${data.version}`)
  if (remotes.length > 0) parts.push(`remote：${remotes.join('、')}`)
  else if (Array.isArray(data?.remotes)) parts.push('未发现 remote')
  if (typeof data?.entry_count === 'number') parts.push(`条目 ${data.entry_count}`)
  return { message: parts.join(' · '), remotes }
}

function describeOpenListTest(data?: OpenListTestData): string {
  const parts: string[] = []
  if (data?.username) parts.push(`账号 ${data.username}`)
  if (data?.provider) parts.push(`提供方 ${data.provider}`)
  if (typeof data?.entry_count === 'number') parts.push(`条目 ${data.entry_count}`)
  return parts.join(' · ')
}

function describeCloudDrive2Test(data?: CloudDrive2TestData): string {
  const parts: string[] = []
  if (typeof data?.is_login === 'boolean') parts.push(`登录 ${data.is_login ? '正常' : '失败'}`)
  if (data?.user_name) parts.push(`用户 ${data.user_name}`)
  if (typeof data?.system_ready === 'boolean') parts.push(`系统${data.system_ready ? '已就绪' : '未就绪'}`)
  if (typeof data?.entry_count === 'number') parts.push(`条目 ${data.entry_count}`)
  return parts.join(' · ')
}

function describeRcloneAuth(form: RcloneForm): string {
  if (form.has_password) {
    return form.username.trim() ? `已保存密码 · ${form.username.trim()}` : '已保存密码'
  }
  return form.username.trim() ? `${form.username.trim()}（未保存密码）` : '未配置认证'
}

function describeAccessAuth(form: AccessForm): string {
  if (form.auth_type === 'token') return form.has_token ? '令牌已保存' : '未保存令牌'
  if (form.has_password) {
    return form.username.trim() ? `已保存密码 · ${form.username.trim()}` : '已保存密码'
  }
  return form.username.trim() ? `${form.username.trim()}（未保存密码）` : '未配置认证'
}

function InlineResult({ state }: { state?: TestState }) {
  if (!state || (!state.loading && !state.message)) return null
  if (state.loading) {
    return (
      <div className="ss-inline-result ss-inline-result--pending">
        <Loader2 size={13} className="ss-spin" />
        <span>{state.message || '正在测试…'}</span>
      </div>
    )
  }
  const ok = Boolean(state.ok)
  const Icon = ok ? CheckCircle2 : AlertTriangle
  return (
    <div className={`ss-inline-result ss-inline-result--${ok ? 'ok' : 'err'}`}>
      <Icon size={13} />
      <span className="ss-break">{state.message}</span>
    </div>
  )
}

export default function DirectProvidersTab({ bridge, config, onSaveConfig }: DirectProvidersTabProps) {
  const [provider, setProvider] = useState<ProviderKey>('rclone')
  const [rclone, setRclone] = useState<RcloneForm>(() => toRcloneForm(config.rclone))
  const [openlist, setOpenList] = useState<AccessForm>(() => toOpenListForm(config.openlist))
  const [clouddrive2, setCloudDrive2] = useState<AccessForm>(() => toCloudDrive2Form(config.clouddrive2))
  const [saving, setSaving] = useState(false)
  const [testState, setTestState] = useState<Partial<Record<ProviderKey, TestState>>>({})
  const [rowTests, setRowTests] = useState<Record<string, TestState>>({})
  const [remotes, setRemotes] = useState<string[]>([])
  const configRef = useRef(config)
  configRef.current = config

  const clearRowTest = (providerKey: ProviderKey, rowKey: string) => {
    const key = `${providerKey}:${rowKey}`
    setRowTests((prev) => {
      if (!prev[key]) return prev
      const next = { ...prev }
      delete next[key]
      return next
    })
  }

  const setRowTest = (providerKey: ProviderKey, rowKey: string, state: TestState) => {
    setRowTests((prev) => ({ ...prev, [`${providerKey}:${rowKey}`]: state }))
  }

  const clearProviderTests = (providerKey: ProviderKey) => {
    setTestState((prev) => {
      if (!prev[providerKey]) return prev
      const next = { ...prev }
      delete next[providerKey]
      return next
    })
    setRowTests((prev) => {
      const prefix = `${providerKey}:`
      const kept = Object.entries(prev).filter(([key]) => !key.startsWith(prefix))
      if (kept.length === Object.keys(prev).length) return prev
      return Object.fromEntries(kept)
    })
  }

  const patchRclone = (updates: Partial<RcloneForm>) => {
    setRclone((prev) => ({ ...prev, ...updates }))
  }

  const patchOpenList = (updates: Partial<AccessForm>) => {
    setOpenList((prev) => ({ ...prev, ...updates }))
  }

  const patchCloudDrive2 = (updates: Partial<AccessForm>) => {
    setCloudDrive2((prev) => ({ ...prev, ...updates }))
  }

  const updateRcloneMapping = (key: string, updates: Partial<RcloneMappingRow>) => {
    setRclone((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.map((row) => (row._key === key ? { ...row, ...updates } : row)),
    }))
    clearRowTest('rclone', key)
  }

  const addRcloneMapping = () => {
    setRclone((prev) => ({
      ...prev,
      root_mappings: [
        ...prev.root_mappings,
        {
          _key: nextMappingKey('rc'),
          id: '',
          name: '',
          local_path: '',
          remote_name: '',
          remote_path: '',
        },
      ],
    }))
  }

  const removeRcloneMapping = (key: string) => {
    setRclone((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.filter((row) => row._key !== key),
    }))
    clearRowTest('rclone', key)
  }

  const updateAccessMapping = (
    setForm: Dispatch<SetStateAction<AccessForm>>,
    providerKey: ProviderKey,
    key: string,
    updates: Partial<AccessMappingRow>,
  ) => {
    setForm((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.map((row) => (row._key === key ? { ...row, ...updates } : row)),
    }))
    clearRowTest(providerKey, key)
  }

  const addAccessMapping = (
    setForm: Dispatch<SetStateAction<AccessForm>>,
    providerKey: ProviderKey,
  ) => {
    setForm((prev) => ({
      ...prev,
      root_mappings: [
        ...prev.root_mappings,
        {
          _key: nextMappingKey(providerKey === 'openlist' ? 'ol' : 'cd2'),
          id: '',
          name: '',
          local_path: '',
          remote_path: '',
        },
      ],
    }))
  }

  const removeAccessMapping = (
    setForm: Dispatch<SetStateAction<AccessForm>>,
    providerKey: ProviderKey,
    key: string,
  ) => {
    setForm((prev) => ({
      ...prev,
      root_mappings: prev.root_mappings.filter((row) => row._key !== key),
    }))
    clearRowTest(providerKey, key)
  }

  const handleSave = async (key: ProviderKey) => {
    setSaving(true)
    try {
      const current = configRef.current
      const next: Config =
        key === 'rclone'
          ? { ...current, rclone: buildRcloneConfig(rclone) }
          : key === 'openlist'
            ? { ...current, openlist: buildOpenListConfig(openlist) }
            : { ...current, clouddrive2: buildCloudDrive2Config(clouddrive2) }
      const saved = await onSaveConfig(next)
      if (key === 'rclone') setRclone(toRcloneForm(saved.rclone))
      else if (key === 'openlist') setOpenList(toOpenListForm(saved.openlist))
      else setCloudDrive2(toCloudDrive2Form(saved.clouddrive2))
      clearProviderTests(key)
    } catch (err) {
      bridge.toast('error', errText(err))
    } finally {
      setSaving(false)
    }
  }

  const handleTestConnection = async (key: ProviderKey) => {
    setTestState((prev) => ({ ...prev, [key]: { loading: true, message: '正在测试连接…' } }))
    try {
      const res = await bridge.request<unknown>(TEST_PATH[key], {
        method: 'POST',
        body: {},
        timeoutMs: 60000,
      })
      let message = ''
      if (key === 'rclone') {
        const parsed = describeRcloneTest(res.data as RcloneTestData | undefined)
        if (parsed.remotes.length > 0) setRemotes(parsed.remotes)
        message = parsed.message
      } else if (key === 'openlist') {
        message = describeOpenListTest(res.data as OpenListTestData | undefined)
      } else {
        message = describeCloudDrive2Test(res.data as CloudDrive2TestData | undefined)
      }
      setTestState((prev) => ({
        ...prev,
        [key]: { ok: true, message: message || res.message || '连接成功' },
      }))
    } catch (err) {
      setTestState((prev) => ({
        ...prev,
        [key]: { ok: false, message: errText(err) },
      }))
    }
  }

  const handleRcloneMappingTest = async (row: RcloneMappingRow) => {
    const remoteName = row.remote_name.trim()
    if (!remoteName) {
      setRowTest('rclone', row._key, { ok: false, message: '请先填写 remote_name' })
      return
    }
    setRowTest('rclone', row._key, { loading: true, message: '正在测试 rclone 路径…' })
    try {
      const res = await bridge.request<RcloneTestData>('/providers/rclone/test', {
        method: 'POST',
        body: { remote_name: remoteName, remote_path: row.remote_path || '/' },
        timeoutMs: 60000,
      })
      const parsed = describeRcloneTest(res.data)
      if (parsed.remotes.length > 0) setRemotes(parsed.remotes)
      setRowTest('rclone', row._key, {
        ok: true,
        message: parsed.message || res.message || '路径可用',
      })
    } catch (err) {
      setRowTest('rclone', row._key, { ok: false, message: errText(err) })
    }
  }

  const handleAccessMappingTest = async (
    providerKey: 'openlist' | 'clouddrive2',
    row: AccessMappingRow,
  ) => {
    const remotePath = row.remote_path
    if (remotePath === '') {
      setRowTest(providerKey, row._key, { ok: false, message: '请先填写 remote_path' })
      return
    }
    setRowTest(providerKey, row._key, { loading: true, message: '正在测试远端路径…' })
    try {
      const res = await bridge.request<unknown>(TEST_PATH[providerKey], {
        method: 'POST',
        body: { remote_path: remotePath },
        timeoutMs: 60000,
      })
      const message =
        providerKey === 'openlist'
          ? describeOpenListTest(res.data as OpenListTestData | undefined)
          : describeCloudDrive2Test(res.data as CloudDrive2TestData | undefined)
      setRowTest(providerKey, row._key, {
        ok: true,
        message: message || res.message || '路径可用',
      })
    } catch (err) {
      setRowTest(providerKey, row._key, { ok: false, message: errText(err) })
    }
  }

  const renderAccessAuthFields = (
    form: AccessForm,
    patchForm: (updates: Partial<AccessForm>) => void,
    providerKey: 'openlist' | 'clouddrive2',
  ) => (
    <>
      <div className="ss-grid-2">
        <Field label="服务地址（endpoint）" hint={providerKey === 'openlist' ? 'OpenList / AList 服务根地址，如 http://127.0.0.1:5244' : 'CloudDrive2 gRPC 入口地址，如 http://127.0.0.1:19798'}>
          <input
            className="ss-input ss-mono"
            value={form.endpoint}
            onChange={(e) => patchForm({ endpoint: e.target.value })}
            placeholder={providerKey === 'openlist' ? 'http://127.0.0.1:5244' : 'http://127.0.0.1:19798'}
          />
        </Field>
        <Field label="认证方式（auth_type）">
          <select
            className="ss-select"
            value={form.auth_type}
            onChange={(e) => patchForm({ auth_type: e.target.value === 'password' ? 'password' : 'token' })}
          >
            <option value="token">令牌（token）</option>
            <option value="password">账号密码（password）</option>
          </select>
        </Field>
      </div>
      {form.auth_type === 'token' ? (
        <Field
          label="访问令牌（token）"
          hint={form.has_token ? '已保存令牌，留空保持不变' : '尚未保存令牌，请填写 OpenList / CloudDrive2 的 API 令牌'}
        >
          <input
            className="ss-input ss-mono"
            type="password"
            value={form.token}
            onChange={(e) => patchForm({ token: e.target.value })}
            placeholder={form.has_token ? '已保存，留空保持不变' : '输入访问令牌'}
            autoComplete="new-password"
          />
        </Field>
      ) : (
        <div className="ss-grid-2">
          <Field label="用户名（username）">
            <input
              className="ss-input"
              value={form.username}
              onChange={(e) => patchForm({ username: e.target.value })}
              placeholder={providerKey === 'openlist' ? 'OpenList 账号' : 'CloudDrive2 账号'}
              autoComplete="off"
            />
          </Field>
          <Field
            label="密码（password）"
            hint={form.has_password ? '已保存密码，留空保持不变' : '尚未保存密码'}
          >
            <input
              className="ss-input ss-mono"
              type="password"
              value={form.password}
              onChange={(e) => patchForm({ password: e.target.value })}
              placeholder={form.has_password ? '已保存，留空保持不变' : '输入密码'}
              autoComplete="new-password"
            />
          </Field>
        </div>
      )}
    </>
  )

  const renderAccessNumbers = (
    form: AccessForm,
    patchForm: (updates: Partial<AccessForm>) => void,
    providerKey: 'openlist' | 'clouddrive2',
  ) => (
    <div className="ss-grid-2">
      {providerKey === 'openlist' ? (
        <Field label="每页数量（per_page）" hint="0 表示单次拉取目录全部项">
          <input
            className="ss-input ss-num"
            type="number"
            min={0}
            step={1}
            value={form.per_page}
            onChange={(e) => patchForm({ per_page: Number(e.target.value) })}
          />
        </Field>
      ) : null}
      <Field label="并发数（parallel_workers）" hint="1–32，控制直连请求并发数量">
        <input
          className="ss-input ss-num"
          type="number"
          min={1}
          max={32}
          step={1}
          value={form.parallel_workers}
          onChange={(e) => patchForm({ parallel_workers: Number(e.target.value) })}
        />
      </Field>
      <Field label="请求超时（秒）" hint="单次请求超时时间">
        <input
          className="ss-input ss-num"
          type="number"
          min={1}
          max={600}
          step={1}
          value={form.request_timeout_sec}
          onChange={(e) => patchForm({ request_timeout_sec: Number(e.target.value) })}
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
          onChange={(e) => patchForm({ max_retries: Number(e.target.value) })}
        />
      </Field>
    </div>
  )

  const renderAccessMappings = (
    providerKey: 'openlist' | 'clouddrive2',
    form: AccessForm,
    setForm: Dispatch<SetStateAction<AccessForm>>,
  ) => {
    const isOpenList = providerKey === 'openlist'
    const description = isOpenList
      ? '按 local_path 最长前缀匹配到 OpenList 远端路径'
      : '按 local_path 最长前缀匹配到 CloudDrive2 绝对路径'
    const remotePathHint = isOpenList ? 'OpenList 内路径，如 /115/Media' : 'CloudDrive2 绝对路径，如 /115open/Media'
    const emptyHint = isOpenList
      ? '尚未配置 OpenList 根路径映射。添加本地路径前缀与 OpenList 远端路径的对应关系后，任务可按虚拟路径匹配。'
      : '尚未配置 CloudDrive2 根路径映射。添加本地路径前缀与 CloudDrive2 远端路径的对应关系后，任务可按虚拟路径匹配。'
    return (
      <section className="ss-surface">
        <SectionHead
          title="根路径映射"
          description={description}
          actions={
            <button
              type="button"
              className="ss-btn ss-btn--outline ss-btn--sm"
              onClick={() => addAccessMapping(setForm, providerKey)}
            >
              <Plus size={13} />
              新增映射
            </button>
          }
        />
        {form.root_mappings.length === 0 ? (
          <div className="ss-empty-inline">
            <p className="ss-hint">{emptyHint}</p>
            <button
              type="button"
              className="ss-btn ss-btn--outline ss-btn--sm"
              onClick={() => addAccessMapping(setForm, providerKey)}
            >
              <Plus size={13} />
              添加第一条映射
            </button>
          </div>
        ) : (
          <div className="ss-mapping-list">
            {form.root_mappings.map((row, idx) => {
              const test = rowTests[`${providerKey}:${row._key}`]
              const isIncomplete = !row.local_path.trim() || row.remote_path === ''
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
                        {row.local_path.trim() || '未填本地路径'} → {row.remote_path || '/'}
                      </span>
                    </span>
                  </summary>
                  <div className="ss-disclosure-body">
                    <div className="ss-grid-2">
                      <Field label="映射名称（name）">
                        <input
                          className="ss-input"
                          value={row.name}
                          onChange={(e) => updateAccessMapping(setForm, providerKey, row._key, { name: e.target.value })}
                          placeholder="如：115 影视"
                        />
                      </Field>
                      <Field label="本地路径前缀（local_path）" hint="绝对路径，任务 src 将按此前缀匹配">
                        <input
                          className="ss-input ss-mono"
                          value={row.local_path}
                          onChange={(e) =>
                            updateAccessMapping(setForm, providerKey, row._key, { local_path: e.target.value })
                          }
                          placeholder="/strm/openlist/media"
                        />
                      </Field>
                      <Field label="远端路径（remote_path）" hint={remotePathHint}>
                        <input
                          className="ss-input ss-mono"
                          value={row.remote_path}
                          onChange={(e) =>
                            updateAccessMapping(setForm, providerKey, row._key, { remote_path: e.target.value })
                          }
                          placeholder={isOpenList ? '/115/Media' : '/115open/Media'}
                        />
                      </Field>
                    </div>
                    <div className="ss-mapping-foot">
                      <button
                        type="button"
                        className="ss-btn ss-btn--outline ss-btn--sm"
                        onClick={() => void handleAccessMappingTest(providerKey, row)}
                        disabled={test?.loading}
                      >
                        {test?.loading ? <Loader2 size={13} className="ss-spin" /> : <Server size={13} />}
                        测试路径
                      </button>
                      <button
                        type="button"
                        className="ss-btn ss-btn--ghost ss-btn--sm ss-btn--danger-text"
                        onClick={() => removeAccessMapping(setForm, providerKey, row._key)}
                      >
                        <Trash2 size={13} />
                        删除映射
                      </button>
                      <InlineResult state={test} />
                    </div>
                  </div>
                </details>
              )
            })}
          </div>
        )}
      </section>
    )
  }

  const activeMeta = PROVIDERS.find((item) => item.key === provider) || PROVIDERS[0]
  const activeSummary =
    provider === 'rclone'
      ? {
          enabled: rclone.enabled,
          endpoint: rclone.endpoint.trim(),
          auth: describeRcloneAuth(rclone),
          meta: `并发 ${rclone.parallel_workers} · 超时 ${rclone.request_timeout_sec}s · 重试 ${rclone.max_retries} · fast_list ${rclone.fast_list ? '开' : '关'} · serve ${rclone.serve_enabled ? '开' : '关'}`,
        }
      : provider === 'openlist'
        ? {
            enabled: openlist.enabled,
            endpoint: openlist.endpoint.trim(),
            auth: describeAccessAuth(openlist),
            meta: `并发 ${openlist.parallel_workers} · 超时 ${openlist.request_timeout_sec}s · 重试 ${openlist.max_retries} · 刷新缓存 ${openlist.cache_flag ? '开' : '关'} · 每页 ${openlist.per_page === 0 ? '全部' : openlist.per_page}`,
          }
        : {
            enabled: clouddrive2.enabled,
            endpoint: clouddrive2.endpoint.trim(),
            auth: describeAccessAuth(clouddrive2),
            meta: `并发 ${clouddrive2.parallel_workers} · 超时 ${clouddrive2.request_timeout_sec}s · 重试 ${clouddrive2.max_retries} · 强制刷新 ${clouddrive2.cache_flag ? '开' : '关'}`,
          }
  const activeTest = testState[provider]

  return (
    <div className="ss-stack">
      <div className="ss-subbar">
        <div className="ss-seg ss-seg--sub" role="tablist" aria-label="直连数据源">
          {PROVIDERS.map((item) => (
            <button
              key={item.key}
              type="button"
              role="tab"
              aria-selected={provider === item.key}
              className={`ss-seg-item${provider === item.key ? ' is-active' : ''}`}
              onClick={() => setProvider(item.key)}
            >
              {item.label}
            </button>
          ))}
        </div>
      </div>

      <section className="ss-surface">
        <SectionHead title="连接与参数" description={activeMeta.description} />
        <div className="ss-auth-box">
          <div className="ss-auth-line">
            <span className={`ss-dot ss-dot--${activeSummary.enabled ? 'ok' : 'muted'}`} />
            <strong>{activeSummary.enabled ? '已启用' : '未启用'}</strong>
            <span className="ss-hint ss-mono ss-break">
              {activeSummary.endpoint || '未填写 Endpoint'}
            </span>
            <span className="ss-badge">{activeSummary.auth}</span>
          </div>
          <div className="ss-auth-meta">
            <span>{activeSummary.meta}</span>
          </div>
        </div>

        {provider === 'rclone' ? (
          <>
            <SettingRow
              title="启用 rclone RC 直连"
              description="关闭后不初始化 rclone 客户端，已保存凭据与根路径映射保留"
              control={
                <Switch
                  checked={rclone.enabled}
                  onChange={(v) => patchRclone({ enabled: v })}
                  label="启用 rclone RC 直连"
                />
              }
            />
            <div className="ss-grid-2">
              <Field label="服务地址（endpoint）" hint="rclone rcd 的 RC 地址，如 http://127.0.0.1:5572">
                <input
                  className="ss-input ss-mono"
                  value={rclone.endpoint}
                  onChange={(e) => patchRclone({ endpoint: e.target.value })}
                  placeholder="http://127.0.0.1:5572"
                />
              </Field>
              <Field label="RC 用户名（username）" hint="对应 rclone rcd --rc-user，可留空">
                <input
                  className="ss-input"
                  value={rclone.username}
                  onChange={(e) => patchRclone({ username: e.target.value })}
                  placeholder="留空表示不启用认证"
                  autoComplete="off"
                />
              </Field>
              <Field
                label="RC 密码（password）"
                hint={rclone.has_password ? '已保存密码，留空保持不变' : '对应 rclone rcd --rc-pass，未设置认证时可留空'}
              >
                <input
                  className="ss-input ss-mono"
                  type="password"
                  value={rclone.password}
                  onChange={(e) => patchRclone({ password: e.target.value })}
                  placeholder={rclone.has_password ? '已保存，留空保持不变' : '输入 RC 密码'}
                  autoComplete="new-password"
                />
              </Field>
            </div>
            <SettingRow
              title="快速目录列表（fast_list）"
              description="优先单次递归 operations/list，自动触发后端 ListR 加速扫描"
              control={
                <Switch
                  checked={rclone.fast_list}
                  onChange={(v) => patchRclone({ fast_list: v })}
                  label="快速目录列表"
                />
              }
            />
            <SettingRow
              title="开启 RC Serve（serve_enabled）"
              description="rclone rcd 需开启 --rc-serve，伴生元数据才能通过 RC 流式读取"
              control={
                <Switch
                  checked={rclone.serve_enabled}
                  onChange={(v) => patchRclone({ serve_enabled: v })}
                  label="开启 RC Serve"
                />
              }
            />
            <div className="ss-grid-2">
              <Field label="并发数（parallel_workers）" hint="1–32，控制 rclone RC 并发请求数量">
                <input
                  className="ss-input ss-num"
                  type="number"
                  min={1}
                  max={32}
                  step={1}
                  value={rclone.parallel_workers}
                  onChange={(e) => patchRclone({ parallel_workers: Number(e.target.value) })}
                />
              </Field>
              <Field label="请求超时（秒）" hint="单次 rclone RC 请求超时时间">
                <input
                  className="ss-input ss-num"
                  type="number"
                  min={1}
                  max={600}
                  step={1}
                  value={rclone.request_timeout_sec}
                  onChange={(e) => patchRclone({ request_timeout_sec: Number(e.target.value) })}
                />
              </Field>
              <Field label="最大重试次数（max_retries）" hint="网络抖动或 5xx 时的自动重试次数">
                <input
                  className="ss-input ss-num"
                  type="number"
                  min={0}
                  max={10}
                  step={1}
                  value={rclone.max_retries}
                  onChange={(e) => patchRclone({ max_retries: Number(e.target.value) })}
                />
              </Field>
            </div>
          </>
        ) : provider === 'openlist' ? (
          <>
            <SettingRow
              title="启用 OpenList 直连"
              description="关闭后不初始化 OpenList / AList 客户端，已保存凭据与根路径映射保留"
              control={
                <Switch
                  checked={openlist.enabled}
                  onChange={(v) => patchOpenList({ enabled: v })}
                  label="启用 OpenList 直连"
                />
              }
            />
            {renderAccessAuthFields(openlist, patchOpenList, 'openlist')}
            <SettingRow
              title="刷新目录缓存（refresh_cache）"
              description="/api/fs/list 请求携带 refresh=true，读取网盘最新目录"
              control={
                <Switch
                  checked={openlist.cache_flag}
                  onChange={(v) => patchOpenList({ cache_flag: v })}
                  label="刷新目录缓存"
                />
              }
            />
            {renderAccessNumbers(openlist, patchOpenList, 'openlist')}
          </>
        ) : (
          <>
            <SettingRow
              title="启用 CloudDrive2 直连"
              description="关闭后不初始化 CloudDrive2 客户端，已保存凭据与根路径映射保留"
              control={
                <Switch
                  checked={clouddrive2.enabled}
                  onChange={(v) => patchCloudDrive2({ enabled: v })}
                  label="启用 CloudDrive2 直连"
                />
              }
            />
            {renderAccessAuthFields(clouddrive2, patchCloudDrive2, 'clouddrive2')}
            <SettingRow
              title="强制刷新（force_refresh）"
              description="GetSubFiles 请求携带 forceRefresh=true，跳过 CloudDrive2 目录缓存"
              control={
                <Switch
                  checked={clouddrive2.cache_flag}
                  onChange={(v) => patchCloudDrive2({ cache_flag: v })}
                  label="强制刷新"
                />
              }
            />
            {renderAccessNumbers(clouddrive2, patchCloudDrive2, 'clouddrive2')}
          </>
        )}
      </section>

      {provider === 'rclone' ? (
        <section className="ss-surface">
          <SectionHead
            title="根路径映射"
            description="按 local_path 最长前缀匹配到 rclone remote:path"
            actions={
              <button type="button" className="ss-btn ss-btn--outline ss-btn--sm" onClick={addRcloneMapping}>
                <Plus size={13} />
                新增映射
              </button>
            }
          />
          {rclone.root_mappings.length === 0 ? (
            <div className="ss-empty-inline">
              <p className="ss-hint">
                尚未配置 rclone 根路径映射。添加本地路径前缀与 remote 的对应关系后，任务可按虚拟路径匹配。
              </p>
              <button type="button" className="ss-btn ss-btn--outline ss-btn--sm" onClick={addRcloneMapping}>
                <Plus size={13} />
                添加第一条映射
              </button>
            </div>
          ) : (
            <div className="ss-mapping-list">
              {rclone.root_mappings.map((row, idx) => {
                const test = rowTests[`rclone:${row._key}`]
                const isIncomplete = !row.local_path.trim() || !row.remote_name.trim()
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
                          {row.local_path.trim() || '未填本地路径'} → {row.remote_name.trim() || '未填 remote'}:
                          {row.remote_path || '/'}
                        </span>
                      </span>
                    </summary>
                    <div className="ss-disclosure-body">
                      <div className="ss-grid-2">
                        <Field label="映射名称（name）">
                          <input
                            className="ss-input"
                            value={row.name}
                            onChange={(e) => updateRcloneMapping(row._key, { name: e.target.value })}
                            placeholder="如：共享盘影视"
                          />
                        </Field>
                        <Field label="本地路径前缀（local_path）" hint="绝对路径，任务 src 将按此前缀匹配">
                          <input
                            className="ss-input ss-mono"
                            value={row.local_path}
                            onChange={(e) => updateRcloneMapping(row._key, { local_path: e.target.value })}
                            placeholder="/strm/rclone/media"
                          />
                        </Field>
                        <Field label="远程名（remote_name）" hint="rclone remote 名称，不含尾部冒号">
                          <input
                            className="ss-input ss-mono"
                            value={row.remote_name}
                            onChange={(e) => updateRcloneMapping(row._key, { remote_name: e.target.value })}
                            placeholder="gd"
                          />
                          {remotes.length > 0 ? (
                            <select
                              className="ss-select"
                              value=""
                              onChange={(e) => {
                                if (!e.target.value) return
                                updateRcloneMapping(row._key, { remote_name: e.target.value })
                              }}
                              aria-label="从已发现的 remote 选择"
                            >
                              <option value="">从已发现的 remote 选择…</option>
                              {remotes.map((name) => (
                                <option key={name} value={name}>
                                  {name}
                                </option>
                              ))}
                            </select>
                          ) : null}
                        </Field>
                        <Field label="远程子路径（remote_path）" hint="remote 内子路径，留空或 / 表示根目录">
                          <input
                            className="ss-input ss-mono"
                            value={row.remote_path}
                            onChange={(e) => updateRcloneMapping(row._key, { remote_path: e.target.value })}
                            placeholder="/Media"
                          />
                        </Field>
                      </div>
                      <div className="ss-mapping-foot">
                        <button
                          type="button"
                          className="ss-btn ss-btn--outline ss-btn--sm"
                          onClick={() => void handleRcloneMappingTest(row)}
                          disabled={test?.loading}
                        >
                          {test?.loading ? <Loader2 size={13} className="ss-spin" /> : <Server size={13} />}
                          测试路径
                        </button>
                        <button
                          type="button"
                          className="ss-btn ss-btn--ghost ss-btn--sm ss-btn--danger-text"
                          onClick={() => removeRcloneMapping(row._key)}
                        >
                          <Trash2 size={13} />
                          删除映射
                        </button>
                        <InlineResult state={test} />
                      </div>
                    </div>
                  </details>
                )
              })}
            </div>
          )}
        </section>
      ) : provider === 'openlist' ? (
        renderAccessMappings('openlist', openlist, setOpenList)
      ) : (
        renderAccessMappings('clouddrive2', clouddrive2, setCloudDrive2)
      )}

      <div className="ss-stack ss-stack--sm">
        <InlineResult state={activeTest} />
        <div className="ss-actions">
          <button
            type="button"
            className="ss-btn ss-btn--primary"
            onClick={() => void handleSave(provider)}
            disabled={saving}
          >
            {saving ? <Loader2 size={14} className="ss-spin" /> : <Save size={14} />}
            保存配置
          </button>
          <button
            type="button"
            className="ss-btn ss-btn--secondary"
            onClick={() => void handleTestConnection(provider)}
            disabled={activeTest?.loading}
          >
            {activeTest?.loading ? <Loader2 size={14} className="ss-spin" /> : <Server size={14} />}
            测试连接
          </button>
          <span className="ss-hint">测试连接使用已保存配置，修改后请先保存</span>
        </div>
      </div>
    </div>
  )
}
