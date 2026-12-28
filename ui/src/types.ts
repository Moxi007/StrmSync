export type ThemeMode = 'dark' | 'light'

export interface PathMapping {
  from: string
  to: string
}

export interface GCConfig {
  delete_invalid_strm: boolean
  delete_invalid_metadata: boolean
  clean_empty_dirs: boolean
  miss_threshold: number
  max_delete_ratio: number
}

export interface TaskConfig {
  id: string
  name: string
  enabled: boolean
  source_type: 'local' | 'gdrive' | string
  src: string
  dst: string
  mode: 'local' | 'url' | string
  url_prefix?: string
  path_mappings?: PathMapping[]
  extensions: string[]
  exclude_keywords?: string[]
  min_file_size?: string
  follow_symlinks: boolean
  schedule?: string
  gdrive_scan_mode?: 'auto' | 'incremental' | 'full' | string
  overwrite_existing: boolean
  sync_metadata: boolean
  metadata_extensions?: string[]
  metadata_mode?: 'copy' | 'symlink' | string
  metadata_overwrite: boolean
  metadata_blacklist?: string[]
  gc: GCConfig
}

export interface EventSyncConfig {
  on_transfer_complete: boolean
  on_media_scraped: boolean
  on_file_deleted: boolean
}

export interface MediaRefreshConfig {
  enabled: boolean
  server?: string
  debounce_sec: number
  path_mappings?: PathMapping[]
}

export interface NotifyConfig {
  mode: 'off' | 'error_only' | 'all' | string
}

export interface GDriveRootMapping {
  id: string
  name: string
  local_path: string
  drive_name: string
  folder_path: string
}

export interface GDriveConfig {
  enabled: boolean
  auth_type?: 'oauth' | 'service_account' | string
  client_id?: string
  has_client_secret?: boolean
  /** 仅写入入参；GET /config 永远不返回明文 */
  client_secret?: string
  has_service_account?: boolean
  service_account_email?: string
  redirect_url?: string
  proxy_url?: string
  parallel_workers: number
  request_timeout_sec: number
  max_retries: number
  root_mappings: GDriveRootMapping[]
}

export interface Config {
  enabled: boolean
  workers: number
  rate_limit: number
  event_sync: EventSyncConfig
  media_refresh: MediaRefreshConfig
  notify: NotifyConfig
  gdrive: GDriveConfig
  tasks: TaskConfig[]
}

export interface ProgressSnapshot {
  task_id: string
  task_name: string
  running: boolean
  trigger: string
  scan_mode: string
  dry_run: boolean
  started_at: number
  scanned: number
  processed: number
  skipped: number
  metadata_synced: number
  errors: number
  current_file?: string
}

export interface GDriveState {
  task_id: string
  drive_id: string
  folder_id: string
  change_token: string
  last_full_scan: number
  last_incr_scan: number
}

export interface ScanHistory {
  id: number
  task_id: string
  task_name: string
  trigger_type: string
  scan_mode: string
  dry_run: boolean
  status: string
  started_at: number
  finished_at: number
  duration_ms: number
  processed: number
  skipped: number
  metadata_synced: number
  gc_deleted: number
  gc_dirs_deleted: number
  errors: number
  summary?: string
}

export interface StoreStats {
  total_files: number
  db_bytes: number
  task_counts?: Record<string, number> | null
}

export interface NativeConflict {
  task_id: string
  task_name: string
  task_dst: string
  native_dir_name: string
  native_strm_path: string
  native_storage: string
}

export interface TaskView extends TaskConfig {
  indexed_count: number
  active?: ProgressSnapshot
  last_run?: ScanHistory
  gdrive_state?: GDriveState
}

export interface GDriveAuthStatus {
  authorized?: boolean
  enabled?: boolean
  auth_type?: 'oauth' | 'service_account' | string
  expires_at?: number | string
  token_expiry?: number | string
  expiry?: number | string
  expired?: boolean
  email?: string
  account?: string
  message?: string
  [key: string]: unknown
}

export interface Overview {
  enabled: boolean
  stats?: StoreStats | null
  tasks: TaskView[]
  active_count: number
  gdrive?: GDriveAuthStatus | null
  conflicts?: NativeConflict[] | null
  host_dir_count?: number
  event_sync?: EventSyncConfig
  media_refresh?: MediaRefreshConfig
}

export interface HistoryResponse {
  items: ScanHistory[]
  total: number
  page: number
  page_size: number
}

export interface DirectoryMapping {
  name: string
  storage?: string
  library_storage?: string
  download_path?: string
  library_path?: string
  strm_path?: string
  media_type?: string
  media_category?: string
  [key: string]: unknown
}

export interface PathCheckResult {
  ok: boolean
  exists?: boolean
  entry_count?: number
  message?: string
}

export interface DriveInfo {
  id?: string
  name?: string
  drive_id?: string
  drive_name?: string
  [key: string]: unknown
}

export interface ResolveResult {
  drive_id?: string
  folder_id?: string
  drive_name?: string
  folder_path?: string
  relative_path?: string
  [key: string]: unknown
}
