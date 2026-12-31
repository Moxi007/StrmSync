package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	SourceTypeLocal       = "local"
	SourceTypeGDrive      = "gdrive"
	SourceTypeRclone      = "rclone"
	SourceTypeOpenList    = "openlist"
	SourceTypeCloudDrive2 = "clouddrive2"

	ModeLocal = "local"
	ModeURL   = "url"

	MetadataModeCopy    = "copy"
	MetadataModeSymlink = "symlink"

	GDriveScanModeAuto        = "auto"
	GDriveScanModeIncremental = "incremental"
	GDriveScanModeFull        = "full"

	GDriveAuthTypeOAuth          = "oauth"
	GDriveAuthTypeServiceAccount = "service_account"

	DirectAuthTypeToken    = "token"
	DirectAuthTypePassword = "password"

	NotifyModeOff       = "off"
	NotifyModeErrorOnly = "error_only"
	NotifyModeAll       = "all"

	DefaultWorkers          = 8
	MaxWorkers              = 32
	DefaultGDriveWorkers    = 8
	MaxGDriveWorkers        = 32
	DefaultGDriveTimeoutSec = 30
	DefaultGDriveMaxRetries = 3
	DefaultDirectWorkers    = 8
	MaxDirectWorkers        = 32
	DefaultRcloneTimeoutSec = 60
	DefaultDirectTimeoutSec = 30
	MaxDirectTimeoutSec     = 600
	DefaultDirectMaxRetries = 3
	MaxDirectMaxRetries     = 10
	DefaultRefreshDebounce  = 5
	DefaultGCMissThreshold  = 3
	DefaultGCMaxDeleteRatio = 0.10
)

var DefaultVideoExtensions = []string{
	".mp4", ".mkv", ".avi", ".ts", ".m2ts", ".iso",
	".mov", ".wmv", ".flv", ".rmvb", ".webm", ".m4v", ".mpg", ".mpeg",
}

var DefaultMetadataExtensions = []string{
	".nfo", ".jpg", ".jpeg", ".png", ".webp",
}

var DefaultSubtitleExtensions = []string{
	".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup",
}

var DefaultCompanionExtensions = []string{
	".nfo", ".jpg", ".jpeg", ".png", ".webp",
	".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup",
}

// Config 是 StrmSync 插件的完整持久化配置（存储在宿主 PluginConfig:StrmSync）。
// 敏感凭据（GDrive client_secret / OAuth token / 直连源密码与令牌）严禁落入宿主配置表，统一存于 MP_PLUGIN_DATA_DIR/secrets/（0600）。
type Config struct {
	Enabled      bool               `json:"enabled"`
	Workers      int                `json:"workers"`
	RateLimit    int                `json:"rate_limit"`
	EventSync    EventSyncConfig    `json:"event_sync"`
	MediaRefresh MediaRefreshConfig `json:"media_refresh"`
	Notify       NotifyConfig       `json:"notify"`
	GDrive       GDriveConfig       `json:"gdrive"`
	Rclone       RcloneConfig       `json:"rclone"`
	OpenList     OpenListConfig     `json:"openlist"`
	CloudDrive2  CloudDrive2Config  `json:"clouddrive2"`
	Tasks        []TaskConfig       `json:"tasks"`
}

// EventSyncConfig 控制与 MoviePilot 宿主事件的联动行为。
type EventSyncConfig struct {
	OnTransferComplete bool `json:"on_transfer_complete"`
	OnMediaScraped     bool `json:"on_media_scraped"`
	OnFileDeleted      bool `json:"on_file_deleted"`
}

// MediaRefreshConfig 控制经宿主 /host/v1/mediaserver/refresh 触发局部刷新的策略。
type MediaRefreshConfig struct {
	Enabled      bool          `json:"enabled"`
	Server       string        `json:"server,omitempty"`
	DebounceSec  int           `json:"debounce_sec"`
	Concurrency  int           `json:"concurrency,omitempty"` // 有界刷新并发数（默认 2，上限 4）
	PathMappings []PathMapping `json:"path_mappings,omitempty"`
}

// NotifyConfig 控制经宿主 /host/v1/notify/send 发送通知的策略。
type NotifyConfig struct {
	Mode string `json:"mode"` // off | error_only | all
}

// PathMapping 定义路径前缀替换规则。
type PathMapping struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// GDriveConfig 保存 Google Drive 全局配置（不含明文 client_secret 或服务账号私钥）。
type GDriveConfig struct {
	Enabled             bool                `json:"enabled"`
	AuthType            string              `json:"auth_type,omitempty"` // oauth | service_account
	ClientID            string              `json:"client_id,omitempty"`
	HasClientSecret     bool                `json:"has_client_secret,omitempty"`
	ClientSecretInput   string              `json:"client_secret,omitempty"` // 仅写入入参，保存前剥离落盘至 0600 凭据文件
	HasServiceAccount   bool                `json:"has_service_account,omitempty"`
	ServiceAccountEmail string              `json:"service_account_email,omitempty"`
	RedirectURL         string              `json:"redirect_url,omitempty"` // 可选：默认 http://localhost（桌面应用免填）；Web 客户端可填登记回调 URI
	ProxyURL            string              `json:"proxy_url,omitempty"`
	ParallelWorkers     int                 `json:"parallel_workers"`
	RequestTimeoutSec   int                 `json:"request_timeout_sec"`
	MaxRetries          int                 `json:"max_retries"`
	RootMappings        []GDriveRootMapping `json:"root_mappings"`
}

// GDriveRootMapping 定义虚拟本地路径前缀与 Google Drive 共享硬盘/个人盘文件夹的对应关系。
type GDriveRootMapping struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	LocalPath  string `json:"local_path"`
	DriveName  string `json:"drive_name"` // 留空或 "My Drive" 表示个人云盘，其余按共享硬盘名称解析
	FolderPath string `json:"folder_path"`
}

// RcloneRootMapping 定义虚拟本地路径前缀与 rclone remote 的对应关系。
type RcloneRootMapping struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	LocalPath  string `json:"local_path"`
	RemoteName string `json:"remote_name"` // rclone 远程名（可带或不带尾部冒号，规范化后统一不含冒号）
	RemotePath string `json:"remote_path"` // 远程子路径（如 "/" 或 "/Media"）
}

// RcloneConfig 保存 rclone RC（rclone rcd）直连配置（明文密码剥离落盘至 0600 密钥文件）。
type RcloneConfig struct {
	Enabled           bool                `json:"enabled"`
	Endpoint          string              `json:"endpoint,omitempty"`
	Username          string              `json:"username,omitempty"`
	HasPassword       bool                `json:"has_password,omitempty"`
	PasswordInput     string              `json:"password,omitempty"` // 仅写入入参，保存前剥离
	ServeEnabled      bool                `json:"serve_enabled"`      // rclone rcd 是否开启 --rc-serve（供伴生元数据流式下载）
	FastList          bool                `json:"fast_list"`          // 优先单次递归 operations/list（自动触发后端 ListR）
	ParallelWorkers   int                 `json:"parallel_workers"`
	RequestTimeoutSec int                 `json:"request_timeout_sec"`
	MaxRetries        int                 `json:"max_retries"`
	RootMappings      []RcloneRootMapping `json:"root_mappings"`
}

// OpenListRootMapping 定义虚拟本地路径前缀与 OpenList / AList 挂载路径的对应关系。
type OpenListRootMapping struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	LocalPath  string `json:"local_path"`
	RemotePath string `json:"remote_path"` // OpenList 根路径，如 "/115/Media"
}

// OpenListConfig 保存 OpenList / AList v3 HTTP API 直连配置（明文令牌与密码剥离落盘至 0600 密钥文件）。
type OpenListConfig struct {
	Enabled           bool                  `json:"enabled"`
	Endpoint          string                `json:"endpoint,omitempty"`
	AuthType          string                `json:"auth_type,omitempty"` // token | password
	Username          string                `json:"username,omitempty"`
	HasPassword       bool                  `json:"has_password,omitempty"`
	PasswordInput     string                `json:"password,omitempty"` // 仅写入入参，保存前剥离
	HasToken          bool                  `json:"has_token,omitempty"`
	TokenInput        string                `json:"token,omitempty"` // 仅写入入参，保存前剥离
	RefreshCache      bool                  `json:"refresh_cache"`   // /api/fs/list 是否传 refresh=true
	PerPage           int                   `json:"per_page"`        // 0 表示单次拉取目录全部项
	ParallelWorkers   int                   `json:"parallel_workers"`
	RequestTimeoutSec int                   `json:"request_timeout_sec"`
	MaxRetries        int                   `json:"max_retries"`
	RootMappings      []OpenListRootMapping `json:"root_mappings"`
}

// CloudDrive2RootMapping 定义虚拟本地路径前缀与 CloudDrive2 远端目录的对应关系。
type CloudDrive2RootMapping struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	LocalPath  string `json:"local_path"`
	RemotePath string `json:"remote_path"` // CD2 绝对路径，如 "/115open/Media"
}

// CloudDrive2Config 保存 CloudDrive2 原生 gRPC 直连配置（明文令牌与密码剥离落盘至 0600 密钥文件）。
type CloudDrive2Config struct {
	Enabled           bool                     `json:"enabled"`
	Endpoint          string                   `json:"endpoint,omitempty"`
	AuthType          string                   `json:"auth_type,omitempty"` // token | password
	Username          string                   `json:"username,omitempty"`
	HasPassword       bool                     `json:"has_password,omitempty"`
	PasswordInput     string                   `json:"password,omitempty"` // 仅写入入参，保存前剥离
	HasToken          bool                     `json:"has_token,omitempty"`
	TokenInput        string                   `json:"token,omitempty"` // 仅写入入参，保存前剥离
	ForceRefresh      bool                     `json:"force_refresh"`   // GetSubFiles 是否传 forceRefresh=true
	ParallelWorkers   int                      `json:"parallel_workers"`
	RequestTimeoutSec int                      `json:"request_timeout_sec"`
	MaxRetries        int                      `json:"max_retries"`
	RootMappings      []CloudDrive2RootMapping `json:"root_mappings"`
}

// GCConfig 控制单任务的安全垃圾回收护栏。
type GCConfig struct {
	DeleteInvalidStrm     bool    `json:"delete_invalid_strm"`
	DeleteInvalidMetadata bool    `json:"delete_invalid_metadata"`
	CleanEmptyDirs        bool    `json:"clean_empty_dirs"`
	MissThreshold         int     `json:"miss_threshold"`
	MaxDeleteRatio        float64 `json:"max_delete_ratio"`
}

// TaskConfig 描述一条多源 STRM 同步任务。
type TaskConfig struct {
	ID                 string        `json:"id"`
	Name               string        `json:"name"`
	Enabled            bool          `json:"enabled"`
	SourceType         string        `json:"source_type"` // local | gdrive | rclone | openlist | clouddrive2
	Src                string        `json:"src"`
	Dst                string        `json:"dst"`
	Mode               string        `json:"mode"` // local | url
	URLPrefix          string        `json:"url_prefix,omitempty"`
	PathMappings       []PathMapping `json:"path_mappings,omitempty"`
	Extensions         []string      `json:"extensions"`
	ExcludeKeywords    []string      `json:"exclude_keywords,omitempty"`
	MinFileSize        string        `json:"min_file_size,omitempty"`
	FollowSymlinks     bool          `json:"follow_symlinks"`
	Schedule           string        `json:"schedule,omitempty"`         // 标准 5 段 Cron
	GDriveScanMode     string        `json:"gdrive_scan_mode,omitempty"` // auto | incremental | full
	OverwriteExisting       bool          `json:"overwrite_existing"`
	StrictVerify            bool          `json:"strict_verify,omitempty"`             // 为 true 时跳过三元免读快路径，始终逐字节读取比对目标 .strm
	UnsafeTombstoneTTLHours int           `json:"unsafe_tombstone_ttl_hours,omitempty"` // 非安全可选：远程挂载盘 tombstone 最长保留小时数（默认 0 禁用自动过期）
	SyncMetadata            bool          `json:"sync_metadata"`
	MetadataExtensions      []string      `json:"metadata_extensions,omitempty"`
	MetadataMode            string        `json:"metadata_mode,omitempty"` // copy | symlink
	SyncSubtitles           bool          `json:"sync_subtitles"`
	SubtitleExtensions      []string      `json:"subtitle_extensions,omitempty"`
	SubtitleMode            string        `json:"subtitle_mode,omitempty"` // copy | symlink
	MetadataOverwrite       bool          `json:"metadata_overwrite"`
	MetadataBlacklist       []string      `json:"metadata_blacklist,omitempty"`
	GC                      GCConfig      `json:"gc"`
}

// UnmarshalJSON 反序列化 TaskConfig，并对未拆分字幕的旧版任务配置执行向后兼容迁移：
// 当原始 JSON 不含 sync_subtitles / subtitle_extensions / subtitle_mode 时，
// 若旧 metadata_extensions 为空或包含默认字幕扩展名，则自动拆出字幕配置并继承原同步开关与方式。
func (t *TaskConfig) UnmarshalJSON(data []byte) error {
	type rawTaskConfig TaskConfig
	var raw rawTaskConfig
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*t = TaskConfig(raw)

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return nil
	}
	_, hasSyncSub := fields["sync_subtitles"]
	_, hasSubExts := fields["subtitle_extensions"]
	_, hasSubMode := fields["subtitle_mode"]
	if hasSyncSub || hasSubExts || hasSubMode {
		return nil
	}

	subDefaults := make(map[string]bool, len(DefaultSubtitleExtensions))
	for _, e := range DefaultSubtitleExtensions {
		subDefaults[strings.ToLower(e)] = true
	}

	legacyMode := strings.ToLower(strings.TrimSpace(t.MetadataMode))
	if legacyMode != MetadataModeSymlink {
		legacyMode = MetadataModeCopy
	}

	if len(t.MetadataExtensions) == 0 {
		t.MetadataExtensions = append([]string(nil), DefaultMetadataExtensions...)
		t.SubtitleExtensions = append([]string(nil), DefaultSubtitleExtensions...)
		if t.SyncMetadata {
			t.SyncSubtitles = true
			t.SubtitleMode = legacyMode
		}
		return nil
	}

	var metaPart, subPart []string
	seenMeta := make(map[string]bool)
	seenSub := make(map[string]bool)
	for _, item := range t.MetadataExtensions {
		for _, part := range strings.Split(item, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			if subDefaults[ext] {
				if !seenSub[ext] {
					seenSub[ext] = true
					subPart = append(subPart, ext)
				}
			} else {
				if !seenMeta[ext] {
					seenMeta[ext] = true
					metaPart = append(metaPart, ext)
				}
			}
		}
	}

	if len(subPart) > 0 {
		t.SubtitleExtensions = subPart
		t.SubtitleMode = legacyMode
		if t.SyncMetadata {
			t.SyncSubtitles = true
		}
		if len(metaPart) > 0 {
			t.MetadataExtensions = metaPart
		} else {
			// 旧任务仅在 metadata_extensions 中配置了字幕扩展名：迁入字幕分组，避免意外同步默认元数据
			t.SyncMetadata = false
			t.MetadataExtensions = append([]string(nil), DefaultMetadataExtensions...)
		}
	} else {
		t.SyncSubtitles = false
		t.SubtitleExtensions = append([]string(nil), DefaultSubtitleExtensions...)
	}
	return nil
}

// HasCompanionSync 返回任务是否启用了元数据或字幕任一伴生同步。
func (t *TaskConfig) HasCompanionSync() bool {
	return t != nil && (t.SyncMetadata || t.SyncSubtitles)
}

// EffectiveMetadataExtensions 返回生效的元数据扩展名列表（为空时回退默认元数据扩展名）。
func (t *TaskConfig) EffectiveMetadataExtensions() []string {
	if t == nil || len(t.MetadataExtensions) == 0 {
		return DefaultMetadataExtensions
	}
	return t.MetadataExtensions
}

// EffectiveSubtitleExtensions 返回生效的字幕扩展名列表（为空时回退默认字幕扩展名）。
func (t *TaskConfig) EffectiveSubtitleExtensions() []string {
	if t == nil || len(t.SubtitleExtensions) == 0 {
		return DefaultSubtitleExtensions
	}
	return t.SubtitleExtensions
}

// ActiveCompanionExtensions 返回当前已启用伴生分组（元数据/字幕）的合并去重扩展名列表。
func (t *TaskConfig) ActiveCompanionExtensions() []string {
	if t == nil || (!t.SyncMetadata && !t.SyncSubtitles) {
		return nil
	}
	var raw []string
	if t.SyncMetadata {
		raw = append(raw, t.EffectiveMetadataExtensions()...)
	}
	if t.SyncSubtitles {
		raw = append(raw, t.EffectiveSubtitleExtensions()...)
	}
	return normalizeExts(raw, nil)
}

// AllCompanionExtensions 返回元数据与字幕扩展名的完整并集（用于 GC 清理历史伴生文件）。
func (t *TaskConfig) AllCompanionExtensions() []string {
	if t == nil {
		return DefaultCompanionExtensions
	}
	var raw []string
	raw = append(raw, t.EffectiveMetadataExtensions()...)
	raw = append(raw, t.EffectiveSubtitleExtensions()...)
	return normalizeExts(raw, DefaultCompanionExtensions)
}

// EffectiveMetadataMode 返回规范化后的元数据同步方式（copy 或 symlink）。
func (t *TaskConfig) EffectiveMetadataMode() string {
	if t != nil && strings.EqualFold(strings.TrimSpace(t.MetadataMode), MetadataModeSymlink) {
		return MetadataModeSymlink
	}
	return MetadataModeCopy
}

// EffectiveSubtitleMode 返回规范化后的字幕同步方式（copy 或 symlink）。
func (t *TaskConfig) EffectiveSubtitleMode() string {
	if t != nil && strings.EqualFold(strings.TrimSpace(t.SubtitleMode), MetadataModeSymlink) {
		return MetadataModeSymlink
	}
	return MetadataModeCopy
}

// Default 返回安全默认值配置。
func Default() Config {
	return Config{
		Enabled:   true,
		Workers:   DefaultWorkers,
		RateLimit: 0,
		EventSync: EventSyncConfig{
			OnTransferComplete: true,
			OnMediaScraped:     true,
			OnFileDeleted:      true,
		},
		MediaRefresh: MediaRefreshConfig{
			Enabled:     true,
			DebounceSec: DefaultRefreshDebounce,
			Concurrency: 2,
		},
		Notify: NotifyConfig{
			Mode: NotifyModeErrorOnly,
		},
		GDrive: GDriveConfig{
			Enabled:           false,
			ParallelWorkers:   DefaultGDriveWorkers,
			RequestTimeoutSec: DefaultGDriveTimeoutSec,
			MaxRetries:        DefaultGDriveMaxRetries,
			RootMappings:      []GDriveRootMapping{},
		},
		Rclone: RcloneConfig{
			Enabled:           false,
			FastList:          true,
			ParallelWorkers:   DefaultDirectWorkers,
			RequestTimeoutSec: DefaultRcloneTimeoutSec,
			MaxRetries:        DefaultDirectMaxRetries,
			RootMappings:      []RcloneRootMapping{},
		},
		OpenList: OpenListConfig{
			Enabled:           false,
			AuthType:          DirectAuthTypeToken,
			PerPage:           0,
			ParallelWorkers:   DefaultDirectWorkers,
			RequestTimeoutSec: DefaultDirectTimeoutSec,
			MaxRetries:        DefaultDirectMaxRetries,
			RootMappings:      []OpenListRootMapping{},
		},
		CloudDrive2: CloudDrive2Config{
			Enabled:           false,
			AuthType:          DirectAuthTypeToken,
			ParallelWorkers:   DefaultDirectWorkers,
			RequestTimeoutSec: DefaultDirectTimeoutSec,
			MaxRetries:        DefaultDirectMaxRetries,
			RootMappings:      []CloudDrive2RootMapping{},
		},
		Tasks: []TaskConfig{},
	}
}

// Clone 返回深拷贝，避免并发读写共享底层切片（直接内存拷贝，零 JSON 序列化开销）。
func (c Config) Clone() Config {
	out := c
	if c.MediaRefresh.PathMappings != nil {
		out.MediaRefresh.PathMappings = append([]PathMapping(nil), c.MediaRefresh.PathMappings...)
	}
	if c.GDrive.RootMappings != nil {
		out.GDrive.RootMappings = append([]GDriveRootMapping(nil), c.GDrive.RootMappings...)
	}
	if c.Rclone.RootMappings != nil {
		out.Rclone.RootMappings = append([]RcloneRootMapping(nil), c.Rclone.RootMappings...)
	}
	if c.OpenList.RootMappings != nil {
		out.OpenList.RootMappings = append([]OpenListRootMapping(nil), c.OpenList.RootMappings...)
	}
	if c.CloudDrive2.RootMappings != nil {
		out.CloudDrive2.RootMappings = append([]CloudDrive2RootMapping(nil), c.CloudDrive2.RootMappings...)
	}
	if c.Tasks != nil {
		out.Tasks = make([]TaskConfig, len(c.Tasks))
		for i, t := range c.Tasks {
			cp := t
			if t.PathMappings != nil {
				cp.PathMappings = append([]PathMapping(nil), t.PathMappings...)
			}
			if t.Extensions != nil {
				cp.Extensions = append([]string(nil), t.Extensions...)
			}
			if t.ExcludeKeywords != nil {
				cp.ExcludeKeywords = append([]string(nil), t.ExcludeKeywords...)
			}
			if t.MetadataExtensions != nil {
				cp.MetadataExtensions = append([]string(nil), t.MetadataExtensions...)
			}
			if t.SubtitleExtensions != nil {
				cp.SubtitleExtensions = append([]string(nil), t.SubtitleExtensions...)
			}
			if t.MetadataBlacklist != nil {
				cp.MetadataBlacklist = append([]string(nil), t.MetadataBlacklist...)
			}
			out.Tasks[i] = cp
		}
	}
	out.Normalize()
	return out
}

// FromMap 从宿主 InitRequest.Config 或 ConfigGet() 反序列化并规范化配置。
func FromMap(raw map[string]any) Config {
	cfg := Default()
	if len(raw) == 0 {
		return cfg
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return cfg
	}
	_ = json.Unmarshal(b, &cfg)
	// 若宿主首次为空对象（没有 enabled 键），默认保持启用
	if _, hasEnabled := raw["enabled"]; !hasEnabled {
		cfg.Enabled = true
	}
	cfg.Normalize()
	return cfg
}

// FromMapStrict 反序列化宿主配置并在 Normalize 折叠路径前严格执行 Validate 安全校验（供插件 Init 使用，拦截 '..' 与危险路径）。
func FromMapStrict(raw map[string]any) (Config, error) {
	cfg := Default()
	if len(raw) == 0 {
		cfg.Normalize()
		return cfg, nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return Config{}, fmt.Errorf("序列化宿主配置失败: %w", err)
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return Config{}, fmt.Errorf("解析宿主配置失败: %w", err)
	}
	if _, hasEnabled := raw["enabled"]; !hasEnabled {
		cfg.Enabled = true
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ToMap 转为可持久化到宿主 PluginConfig 的脱敏字典（永远剥离所有密码、令牌与密钥明文）。
func (c Config) ToMap() map[string]any {
	sanitized := c.Clone()
	sanitized.GDrive.ClientSecretInput = ""
	sanitized.Rclone.PasswordInput = ""
	sanitized.OpenList.PasswordInput = ""
	sanitized.OpenList.TokenInput = ""
	sanitized.CloudDrive2.PasswordInput = ""
	sanitized.CloudDrive2.TokenInput = ""
	raw, _ := json.Marshal(sanitized)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}

// Normalize 规范化所有默认值、路径、扩展名与边界范围。
func (c *Config) Normalize() {
	if c.Workers <= 0 {
		c.Workers = DefaultWorkers
	}
	if c.Workers > MaxWorkers {
		c.Workers = MaxWorkers
	}
	if c.RateLimit < 0 {
		c.RateLimit = 0
	}
	if c.MediaRefresh.DebounceSec <= 0 {
		c.MediaRefresh.DebounceSec = DefaultRefreshDebounce
	}
	if c.MediaRefresh.DebounceSec > 120 {
		c.MediaRefresh.DebounceSec = 120
	}
	if c.MediaRefresh.Concurrency <= 0 {
		c.MediaRefresh.Concurrency = 2
	}
	if c.MediaRefresh.Concurrency > 4 {
		c.MediaRefresh.Concurrency = 4
	}
	switch strings.ToLower(strings.TrimSpace(c.Notify.Mode)) {
	case NotifyModeOff, NotifyModeErrorOnly, NotifyModeAll:
		c.Notify.Mode = strings.ToLower(strings.TrimSpace(c.Notify.Mode))
	default:
		c.Notify.Mode = NotifyModeErrorOnly
	}

	switch strings.ToLower(strings.TrimSpace(c.GDrive.AuthType)) {
	case GDriveAuthTypeServiceAccount:
		c.GDrive.AuthType = GDriveAuthTypeServiceAccount
	default:
		c.GDrive.AuthType = GDriveAuthTypeOAuth
	}
	c.GDrive.ClientID = strings.TrimSpace(c.GDrive.ClientID)
	c.GDrive.ServiceAccountEmail = strings.TrimSpace(c.GDrive.ServiceAccountEmail)
	c.GDrive.RedirectURL = strings.TrimSpace(c.GDrive.RedirectURL)
	c.GDrive.ProxyURL = strings.TrimSpace(c.GDrive.ProxyURL)
	if c.GDrive.ParallelWorkers <= 0 {
		c.GDrive.ParallelWorkers = DefaultGDriveWorkers
	}
	if c.GDrive.ParallelWorkers > MaxGDriveWorkers {
		c.GDrive.ParallelWorkers = MaxGDriveWorkers
	}
	if c.GDrive.RequestTimeoutSec <= 0 {
		c.GDrive.RequestTimeoutSec = DefaultGDriveTimeoutSec
	}
	if c.GDrive.MaxRetries < 0 {
		c.GDrive.MaxRetries = DefaultGDriveMaxRetries
	}
	if c.GDrive.RootMappings == nil {
		c.GDrive.RootMappings = []GDriveRootMapping{}
	}
	for i := range c.GDrive.RootMappings {
		rm := &c.GDrive.RootMappings[i]
		rm.ID = strings.TrimSpace(rm.ID)
		if rm.ID == "" {
			rm.ID = newShortID("gd")
		}
		rm.Name = strings.TrimSpace(rm.Name)
		rm.LocalPath = CleanPosixPath(rm.LocalPath)
		rm.DriveName = strings.TrimSpace(rm.DriveName)
		rm.FolderPath = CleanPosixPath(rm.FolderPath)
	}

	c.Rclone.Endpoint = strings.TrimRight(strings.TrimSpace(c.Rclone.Endpoint), "/")
	c.Rclone.Username = strings.TrimSpace(c.Rclone.Username)
	if c.Rclone.ParallelWorkers <= 0 {
		c.Rclone.ParallelWorkers = DefaultDirectWorkers
	}
	if c.Rclone.ParallelWorkers > MaxDirectWorkers {
		c.Rclone.ParallelWorkers = MaxDirectWorkers
	}
	if c.Rclone.RequestTimeoutSec <= 0 {
		c.Rclone.RequestTimeoutSec = DefaultRcloneTimeoutSec
	}
	if c.Rclone.RequestTimeoutSec > MaxDirectTimeoutSec {
		c.Rclone.RequestTimeoutSec = MaxDirectTimeoutSec
	}
	if c.Rclone.MaxRetries < 0 {
		c.Rclone.MaxRetries = DefaultDirectMaxRetries
	}
	if c.Rclone.MaxRetries > MaxDirectMaxRetries {
		c.Rclone.MaxRetries = MaxDirectMaxRetries
	}
	if c.Rclone.RootMappings == nil {
		c.Rclone.RootMappings = []RcloneRootMapping{}
	}
	for i := range c.Rclone.RootMappings {
		rm := &c.Rclone.RootMappings[i]
		rm.ID = strings.TrimSpace(rm.ID)
		if rm.ID == "" {
			rm.ID = newShortID("rc")
		}
		rm.Name = strings.TrimSpace(rm.Name)
		rm.LocalPath = CleanPosixPath(rm.LocalPath)
		rm.RemoteName = strings.TrimRight(strings.TrimSpace(rm.RemoteName), ":")
		rm.RemotePath = CleanRemotePosixPath(rm.RemotePath)
		if rm.RemotePath == "" {
			rm.RemotePath = "/"
		}
	}

	c.OpenList.Endpoint = strings.TrimRight(strings.TrimSpace(c.OpenList.Endpoint), "/")
	switch strings.ToLower(strings.TrimSpace(c.OpenList.AuthType)) {
	case DirectAuthTypePassword:
		c.OpenList.AuthType = DirectAuthTypePassword
	default:
		c.OpenList.AuthType = DirectAuthTypeToken
	}
	c.OpenList.Username = strings.TrimSpace(c.OpenList.Username)
	if c.OpenList.PerPage < 0 {
		c.OpenList.PerPage = 0
	}
	if c.OpenList.ParallelWorkers <= 0 {
		c.OpenList.ParallelWorkers = DefaultDirectWorkers
	}
	if c.OpenList.ParallelWorkers > MaxDirectWorkers {
		c.OpenList.ParallelWorkers = MaxDirectWorkers
	}
	if c.OpenList.RequestTimeoutSec <= 0 {
		c.OpenList.RequestTimeoutSec = DefaultDirectTimeoutSec
	}
	if c.OpenList.RequestTimeoutSec > MaxDirectTimeoutSec {
		c.OpenList.RequestTimeoutSec = MaxDirectTimeoutSec
	}
	if c.OpenList.MaxRetries < 0 {
		c.OpenList.MaxRetries = DefaultDirectMaxRetries
	}
	if c.OpenList.MaxRetries > MaxDirectMaxRetries {
		c.OpenList.MaxRetries = MaxDirectMaxRetries
	}
	if c.OpenList.RootMappings == nil {
		c.OpenList.RootMappings = []OpenListRootMapping{}
	}
	for i := range c.OpenList.RootMappings {
		rm := &c.OpenList.RootMappings[i]
		rm.ID = strings.TrimSpace(rm.ID)
		if rm.ID == "" {
			rm.ID = newShortID("ol")
		}
		rm.Name = strings.TrimSpace(rm.Name)
		rm.LocalPath = CleanPosixPath(rm.LocalPath)
		rm.RemotePath = CleanRemotePosixPath(rm.RemotePath)
		if rm.RemotePath == "" {
			rm.RemotePath = "/"
		}
	}

	c.CloudDrive2.Endpoint = strings.TrimRight(strings.TrimSpace(c.CloudDrive2.Endpoint), "/")
	switch strings.ToLower(strings.TrimSpace(c.CloudDrive2.AuthType)) {
	case DirectAuthTypePassword:
		c.CloudDrive2.AuthType = DirectAuthTypePassword
	default:
		c.CloudDrive2.AuthType = DirectAuthTypeToken
	}
	c.CloudDrive2.Username = strings.TrimSpace(c.CloudDrive2.Username)
	if c.CloudDrive2.ParallelWorkers <= 0 {
		c.CloudDrive2.ParallelWorkers = DefaultDirectWorkers
	}
	if c.CloudDrive2.ParallelWorkers > MaxDirectWorkers {
		c.CloudDrive2.ParallelWorkers = MaxDirectWorkers
	}
	if c.CloudDrive2.RequestTimeoutSec <= 0 {
		c.CloudDrive2.RequestTimeoutSec = DefaultDirectTimeoutSec
	}
	if c.CloudDrive2.RequestTimeoutSec > MaxDirectTimeoutSec {
		c.CloudDrive2.RequestTimeoutSec = MaxDirectTimeoutSec
	}
	if c.CloudDrive2.MaxRetries < 0 {
		c.CloudDrive2.MaxRetries = DefaultDirectMaxRetries
	}
	if c.CloudDrive2.MaxRetries > MaxDirectMaxRetries {
		c.CloudDrive2.MaxRetries = MaxDirectMaxRetries
	}
	if c.CloudDrive2.RootMappings == nil {
		c.CloudDrive2.RootMappings = []CloudDrive2RootMapping{}
	}
	for i := range c.CloudDrive2.RootMappings {
		rm := &c.CloudDrive2.RootMappings[i]
		rm.ID = strings.TrimSpace(rm.ID)
		if rm.ID == "" {
			rm.ID = newShortID("cd2")
		}
		rm.Name = strings.TrimSpace(rm.Name)
		rm.LocalPath = CleanPosixPath(rm.LocalPath)
		rm.RemotePath = CleanRemotePosixPath(rm.RemotePath)
		if rm.RemotePath == "" {
			rm.RemotePath = "/"
		}
	}

	if c.Tasks == nil {
		c.Tasks = []TaskConfig{}
	}
	for i := range c.Tasks {
		t := &c.Tasks[i]
		t.ID = strings.TrimSpace(t.ID)
		if t.ID == "" {
			t.ID = newShortID("task")
		}
		t.Name = strings.TrimSpace(t.Name)
		t.SourceType = strings.ToLower(strings.TrimSpace(t.SourceType))
		switch t.SourceType {
		case SourceTypeGDrive, SourceTypeRclone, SourceTypeOpenList, SourceTypeCloudDrive2:
		default:
			t.SourceType = SourceTypeLocal
		}
		t.Src = CleanPosixPath(t.Src)
		t.Dst = CleanPosixPath(t.Dst)
		t.Mode = strings.ToLower(strings.TrimSpace(t.Mode))
		if t.Mode != ModeURL {
			t.Mode = ModeLocal
		}
		t.URLPrefix = strings.TrimRight(strings.TrimSpace(t.URLPrefix), "/")
		t.Extensions = normalizeExts(t.Extensions, DefaultVideoExtensions)
		t.ExcludeKeywords = normalizeTrimList(t.ExcludeKeywords)
		t.MinFileSize = strings.TrimSpace(t.MinFileSize)
		t.Schedule = strings.TrimSpace(t.Schedule)
		t.GDriveScanMode = strings.ToLower(strings.TrimSpace(t.GDriveScanMode))
		switch t.GDriveScanMode {
		case GDriveScanModeAuto, GDriveScanModeIncremental, GDriveScanModeFull:
		default:
			t.GDriveScanMode = GDriveScanModeAuto
		}
		t.MetadataExtensions = normalizeExts(t.MetadataExtensions, DefaultMetadataExtensions)
		t.MetadataMode = strings.ToLower(strings.TrimSpace(t.MetadataMode))
		if t.MetadataMode != MetadataModeSymlink {
			t.MetadataMode = MetadataModeCopy
		}
		t.SubtitleExtensions = normalizeExts(t.SubtitleExtensions, DefaultSubtitleExtensions)
		t.SubtitleMode = strings.ToLower(strings.TrimSpace(t.SubtitleMode))
		if t.SubtitleMode != MetadataModeSymlink {
			t.SubtitleMode = MetadataModeCopy
		}
		t.MetadataBlacklist = normalizeTrimList(t.MetadataBlacklist)
		if t.GC.MissThreshold < 0 {
			t.GC.MissThreshold = 0
		}
		if t.GC.MaxDeleteRatio <= 0 || t.GC.MaxDeleteRatio > 1.0 {
			t.GC.MaxDeleteRatio = DefaultGCMaxDeleteRatio
		}
		if t.UnsafeTombstoneTTLHours < 0 {
			t.UnsafeTombstoneTTLHours = 0
		}
	}
}

// Validate 校验配置完整性、路径安全性、Cron 语法与任务唯一性。
func (c *Config) Validate() error {
	// 在 Normalize 的 filepath.Clean 之前校验全部原始路径，防止 ".." 被静默折叠或携带控制字符
	for i, rm := range c.GDrive.RootMappings {
		if rm.LocalPath != "" {
			if err := ValidateSafeAbsPath(rm.LocalPath, fmt.Sprintf("GDrive 根映射 #%d 的 local_path", i+1)); err != nil {
				return err
			}
		}
		if rm.FolderPath != "" {
			if err := ValidateSafeRemoteDirPath(rm.FolderPath, fmt.Sprintf("GDrive 根映射 #%d 的 folder_path", i+1)); err != nil {
				return err
			}
		}
	}
	for i, rm := range c.Rclone.RootMappings {
		if rm.LocalPath != "" {
			if err := ValidateSafeAbsPath(rm.LocalPath, fmt.Sprintf("rclone 根映射 #%d 的 local_path", i+1)); err != nil {
				return err
			}
		}
		if rm.RemotePath != "" {
			if err := ValidateSafeRemoteDirPath(rm.RemotePath, fmt.Sprintf("rclone 根映射 #%d 的 remote_path", i+1)); err != nil {
				return err
			}
		}
	}
	for i, rm := range c.OpenList.RootMappings {
		if rm.LocalPath != "" {
			if err := ValidateSafeAbsPath(rm.LocalPath, fmt.Sprintf("OpenList 根映射 #%d 的 local_path", i+1)); err != nil {
				return err
			}
		}
		if rm.RemotePath != "" {
			if err := ValidateSafeRemoteDirPath(rm.RemotePath, fmt.Sprintf("OpenList 根映射 #%d 的 remote_path", i+1)); err != nil {
				return err
			}
		}
	}
	for i, rm := range c.CloudDrive2.RootMappings {
		if rm.LocalPath != "" {
			if err := ValidateSafeAbsPath(rm.LocalPath, fmt.Sprintf("CloudDrive2 根映射 #%d 的 local_path", i+1)); err != nil {
				return err
			}
		}
		if rm.RemotePath != "" {
			if err := ValidateSafeRemoteDirPath(rm.RemotePath, fmt.Sprintf("CloudDrive2 根映射 #%d 的 remote_path", i+1)); err != nil {
				return err
			}
		}
	}
	for i, t := range c.Tasks {
		label := strings.TrimSpace(t.Name)
		if label == "" {
			label = fmt.Sprintf("#%d", i+1)
		}
		if t.Src != "" {
			if err := ValidateSafeAbsPath(t.Src, "任务 "+label+" 源目录"); err != nil {
				return err
			}
		}
		if t.Dst != "" {
			if err := ValidateSafeAbsPath(t.Dst, "任务 "+label+" STRM 输出目录"); err != nil {
				return err
			}
		}
	}

	c.Normalize()

	if c.GDrive.RedirectURL != "" && c.GDrive.RedirectURL != "urn:ietf:wg:oauth:2.0:oob" {
		low := strings.ToLower(c.GDrive.RedirectURL)
		if !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") {
			return fmt.Errorf("GDrive 回调地址仅支持 http://、https:// 或 urn:ietf:wg:oauth:2.0:oob")
		}
	}

	if c.GDrive.ProxyURL != "" {
		low := strings.ToLower(c.GDrive.ProxyURL)
		if !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") && !strings.HasPrefix(low, "socks5://") {
			return fmt.Errorf("GDrive 代理地址仅支持 http://、https:// 或 socks5://")
		}
	}

	seenRMID := make(map[string]bool)
	seenRMLocal := make(map[string]bool)
	for i, rm := range c.GDrive.RootMappings {
		if rm.LocalPath == "" || !strings.HasPrefix(rm.LocalPath, "/") {
			return fmt.Errorf("GDrive 根映射 #%d 的 local_path 必须为绝对路径", i+1)
		}
		if rm.FolderPath == "" || !strings.HasPrefix(rm.FolderPath, "/") {
			return fmt.Errorf("GDrive 根映射 #%d 的 folder_path 必须以 / 开头", i+1)
		}
		if seenRMID[rm.ID] {
			return fmt.Errorf("GDrive 根映射 ID 重复: %s", rm.ID)
		}
		seenRMID[rm.ID] = true
		normLocal := CleanPosixPath(rm.LocalPath)
		if seenRMLocal[normLocal] {
			return fmt.Errorf("GDrive 根映射 #%d 的 local_path 重复: %s", i+1, normLocal)
		}
		seenRMLocal[normLocal] = true
	}

	validateHTTPURL := func(raw, label string) error {
		if raw == "" {
			return nil
		}
		low := strings.ToLower(raw)
		if !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") {
			return fmt.Errorf("%s仅支持 http:// 或 https:// 协议", label)
		}
		return nil
	}
	if err := validateHTTPURL(c.Rclone.Endpoint, "rclone RC 地址"); err != nil {
		return err
	}
	seenRcloneID := make(map[string]bool)
	seenRcloneLocal := make(map[string]bool)
	for i, rm := range c.Rclone.RootMappings {
		if rm.LocalPath == "" || !strings.HasPrefix(rm.LocalPath, "/") {
			return fmt.Errorf("rclone 根映射 #%d 的 local_path 必须为绝对路径", i+1)
		}
		if rm.RemoteName == "" {
			return fmt.Errorf("rclone 根映射 #%d 的 remote_name 不能为空", i+1)
		}
		if rm.RemotePath == "" || !strings.HasPrefix(rm.RemotePath, "/") {
			return fmt.Errorf("rclone 根映射 #%d 的 remote_path 必须以 / 开头", i+1)
		}
		if seenRcloneID[rm.ID] {
			return fmt.Errorf("rclone 根映射 ID 重复: %s", rm.ID)
		}
		seenRcloneID[rm.ID] = true
		normLocal := CleanPosixPath(rm.LocalPath)
		if seenRcloneLocal[normLocal] {
			return fmt.Errorf("rclone 根映射 #%d 的 local_path 重复: %s", i+1, normLocal)
		}
		seenRcloneLocal[normLocal] = true
	}

	if err := validateHTTPURL(c.OpenList.Endpoint, "OpenList 地址"); err != nil {
		return err
	}
	seenOLID := make(map[string]bool)
	seenOLLocal := make(map[string]bool)
	for i, rm := range c.OpenList.RootMappings {
		if rm.LocalPath == "" || !strings.HasPrefix(rm.LocalPath, "/") {
			return fmt.Errorf("OpenList 根映射 #%d 的 local_path 必须为绝对路径", i+1)
		}
		if rm.RemotePath == "" || !strings.HasPrefix(rm.RemotePath, "/") {
			return fmt.Errorf("OpenList 根映射 #%d 的 remote_path 必须以 / 开头", i+1)
		}
		if seenOLID[rm.ID] {
			return fmt.Errorf("OpenList 根映射 ID 重复: %s", rm.ID)
		}
		seenOLID[rm.ID] = true
		normLocal := CleanPosixPath(rm.LocalPath)
		if seenOLLocal[normLocal] {
			return fmt.Errorf("OpenList 根映射 #%d 的 local_path 重复: %s", i+1, normLocal)
		}
		seenOLLocal[normLocal] = true
	}

	if err := validateHTTPURL(c.CloudDrive2.Endpoint, "CloudDrive2 地址"); err != nil {
		return err
	}
	seenCD2ID := make(map[string]bool)
	seenCD2Local := make(map[string]bool)
	for i, rm := range c.CloudDrive2.RootMappings {
		if rm.LocalPath == "" || !strings.HasPrefix(rm.LocalPath, "/") {
			return fmt.Errorf("CloudDrive2 根映射 #%d 的 local_path 必须为绝对路径", i+1)
		}
		if rm.RemotePath == "" || !strings.HasPrefix(rm.RemotePath, "/") {
			return fmt.Errorf("CloudDrive2 根映射 #%d 的 remote_path 必须以 / 开头", i+1)
		}
		if seenCD2ID[rm.ID] {
			return fmt.Errorf("CloudDrive2 根映射 ID 重复: %s", rm.ID)
		}
		seenCD2ID[rm.ID] = true
		normLocal := CleanPosixPath(rm.LocalPath)
		if seenCD2Local[normLocal] {
			return fmt.Errorf("CloudDrive2 根映射 #%d 的 local_path 重复: %s", i+1, normLocal)
		}
		seenCD2Local[normLocal] = true
	}

	seenTaskID := make(map[string]bool)
	seenTaskName := make(map[string]bool)
	for i, t := range c.Tasks {
		if t.Name == "" {
			return fmt.Errorf("任务 #%d 名称不能为空", i+1)
		}
		if seenTaskID[t.ID] {
			return fmt.Errorf("任务 ID 重复: %s", t.ID)
		}
		seenTaskID[t.ID] = true
		lowerName := strings.ToLower(t.Name)
		if seenTaskName[lowerName] {
			return fmt.Errorf("任务名称重复: %s", t.Name)
		}
		seenTaskName[lowerName] = true

		if err := ValidateSafeAbsPath(t.Src, "源目录"); err != nil {
			return fmt.Errorf("任务 %s: %w", t.Name, err)
		}
		if err := ValidateSafeAbsPath(t.Dst, "STRM 输出目录"); err != nil {
			return fmt.Errorf("任务 %s: %w", t.Name, err)
		}
		if PathsOverlap(t.Src, t.Dst) {
			return fmt.Errorf("任务 %s: 源目录 (%s) 与输出目录 (%s) 不能相同或互相嵌套", t.Name, t.Src, t.Dst)
		}
		if IsSensitiveSystemPath(t.Dst) {
			return fmt.Errorf("任务 %s: 输出目录不能指向受保护系统/配置路径 (%s)", t.Name, t.Dst)
		}
		if t.Mode == ModeURL && t.URLPrefix == "" {
			return fmt.Errorf("任务 %s: URL 模式必须填写 url_prefix", t.Name)
		}
		if t.Mode == ModeURL {
			low := strings.ToLower(t.URLPrefix)
			if !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") {
				return fmt.Errorf("任务 %s: url_prefix 必须以 http:// 或 https:// 开头", t.Name)
			}
		}
		if t.MinFileSize != "" {
			if _, err := ParseFileSize(t.MinFileSize); err != nil {
				return fmt.Errorf("任务 %s: min_file_size 无效: %w", t.Name, err)
			}
		}
		if t.Schedule != "" {
			if err := ValidateCron5(t.Schedule); err != nil {
				return fmt.Errorf("任务 %s: schedule 无效: %w", t.Name, err)
			}
		}
		for j, pm := range t.PathMappings {
			if strings.TrimSpace(pm.From) == "" || strings.TrimSpace(pm.To) == "" {
				return fmt.Errorf("任务 %s: 路径映射 #%d 的 from 与 to 均不能为空", t.Name, j+1)
			}
		}
		if t.SyncMetadata && t.SyncSubtitles {
			metaSet := make(map[string]bool, len(t.MetadataExtensions))
			for _, ext := range t.MetadataExtensions {
				metaSet[strings.ToLower(ext)] = true
			}
			var overlaps []string
			for _, ext := range t.SubtitleExtensions {
				low := strings.ToLower(ext)
				if metaSet[low] {
					overlaps = append(overlaps, low)
				}
			}
			if len(overlaps) > 0 {
				return fmt.Errorf("任务 %s: 元数据扩展名与字幕扩展名存在重叠 (%s)，请移除重复项以明确同步方式", t.Name, strings.Join(overlaps, ", "))
			}
		}
		// 检查任务间 Dst 不能互相重叠/嵌套，避免彼此 GC 误删
		for prevIdx := 0; prevIdx < i; prevIdx++ {
			prev := c.Tasks[prevIdx]
			if PathsOverlap(prev.Dst, t.Dst) {
				return fmt.Errorf("任务 %s 与任务 %s 的输出目录存在重叠或嵌套 (%s vs %s)", t.Name, prev.Name, t.Dst, prev.Dst)
			}
		}
	}
	return nil
}

// FindTask 按 ID 或名称查找任务。
func (c *Config) FindTask(idOrName string) (*TaskConfig, bool) {
	needle := strings.TrimSpace(idOrName)
	if needle == "" {
		return nil, false
	}
	for i := range c.Tasks {
		if c.Tasks[i].ID == needle || strings.EqualFold(c.Tasks[i].Name, needle) {
			cp := c.Tasks[i]
			return &cp, true
		}
	}
	return nil, false
}

// MinFileSizeBytes 返回解析后的最小文件字节数（0 表示不过滤）。
func (t *TaskConfig) MinFileSizeBytes() int64 {
	if t == nil || t.MinFileSize == "" || t.MinFileSize == "0" {
		return 0
	}
	n, err := ParseFileSize(t.MinFileSize)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// CleanPosixPath 规范化绝对/相对 POSIX 路径，去除尾随斜杠（保留根目录 "/"）。
func CleanPosixPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, `\`, "/"))
	if p == "" {
		return ""
	}
	clean := filepath.ToSlash(filepath.Clean(p))
	if clean != "/" {
		clean = strings.TrimRight(clean, "/")
	}
	return clean
}

// CleanRemotePosixPath 规范化远端 POSIX 路径，仅清理分隔符、'.' 段与尾随斜杠，完整保留合法的段首尾空格（如 "/Media "）。
func CleanRemotePosixPath(p string) string {
	p = strings.ReplaceAll(p, `\`, "/")
	if p == "" {
		return ""
	}
	clean := filepath.ToSlash(filepath.Clean(p))
	if clean != "/" {
		clean = strings.TrimRight(clean, "/")
	}
	return clean
}

// ValidateSafeRemoteDirPath 校验远端绝对目录路径安全性（允许根目录 '/'，完整保留首尾空格，拒绝相对路径、'..' 与控制字符）。
func ValidateSafeRemoteDirPath(raw, label string) error {
	if raw == "" {
		return fmt.Errorf("%s不能为空", label)
	}
	if strings.ContainsRune(raw, '\x00') || strings.ContainsAny(raw, "\r\n") {
		return fmt.Errorf("%s包含非法控制字符", label)
	}
	slash := strings.ReplaceAll(raw, `\`, "/")
	if !strings.HasPrefix(slash, "/") {
		return fmt.Errorf("%s必须以 / 开头", label)
	}
	for _, seg := range strings.Split(slash, "/") {
		if seg == ".." {
			return fmt.Errorf("%s禁止包含路径穿越段 '..'", label)
		}
	}
	return nil
}

// ValidateSafeRemoteAbsPath 校验远端绝对路径安全性，完整保留首尾空格并拒绝 NUL、控制字符、相对路径、'..' 与根目录 '/'。
func ValidateSafeRemoteAbsPath(raw, label string) error {
	if err := ValidateSafeRemoteDirPath(raw, label); err != nil {
		return err
	}
	slash := strings.ReplaceAll(raw, `\`, "/")
	clean := CleanRemotePosixPath(slash)
	if clean == "/" {
		return fmt.Errorf("%s不能为根目录 '/'", label)
	}
	return nil
}

// ValidateSafeAbsPath 校验绝对路径安全性（拒绝 NUL、相对路径与 ".." 段）。
func ValidateSafeAbsPath(raw, label string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%s不能为空", label)
	}
	if strings.ContainsRune(raw, '\x00') || strings.ContainsAny(raw, "\r\n") {
		return fmt.Errorf("%s包含非法控制字符", label)
	}
	slash := strings.ReplaceAll(strings.TrimSpace(raw), `\`, "/")
	for _, seg := range strings.Split(slash, "/") {
		if seg == ".." {
			return fmt.Errorf("%s禁止包含路径穿越段 '..'", label)
		}
	}
	if !strings.HasPrefix(slash, "/") {
		return fmt.Errorf("%s必须为绝对路径", label)
	}
	clean := CleanPosixPath(slash)
	if clean == "/" {
		return fmt.Errorf("%s不能为根目录 '/'", label)
	}
	return nil
}

// PathSameOrUnder 判断 target 是否与 root 相同或严格位于 root 子树下（严格按路径边界，避免 /strm 误匹配 /strm2）。
func PathSameOrUnder(target, root string) bool {
	t := CleanPosixPath(target)
	r := CleanPosixPath(root)
	if t == "" || r == "" {
		return false
	}
	if t == r {
		return true
	}
	if r == "/" {
		return strings.HasPrefix(t, "/")
	}
	return strings.HasPrefix(t, r+"/")
}

// PathsOverlap 判断两个目录路径是否相同或互为父子目录。
func PathsOverlap(a, b string) bool {
	return PathSameOrUnder(a, b) || PathSameOrUnder(b, a)
}

var sensitivePrefixes = []string{
	"/etc", "/proc", "/sys", "/dev", "/boot", "/root", "/bin", "/sbin",
	"/usr", "/lib", "/lib64", "/var/run", "/run", "/app", "/config",
}

// IsSensitiveSystemPath 检查路径是否命中系统敏感目录或 MP 宿主配置目录。
func IsSensitiveSystemPath(p string) bool {
	clean := CleanPosixPath(p)
	if clean == "" || clean == "/" {
		return true
	}
	for _, pref := range sensitivePrefixes {
		if PathSameOrUnder(clean, pref) {
			return true
		}
	}
	return false
}

var fileSizeRe = regexp.MustCompile(`(?i)^\s*(\d+(?:\.\d+)?)\s*(B|KB|MB|GB|TB|K|M|G|T)?\s*$`)

// ParseFileSize 解析人类可读体积字符串（如 "50MB"、"1.5GB"、"1024"）。
func ParseFileSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n < 0 {
			return 0, errors.New("文件大小不能为负数")
		}
		return n, nil
	}
	m := fileSizeRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("无法解析文件大小: %q", s)
	}
	val, err := strconv.ParseFloat(m[1], 64)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("非法数值: %q", m[1])
	}
	var mult float64 = 1
	switch strings.ToUpper(m[2]) {
	case "", "B":
		mult = 1
	case "K", "KB":
		mult = 1024
	case "M", "MB":
		mult = 1024 * 1024
	case "G", "GB":
		mult = 1024 * 1024 * 1024
	case "T", "TB":
		mult = 1024 * 1024 * 1024 * 1024
	}
	return int64(val * mult), nil
}

// ValidateCron5 校验标准 5 段 Cron（对齐 moviepilot-neo-go 宿主 cron.go 规则）。
func ValidateCron5(expr string) error {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) != 5 {
		return fmt.Errorf("期望标准 5 段 Cron（分 时 日 月 周），实际 %d 段", len(fields))
	}
	ranges := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	for idx, f := range fields {
		if err := validateCronField(f, ranges[idx][0], ranges[idx][1]); err != nil {
			return fmt.Errorf("第 %d 段 (%s) 错误: %w", idx+1, f, err)
		}
	}
	return nil
}

func validateCronField(raw string, minVal, maxVal int) error {
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return errors.New("空子段")
		}
		rangePart := part
		if slash := strings.IndexByte(part, '/'); slash >= 0 {
			rangePart = part[:slash]
			step, err := strconv.Atoi(part[slash+1:])
			if err != nil || step <= 0 {
				return fmt.Errorf("非法步长 %q", part)
			}
		}
		if rangePart == "*" {
			continue
		}
		if dash := strings.IndexByte(rangePart, '-'); dash >= 0 {
			a, err1 := strconv.Atoi(rangePart[:dash])
			b, err2 := strconv.Atoi(rangePart[dash+1:])
			if err1 != nil || err2 != nil || a < minVal || b > maxVal || a > b {
				return fmt.Errorf("非法范围 %q", part)
			}
		} else {
			v, err := strconv.Atoi(rangePart)
			if err != nil || v < minVal || v > maxVal {
				return fmt.Errorf("非法数值 %q", part)
			}
		}
	}
	return nil
}

// SecretStore 在 MP_PLUGIN_DATA_DIR/secrets/ 下以 0600 权限隔离存储 GDrive client_secret 等敏感凭据。
type SecretStore struct {
	dir string
}

func NewSecretStore(dataDir string) *SecretStore {
	return &SecretStore{dir: filepath.Join(dataDir, "secrets")}
}

type gdriveSecrets struct {
	ClientSecret string `json:"client_secret"`
}

func (s *SecretStore) gdriveSecretPath() string {
	return filepath.Join(s.dir, "gdrive_secret.json")
}

func (s *SecretStore) GDriveTokenPath() string {
	return filepath.Join(s.dir, "gdrive_token.json")
}

func (s *SecretStore) GDriveServiceAccountPath() string {
	return filepath.Join(s.dir, "gdrive_sa.json")
}

func (s *SecretStore) LoadGDriveServiceAccount() ([]byte, error) {
	if s == nil || s.dir == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(s.GDriveServiceAccountPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return raw, nil
}

func (s *SecretStore) SaveGDriveServiceAccount(raw []byte) error {
	if s == nil || s.dir == "" {
		return errors.New("未配置插件数据目录")
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	tmp := s.GDriveServiceAccountPath() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.GDriveServiceAccountPath())
}

func (s *SecretStore) DeleteGDriveServiceAccount() error {
	if s == nil || s.dir == "" {
		return nil
	}
	err := os.Remove(s.GDriveServiceAccountPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *SecretStore) LoadGDriveClientSecret() (string, error) {
	if s == nil || s.dir == "" {
		return "", nil
	}
	raw, err := os.ReadFile(s.gdriveSecretPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	var sec gdriveSecrets
	if err := json.Unmarshal(raw, &sec); err != nil {
		return "", err
	}
	return strings.TrimSpace(sec.ClientSecret), nil
}

func (s *SecretStore) SaveGDriveClientSecret(secret string) error {
	if s == nil || s.dir == "" {
		return errors.New("未配置插件数据目录")
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(gdriveSecrets{ClientSecret: strings.TrimSpace(secret)})
	if err != nil {
		return err
	}
	tmp := s.gdriveSecretPath() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.gdriveSecretPath()); err != nil {
		return err
	}
	return nil
}

func (s *SecretStore) DeleteGDriveClientSecret() error {
	if s == nil || s.dir == "" {
		return nil
	}
	err := os.Remove(s.gdriveSecretPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *SecretStore) PurgeAll() error {
	if s == nil || s.dir == "" {
		return nil
	}
	return os.RemoveAll(s.dir)
}

// RemoteSecrets 集中以 0600 权限隔离存储 rclone RC / OpenList / CloudDrive2 的密码与令牌，绝不写入宿主 PluginConfig。
type RemoteSecrets struct {
	RclonePassword      string `json:"rclone_password,omitempty"`
	OpenListPassword    string `json:"openlist_password,omitempty"`
	OpenListToken       string `json:"openlist_token,omitempty"`
	CloudDrive2Password string `json:"clouddrive2_password,omitempty"`
	CloudDrive2Token    string `json:"clouddrive2_token,omitempty"`
}

func (s *SecretStore) remoteSecretsPath() string {
	return filepath.Join(s.dir, "remote_secrets.json")
}

func (s *SecretStore) LoadRemoteSecrets() (RemoteSecrets, error) {
	if s == nil || s.dir == "" {
		return RemoteSecrets{}, nil
	}
	raw, err := os.ReadFile(s.remoteSecretsPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return RemoteSecrets{}, nil
		}
		return RemoteSecrets{}, err
	}
	var sec RemoteSecrets
	if err := json.Unmarshal(raw, &sec); err != nil {
		return RemoteSecrets{}, err
	}
	return sec, nil
}

func (s *SecretStore) SaveRemoteSecrets(sec RemoteSecrets) error {
	if s == nil || s.dir == "" {
		return errors.New("未配置插件数据目录")
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(sec)
	if err != nil {
		return err
	}
	tmp := s.remoteSecretsPath() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.remoteSecretsPath())
}

func normalizeExts(in, fallback []string) []string {
	if len(in) == 0 {
		out := make([]string, len(fallback))
		copy(out, fallback)
		return out
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, item := range in {
		// 兼容逗号分隔的旧输入
		for _, part := range strings.Split(item, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			if !seen[ext] {
				seen[ext] = true
				out = append(out, ext)
			}
		}
	}
	if len(out) == 0 {
		out = append(out, fallback...)
	}
	return out
}

func normalizeTrimList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, item := range in {
		s := strings.TrimSpace(item)
		if s == "" {
			continue
		}
		k := strings.ToLower(s)
		if !seen[k] {
			seen[k] = true
			out = append(out, s)
		}
	}
	return out
}

func newShortID(prefix string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}
