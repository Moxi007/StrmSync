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
	SourceTypeLocal  = "local"
	SourceTypeGDrive = "gdrive"

	ModeLocal = "local"
	ModeURL   = "url"

	MetadataModeCopy    = "copy"
	MetadataModeSymlink = "symlink"

	GDriveScanModeAuto        = "auto"
	GDriveScanModeIncremental = "incremental"
	GDriveScanModeFull        = "full"

	GDriveAuthTypeOAuth          = "oauth"
	GDriveAuthTypeServiceAccount = "service_account"

	NotifyModeOff       = "off"
	NotifyModeErrorOnly = "error_only"
	NotifyModeAll       = "all"

	DefaultWorkers          = 8
	MaxWorkers              = 32
	DefaultGDriveWorkers    = 8
	MaxGDriveWorkers        = 32
	DefaultGDriveTimeoutSec = 30
	DefaultGDriveMaxRetries = 3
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
	".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup",
}

// Config 是 StrmSync 插件的完整持久化配置（存储在宿主 PluginConfig:StrmSync）。
// 敏感凭据（GDrive client_secret / OAuth token）严禁落入宿主配置表，统一存于 MP_PLUGIN_DATA_DIR/secrets/（0600）。
type Config struct {
	Enabled      bool               `json:"enabled"`
	Workers      int                `json:"workers"`
	RateLimit    int                `json:"rate_limit"`
	EventSync    EventSyncConfig    `json:"event_sync"`
	MediaRefresh MediaRefreshConfig `json:"media_refresh"`
	Notify       NotifyConfig       `json:"notify"`
	GDrive       GDriveConfig       `json:"gdrive"`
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
	SourceType         string        `json:"source_type"` // local | gdrive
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
	OverwriteExisting  bool          `json:"overwrite_existing"`
	SyncMetadata       bool          `json:"sync_metadata"`
	MetadataExtensions []string      `json:"metadata_extensions,omitempty"`
	MetadataMode       string        `json:"metadata_mode,omitempty"` // copy | symlink
	MetadataOverwrite  bool          `json:"metadata_overwrite"`
	MetadataBlacklist  []string      `json:"metadata_blacklist,omitempty"`
	GC                 GCConfig      `json:"gc"`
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
		Tasks: []TaskConfig{},
	}
}

// Clone 返回深拷贝，避免并发读写共享底层切片。
func (c Config) Clone() Config {
	raw, _ := json.Marshal(c)
	var out Config
	_ = json.Unmarshal(raw, &out)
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

// ToMap 转为可持久化到宿主 PluginConfig 的脱敏字典（永远剥离 client_secret 明文）。
func (c Config) ToMap() map[string]any {
	sanitized := c.Clone()
	sanitized.GDrive.ClientSecretInput = ""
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
		if t.SourceType != SourceTypeGDrive {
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
		t.MetadataBlacklist = normalizeTrimList(t.MetadataBlacklist)
		if t.GC.MissThreshold < 0 {
			t.GC.MissThreshold = 0
		}
		if t.GC.MaxDeleteRatio <= 0 || t.GC.MaxDeleteRatio > 1.0 {
			t.GC.MaxDeleteRatio = DefaultGCMaxDeleteRatio
		}
	}
}

// Validate 校验配置完整性、路径安全性、Cron 语法与任务唯一性。
func (c *Config) Validate() error {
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
