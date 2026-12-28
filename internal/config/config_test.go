package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPathSafetyOverlapAndSensitive(t *testing.T) {
	if err := ValidateSafeAbsPath("/data/media", "源目录"); err != nil {
		t.Fatalf("合法绝对路径不应报错: %v", err)
	}
	badPaths := []string{
		"",
		"/",
		"relative/path",
		"/data/../etc",
		"/data/media\x00evil",
		"/data/media\nnext",
		"data\\media",
	}
	for _, p := range badPaths {
		if err := ValidateSafeAbsPath(p, "源目录"); err == nil {
			t.Errorf("非法路径 %q 应被拒绝", p)
		}
	}

	if got := CleanPosixPath(" /data/media/ "); got != "/data/media" {
		t.Fatalf("CleanPosixPath 去尾斜杠失败: %q", got)
	}
	if got := CleanPosixPath(`\data\media\`); got != "/data/media" {
		t.Fatalf("CleanPosixPath 反斜杠规范化失败: %q", got)
	}
	if got := CleanPosixPath("/"); got != "/" {
		t.Fatalf("根目录应保留: %q", got)
	}

	if !PathSameOrUnder("/strm/Movie/a.strm", "/strm") {
		t.Error("/strm 应包含其子路径")
	}
	if PathSameOrUnder("/strm2/a.strm", "/strm") {
		t.Error("/strm 不应误匹配 /strm2")
	}
	if !PathSameOrUnder("/strm", "/strm") {
		t.Error("相同路径应视为包含")
	}
	if !PathSameOrUnder("/anything", "/") {
		t.Error("根目录应包含任意绝对路径")
	}
	if PathsOverlap("/strm", "/strm2") {
		t.Error("/strm 与 /strm2 不应重叠")
	}
	if !PathsOverlap("/strm", "/strm/sub") || !PathsOverlap("/strm/sub", "/strm") {
		t.Error("父子目录应视为重叠")
	}

	sensitive := []string{"/etc/nginx", "/config", "/app/data", "/proc/1", "/", ""}
	for _, p := range sensitive {
		if !IsSensitiveSystemPath(p) {
			t.Errorf("敏感路径 %q 应被识别", p)
		}
	}
	for _, p := range []string{"/data/strm", "/mnt/media/strm", "/data/config"} {
		if IsSensitiveSystemPath(p) {
			t.Errorf("普通路径 %q 不应被误判为敏感目录", p)
		}
	}
}

func TestValidateCron5(t *testing.T) {
	valid := []string{
		"*/15 * * * *",
		"0 3 * * 1-5",
		"5,10 0 1 1 0",
		"0 0 * * 7",
		"*/5 0-23/2 1,15 * *",
	}
	for _, expr := range valid {
		if err := ValidateCron5(expr); err != nil {
			t.Errorf("合法 Cron %q 应通过: %v", expr, err)
		}
	}
	invalid := []string{
		"",
		"* * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * * 13 *",
		"* * * * 8",
		"*/0 * * * *",
		"a * * * *",
		"5-1 * * * *",
		"1,,2 * * * *",
	}
	for _, expr := range invalid {
		if err := ValidateCron5(expr); err == nil {
			t.Errorf("非法 Cron %q 应被拒绝", expr)
		}
	}
}

func TestParseFileSize(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"", 0},
		{"1024", 1024},
		{" 50MB ", 50 * 1024 * 1024},
		{"1.5GB", int64(1.5 * 1024 * 1024 * 1024)},
		{"2tb", 2 * 1024 * 1024 * 1024 * 1024},
		{"512K", 512 * 1024},
		{"10B", 10},
	}
	for _, tc := range cases {
		got, err := ParseFileSize(tc.in)
		if err != nil {
			t.Errorf("ParseFileSize(%q) 报错: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseFileSize(%q)=%d, want %d", tc.in, got, tc.want)
		}
	}
	for _, bad := range []string{"-1", "abc", "1.2.3GB", "12XB"} {
		if _, err := ParseFileSize(bad); err == nil {
			t.Errorf("ParseFileSize(%q) 应报错", bad)
		}
	}
}

func TestConfigNormalizeValidateAndSecretRedaction(t *testing.T) {
	cfg := Config{
		Enabled: true,
		Workers: 99,
		GDrive:  GDriveConfig{MaxRetries: -5},
		Tasks: []TaskConfig{
			{
				Name:            "任务1",
				Enabled:         true,
				Src:             "/data/src/",
				Dst:             "/data/dst/",
				Mode:            ModeURL,
				URLPrefix:       "https://cdn.example.com/strm///",
				Extensions:      []string{"mkv", " .MP4 "},
				MinFileSize:     "50MB",
				Schedule:        "*/5 * * * *",
				ExcludeKeywords: []string{" sample ", "sample", "EXTRA"},
			},
		},
	}
	cfg.Normalize()

	if cfg.Workers != MaxWorkers {
		t.Fatalf("Workers 应被夹取到 %d，实际 %d", MaxWorkers, cfg.Workers)
	}
	if cfg.GDrive.ParallelWorkers != DefaultGDriveWorkers ||
		cfg.GDrive.RequestTimeoutSec != DefaultGDriveTimeoutSec ||
		cfg.GDrive.MaxRetries != DefaultGDriveMaxRetries {
		t.Fatalf("GDrive 默认值未补齐: %+v", cfg.GDrive)
	}
	if cfg.Notify.Mode != NotifyModeErrorOnly {
		t.Fatalf("Notify 默认模式错误: %s", cfg.Notify.Mode)
	}
	tk := cfg.Tasks[0]
	if tk.ID == "" || !strings.HasPrefix(tk.ID, "task-") {
		t.Fatalf("任务 ID 应自动生成: %q", tk.ID)
	}
	if tk.Src != "/data/src" || tk.Dst != "/data/dst" {
		t.Fatalf("任务路径未清理: src=%q dst=%q", tk.Src, tk.Dst)
	}
	if tk.URLPrefix != "https://cdn.example.com/strm" {
		t.Fatalf("URLPrefix 尾斜杠未清理: %q", tk.URLPrefix)
	}
	if len(tk.Extensions) != 2 || tk.Extensions[0] != ".mkv" || tk.Extensions[1] != ".mp4" {
		t.Fatalf("扩展名规范化错误: %v", tk.Extensions)
	}
	if len(tk.MetadataExtensions) != len(DefaultMetadataExtensions) {
		t.Fatalf("伴生扩展名默认值未补齐: %v", tk.MetadataExtensions)
	}
	if len(tk.ExcludeKeywords) != 2 || tk.ExcludeKeywords[0] != "sample" || tk.ExcludeKeywords[1] != "EXTRA" {
		t.Fatalf("排除关键词去重错误: %v", tk.ExcludeKeywords)
	}
	if tk.GC.MaxDeleteRatio != DefaultGCMaxDeleteRatio {
		t.Fatalf("GC 默认删除比例错误: %v", tk.GC.MaxDeleteRatio)
	}
	if tk.MinFileSizeBytes() != 50*1024*1024 {
		t.Fatalf("MinFileSizeBytes 错误: %d", tk.MinFileSizeBytes())
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("合法配置校验失败: %v", err)
	}

	// 路径与重叠校验
	cases := []struct {
		name string
		mod  func(c *Config)
	}{
		{"源与输出嵌套", func(c *Config) { c.Tasks[0].Dst = "/data/src/strm" }},
		{"敏感系统目录", func(c *Config) { c.Tasks[0].Dst = "/etc/strm" }},
		{"URL 模式缺前缀", func(c *Config) { c.Tasks[0].URLPrefix = "" }},
		{"URL 前缀协议非法", func(c *Config) { c.Tasks[0].URLPrefix = "ftp://x" }},
		{"任务名称重复", func(c *Config) {
			t2 := c.Tasks[0]
			t2.ID = "task-second"
			t2.Dst = "/data/dst2"
			c.Tasks = append(c.Tasks, t2)
		}},
		{"输出目录与其他任务重叠", func(c *Config) {
			t2 := c.Tasks[0]
			t2.ID = "task-second"
			t2.Name = "任务2"
			t2.Dst = "/data/dst/nested"
			c.Tasks = append(c.Tasks, t2)
		}},
		{"Cron 非法", func(c *Config) { c.Tasks[0].Schedule = "bad" }},
		{"最小体积非法", func(c *Config) { c.Tasks[0].MinFileSize = "abc" }},
		{"代理协议非法", func(c *Config) { c.GDrive.ProxyURL = "ftp://127.0.0.1:21" }},
		{"根映射非绝对路径", func(c *Config) {
			c.GDrive.RootMappings = []GDriveRootMapping{{LocalPath: "relative", FolderPath: "/"}}
		}},
	}
	for _, tc := range cases {
		c := cfg.Clone()
		tc.mod(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("配置场景 %q 应校验失败", tc.name)
		}
	}

	// ToMap 必须剥离 client_secret 明文
	secretCfg := cfg.Clone()
	secretCfg.GDrive.ClientID = "client-id"
	secretCfg.GDrive.ClientSecretInput = "super-secret-value"
	m := secretCfg.ToMap()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "super-secret-value") {
		t.Fatalf("ToMap 泄露了 client_secret 明文: %s", raw)
	}
	if secretCfg.GDrive.ClientSecretInput != "super-secret-value" {
		t.Fatal("ToMap 不应修改原配置")
	}
	if secretCfg.Clone().GDrive.ClientSecretInput != "super-secret-value" {
		t.Fatal("Clone 应保留原配置字段")
	}

	// FromMap 未显式给 enabled 时默认启用
	fromEmpty := FromMap(map[string]any{})
	if !fromEmpty.Enabled {
		t.Fatal("首次空配置应默认启用")
	}
	fromFalse := FromMap(map[string]any{"enabled": false})
	if fromFalse.Enabled {
		t.Fatal("显式 enabled=false 应保持禁用")
	}
}

func TestSecretStorePermissionsAndLifecycle(t *testing.T) {
	dataDir := t.TempDir()
	s := NewSecretStore(dataDir)

	if secret, err := s.LoadGDriveClientSecret(); err != nil || secret != "" {
		t.Fatalf("初始不应有密钥: secret=%q err=%v", secret, err)
	}
	if err := s.SaveGDriveClientSecret("  secret-abc  "); err != nil {
		t.Fatalf("保存密钥失败: %v", err)
	}
	secretPath := filepath.Join(dataDir, "secrets", "gdrive_secret.json")
	fi, err := os.Stat(secretPath)
	if err != nil {
		t.Fatalf("密钥文件不存在: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("密钥文件权限应为 0600，实际 %o", perm)
	}
	secret, err := s.LoadGDriveClientSecret()
	if err != nil || secret != "secret-abc" {
		t.Fatalf("读取密钥错误: secret=%q err=%v", secret, err)
	}
	wantToken := filepath.Join(dataDir, "secrets", "gdrive_token.json")
	if got := s.GDriveTokenPath(); got != wantToken {
		t.Fatalf("GDriveTokenPath=%q, want %q", got, wantToken)
	}
	if err := s.PurgeAll(); err != nil {
		t.Fatalf("PurgeAll 失败: %v", err)
	}
	if _, err := os.Stat(secretPath); !os.IsNotExist(err) {
		t.Fatalf("PurgeAll 后密钥文件应被删除: %v", err)
	}
	if secret, err := s.LoadGDriveClientSecret(); err != nil || secret != "" {
		t.Fatalf("清理后加载应返回空: secret=%q err=%v", secret, err)
	}
}
