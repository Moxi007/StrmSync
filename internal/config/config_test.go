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

func TestDirectProvidersConfigNormalizeValidateAndSecretSanitize(t *testing.T) {
	cfg := Config{
		Enabled: true,
		Rclone: RcloneConfig{
			Enabled:           true,
			Endpoint:          " http://127.0.0.1:5572/ ",
			Username:          " admin ",
			PasswordInput:     "rc-pass-secret",
			FastList:          true,
			ServeEnabled:      true,
			ParallelWorkers:   99,
			RequestTimeoutSec: 9999,
			MaxRetries:        999999,
			RootMappings: []RcloneRootMapping{
				{Name: "主盘", LocalPath: "/rclone/media/", RemoteName: "gd:", RemotePath: "/Media/"},
			},
		},
		OpenList: OpenListConfig{
			Enabled:       true,
			Endpoint:      "https://alist.example.test/",
			AuthType:      "PASSWORD",
			Username:      "ol-user",
			PasswordInput: "ol-pass-secret",
			TokenInput:    "ol-token-secret",
			MaxRetries:    999999,
			RootMappings: []OpenListRootMapping{
				{Name: "115", LocalPath: "/openlist/115/", RemotePath: "/115/"},
			},
		},
		CloudDrive2: CloudDrive2Config{
			Enabled:       true,
			Endpoint:      "http://127.0.0.1:19798/",
			AuthType:      "token",
			PasswordInput: "cd2-pass-secret",
			TokenInput:    "cd2-token-secret",
			MaxRetries:    999999,
			RootMappings: []CloudDrive2RootMapping{
				{Name: "CD2", LocalPath: "/cd2/115/", RemotePath: "/115open/"},
			},
		},
		Tasks: []TaskConfig{
			{Name: "RC任务", Enabled: true, SourceType: "RCLONE", Src: "/rclone/media", Dst: "/strm/rc", Mode: ModeLocal},
			{Name: "OL任务", Enabled: true, SourceType: "openlist", Src: "/openlist/115", Dst: "/strm/ol", Mode: ModeLocal},
			{Name: "CD2任务", Enabled: true, SourceType: "clouddrive2", Src: "/cd2/115", Dst: "/strm/cd2", Mode: ModeLocal},
		},
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("合法直连数据源配置校验失败: %v", err)
	}
	if cfg.Rclone.Endpoint != "http://127.0.0.1:5572" || cfg.Rclone.ParallelWorkers != MaxDirectWorkers ||
		cfg.Rclone.RequestTimeoutSec != MaxDirectTimeoutSec || cfg.Rclone.MaxRetries != MaxDirectMaxRetries ||
		cfg.OpenList.MaxRetries != MaxDirectMaxRetries || cfg.CloudDrive2.MaxRetries != MaxDirectMaxRetries {
		t.Fatalf("直连源并发/超时/重试上限夹取异常: rc=%+v ol=%+v cd2=%+v", cfg.Rclone, cfg.OpenList, cfg.CloudDrive2)
	}
	if cfg.Rclone.RootMappings[0].RemoteName != "gd" || cfg.Rclone.RootMappings[0].LocalPath != "/rclone/media" {
		t.Fatalf("Rclone 根映射规范化异常: %+v", cfg.Rclone.RootMappings[0])
	}
	if cfg.OpenList.AuthType != DirectAuthTypePassword || cfg.CloudDrive2.AuthType != DirectAuthTypeToken {
		t.Fatalf("AuthType 规范化异常: ol=%q cd2=%q", cfg.OpenList.AuthType, cfg.CloudDrive2.AuthType)
	}
	if cfg.Tasks[0].SourceType != SourceTypeRclone || cfg.Tasks[1].SourceType != SourceTypeOpenList || cfg.Tasks[2].SourceType != SourceTypeCloudDrive2 {
		t.Fatalf("任务 SourceType 规范化异常: %+v", cfg.Tasks)
	}

	// ToMap 绝不能泄露任何直连密码或令牌明文
	raw, err := json.Marshal(cfg.ToMap())
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"rc-pass-secret", "ol-pass-secret", "ol-token-secret", "cd2-pass-secret", "cd2-token-secret"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("ToMap 泄露了直连凭据 %q: %s", secret, raw)
		}
	}

	// 非法协议与映射应被 Validate 拦截
	badCases := []struct {
		name string
		mod  func(*Config)
	}{
		{"rclone非法协议", func(c *Config) { c.Rclone.Endpoint = "ftp://127.0.0.1:5572" }},
		{"rclone空remoteName", func(c *Config) { c.Rclone.RootMappings[0].RemoteName = "" }},
		{"openlist非法协议", func(c *Config) { c.OpenList.Endpoint = "ws://127.0.0.1:5244" }},
		{"openlist相对路径", func(c *Config) { c.OpenList.RootMappings[0].LocalPath = "rel/path" }},
		{"cd2非法协议", func(c *Config) { c.CloudDrive2.Endpoint = "grpc://127.0.0.1:19798" }},
		{"cd2相对远程路径", func(c *Config) { c.CloudDrive2.RootMappings[0].RemotePath = "115open" }},
		{"gdrive重复local_path", func(c *Config) {
			c.GDrive.RootMappings = []GDriveRootMapping{
				{ID: "g1", LocalPath: "/gd/a", FolderPath: "/A"},
				{ID: "g2", LocalPath: "/gd/a/", FolderPath: "/B"},
			}
		}},
		{"rclone重复local_path", func(c *Config) {
			c.Rclone.RootMappings = append(c.Rclone.RootMappings, RcloneRootMapping{
				ID: "rc-dup", LocalPath: "/rclone/media/", RemoteName: "gd2", RemotePath: "/Other",
			})
		}},
		{"openlist重复local_path", func(c *Config) {
			c.OpenList.RootMappings = append(c.OpenList.RootMappings, OpenListRootMapping{
				ID: "ol-dup", LocalPath: "/openlist/115/", RemotePath: "/Other",
			})
		}},
		{"cd2重复local_path", func(c *Config) {
			c.CloudDrive2.RootMappings = append(c.CloudDrive2.RootMappings, CloudDrive2RootMapping{
				ID: "cd2-dup", LocalPath: "/cd2/115/", RemotePath: "/Other",
			})
		}},
	}
	for _, bc := range badCases {
		cp := cfg.Clone()
		bc.mod(&cp)
		if err := cp.Validate(); err == nil {
			t.Errorf("非法配置场景 %q 应校验失败", bc.name)
		}
	}

	// RemoteSecrets 0600 落盘与 PurgeAll 清理
	ss := NewSecretStore(t.TempDir())
	wantSec := RemoteSecrets{
		RclonePassword:      "rp",
		OpenListPassword:    "op",
		OpenListToken:       "ot",
		CloudDrive2Password: "cp",
		CloudDrive2Token:    "ct",
	}
	if err := ss.SaveRemoteSecrets(wantSec); err != nil {
		t.Fatalf("SaveRemoteSecrets 失败: %v", err)
	}
	fi, err := os.Stat(ss.remoteSecretsPath())
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("remote_secrets.json 权限应为 0600: fi=%v err=%v", fi, err)
	}
	gotSec, err := ss.LoadRemoteSecrets()
	if err != nil || gotSec != wantSec {
		t.Fatalf("LoadRemoteSecrets=%+v want=%+v err=%v", gotSec, wantSec, err)
	}
	if err := ss.PurgeAll(); err != nil {
		t.Fatal(err)
	}
	if gotSec, err := ss.LoadRemoteSecrets(); err != nil || gotSec != (RemoteSecrets{}) {
		t.Fatalf("PurgeAll 后 RemoteSecrets 应为空: %+v err=%v", gotSec, err)
	}

	// CleanRemotePosixPath 与 Normalize 必须完整保留远端目录段首尾空格
	spaced := Default()
	spaced.Rclone.RootMappings = []RcloneRootMapping{{LocalPath: "/rc/s", RemoteName: "gd", RemotePath: "/Media /"}}
	spaced.OpenList.RootMappings = []OpenListRootMapping{{LocalPath: "/ol/s", RemotePath: "/ 115 /Sub /"}}
	spaced.CloudDrive2.RootMappings = []CloudDrive2RootMapping{{LocalPath: "/cd2/s", RemotePath: "/115open /"}}
	spaced.Normalize()
	if spaced.Rclone.RootMappings[0].RemotePath != "/Media " ||
		spaced.OpenList.RootMappings[0].RemotePath != "/ 115 /Sub " ||
		spaced.CloudDrive2.RootMappings[0].RemotePath != "/115open " {
		t.Fatalf("远端路径首尾空格不应被 TrimSpace 改写: rc=%q ol=%q cd2=%q",
			spaced.Rclone.RootMappings[0].RemotePath,
			spaced.OpenList.RootMappings[0].RemotePath,
			spaced.CloudDrive2.RootMappings[0].RemotePath,
		)
	}

	// 负数 MaxRetries 回落默认值 3，0 保留为显式不重试
	neg := Default()
	neg.Rclone.MaxRetries = -1
	neg.OpenList.MaxRetries = -2
	neg.CloudDrive2.MaxRetries = 0
	neg.Normalize()
	if neg.Rclone.MaxRetries != DefaultDirectMaxRetries || neg.OpenList.MaxRetries != DefaultDirectMaxRetries || neg.CloudDrive2.MaxRetries != 0 {
		t.Fatalf("MaxRetries 负数回落或 0 保留异常: rc=%d ol=%d cd2=%d", neg.Rclone.MaxRetries, neg.OpenList.MaxRetries, neg.CloudDrive2.MaxRetries)
	}
}

func TestTaskConfigMetadataAndSubtitleSplitMigration(t *testing.T) {
	// 1. 旧版配置（无 sync_subtitles 字段）且 metadata_extensions 含混合扩展名：自动拆出字幕并继承 mode
	legacyMixed := map[string]any{
		"enabled": true,
		"tasks": []any{
			map[string]any{
				"id":                  "t-legacy-mixed",
				"name":                "LegacyMixed",
				"enabled":             true,
				"source_type":         "local",
				"src":                 "/data/src",
				"dst":                 "/data/dst",
				"sync_metadata":       true,
				"metadata_extensions": []any{".nfo", ".jpg", ".srt", ".ass"},
				"metadata_mode":       "symlink",
			},
		},
	}
	cfgMixed := FromMap(legacyMixed)
	tk := cfgMixed.Tasks[0]
	if !tk.SyncMetadata || !tk.SyncSubtitles {
		t.Fatalf("旧混合配置迁移后应同时开启元数据与字幕: meta=%v sub=%v", tk.SyncMetadata, tk.SyncSubtitles)
	}
	if tk.MetadataMode != MetadataModeSymlink || tk.SubtitleMode != MetadataModeSymlink {
		t.Fatalf("旧混合配置应继承 symlink 模式: meta=%s sub=%s", tk.MetadataMode, tk.SubtitleMode)
	}
	if len(tk.MetadataExtensions) != 2 || tk.MetadataExtensions[0] != ".nfo" || tk.MetadataExtensions[1] != ".jpg" {
		t.Fatalf("旧混合配置元数据扩展名拆分错误: %v", tk.MetadataExtensions)
	}
	if len(tk.SubtitleExtensions) != 2 || tk.SubtitleExtensions[0] != ".srt" || tk.SubtitleExtensions[1] != ".ass" {
		t.Fatalf("旧混合配置字幕扩展名拆分错误: %v", tk.SubtitleExtensions)
	}

	// 2. 旧版配置仅启用且 metadata_extensions 为空（使用旧默认合集）：自动开启两者并填入各自默认值
	legacyDefault := map[string]any{
		"enabled": true,
		"tasks": []any{
			map[string]any{
				"id":            "t-legacy-default",
				"name":          "LegacyDefault",
				"enabled":       true,
				"source_type":   "openlist",
				"src":           "/ol/src",
				"dst":           "/ol/dst",
				"sync_metadata": true,
				"metadata_mode": "copy",
			},
		},
	}
	cfgDef := FromMap(legacyDefault)
	tkDef := cfgDef.Tasks[0]
	if !tkDef.SyncMetadata || !tkDef.SyncSubtitles {
		t.Fatalf("旧默认合集配置迁移后应同时开启元数据与字幕: %+v", tkDef)
	}
	if len(tkDef.MetadataExtensions) != len(DefaultMetadataExtensions) || len(tkDef.SubtitleExtensions) != len(DefaultSubtitleExtensions) {
		t.Fatalf("旧默认合集扩展名拆分错误: meta=%v sub=%v", tkDef.MetadataExtensions, tkDef.SubtitleExtensions)
	}

	// 3. 旧版配置明确仅配置 .nfo/.jpg：不应自动开启字幕
	legacyMetaOnly := map[string]any{
		"enabled": true,
		"tasks": []any{
			map[string]any{
				"id":                  "t-legacy-meta",
				"name":                "LegacyMetaOnly",
				"enabled":             true,
				"source_type":         "local",
				"src":                 "/data/src",
				"dst":                 "/data/dst",
				"sync_metadata":       true,
				"metadata_extensions": []any{".nfo", ".jpg"},
			},
		},
	}
	tkMetaOnly := FromMap(legacyMetaOnly).Tasks[0]
	if !tkMetaOnly.SyncMetadata || tkMetaOnly.SyncSubtitles {
		t.Fatalf("仅配置 .nfo/.jpg 的旧任务不应自动开启字幕: meta=%v sub=%v", tkMetaOnly.SyncMetadata, tkMetaOnly.SyncSubtitles)
	}

	// 4. 旧版配置明确仅配置 .srt：应迁入字幕分组且关闭元数据分组
	legacySubOnly := map[string]any{
		"enabled": true,
		"tasks": []any{
			map[string]any{
				"id":                  "t-legacy-sub",
				"name":                "LegacySubOnly",
				"enabled":             true,
				"source_type":         "local",
				"src":                 "/data/src",
				"dst":                 "/data/dst",
				"sync_metadata":       true,
				"metadata_extensions": []any{".srt"},
				"metadata_mode":       "symlink",
			},
		},
	}
	tkSubOnly := FromMap(legacySubOnly).Tasks[0]
	if tkSubOnly.SyncMetadata || !tkSubOnly.SyncSubtitles || tkSubOnly.SubtitleMode != MetadataModeSymlink {
		t.Fatalf("仅配置 .srt 的旧任务应迁入字幕分组: %+v", tkSubOnly)
	}

	// 5. 新版显式配置（含 sync_subtitles 字段）：严格按配置保留，不触发旧迁移
	explicitNew := map[string]any{
		"enabled": true,
		"tasks": []any{
			map[string]any{
				"id":                  "t-new",
				"name":                "ExplicitNew",
				"enabled":             true,
				"source_type":         "clouddrive2",
				"src":                 "/cd2/src",
				"dst":                 "/cd2/dst",
				"sync_metadata":       true,
				"metadata_extensions": []any{".nfo", ".jpg"},
				"metadata_mode":       "copy",
				"sync_subtitles":      true,
				"subtitle_extensions": []any{".srt", ".ass"},
				"subtitle_mode":       "symlink",
			},
		},
	}
	tkNew := FromMap(explicitNew).Tasks[0]
	if !tkNew.SyncMetadata || tkNew.MetadataMode != MetadataModeCopy ||
		!tkNew.SyncSubtitles || tkNew.SubtitleMode != MetadataModeSymlink {
		t.Fatalf("新版显式配置被意外改写: %+v", tkNew)
	}
	cloned := FromMap(explicitNew).Clone()
	cloned.Tasks[0].SubtitleExtensions[0] = ".vtt"
	if tkNew.SubtitleExtensions[0] != ".srt" {
		t.Fatal("Clone 未深拷贝 SubtitleExtensions")
	}

	// 6. 同时开启元数据与字幕且扩展名重叠时 Validate 应报错；仅开启其中一项时不误报
	overlapCfg := FromMap(explicitNew)
	overlapCfg.Tasks[0].MetadataExtensions = []string{".nfo", ".srt"}
	overlapCfg.Tasks[0].SubtitleExtensions = []string{".srt", ".ass"}
	if err := overlapCfg.Validate(); err == nil || !strings.Contains(err.Error(), ".srt") {
		t.Fatalf("元数据与字幕扩展名重叠时应拒绝保存并指出冲突扩展名，实际 err=%v", err)
	}
	overlapCfg.Tasks[0].SyncSubtitles = false
	if err := overlapCfg.Validate(); err != nil {
		t.Fatalf("仅开启元数据同步时不应因默认字幕扩展名误报重叠: %v", err)
	}
}
