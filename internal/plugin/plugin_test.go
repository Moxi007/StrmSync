package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk/conformance"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/store"
)

func configToMap(t *testing.T, cfg config.Config) map[string]any {
	t.Helper()
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("配置序列化失败: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("配置转换失败: %v", err)
	}
	return m
}

func newTestPlugin(t *testing.T, cfg config.Config, host *pluginsdk.HostClient) *Plugin {
	t.Helper()
	cfg.Normalize()
	p := &Plugin{
		cfg:       config.Default(),
		log:       pluginsdk.NewLogger(io.Discard),
		startedAt: time.Now(),
	}
	dataDir := filepath.Join(t.TempDir(), "data")
	_, err := p.Init(context.Background(), host, pluginsdk.InitRequest{
		PluginID:         "StrmSync",
		StorageNamespace: "StrmSync",
		Superuser:        "admin",
		CoreVersion:      "v2.0.0-go",
		DataDir:          dataDir,
		TempDir:          t.TempDir(),
		Config:           configToMap(t, cfg),
	})
	if err != nil {
		t.Fatalf("初始化插件失败: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop(context.Background()) })
	return p
}

func writeHostJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func startMockHost(t *testing.T, dirs []pluginsdk.DirectoryMapping) *pluginsdk.HostClient {
	t.Helper()
	dir, err := os.MkdirTemp("", "strmsync-host-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"directories": dirs})
	})
	mux.HandleFunc("/host/v1/transfer/history", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"items": []any{}, "last_id": 0, "has_more": false})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/config", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	return pluginsdk.NewHostClient(sock, "host-token")
}

func TestCoexistenceConflictCheckAndHostIntercept(t *testing.T) {
	direct := []pluginsdk.DirectoryMapping{{
		Name: "115影视", Storage: "u115", LibraryStorage: "u115", StrmPath: "/mnt/native/strm",
	}}
	task := func(dst string) config.TaskConfig {
		return config.TaskConfig{
			ID: "t-conf", Name: "冲突测试", Enabled: true, SourceType: config.SourceTypeLocal,
			Src: "/data/src", Dst: dst, Mode: config.ModeLocal,
		}
	}
	if conflicts := CheckHostDirConflicts([]config.TaskConfig{task("/mnt/native/strm")}, direct); len(conflicts) != 1 {
		t.Fatalf("相同输出目录应冲突: %+v", conflicts)
	}
	if conflicts := CheckHostDirConflicts([]config.TaskConfig{task("/mnt/native/strm/Movies")}, direct); len(conflicts) != 1 {
		t.Fatalf("嵌套输出目录应冲突: %+v", conflicts)
	}
	if conflicts := CheckHostDirConflicts([]config.TaskConfig{task("/mnt/native")}, direct); len(conflicts) != 1 {
		t.Fatalf("父目录应冲突: %+v", conflicts)
	}
	if conflicts := CheckHostDirConflicts([]config.TaskConfig{task("/mnt/native/strm2")}, direct); len(conflicts) != 0 {
		t.Fatalf("/strm2 不应误判与 /strm 冲突: %+v", conflicts)
	}
	if !isNativeCloudStorage("u115") || !isNativeCloudStorage("139") || isNativeCloudStorage("local") {
		t.Fatal("原生云盘识别错误")
	}

	// 通过真实 HostClient Unix Socket 验证 ListDirectories 拦截重叠输出目录
	host := startMockHost(t, direct)
	base := config.Default()
	base.Enabled = true
	p := newTestPlugin(t, base, host)
	ctx := context.Background()

	overlap := config.Default()
	overlap.Enabled = true
	overlap.Tasks = []config.TaskConfig{task("/mnt/native/strm/sub")}
	if err := p.applyNewConfig(ctx, overlap); err == nil || !strings.Contains(err.Error(), "冲突") {
		t.Fatalf("applyNewConfig 应被 ListDirectories 冲突拦截: %v", err)
	}
	if len(p.getConfig().Tasks) != 0 {
		t.Fatalf("冲突配置不应生效: %+v", p.getConfig().Tasks)
	}

	okCfg := config.Default()
	okCfg.Enabled = true
	okCfg.Tasks = []config.TaskConfig{task("/mnt/native/strm-sync")}
	if err := p.applyNewConfig(ctx, okCfg); err != nil {
		t.Fatalf("非冲突配置应保存成功: %v", err)
	}
	if got := p.getConfig(); len(got.Tasks) != 1 || got.Tasks[0].Dst != "/mnt/native/strm-sync" {
		t.Fatalf("配置未生效: %+v", got.Tasks)
	}
}

func TestTransferCompleteMediaScrapedAndFileDeletedEvents(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	videoDir := filepath.Join(src, "Movies")
	if err := os.MkdirAll(videoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	videoPath := filepath.Join(videoDir, "Test Movie (2024).mkv")
	if err := os.WriteFile(videoPath, []byte("video-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Enabled = true
	cfg.MediaRefresh.Enabled = false
	cfg.Tasks = []config.TaskConfig{{
		ID:                 "task-ev",
		Name:               "本地事件任务",
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                src,
		Dst:                dst,
		Mode:               config.ModeLocal,
		Extensions:         []string{".mkv", ".mp4"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo", ".jpg"},
		MetadataMode:       config.MetadataModeCopy,
		GC: config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
			MissThreshold:         1,
			MaxDeleteRatio:        0.5,
		},
	}}
	p := newTestPlugin(t, cfg, startMockHost(t, nil))
	strmPath := filepath.Join(dst, "Movies", "Test Movie (2024).strm")

	// 原生 u115 / u139 记录必须跳过，不生成 STRM
	for _, storage := range []string{"u115", "u139"} {
		if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
			Type: pluginsdk.EventTransferComplete,
			Payload: map[string]any{
				"transfer_id":  1,
				"dest_storage": storage,
				"dest_path":    videoPath,
			},
		}); err != nil {
			t.Fatalf("处理 %s 事件失败: %v", storage, err)
		}
		if _, err := os.Stat(strmPath); !os.IsNotExist(err) {
			t.Fatalf("原生存储 %s 不应生成 STRM: %v", storage, err)
		}
	}

	// 挂载盘记录命中本地任务，秒级生成 STRM 并写入索引
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type: pluginsdk.EventTransferComplete,
		Payload: map[string]any{
			"transfer_id":  2,
			"dest_storage": "rclone",
			"dest_path":    videoPath,
		},
	}); err != nil {
		t.Fatalf("处理 transfer.complete 失败: %v", err)
	}
	raw, err := os.ReadFile(strmPath)
	if err != nil {
		t.Fatalf("未生成 STRM: %v", err)
	}
	if string(raw) != videoPath {
		t.Fatalf("STRM 内容错误: %q, want %q", raw, videoPath)
	}
	rec, err := p.getStore().GetFile(ctx, "task-ev", videoPath)
	if err != nil || rec == nil || rec.StrmPath != strmPath {
		t.Fatalf("索引记录未写入: %+v err=%v", rec, err)
	}

	// media.scraped：补同步伴生 NFO
	nfoPath := filepath.Join(videoDir, "Test Movie (2024).nfo")
	if err := os.WriteFile(nfoPath, []byte("<movie/>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type:    pluginsdk.EventMediaScraped,
		Payload: map[string]any{"target_path": videoPath},
	}); err != nil {
		t.Fatalf("处理 media.scraped 失败: %v", err)
	}
	dstNfo := filepath.Join(dst, "Movies", "Test Movie (2024).nfo")
	nfoRaw, err := os.ReadFile(dstNfo)
	if err != nil || string(nfoRaw) != "<movie/>" {
		t.Fatalf("伴生 NFO 未同步: content=%q err=%v", nfoRaw, err)
	}

	// download.file_deleted（原生存储跳过，挂载盘命中删除）
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type: pluginsdk.EventDownloadFileDeleted,
		Payload: map[string]any{
			"storage": "u115",
			"dest":    videoPath,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(strmPath); err != nil {
		t.Fatalf("原生存储删除事件不应清理本地 STRM: %v", err)
	}
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type: pluginsdk.EventDownloadFileDeleted,
		Payload: map[string]any{
			"storage": "local",
			"dest":    videoPath,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(strmPath); !os.IsNotExist(err) {
		t.Fatalf("download.file_deleted 应删除 STRM: %v", err)
	}
	if _, err := os.Stat(dstNfo); !os.IsNotExist(err) {
		t.Fatalf("download.file_deleted 应联动清理伴生文件: %v", err)
	}
	if rec, _ := p.getStore().GetFile(ctx, "task-ev", videoPath); rec != nil {
		t.Fatalf("删除后索引应移除: %+v", rec)
	}
}

func TestDynamicCronReportingAndConfigUpdate(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Enabled = true
	cfg.EventSync.OnTransferComplete = true
	cfg.Tasks = []config.TaskConfig{
		{
			ID: "task-cron", Name: "定时任务", Enabled: true, SourceType: config.SourceTypeLocal,
			Src: "/data/src-a", Dst: "/data/dst-a", Mode: config.ModeLocal, Schedule: "*/5 * * * *",
		},
		{
			ID: "task-nosched", Name: "无定时任务", Enabled: true, SourceType: config.SourceTypeLocal,
			Src: "/data/src-b", Dst: "/data/dst-b", Mode: config.ModeLocal,
		},
		{
			ID: "task-disabled", Name: "禁用任务", Enabled: false, SourceType: config.SourceTypeLocal,
			Src: "/data/src-c", Dst: "/data/dst-c", Mode: config.ModeLocal, Schedule: "0 0 * * *",
		},
	}
	p := newTestPlugin(t, cfg, startMockHost(t, nil))

	enabled, _, crons := p.RuntimeStatus(ctx)
	if !enabled {
		t.Fatal("RuntimeStatus enabled 应为 true")
	}
	if len(crons) != 2 {
		t.Fatalf("应上报 2 个 Cron（补拉 + 单任务），实际: %+v", crons)
	}
	foundCatchup, foundTask := false, false
	for _, c := range crons {
		switch c.ID {
		case cronIDCatchupTransfers:
			foundCatchup = c.Expr == "*/15 * * * *"
		case "task:task-cron":
			foundTask = c.Expr == "*/5 * * * *" && strings.Contains(c.Description, "local")
		default:
			t.Fatalf("上报了非预期 Cron: %+v", c)
		}
	}
	if !foundCatchup || !foundTask {
		t.Fatalf("动态 Cron 内容错误: %+v", crons)
	}

	// 关闭 transfer 事件同步后不再上报补拉 Cron
	next := p.getConfig()
	next.EventSync.OnTransferComplete = false
	if err := p.applyNewConfig(ctx, next); err != nil {
		t.Fatalf("applyNewConfig 失败: %v", err)
	}
	_, _, crons = p.RuntimeStatus(ctx)
	if len(crons) != 1 || crons[0].ID != "task:task-cron" {
		t.Fatalf("关闭补拉后 Cron 应仅剩任务计划: %+v", crons)
	}

	// 未知 Cron Job 事件应安全忽略
	if err := p.OnCron(ctx, "unknown_job"); err != nil {
		t.Fatalf("未知 Cron Job 不应报错: %v", err)
	}
}

func doProxy(p *Plugin, method, path string, body any) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			reader = strings.NewReader(v)
		default:
			raw, _ := json.Marshal(body)
			reader = bytes.NewReader(raw)
		}
	}
	req := httptest.NewRequest(method, path, reader)
	if reader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	p.ServeProxyHTTP(rec, req)
	return rec
}

func decodeAPI(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int) map[string]any {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("HTTP 状态=%d, want %d, body=%s", rec.Code, wantStatus, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("响应 JSON 解析失败: %v body=%s", err, rec.Body.String())
	}
	return out
}

func TestHTTPProxyEndpoints(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := filepath.Join(t.TempDir(), "strm")

	cfg := config.Default()
	cfg.Enabled = true
	cfg.MediaRefresh.Enabled = false
	cfg.EventSync.OnTransferComplete = false
	p := newTestPlugin(t, cfg, startMockHost(t, nil))

	// /ping
	resp := decodeAPI(t, doProxy(p, http.MethodGet, "/ping", nil), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("/ping 响应异常: %v", resp)
	}

	// GET /config
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/config", nil), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("GET /config 响应异常: %v", resp)
	}

	// PUT /config：保存任务与 GDrive 客户端密钥（密钥隔离落盘并脱敏）
	next := config.Default()
	next.Enabled = true
	next.MediaRefresh.Enabled = false
	next.GDrive.Enabled = true
	next.GDrive.ClientID = "client-xyz"
	next.GDrive.ClientSecretInput = "topsecret-value"
	next.Tasks = []config.TaskConfig{{
		ID: "task-http", Name: "HTTP任务", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: srcDir, Dst: dstDir, Mode: config.ModeLocal,
	}}
	putRec := doProxy(p, http.MethodPut, "/config", next)
	if putRec.Code != http.StatusOK {
		t.Fatalf("PUT /config 失败: %d %s", putRec.Code, putRec.Body.String())
	}
	if strings.Contains(putRec.Body.String(), "topsecret-value") {
		t.Fatalf("PUT /config 响应泄露密钥明文: %s", putRec.Body.String())
	}
	_ = decodeAPI(t, putRec, http.StatusOK)
	secret, err := p.secrets.LoadGDriveClientSecret()
	if err != nil || secret != "topsecret-value" {
		t.Fatalf("密钥未正确隔离落盘: secret=%q err=%v", secret, err)
	}
	if !p.getConfig().GDrive.HasClientSecret {
		t.Fatal("保存密钥后 HasClientSecret 应为 true")
	}
	if got := p.getConfig().GDrive.ClientSecretInput; got != "" {
		t.Fatalf("内存配置不应保留 client_secret 明文: %q", got)
	}

	// /paths/check
	resp = decodeAPI(t, doProxy(p, http.MethodPost, "/paths/check", map[string]any{"path": srcDir, "role": "src"}), http.StatusOK)
	data := resp["data"].(map[string]any)
	if data["ok"] != true || data["exists"] != true {
		t.Fatalf("/paths/check 源目录检查失败: %v", data)
	}
	resp = decodeAPI(t, doProxy(p, http.MethodPost, "/paths/check", map[string]any{"path": "/etc/strm", "role": "dst"}), http.StatusOK)
	data = resp["data"].(map[string]any)
	if data["ok"] != false || !strings.Contains(data["message"].(string), "受保护") {
		t.Fatalf("敏感目录检查应拒绝: %v", data)
	}

	// /gdrive/status、auth/url、auth/code、auth/revoke
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/gdrive/status", nil), http.StatusOK)
	data = resp["data"].(map[string]any)
	if data["configured"] != true || data["authorized"] != false {
		t.Fatalf("/gdrive/status 异常: %v", data)
	}
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/gdrive/auth/url", nil), http.StatusOK)
	data = resp["data"].(map[string]any)
	authURL, _ := data["auth_url"].(string)
	if !strings.Contains(authURL, "accounts.google.com") || !strings.Contains(authURL, "client_id=client-xyz") {
		t.Fatalf("/gdrive/auth/url 异常: %s", authURL)
	}
	rec := doProxy(p, http.MethodPost, "/gdrive/auth/code", map[string]any{})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("缺少授权码应返回 400，实际 %d", rec.Code)
	}
	decodeAPI(t, doProxy(p, http.MethodPost, "/gdrive/auth/revoke", nil), http.StatusOK)

	// /overview、/history、/host/directories
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/overview", nil), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("/overview 失败: %v", resp)
	}
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/history", nil), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("/history 失败: %v", resp)
	}
	resp = decodeAPI(t, doProxy(p, http.MethodGet, "/host/directories", nil), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("/host/directories 失败: %v", resp)
	}

	// /tasks/{id}/run（dry_run）
	resp = decodeAPI(t, doProxy(p, http.MethodPost, "/tasks/task-http/run", map[string]any{"dry_run": true}), http.StatusOK)
	if resp["success"] != true {
		t.Fatalf("任务触发失败: %v", resp)
	}
	if mgr := p.getManager(); mgr != nil {
		mgr.StopTask("task-http")
	}

	// 未知路由返回 404
	rec = doProxy(p, http.MethodGet, "/unknown", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("未知路由应返回 404，实际 %d", rec.Code)
	}
}

func TestConformanceRunRealBinary(t *testing.T) {
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	manifestSrc := filepath.Join(repoRoot, "manifest.yaml")
	if _, err := os.Stat(manifestSrc); err != nil {
		t.Fatalf("未找到 manifest.yaml: %v", err)
	}

	plugDir := t.TempDir()
	binPath := filepath.Join(plugDir, "strmsync")

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "./cmd/strmsync")
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("编译当前架构插件二进制失败: %v\n%s", err, string(out))
	}

	manifestRaw, err := os.ReadFile(manifestSrc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plugDir, "manifest.yaml"), manifestRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"ui/dist/index.mjs", "ui/dist/style.css"} {
		full := filepath.Join(plugDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("/* conformance stub */"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	report := conformance.Assert(t, plugDir, conformance.Options{
		CoreVersion:  "v2.0.0-go",
		StartTimeout: 15 * time.Second,
	})
	if !report.Passed || len(report.Checks) == 0 {
		raw, _ := json.MarshalIndent(report, "", "  ")
		t.Fatalf("一致性报告未通过:\n%s", raw)
	}
	required := []string{"manifest_validate", "core_version_compat", "binary_present", "health_handshake", "token_auth_guard", "init_handshake", "ui_schema", "http_proxy", "event_receive", "stdin_eof_exit"}
	seen := make(map[string]bool, len(report.Checks))
	for _, c := range report.Checks {
		seen[c.Name] = c.Passed
	}
	for _, name := range required {
		if !seen[name] {
			raw, _ := json.MarshalIndent(report, "", "  ")
			t.Fatalf("一致性检查项 %s 未通过:\n%s", name, raw)
		}
	}
}

func TestFailClosedConflictCheckOnHostError(t *testing.T) {
	dir, err := os.MkdirTemp("", "strmsync-failhost-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusForbidden, map[string]any{"success": false, "message": "missing storage:read"})
	})
	mux.HandleFunc("/host/v1/transfer/history", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"items": []any{}, "last_id": 0, "has_more": false})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	host := pluginsdk.NewHostClient(sock, "host-token")

	srcDir := t.TempDir()
	dstDir := filepath.Join(t.TempDir(), "strm")
	base := config.Default()
	base.Enabled = true
	base.EventSync.OnTransferComplete = false
	p := newTestPlugin(t, base, host)

	// 1. applyNewConfig 在宿主 ListDirectories 失败时必须 fail-closed 拒绝保存任务
	next := config.Default()
	next.Enabled = true
	next.Tasks = []config.TaskConfig{{
		ID: "t-fc", Name: "FailClosed", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: srcDir, Dst: dstDir, Mode: config.ModeLocal,
	}}
	if err := p.applyNewConfig(context.Background(), next); err == nil || !strings.Contains(err.Error(), "冲突校验") {
		t.Fatalf("宿主目录查询失败时应拒绝保存配置，实际 err=%v", err)
	}

	// 2. checkTaskConflictAgainstHost 同样必须 fail-closed
	if err := p.checkTaskConflictAgainstHost(context.Background(), &next.Tasks[0]); err == nil || !strings.Contains(err.Error(), "冲突校验") {
		t.Fatalf("宿主目录查询失败时执行冲突校验应拦截，实际 err=%v", err)
	}

	// 3. /paths/check role=dst 必须返回 ok=false
	resp := decodeAPI(t, doProxy(p, http.MethodPost, "/paths/check", map[string]any{"path": dstDir, "role": "dst"}), http.StatusOK)
	data := resp["data"].(map[string]any)
	if data["ok"] != false {
		t.Fatalf("宿主目录查询失败时 /paths/check dst 不应放行: %v", data)
	}
}

func TestTransferCursorTailAnchorAndFailureNoAdvance(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	okFile := filepath.Join(src, "ok.mkv")
	okFile2 := filepath.Join(src, "ok2.mkv")
	missingFile := filepath.Join(src, "missing.mkv")
	if err := os.WriteFile(okFile, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(okFile2, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}

	dir, err := os.MkdirTemp("", "strmsync-cursor-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}

	var historyItems = []pluginsdk.TransferHistoryEntry{
		{ID: 1, DestStorage: "local", DestPath: okFile, Status: true},
		{ID: 120, DestStorage: "local", DestPath: okFile, Status: true},
	}
	var savedCursor int64
	var cursorSaved bool

	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"directories": []any{}})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": cursorSaved, "value": savedCursor})
			return
		}
		var body struct {
			Value int64 `json:"value"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		savedCursor = body.Value
		cursorSaved = true
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/transfer/history", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("page") == "1" && q.Get("count") == "1" {
			// 模拟宿主按 id DESC 返回尾部最新一条
			latest := historyItems[len(historyItems)-1]
			writeHostJSON(w, http.StatusOK, pluginsdk.TransferHistoryPage{
				Items: []pluginsdk.TransferHistoryEntry{latest}, Total: len(historyItems), Page: 1, Count: 1,
			})
			return
		}
		var since int64
		if s := q.Get("since_id"); s != "" {
			for _, ch := range s {
				if ch >= '0' && ch <= '9' {
					since = since*10 + int64(ch-'0')
				}
			}
		}
		var out []pluginsdk.TransferHistoryEntry
		for _, it := range historyItems {
			if it.ID > since {
				out = append(out, it)
			}
		}
		writeHostJSON(w, http.StatusOK, pluginsdk.TransferHistoryPage{Items: out})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	host := pluginsdk.NewHostClient(sock, "host-token")

	cfg := config.Default()
	cfg.Enabled = true
	cfg.EventSync.OnTransferComplete = false // 禁用 Init 异步补拉，测试中显式调用
	cfg.MediaRefresh.Enabled = false
	cfg.Tasks = []config.TaskConfig{{
		ID: "task-cur", Name: "Cursor", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: src, Dst: dst, Mode: config.ModeLocal, Extensions: []string{".mkv"},
	}}
	p := newTestPlugin(t, cfg, host)
	cfg.EventSync.OnTransferComplete = true
	p.mu.Lock()
	p.cfg = cfg
	p.mu.Unlock()

	// 1. 首次初始化直接锚定到尾部 120，不重放旧历史
	if n := p.catchupTransfers(ctx); n != 0 {
		t.Fatalf("首次锚定不应重放旧记录，n=%d", n)
	}
	if p.lastTransferID != 120 || !p.cursorInitialized {
		t.Fatalf("应直接锚定至 120，实际 id=%d init=%v", p.lastTransferID, p.cursorInitialized)
	}

	// 2. 新增 121(成功)、122(文件缺失失败)、123(成功) -> 游标应推进到 121 并在 122 停止，确保下轮重试
	historyItems = append(historyItems,
		pluginsdk.TransferHistoryEntry{ID: 121, DestStorage: "local", DestPath: okFile, Status: true},
		pluginsdk.TransferHistoryEntry{ID: 122, DestStorage: "local", DestPath: missingFile, Status: true},
		pluginsdk.TransferHistoryEntry{ID: 123, DestStorage: "local", DestPath: okFile2, Status: true},
	)
	if n := p.catchupTransfers(ctx); n != 1 {
		t.Fatalf("应在 122 处中止，仅处理 1 条，实际 n=%d", n)
	}
	if p.lastTransferID != 121 {
		t.Fatalf("122 失败时游标不得越过 121，实际 %d", p.lastTransferID)
	}

	// 3. 乱序实时事件 123 到达：虽然会立刻写出 ok2.strm，但游标不得跳越失败的 122
	if err := p.handleTransferComplete(ctx, map[string]any{
		"transfer_id": 123, "dest_storage": "local", "dest_path": okFile2,
	}); err != nil {
		t.Fatal(err)
	}
	if p.lastTransferID != 121 {
		t.Fatalf("乱序大 ID 实时事件不得跳过未完成的 122，实际游标 %d", p.lastTransferID)
	}

	// 4. 补齐 122 对应源文件后，再次补拉应顺利推进到 123
	if err := os.WriteFile(missingFile, []byte("v-fixed"), 0o644); err != nil {
		t.Fatal(err)
	}
	if n := p.catchupTransfers(ctx); n != 2 {
		t.Fatalf("重试应处理 122 和 123，实际 n=%d", n)
	}
	if p.lastTransferID != 123 {
		t.Fatalf("重试成功后游标应推进到 123，实际 %d", p.lastTransferID)
	}
}

func TestUnindexedFileDeletedDoesNotDeleteStrm(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	manualStrm := filepath.Join(dst, "Manual.strm")
	if err := os.WriteFile(manualStrm, []byte("/manual/Manual.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Enabled = true
	cfg.MediaRefresh.Enabled = false
	cfg.Tasks = []config.TaskConfig{{
		ID: "task-unidx", Name: "Unindexed", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: src, Dst: dst, Mode: config.ModeLocal,
		GC: config.GCConfig{DeleteInvalidStrm: true, MissThreshold: 1, MaxDeleteRatio: 0.5},
	}}
	cfg.EventSync.OnTransferComplete = false
	p := newTestPlugin(t, cfg, startMockHost(t, nil))

	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type:    pluginsdk.EventDownloadFileDeleted,
		Payload: map[string]any{"storage": "local", "dest": filepath.Join(src, "Manual.jpg")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(manualStrm); err != nil {
		t.Fatalf("未索引图片删除事件不应误删 Manual.strm: %v", err)
	}
}

func TestNilHostFailsClosedOnConflictChecks(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	base := config.Default()
	base.Enabled = true
	p := newTestPlugin(t, base, nil)

	next := config.Default()
	next.Enabled = true
	next.Tasks = []config.TaskConfig{{
		ID: "t-nil", Name: "NilHost", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: src, Dst: dst, Mode: config.ModeLocal,
	}}
	if err := p.applyNewConfig(ctx, next); err == nil || !strings.Contains(err.Error(), "冲突校验") {
		t.Fatalf("host==nil 时保存任务配置必须 fail-closed，实际 err=%v", err)
	}
	if err := p.checkTaskConflictAgainstHost(ctx, &next.Tasks[0]); err == nil || !strings.Contains(err.Error(), "冲突校验") {
		t.Fatalf("host==nil 时执行冲突校验必须 fail-closed，实际 err=%v", err)
	}
	resp := decodeAPI(t, doProxy(p, http.MethodPost, "/paths/check", map[string]any{"path": dst, "role": "dst"}), http.StatusOK)
	data := resp["data"].(map[string]any)
	if data["ok"] != false {
		t.Fatalf("host==nil 时 /paths/check dst 必须拒绝放行: %v", data)
	}
}

func TestConfigSaveFailurePreservesOldIndexAndSecret(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "strmsync-cfgsavefail-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	var mu sync.Mutex
	failSave := false
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"directories": []any{}})
	})
	mux.HandleFunc("/host/v1/config", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		shouldFail := failSave
		mu.Unlock()
		if shouldFail {
			writeHostJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "message": "save boom"})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	host := pluginsdk.NewHostClient(sock, "host-token")

	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	initCfg := config.Default()
	initCfg.Enabled = true
	initCfg.EventSync.OnTransferComplete = false
	initCfg.Tasks = []config.TaskConfig{{
		ID: "task-keep", Name: "Keep", Enabled: true, SourceType: config.SourceTypeLocal,
		Src: src, Dst: dst, Mode: config.ModeLocal,
	}}
	p := newTestPlugin(t, initCfg, host)
	if err := p.secrets.SaveGDriveClientSecret("old-secret"); err != nil {
		t.Fatal(err)
	}
	if err := p.getStore().BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: "task-keep", SrcPath: filepath.Join(src, "a.mkv"), StrmPath: filepath.Join(dst, "a.strm"), LastSeen: 100,
	}}); err != nil {
		t.Fatal(err)
	}

	// 模拟删除任务 + 修改密钥时宿主 ConfigSave 失败
	mu.Lock()
	failSave = true
	mu.Unlock()
	next := config.Default()
	next.Enabled = true
	next.GDrive.ClientSecretInput = "new-secret-should-not-apply"
	next.Tasks = nil
	if err := p.applyNewConfig(ctx, next); err == nil {
		t.Fatal("宿主 ConfigSave 失败时 applyNewConfig 必须报错")
	}
	// 旧索引、旧密钥与旧任务配置都必须保持完整未被破坏
	if rec, _ := p.getStore().GetFile(ctx, "task-keep", filepath.Join(src, "a.mkv")); rec == nil {
		t.Fatal("ConfigSave 失败后旧任务索引不得被提前删除")
	}
	if sec, _ := p.secrets.LoadGDriveClientSecret(); sec != "old-secret" {
		t.Fatalf("ConfigSave 失败后旧密钥不得被覆盖，实际 %q", sec)
	}
	if len(p.getConfig().Tasks) != 1 {
		t.Fatalf("ConfigSave 失败后旧内存配置不得被修改: %+v", p.getConfig().Tasks)
	}
}

func TestReInitFlushesOldRefresherAndDataResetClearsKV(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "strmsync-reinit-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	var mu sync.Mutex
	var refreshedPaths []string
	var kvDeleted bool
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/mediaserver/refresh", func(w http.ResponseWriter, r *http.Request) {
		var req pluginsdk.MediaServerRefreshRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		refreshedPaths = append(refreshedPaths, req.Path)
		mu.Unlock()
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			mu.Lock()
			kvDeleted = true
			mu.Unlock()
			writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
			return
		}
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	host := pluginsdk.NewHostClient(sock, "host-token")

	cfg := config.Default()
	cfg.Enabled = true
	cfg.EventSync.OnTransferComplete = false
	cfg.MediaRefresh.Enabled = true
	cfg.MediaRefresh.DebounceSec = 60
	p := newTestPlugin(t, cfg, host)
	p.refresher.Add("/strm/PendingDir/movie.strm")

	// 重新 Init 应先排空旧 refresher 的待刷新目录，不得静默丢失
	if _, err := p.Init(ctx, host, pluginsdk.InitRequest{
		PluginID: "StrmSync", StorageNamespace: "StrmSync", CoreVersion: "v2.0.0-go",
		DataDir: p.dataDir, TempDir: p.tempDir, Config: configToMap(t, cfg),
	}); err != nil {
		t.Fatalf("重初始化失败: %v", err)
	}
	mu.Lock()
	gotRefreshed := append([]string(nil), refreshedPaths...)
	mu.Unlock()
	if len(gotRefreshed) != 1 || gotRefreshed[0] != "/strm/PendingDir" {
		t.Fatalf("重初始化前应排空旧刷新队列，实际刷新=%v", gotRefreshed)
	}

	// OnPluginDataReset 应同时清理本地库与宿主 KV 游标
	if _, err := p.OnPluginDataReset(ctx, pluginsdk.PluginDataResetRequest{ResetScope: "reset"}); err != nil {
		t.Fatalf("OnPluginDataReset 失败: %v", err)
	}
	mu.Lock()
	gotKVDel := kvDeleted
	mu.Unlock()
	if !gotKVDel {
		t.Fatal("OnPluginDataReset 应同步删除宿主 KV 中的 last_transfer_id")
	}
}

func TestInitAppliesOneShotSeedConfigAndRemovesSeedFile(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "strmsync-seed-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	var mu sync.Mutex
	var savedCfg map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"directories": []any{}})
	})
	mux.HandleFunc("/host/v1/config", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Config map[string]any `json:"config"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		savedCfg = body.Config
		mu.Unlock()
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})
	host := pluginsdk.NewHostClient(sock, "host-token")

	dataDir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join(dataDir, seedConfigFileName)
	seedJSON := `{
  "workers": 16,
  "gdrive": {
    "enabled": true,
    "client_id": "seed-client-id",
    "client_secret": "seed-secret-value",
    "redirect_url": "https://example.test/api/gdrive/auth/callback",
    "parallel_workers": 12,
    "root_mappings": [
      {"id": "rm1", "name": "DriveA", "local_path": "/rclone/DriveA/Media", "drive_name": "DriveA", "folder_path": "/Media"}
    ]
  },
  "tasks": [
    {"id": "task-seed-1", "name": "Media-A", "enabled": true, "source_type": "gdrive", "src": "/rclone/DriveA/Media", "dst": "/strm/Media-A", "mode": "local"}
  ]
}`
	if err := os.WriteFile(seedPath, []byte(seedJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	p := &Plugin{cfg: config.Default(), log: pluginsdk.NewLogger(io.Discard), startedAt: time.Now()}
	if _, err := p.Init(ctx, host, pluginsdk.InitRequest{
		PluginID: "StrmSync", StorageNamespace: "StrmSync", CoreVersion: "v2.0.0-go",
		DataDir: dataDir, TempDir: t.TempDir(), Config: map[string]any{},
	}); err != nil {
		t.Fatalf("Init 失败: %v", err)
	}
	defer func() { _ = p.Stop(ctx) }()

	if _, err := os.Stat(seedPath); !os.IsNotExist(err) {
		t.Fatalf("导入成功后应删除 seed_config.json，实际 err=%v", err)
	}
	got := p.getConfig()
	if got.Workers != 16 || !got.GDrive.Enabled || got.GDrive.ClientID != "seed-client-id" || !got.GDrive.HasClientSecret ||
		got.GDrive.RedirectURL != "https://example.test/api/gdrive/auth/callback" || len(got.GDrive.RootMappings) != 1 ||
		len(got.Tasks) != 1 || got.Tasks[0].Name != "Media-A" {
		t.Fatalf("导入后配置不完整: %+v", got)
	}
	sec, err := p.secrets.LoadGDriveClientSecret()
	if err != nil || sec != "seed-secret-value" {
		t.Fatalf("client_secret 未安全落盘: sec=%q err=%v", sec, err)
	}
	mu.Lock()
	rawSaved, _ := json.Marshal(savedCfg)
	mu.Unlock()
	if strings.Contains(string(rawSaved), "seed-secret-value") {
		t.Fatalf("写回宿主配置不得包含明文 client_secret: %s", string(rawSaved))
	}
}

func TestHTTPProxyImportGoogleCredentialsJSON(t *testing.T) {
	cfg := config.Default()
	cfg.Enabled = true
	cfg.EventSync.OnTransferComplete = false
	cfg.MediaRefresh.Enabled = false
	p := newTestPlugin(t, cfg, startMockHost(t, nil))

	// 导入桌面应用 OAuth JSON
	deskJSON := `{"installed":{"client_id":"desk-123.apps.googleusercontent.com","client_secret":"desk-secret-xyz","redirect_uris":["http://localhost"]}}`
	// 预置旧 Web OAuth 客户端与旧令牌（模拟真实切换场景）
	if err := p.secrets.SaveGDriveClientSecret("old-web-secret"); err != nil {
		t.Fatal(err)
	}
	tokenPath := p.secrets.GDriveTokenPath()
	if err := os.MkdirAll(filepath.Dir(tokenPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokenPath, []byte(`{"access_token":"old","refresh_token":"old-rt","expiry":"2099-01-01T00:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	oldCfg := p.getConfig()
	oldCfg.GDrive.Enabled = true
	oldCfg.GDrive.AuthType = config.GDriveAuthTypeOAuth
	oldCfg.GDrive.ClientID = "old-web-client.apps.googleusercontent.com"
	oldCfg.GDrive.RedirectURL = "https://old.example.com/callback"
	if err := p.applyNewConfig(context.Background(), oldCfg); err != nil {
		t.Fatalf("预置旧 Web OAuth 配置失败: %v", err)
	}
	if !p.getGDriveProvider().AuthStatus().Authorized {
		t.Fatal("预置旧令牌后应处于已授权态")
	}

	// 导入桌面应用 OAuth JSON：自动切到 http://localhost、清理旧 ClientID 令牌并直出新授权链接
	rec := doProxy(p, http.MethodPost, "/gdrive/credentials/import", map[string]any{"json": deskJSON})
	if rec.Code != http.StatusOK {
		t.Fatalf("导入 OAuth JSON 失败: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "desk-secret-xyz") {
		t.Fatalf("导入响应不得泄露明文 client_secret: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "redirect_uri=http%3A%2F%2Flocalhost") {
		t.Fatalf("导入桌面应用 OAuth JSON 应直接返回 http://localhost 授权链接: %s", rec.Body.String())
	}
	got := p.getConfig()
	if !got.GDrive.Enabled || got.GDrive.AuthType != config.GDriveAuthTypeOAuth ||
		got.GDrive.ClientID != "desk-123.apps.googleusercontent.com" ||
		got.GDrive.RedirectURL != "http://localhost" || !got.GDrive.HasClientSecret {
		t.Fatalf("导入 OAuth JSON 后配置错误: %+v", got.GDrive)
	}
	sec, err := p.secrets.LoadGDriveClientSecret()
	if err != nil || sec != "desk-secret-xyz" {
		t.Fatalf("密钥未安全落盘: sec=%q err=%v", sec, err)
	}
	if p.getGDriveProvider().AuthStatus().Authorized {
		t.Fatal("更换不同 Client ID 后应自动清理旧令牌并回到未授权态")
	}
	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Fatalf("更换不同 Client ID 后旧令牌文件应已从磁盘移除: %v", err)
	}
}

func TestGDriveMountedTaskRespondsToTransferScrapedAndDeleteEvents(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	videoDir := filepath.Join(src, "Anime")
	if err := os.MkdirAll(videoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	videoPath := filepath.Join(videoDir, "Show S01E01.mkv")
	if err := os.WriteFile(videoPath, []byte("mkv-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Enabled = true
	cfg.EventSync.OnTransferComplete = true
	cfg.EventSync.OnMediaScraped = true
	cfg.EventSync.OnFileDeleted = true
	cfg.MediaRefresh.Enabled = false
	cfg.Tasks = []config.TaskConfig{{
		ID:                 "task-gd-mount",
		Name:               "Media-A",
		Enabled:            true,
		SourceType:         config.SourceTypeGDrive,
		Src:                src,
		Dst:                dst,
		Mode:               config.ModeLocal,
		PathMappings:       []config.PathMapping{{From: src, To: "/Media-A"}},
		Extensions:         []string{".mkv"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
		MetadataMode:       config.MetadataModeCopy,
		GC: config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
			MissThreshold:         3,
			MaxDeleteRatio:        0.1,
		},
	}}
	p := newTestPlugin(t, cfg, startMockHost(t, nil))
	strmPath := filepath.Join(dst, "Anime", "Show S01E01.strm")

	// 1. transfer.complete 对本地挂载可达的 GDrive 任务秒级生成 STRM 并按 path_mappings 映射路径
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type:    pluginsdk.EventTransferComplete,
		Payload: map[string]any{"transfer_id": 10, "dest_storage": "local", "dest_path": videoPath},
	}); err != nil {
		t.Fatalf("transfer.complete 失败: %v", err)
	}
	raw, err := os.ReadFile(strmPath)
	if err != nil || string(raw) != "/Media-A/Anime/Show S01E01.mkv" {
		t.Fatalf("GDrive 挂载任务未秒级生成正确映射 STRM: raw=%q err=%v", string(raw), err)
	}

	// 2. media.scraped 同步补传伴生 NFO
	nfoPath := filepath.Join(videoDir, "Show S01E01.nfo")
	if err := os.WriteFile(nfoPath, []byte("<episodedetails/>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type:    pluginsdk.EventMediaScraped,
		Payload: map[string]any{"target_path": videoPath},
	}); err != nil {
		t.Fatalf("media.scraped 失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "Anime", "Show S01E01.nfo")); err != nil {
		t.Fatalf("GDrive 挂载任务未联动同步伴生 NFO: %v", err)
	}

	// 3. download.file_deleted 联动删除 STRM、伴生与索引
	if err := p.OnEvent(ctx, pluginsdk.PluginEvent{
		Type:    pluginsdk.EventDownloadFileDeleted,
		Payload: map[string]any{"storage": "local", "dest": videoPath},
	}); err != nil {
		t.Fatalf("download.file_deleted 失败: %v", err)
	}
	if _, err := os.Stat(strmPath); !os.IsNotExist(err) {
		t.Fatalf("GDrive 挂载任务未联动删除 STRM: %v", err)
	}
}

func TestHTTPProxyClearHistory(t *testing.T) {
	ctx := context.Background()
	p := newTestPlugin(t, config.Default(), startMockHost(t, nil))
	st := p.getStore()
	for _, tid := range []string{"t1", "t1", "t2"} {
		if _, err := st.SaveHistory(ctx, store.ScanHistory{
			TaskID: tid, TaskName: tid, TriggerType: "manual", ScanMode: "full", Status: "success",
			StartedAt: 10, FinishedAt: 11, DurationMS: 5,
		}, 500); err != nil {
			t.Fatal(err)
		}
	}

	// 1. 按 task_id 清空 t1
	rec1 := doProxy(p, http.MethodDelete, "/history?task_id=t1", nil)
	if rec1.Code != http.StatusOK || !strings.Contains(rec1.Body.String(), `"deleted":2`) {
		t.Fatalf("按任务清空历史失败: %d %s", rec1.Code, rec1.Body.String())
	}
	if _, total, _ := st.ListHistory(ctx, "", 1, 10); total != 1 {
		t.Fatalf("清空 t1 后应剩 1 条: total=%d", total)
	}

	// 2. 清空全部历史
	rec2 := doProxy(p, http.MethodDelete, "/history", nil)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"deleted":1`) {
		t.Fatalf("清空全部历史失败: %d %s", rec2.Code, rec2.Body.String())
	}
	if _, total, _ := st.ListHistory(ctx, "", 1, 10); total != 0 {
		t.Fatalf("清空全部后应为 0 条: total=%d", total)
	}
}

func TestSendHostNotifyAlwaysUsesPluginMType(t *testing.T) {
	dir, err := os.MkdirTemp("", "strmsync-notify-host-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "host.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}

	var (
		mu   sync.Mutex
		reqs []pluginsdk.NotifyMessageRequest
	)
	mux := http.NewServeMux()
	mux.HandleFunc("/host/v1/notify/send", func(w http.ResponseWriter, r *http.Request) {
		var req pluginsdk.NotifyMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("解析通知请求失败: %v", err)
			writeHostJSON(w, http.StatusBadRequest, map[string]any{"success": false})
			return
		}
		mu.Lock()
		reqs = append(reqs, req)
		mu.Unlock()
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/directories", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"directories": []any{}})
	})
	mux.HandleFunc("/host/v1/transfer/history", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"items": []any{}, "last_id": 0, "has_more": false})
	})
	mux.HandleFunc("/host/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeHostJSON(w, http.StatusOK, map[string]any{"found": false, "value": nil})
			return
		}
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	mux.HandleFunc("/host/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeHostJSON(w, http.StatusOK, map[string]any{"success": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = os.RemoveAll(dir)
	})

	p := newTestPlugin(t, config.Default(), pluginsdk.NewHostClient(sock, "host-token"))
	ctx := context.Background()
	p.sendHostNotify(ctx, "StrmSync · Media-A (success)", "同步完成", false)
	p.sendHostNotify(ctx, "StrmSync · Media-A (failed)", "授权失效", true)

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("应收到 2 条通知请求，实际 %d", len(reqs))
	}
	for i, req := range reqs {
		if req.MType != "Plugin" {
			t.Fatalf("第 %d 条通知 MType 应为 Plugin，实际为 %q (title=%q)", i+1, req.MType, req.Title)
		}
	}
}
