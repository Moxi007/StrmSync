package plugin

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/core"
	"github.com/Moxi007/StrmSync/internal/store"
)

// ServeProxyHTTP 接管宿主 /api/v1/plugin/proxy/StrmSync/* 透明代理请求（预构建路由表，零每请求分配）。
func (p *Plugin) ServeProxyHTTP(w http.ResponseWriter, r *http.Request) {
	p.ensureProxyMux().ServeHTTP(w, r)
}

func (p *Plugin) ensureProxyMux() *http.ServeMux {
	p.proxyMuxOnce.Do(func() {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /ping", p.handlePing)
		mux.HandleFunc("GET /progress", p.handleProgress)
		mux.HandleFunc("GET /overview", p.handleOverview)
		mux.HandleFunc("GET /config", p.handleGetConfig)
		mux.HandleFunc("PUT /config", p.handlePutConfig)
		mux.HandleFunc("POST /tasks/{id}/run", p.handleRunTask)
		mux.HandleFunc("POST /tasks/{id}/stop", p.handleStopTask)
		mux.HandleFunc("POST /tasks/{id}/reset-token", p.handleResetGDriveToken)
		mux.HandleFunc("POST /paths/check", p.handleCheckPath)
		mux.HandleFunc("GET /host/directories", p.handleHostDirectories)
		mux.HandleFunc("GET /history", p.handleHistory)
		mux.HandleFunc("DELETE /history", p.handleClearHistory)
		mux.HandleFunc("GET /gdrive/status", p.handleGDriveStatus)
		mux.HandleFunc("POST /gdrive/credentials/import", p.handleGDriveImportCredentials)
		mux.HandleFunc("GET /gdrive/auth/url", p.handleGDriveAuthURL)
		mux.HandleFunc("POST /gdrive/auth/code", p.handleGDriveAuthCode)
		mux.HandleFunc("POST /gdrive/auth/revoke", p.handleGDriveRevoke)
		mux.HandleFunc("GET /gdrive/drives", p.handleGDriveDrives)
		mux.HandleFunc("POST /gdrive/mappings/test", p.handleGDriveTestMapping)
		mux.HandleFunc("POST /providers/rclone/test", p.handleTestRclone)
		mux.HandleFunc("POST /providers/openlist/test", p.handleTestOpenList)
		mux.HandleFunc("POST /providers/clouddrive2/test", p.handleTestCloudDrive2)
		p.proxyMux = mux
	})
	return p.proxyMux
}

// handleProgress 轻量实时进度接口（纯内存原子快照，零 SQLite 查询与宿主 RPC，供运行期高频轮询）。
func (p *Plugin) handleProgress(w http.ResponseWriter, _ *http.Request) {
	var active map[string]core.ProgressSnapshot
	if mgr := p.getManager(); mgr != nil {
		active = mgr.ActiveSnapshots()
	} else {
		active = map[string]core.ProgressSnapshot{}
	}
	writeOK(w, map[string]any{
		"active_count": len(active),
		"active":       active,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeOK(w http.ResponseWriter, data any, msg ...string) {
	m := ""
	if len(msg) > 0 {
		m = msg[0]
	}
	writeJSON(w, http.StatusOK, pluginsdk.APIResponse{Success: true, Message: m, Data: data})
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, pluginsdk.APIResponse{Success: false, Message: msg})
}

func decodeBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(dst)
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (p *Plugin) handlePing(w http.ResponseWriter, _ *http.Request) {
	m := p.Manifest()
	writeOK(w, map[string]any{
		"ok":            true,
		"plugin":        m.ID,
		"version":       m.Version,
		"migrating":     p.migrating.Load(),
		"migrate_error": p.getMigrateErr(),
	})
}

func (p *Plugin) handleOverview(w http.ResponseWriter, r *http.Request) {
	cfg := p.getConfig()
	ctx := r.Context()

	var stats *store.StoreStats
	var latest map[string]store.ScanHistory
	if st := p.getStore(); st != nil {
		stats, _ = st.GetStats(ctx)
		latest, _ = st.LatestHistoryByTask(ctx)
	}
	if stats == nil {
		stats = &store.StoreStats{TaskCounts: map[string]int64{}}
	}
	if latest == nil {
		latest = map[string]store.ScanHistory{}
	}

	var active map[string]core.ProgressSnapshot
	if mgr := p.getManager(); mgr != nil {
		active = mgr.ActiveSnapshots()
	} else {
		active = map[string]core.ProgressSnapshot{}
	}

	var hostDirs []pluginsdk.DirectoryMapping
	var conflicts []NativeConflict
	if dirs, err := p.getCachedHostDirectories(ctx); err == nil {
		hostDirs = dirs
		conflicts = CheckHostDirConflicts(cfg.Tasks, dirs)
	}

	var gdStatus any
	if gd := p.getGDriveProvider(); gd != nil {
		gdStatus = gd.AuthStatus()
	}

	type taskView struct {
		config.TaskConfig
		IndexedCount int64                  `json:"indexed_count"`
		Active       *core.ProgressSnapshot `json:"active,omitempty"`
		LastRun      *store.ScanHistory     `json:"last_run,omitempty"`
		GDriveState  *store.GDriveState     `json:"gdrive_state,omitempty"`
	}
	tasks := make([]taskView, 0, len(cfg.Tasks))
	st := p.getStore()
	for _, t := range cfg.Tasks {
		tv := taskView{
			TaskConfig:   t,
			IndexedCount: stats.TaskCounts[t.ID],
		}
		if snap, ok := active[t.ID]; ok {
			s := snap
			tv.Active = &s
		}
		if h, ok := latest[t.ID]; ok {
			hc := h
			tv.LastRun = &hc
		}
		if t.SourceType == config.SourceTypeGDrive && st != nil {
			if gs, err := st.GetGDriveState(ctx, t.ID); err == nil && gs != nil {
				tv.GDriveState = gs
			}
		}
		tasks = append(tasks, tv)
	}

	writeOK(w, map[string]any{
		"enabled":        cfg.Enabled,
		"stats":          stats,
		"tasks":          tasks,
		"active_count":   len(active),
		"gdrive":         gdStatus,
		"conflicts":      conflicts,
		"host_dir_count": len(hostDirs),
		"event_sync":     cfg.EventSync,
		"media_refresh":  cfg.MediaRefresh,
		"migrating":      p.migrating.Load(),
		"migrate_error":  p.getMigrateErr(),
	})
}

func (p *Plugin) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	cfg := p.getConfig()
	stripConfigSecrets(&cfg)
	writeOK(w, cfg)
}

func (p *Plugin) handlePutConfig(w http.ResponseWriter, r *http.Request) {
	if p.migrating.Load() {
		writeErr(w, http.StatusServiceUnavailable, "数据库正在后台执行无损迁移，请稍候再修改配置")
		return
	}
	if mErr := p.getMigrateErr(); mErr != "" {
		writeErr(w, http.StatusInternalServerError, "数据库迁移失败，已阻断配置写入: "+mErr)
		return
	}
	var next config.Config
	if err := decodeBody(r, &next); err != nil {
		writeErr(w, http.StatusBadRequest, "配置 JSON 解析失败: "+err.Error())
		return
	}
	if err := p.applyNewConfig(r.Context(), next); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	saved := p.getConfig()
	stripConfigSecrets(&saved)
	writeOK(w, saved, "配置已保存并热生效")
}

func (p *Plugin) handleRunTask(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.PathValue("id"))
	var req struct {
		DryRun      bool `json:"dry_run"`
		RewriteOnly bool `json:"rewrite_only"`
		ForceFull   bool `json:"force_full"`
	}
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "参数解析失败: "+err.Error())
		return
	}
	mgr := p.getManager()
	if mgr == nil {
		writeErr(w, http.StatusServiceUnavailable, "同步引擎未就绪")
		return
	}
	snap, err := mgr.StartTaskAsync(taskID, core.RunOptions{
		Trigger:     "manual",
		DryRun:      req.DryRun,
		RewriteOnly: req.RewriteOnly,
		ForceFull:   req.ForceFull,
	})
	if err != nil {
		if errors.Is(err, core.ErrTaskNotFound) {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		if errors.Is(err, core.ErrTaskRunning) {
			writeErr(w, http.StatusConflict, err.Error())
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeOK(w, snap, "任务已启动")
}

func (p *Plugin) handleStopTask(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.PathValue("id"))
	mgr := p.getManager()
	if mgr == nil {
		writeErr(w, http.StatusServiceUnavailable, "同步引擎未就绪")
		return
	}
	if !mgr.StopTask(taskID) {
		writeErr(w, http.StatusBadRequest, "该任务当前未在运行")
		return
	}
	writeOK(w, map[string]any{"stopped": true}, "已发送停止信号")
}

func (p *Plugin) handleResetGDriveToken(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.PathValue("id"))
	st := p.getStore()
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "状态库未就绪")
		return
	}
	if err := st.ClearGDriveState(r.Context(), taskID); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeOK(w, map[string]any{"cleared": true}, "已清空 GDrive 增量游标，下次扫描将执行全量同步")
}

func (p *Plugin) handleCheckPath(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Path string `json:"path"`
		Role string `json:"role"` // src | dst
	}
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "参数错误")
		return
	}
	if err := config.ValidateSafeAbsPath(req.Path, "路径"); err != nil {
		writeOK(w, map[string]any{"ok": false, "message": err.Error()})
		return
	}
	clean := config.CleanPosixPath(req.Path)
	if req.Role == "dst" && config.IsSensitiveSystemPath(clean) {
		writeOK(w, map[string]any{"ok": false, "message": "输出路径不能指向受保护系统/配置目录"})
		return
	}
	if req.Role == "dst" {
		host := p.getHost()
		if host == nil {
			writeOK(w, map[string]any{
				"ok":      false,
				"message": "宿主能力桥不可用，无法校验原生 STRM 目录冲突",
			})
			return
		}
		dirs, err := host.ListDirectories(r.Context())
		if err != nil {
			writeOK(w, map[string]any{
				"ok":      false,
				"message": "无法读取宿主目录列表以校验原生 STRM 冲突（请确认已授予 storage:read 权限）: " + err.Error(),
			})
			return
		}
		dummy := config.TaskConfig{ID: "probe", Name: "探测", Dst: clean}
		if conflicts := CheckHostDirConflicts([]config.TaskConfig{dummy}, dirs); len(conflicts) > 0 {
			c := conflicts[0]
			writeOK(w, map[string]any{
				"ok":      false,
				"message": "与 MP 原生 STRM 目录冲突：" + c.NativeDirName + " (" + c.NativeStrmPath + ")",
			})
			return
		}
	}

	fi, err := os.Stat(clean)
	if err != nil {
		if os.IsNotExist(err) {
			if req.Role == "dst" {
				writeOK(w, map[string]any{"ok": true, "exists": false, "message": "目录尚不存在，执行时将自动创建"})
				return
			}
			writeOK(w, map[string]any{"ok": false, "exists": false, "message": "容器内未找到该路径，请核对 MoviePilot 挂载卷"})
			return
		}
		writeOK(w, map[string]any{"ok": false, "message": err.Error()})
		return
	}
	if !fi.IsDir() {
		writeOK(w, map[string]any{"ok": false, "message": "目标路径不是目录"})
		return
	}
	entries, rErr := os.ReadDir(clean)
	if rErr != nil {
		writeOK(w, map[string]any{"ok": false, "exists": true, "message": "目录不可读: " + rErr.Error()})
		return
	}
	writeOK(w, map[string]any{
		"ok":          true,
		"exists":      true,
		"entry_count": len(entries),
		"message":     "路径可达且可读（含 " + strconv.Itoa(len(entries)) + " 个顶层条目）",
	})
}

func (p *Plugin) handleHostDirectories(w http.ResponseWriter, r *http.Request) {
	host := p.getHost()
	if host == nil {
		writeOK(w, map[string]any{"directories": []any{}})
		return
	}
	dirs, err := host.ListDirectories(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, "读取宿主目录失败: "+err.Error())
		return
	}
	writeOK(w, map[string]any{"directories": dirs})
}

func (p *Plugin) handleHistory(w http.ResponseWriter, r *http.Request) {
	st := p.getStore()
	if st == nil {
		writeOK(w, map[string]any{"items": []any{}, "total": 0, "page": 1, "page_size": 20})
		return
	}
	q := r.URL.Query()
	taskID := strings.TrimSpace(q.Get("task_id"))
	page, _ := strconv.Atoi(q.Get("page"))
	pageSize, _ := strconv.Atoi(q.Get("page_size"))
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	items, total, err := st.ListHistory(r.Context(), taskID, page, pageSize)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeOK(w, map[string]any{
		"items":     items,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (p *Plugin) handleClearHistory(w http.ResponseWriter, r *http.Request) {
	st := p.getStore()
	if st == nil {
		writeOK(w, map[string]any{"deleted": 0}, "暂无可清空的执行历史")
		return
	}
	taskID := strings.TrimSpace(r.URL.Query().Get("task_id"))
	deleted, err := st.ClearHistory(r.Context(), taskID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "清空执行历史失败: "+err.Error())
		return
	}
	msg := "已清空 " + strconv.FormatInt(deleted, 10) + " 条执行历史"
	if deleted == 0 {
		msg = "暂无可清空的执行历史"
	}
	writeOK(w, map[string]any{"deleted": deleted}, msg)
}

func (p *Plugin) handleGDriveStatus(w http.ResponseWriter, _ *http.Request) {
	gd := p.getGDriveProvider()
	if gd == nil {
		writeOK(w, map[string]any{"enabled": false, "authorized": false})
		return
	}
	writeOK(w, gd.AuthStatus())
}

func (p *Plugin) handleGDriveAuthURL(w http.ResponseWriter, _ *http.Request) {
	gd := p.getGDriveProvider()
	if gd == nil {
		writeErr(w, http.StatusServiceUnavailable, "GDrive 模块未就绪")
		return
	}
	u, err := gd.AuthURL()
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeOK(w, map[string]any{"auth_url": u})
}

func (p *Plugin) handleGDriveAuthCode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code string `json:"code"`
	}
	if err := decodeBody(r, &req); err != nil || strings.TrimSpace(req.Code) == "" {
		writeErr(w, http.StatusBadRequest, "请提供 Google OAuth 授权码")
		return
	}
	gd := p.getGDriveProvider()
	if gd == nil {
		writeErr(w, http.StatusServiceUnavailable, "GDrive 模块未就绪")
		return
	}
	if err := gd.ExchangeCode(r.Context(), strings.TrimSpace(req.Code)); err != nil {
		writeErr(w, http.StatusBadRequest, "授权码换取令牌失败: "+err.Error())
		return
	}
	writeOK(w, gd.AuthStatus(), "Google Drive OAuth 授权成功")
}

func (p *Plugin) handleGDriveImportCredentials(w http.ResponseWriter, r *http.Request) {
	var req struct {
		JSON string `json:"json"`
	}
	if err := decodeBody(r, &req); err != nil || strings.TrimSpace(req.JSON) == "" {
		writeErr(w, http.StatusBadRequest, "请上传或粘贴 Google Cloud 下载的凭据 JSON 内容")
		return
	}
	if len(req.JSON) > 128*1024 {
		writeErr(w, http.StatusBadRequest, "凭据 JSON 体积过大（上限 128 KB）")
		return
	}
	parsed, err := p.importGoogleCredentialsJSON(r.Context(), []byte(req.JSON))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	saved := p.getConfig()
	stripConfigSecrets(&saved)
	var gdStatus any
	var authURL string
	if gd := p.getGDriveProvider(); gd != nil {
		gdStatus = gd.AuthStatus()
		if parsed.AuthType == config.GDriveAuthTypeOAuth {
			if u, uErr := gd.AuthURL(); uErr == nil {
				authURL = u
			}
		}
	}
	msg := "已导入 OAuth 凭据并自动生成授权链接，点「打开授权页」登录后复制回调 URL 粘贴提交即可"
	if parsed.AuthType == config.GDriveAuthTypeServiceAccount {
		msg = "已导入 Service Account 服务账号（免登录、永不过期），将该邮箱加为共享硬盘查看者即可使用"
	}
	resp := map[string]any{
		"auth_type": parsed.AuthType,
		"config":    saved,
		"status":    gdStatus,
	}
	if authURL != "" {
		resp["auth_url"] = authURL
	}
	writeOK(w, resp, msg)
}

func (p *Plugin) handleGDriveRevoke(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClearServiceAccount bool `json:"clear_service_account"`
	}
	_ = decodeBody(r, &req)
	if err := p.revokeGDriveCredentials(r.Context(), req.ClearServiceAccount); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	gd := p.getGDriveProvider()
	var st any
	if gd != nil {
		st = gd.AuthStatus()
	}
	writeOK(w, st, "已清除本地 Google Drive 授权凭据")
}

func (p *Plugin) handleGDriveDrives(w http.ResponseWriter, r *http.Request) {
	gd := p.getGDriveProvider()
	if gd == nil {
		writeErr(w, http.StatusServiceUnavailable, "GDrive 模块未就绪")
		return
	}
	drives, err := gd.ListSharedDrives(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, "获取共享硬盘列表失败: "+err.Error())
		return
	}
	writeOK(w, map[string]any{"drives": drives})
}

func (p *Plugin) handleGDriveTestMapping(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DriveName  string `json:"drive_name"`
		FolderPath string `json:"folder_path"`
	}
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "参数错误")
		return
	}
	gd := p.getGDriveProvider()
	if gd == nil {
		writeErr(w, http.StatusServiceUnavailable, "GDrive 模块未就绪")
		return
	}
	res, err := gd.ResolveFolder(r.Context(), strings.TrimSpace(req.DriveName), strings.TrimSpace(req.FolderPath))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "解析 GDrive 路径失败: "+err.Error())
		return
	}
	writeOK(w, res, "路径解析成功")
}

func (p *Plugin) handleTestRclone(w http.ResponseWriter, r *http.Request) {
	rc := p.getRcloneProvider()
	if rc == nil {
		writeErr(w, http.StatusServiceUnavailable, "rclone RC 模块未就绪")
		return
	}
	var req struct {
		RemoteName string `json:"remote_name"`
		RemotePath string `json:"remote_path"`
	}
	_ = decodeBody(r, &req)
	ver, err := rc.Ping(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	remotes, _ := rc.ListRemotes(r.Context())
	resp := map[string]any{
		"version": ver,
		"remotes": remotes,
	}
	msg := "rclone RC 连接成功"
	if ver != "" {
		msg += " (" + ver + ")"
	}
	if rn := strings.TrimSpace(req.RemoteName); rn != "" {
		cnt, mErr := rc.TestMapping(r.Context(), rn, req.RemotePath)
		if mErr != nil {
			writeErr(w, http.StatusBadRequest, mErr.Error())
			return
		}
		resp["entry_count"] = cnt
		msg = "映射目录可读（含 " + strconv.Itoa(cnt) + " 个直属条目）"
	}
	writeOK(w, resp, msg)
}

func (p *Plugin) handleTestOpenList(w http.ResponseWriter, r *http.Request) {
	ol := p.getOpenListProvider()
	if ol == nil {
		writeErr(w, http.StatusServiceUnavailable, "OpenList 模块未就绪")
		return
	}
	var req struct {
		RemotePath string `json:"remote_path"`
	}
	_ = decodeBody(r, &req)
	user, err := ol.Ping(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	resp := map[string]any{
		"username": user,
	}
	msg := "OpenList 连接成功"
	if user != "" {
		msg += "（用户: " + user + "）"
	}
	if req.RemotePath != "" {
		cnt, prov, mErr := ol.TestMapping(r.Context(), req.RemotePath)
		if mErr != nil {
			writeErr(w, http.StatusBadRequest, mErr.Error())
			return
		}
		resp["entry_count"] = cnt
		resp["provider"] = prov
		msg = "映射目录可读（含 " + strconv.Itoa(cnt) + " 个条目"
		if prov != "" {
			msg += " · " + prov
		}
		msg += "）"
	}
	writeOK(w, resp, msg)
}

func (p *Plugin) handleTestCloudDrive2(w http.ResponseWriter, r *http.Request) {
	cd2 := p.getCloudDrive2Provider()
	if cd2 == nil {
		writeErr(w, http.StatusServiceUnavailable, "CloudDrive2 模块未就绪")
		return
	}
	var req struct {
		RemotePath string `json:"remote_path"`
	}
	_ = decodeBody(r, &req)
	info, err := cd2.Ping(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	resp := map[string]any{
		"is_login":     info.IsLogin,
		"user_name":    info.UserName,
		"system_ready": info.SystemReady,
	}
	msg := "CloudDrive2 gRPC 连接成功"
	if info.UserName != "" {
		msg += "（用户: " + info.UserName + "）"
	}
	if req.RemotePath != "" {
		cnt, mErr := cd2.TestMapping(r.Context(), req.RemotePath)
		if mErr != nil {
			writeErr(w, http.StatusBadRequest, mErr.Error())
			return
		}
		resp["entry_count"] = cnt
		msg = "映射目录可读（含 " + strconv.Itoa(cnt) + " 个直属条目）"
	}
	writeOK(w, resp, msg)
}
