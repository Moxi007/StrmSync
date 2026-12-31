package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/core"
	"github.com/Moxi007/StrmSync/internal/refresher"
	"github.com/Moxi007/StrmSync/internal/source/clouddrive2"
	"github.com/Moxi007/StrmSync/internal/source/gdrive"
	"github.com/Moxi007/StrmSync/internal/source/localfs"
	"github.com/Moxi007/StrmSync/internal/source/openlist"
	"github.com/Moxi007/StrmSync/internal/source/rclone"
	"github.com/Moxi007/StrmSync/internal/store"
)

const (
	cronIDCatchupTransfers = "catchup_transfers"
	seedConfigFileName     = "seed_config.json"
)

// Plugin 实现 MoviePilot-Neo-Go Plugin API v1 的全套核心接口。
type Plugin struct {
	mu                sync.RWMutex
	cfgOpMu           sync.Mutex   // 串行化配置变更与数据重置，防并发覆写或边删边跑
	eventMu           sync.RWMutex // 协调异步事件/补拉与 Stop/DataReset 生命周期互斥
	transferMu        sync.Mutex   // 串行化整理事件与游标补拉，防止游标乱序推进
	bgCancel          context.CancelFunc
	bgWG              sync.WaitGroup
	host              *pluginsdk.HostClient
	dataDir           string
	tempDir           string
	cfg               config.Config
	secrets           *config.SecretStore
	store             *store.Store
	refresher         *refresher.Debouncer
	manager           *core.Manager
	gdriveProvider    *gdrive.Provider
	rcloneProvider    *rclone.Provider
	openlistProvider  *openlist.Provider
	cd2Provider       *clouddrive2.Provider
	lastTransferID    int64
	cursorInitialized bool
	migrating         atomic.Bool
	migrateErr        string
	log               *pluginsdk.Logger
	startedAt         time.Time

	proxyMuxOnce sync.Once
	proxyMux     *http.ServeMux

	hostDirsMu    sync.RWMutex
	hostDirsCache []pluginsdk.DirectoryMapping
	hostDirsAt    time.Time
}

var (
	_ pluginsdk.Plugin                = (*Plugin)(nil)
	_ pluginsdk.HTTPProxyPlugin       = (*Plugin)(nil)
	_ pluginsdk.EventPlugin           = (*Plugin)(nil)
	_ pluginsdk.CronPlugin            = (*Plugin)(nil)
	_ pluginsdk.RuntimeStatusPlugin   = (*Plugin)(nil)
	_ pluginsdk.UISchemaPlugin        = (*Plugin)(nil)
	_ pluginsdk.PluginDataResetPlugin = (*Plugin)(nil)
)

func New() *Plugin {
	return &Plugin{
		cfg:       config.Default(),
		log:       pluginsdk.NewLogger(os.Stdout),
		startedAt: time.Now(),
	}
}

func (p *Plugin) Manifest() pluginsdk.Manifest {
	if exeDir := strings.TrimSpace(os.Getenv(pluginsdk.EnvPluginDir)); exeDir != "" {
		if m, err := pluginsdk.LoadManifestFile(filepath.Join(exeDir, "manifest.yaml")); err == nil && m != nil {
			return *m
		}
	}
	if m, err := pluginsdk.LoadManifestFile("manifest.yaml"); err == nil && m != nil {
		return *m
	}
	return pluginsdk.Manifest{
		APIVersion:       pluginsdk.CurrentAPIVersion,
		ID:               "StrmSync",
		Name:             "多源 STRM 同步",
		Version:          "1.1.1",
		Runtime:          pluginsdk.RuntimeBinary,
		Binary:           "strmsync",
		StorageNamespace: "StrmSync",
	}
}

func (p *Plugin) Init(ctx context.Context, host *pluginsdk.HostClient, req pluginsdk.InitRequest) (*pluginsdk.InitResponse, error) {
	dataDir := strings.TrimSpace(req.DataDir)
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv(pluginsdk.EnvPluginDataDir))
	}
	if dataDir == "" {
		dataDir = filepath.Join(os.TempDir(), "strmsync-data")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("准备插件数据目录失败: %w", err)
	}

	cfg, err := config.FromMapStrict(req.Config)
	if err != nil {
		return nil, fmt.Errorf("初始化配置安全校验失败，已拒绝加载: %w", err)
	}
	secrets := config.NewSecretStore(dataDir)
	cfg = p.applySeedConfigIfPresent(ctx, host, dataDir, secrets, cfg)
	clientSecret, err := secrets.LoadGDriveClientSecret()
	if err != nil {
		p.log.Log("WARN", "读取 GDrive 密钥文件失败", map[string]any{"error": err.Error()})
	}
	saJSON, err := secrets.LoadGDriveServiceAccount()
	if err != nil {
		p.log.Log("WARN", "读取 GDrive 服务账号文件失败", map[string]any{"error": err.Error()})
	}
	remoteSec, err := secrets.LoadRemoteSecrets()
	if err != nil {
		p.log.Log("WARN", "读取直连数据源凭据文件失败", map[string]any{"error": err.Error()})
	}
	cfg.GDrive.HasClientSecret = clientSecret != ""
	cfg.GDrive.HasServiceAccount = len(saJSON) > 0
	if email := gdrive.ExtractServiceAccountEmail(saJSON); email != "" {
		cfg.GDrive.ServiceAccountEmail = email
	}
	cfg.Rclone.HasPassword = remoteSec.RclonePassword != ""
	cfg.OpenList.HasPassword = remoteSec.OpenListPassword != ""
	cfg.OpenList.HasToken = remoteSec.OpenListToken != ""
	cfg.CloudDrive2.HasPassword = remoteSec.CloudDrive2Password != ""
	cfg.CloudDrive2.HasToken = remoteSec.CloudDrive2Token != ""
	stripConfigSecrets(&cfg)

	dbPath := filepath.Join(dataDir, "strmsync.db")
	needsSlowMigration, err := store.NeedsSlowMigration(ctx, dbPath)
	if err != nil {
		return nil, fmt.Errorf("检查插件状态库版本失败: %w", err)
	}

	var savedCursor int64
	cursorInit := false
	var pendingRefreshDirs []string
	if host != nil {
		if found, kErr := host.KVGet(ctx, kvKeyLastTransferID, &savedCursor); kErr == nil && found {
			cursorInit = true
		}
		if found, kErr := host.KVGet(ctx, kvKeyPendingRefreshDirs, &pendingRefreshDirs); kErr == nil && found && len(pendingRefreshDirs) > 0 {
			_ = host.KVSet(ctx, kvKeyPendingRefreshDirs, []string{})
		}
	}

	// 先取消旧后台异步任务/迁移并等待其退出，同时回收旧实例连接，保证数据库迁移前 100% 单连接独占
	p.mu.Lock()
	oldBgCancel := p.bgCancel
	p.bgCancel = nil
	p.mu.Unlock()
	if oldBgCancel != nil {
		oldBgCancel()
	}
	p.bgWG.Wait()

	bgCtx, bgCancel := context.WithCancel(context.Background())

	buildRuntime := func(st *store.Store) (*refresher.Debouncer, *core.Manager, *gdrive.Provider, *rclone.Provider, *openlist.Provider, *clouddrive2.Provider) {
		var refClient refresher.RefreshClient
		if host != nil {
			refClient = host
		}
		ref := refresher.New(refClient, cfg.MediaRefresh, p.log)
		localProv := localfs.NewProvider(p.log)
		gdProv := gdrive.NewProvider(buildGDriveConfig(cfg.GDrive, clientSecret, saJSON), secrets.GDriveTokenPath(), st, p.log)
		rcProv := rclone.NewProvider(buildRcloneConfig(cfg.Rclone, remoteSec.RclonePassword), p.log)
		olProv := openlist.NewProvider(buildOpenListConfig(cfg.OpenList, remoteSec.OpenListPassword, remoteSec.OpenListToken), p.log)
		cd2Prov := clouddrive2.NewProvider(buildCloudDrive2Config(cfg.CloudDrive2, remoteSec.CloudDrive2Password, remoteSec.CloudDrive2Token), p.log)

		mgr := core.NewManager(cfg, st, ref, p.log)
		mgr.SetTempDir(strings.TrimSpace(req.TempDir))
		mgr.RegisterProvider(localProv)
		mgr.RegisterProvider(gdProv)
		mgr.RegisterProvider(rcProv)
		mgr.RegisterProvider(olProv)
		mgr.RegisterProvider(cd2Prov)
		mgr.SetConflictCheckFunc(p.checkTaskConflictAgainstHost)
		mgr.SetNotifyFunc(p.sendHostNotify)
		return ref, mgr, gdProv, rcProv, olProv, cd2Prov
	}

	teardownOld := func(oldMgr *core.Manager, oldRef *refresher.Debouncer, oldStore *store.Store) {
		if oldMgr != nil {
			oldMgr.StopAll()
		}
		if oldRef != nil {
			flushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			rem := oldRef.CloseWithFlush(flushCtx)
			cancel()
			if len(rem) > 0 {
				pendingRefreshDirs = append(pendingRefreshDirs, rem...)
			}
		}
		if oldStore != nil {
			_ = oldStore.Close()
		}
	}

	if needsSlowMigration {
		// 大型存量库（>5000 行）在后台长生命周期协程内单连接独占迁移，确保 Init 在 <50ms 内完成宿主 5 秒握手，
		// 迁移期间 store/manager 均保持 nil（fail-closed 拒绝写配置与扫描任务）。
		p.eventMu.Lock()
		p.mu.Lock()
		oldMgr := p.manager
		oldRef := p.refresher
		oldStore := p.store
		p.bgCancel = bgCancel
		p.host = host
		p.dataDir = dataDir
		p.tempDir = strings.TrimSpace(req.TempDir)
		p.cfg = cfg
		p.secrets = secrets
		p.store = nil
		p.refresher = nil
		p.manager = nil
		p.gdriveProvider = nil
		p.rcloneProvider = nil
		p.openlistProvider = nil
		p.cd2Provider = nil
		p.lastTransferID = savedCursor
		p.cursorInitialized = cursorInit
		p.migrateErr = ""
		p.migrating.Store(true)
		p.mu.Unlock()
		p.eventMu.Unlock()

		teardownOld(oldMgr, oldRef, oldStore)

		p.log.Log("INFO", "检测到存量大型状态库，已转入后台执行无损迁移（迁移完成前自动阻断写入与扫描）", map[string]any{
			"db_path": dbPath,
			"tasks":   len(cfg.Tasks),
		})

		p.bgWG.Add(1)
		go func() {
			defer p.bgWG.Done()
			migStart := time.Now()
			st, mErr := store.Open(bgCtx, dbPath)
			if mErr != nil {
				p.mu.Lock()
				p.migrateErr = mErr.Error()
				p.migrating.Store(false)
				p.mu.Unlock()
				p.log.Log("ERROR", "后台数据库迁移失败，已维持拒绝服务保护存量数据", map[string]any{"error": mErr.Error()})
				return
			}
			ref, mgr, gdProv, rcProv, olProv, cd2Prov := buildRuntime(st)
			if len(pendingRefreshDirs) > 0 {
				ref.RequeueDirs(pendingRefreshDirs)
			}
			p.eventMu.Lock()
			p.mu.Lock()
			if bgCtx.Err() != nil {
				p.migrating.Store(false)
				p.mu.Unlock()
				p.eventMu.Unlock()
				_ = st.Close()
				return
			}
			p.store = st
			p.refresher = ref
			p.manager = mgr
			p.gdriveProvider = gdProv
			p.rcloneProvider = rcProv
			p.openlistProvider = olProv
			p.cd2Provider = cd2Prov
			p.migrateErr = ""
			p.migrating.Store(false)
			p.mu.Unlock()
			p.eventMu.Unlock()

			p.log.Log("INFO", "后台数据库无损迁移完成，插件已就绪", map[string]any{
				"duration_ms": time.Since(migStart).Milliseconds(),
				"tasks":       len(cfg.Tasks),
			})
			if host != nil && cfg.Enabled && cfg.EventSync.OnTransferComplete {
				cCtx, cancel := context.WithTimeout(bgCtx, 20*time.Second)
				defer cancel()
				p.catchupTransfers(cCtx)
			}
		}()

		enabled, nav, crons := p.RuntimeStatus(ctx)
		return &pluginsdk.InitResponse{
			OK:         true,
			Enabled:    enabled,
			SidebarNav: nav,
			CronJobs:   crons,
		}, nil
	}

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		bgCancel()
		return nil, fmt.Errorf("打开插件状态库失败: %w", err)
	}

	ref, mgr, gdProv, rcProv, olProv, cd2Prov := buildRuntime(st)

	p.eventMu.Lock()
	p.mu.Lock()
	oldMgr := p.manager
	oldRef := p.refresher
	oldStore := p.store
	p.bgCancel = bgCancel
	p.host = host
	p.dataDir = dataDir
	p.tempDir = strings.TrimSpace(req.TempDir)
	p.cfg = cfg
	p.secrets = secrets
	p.store = st
	p.refresher = ref
	p.manager = mgr
	p.gdriveProvider = gdProv
	p.rcloneProvider = rcProv
	p.openlistProvider = olProv
	p.cd2Provider = cd2Prov
	p.lastTransferID = savedCursor
	p.cursorInitialized = cursorInit
	p.migrateErr = ""
	p.migrating.Store(false)
	p.mu.Unlock()
	p.eventMu.Unlock()

	teardownOld(oldMgr, oldRef, oldStore)
	if len(pendingRefreshDirs) > 0 {
		ref.RequeueDirs(pendingRefreshDirs)
	}

	// 启动后异步执行一次轻量游标补拉（避免阻塞 Init 5 秒握手超时），受 bgCtx 与 bgWG 生命周期管控
	if host != nil && cfg.Enabled && cfg.EventSync.OnTransferComplete {
		p.bgWG.Add(1)
		go func() {
			defer p.bgWG.Done()
			cCtx, cancel := context.WithTimeout(bgCtx, 20*time.Second)
			defer cancel()
			p.catchupTransfers(cCtx)
		}()
	}

	p.log.Log("INFO", "StrmSync 插件初始化完成", map[string]any{
		"enabled": cfg.Enabled,
		"tasks":   len(cfg.Tasks),
		"gdrive":  cfg.GDrive.Enabled,
	})

	enabled, nav, crons := p.RuntimeStatus(ctx)
	return &pluginsdk.InitResponse{
		OK:         true,
		Enabled:    enabled,
		SidebarNav: nav,
		CronJobs:   crons,
	}, nil
}

func (p *Plugin) Stop(ctx context.Context) error {
	p.mu.Lock()
	bgCancel := p.bgCancel
	p.bgCancel = nil
	p.mu.Unlock()
	if bgCancel != nil {
		bgCancel()
	}
	p.bgWG.Wait()

	p.eventMu.Lock()
	p.mu.Lock()
	mgr := p.manager
	ref := p.refresher
	st := p.store
	p.manager = nil
	p.refresher = nil
	p.store = nil
	p.mu.Unlock()
	p.eventMu.Unlock()

	if mgr != nil {
		mgr.StopAll()
	}
	if ref != nil {
		flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rem := ref.CloseWithFlush(flushCtx)
		cancel()
		if len(rem) > 0 {
			p.log.Log("WARN", "插件关闭前仍有未确认完成的媒体服刷新目录，已尝试暂存待下次启动补刷", map[string]any{
				"remaining_dirs": rem,
			})
			if host := p.getHost(); host != nil {
				saveCtx, saveCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = host.KVSet(saveCtx, kvKeyPendingRefreshDirs, rem)
				saveCancel()
			}
		}
	}
	if st != nil {
		_ = st.Close()
	}
	return nil
}

// RuntimeStatus 向宿主心跳实时汇报启用状态、侧边栏入口与动态每任务 Cron 计划。
func (p *Plugin) RuntimeStatus(_ context.Context) (bool, []pluginsdk.SidebarNavItem, []pluginsdk.CronJobSpec) {
	m := p.Manifest()
	cfg := p.getConfig()

	crons := make([]pluginsdk.CronJobSpec, 0, len(cfg.Tasks)+1)
	if cfg.EventSync.OnTransferComplete {
		crons = append(crons, pluginsdk.CronJobSpec{
			ID:          cronIDCatchupTransfers,
			Name:        "整理记录游标补拉",
			Expr:        "*/15 * * * *",
			Description: "按 transfer_id 游标补拉遗漏的整理入库记录",
		})
	}
	for _, t := range cfg.Tasks {
		if !t.Enabled || strings.TrimSpace(t.Schedule) == "" {
			continue
		}
		crons = append(crons, pluginsdk.CronJobSpec{
			ID:          "task:" + t.ID,
			Name:        "STRM 同步 · " + t.Name,
			Expr:        t.Schedule,
			Description: fmt.Sprintf("[%s] %s -> %s", t.SourceType, t.Src, t.Dst),
		})
	}
	return cfg.Enabled, m.SidebarNav, crons
}

// OnCron 响应宿主 Cron 调度：大库扫描采用异步单飞触发，避免撞上宿主 10 分钟 Cron 硬超时。
func (p *Plugin) OnCron(ctx context.Context, jobID string) error {
	cfg := p.getConfig()
	if !cfg.Enabled {
		return nil
	}
	if jobID == cronIDCatchupTransfers {
		p.catchupTransfers(ctx)
		return nil
	}
	if strings.HasPrefix(jobID, "task:") {
		taskID := strings.TrimPrefix(jobID, "task:")
		mgr := p.getManager()
		if mgr == nil {
			return errors.New("引擎尚未初始化")
		}
		_, err := mgr.StartTaskAsync(taskID, core.RunOptions{Trigger: "cron"})
		if errors.Is(err, core.ErrTaskRunning) {
			p.log.Log("INFO", "定时任务已在运行中，单飞跳过本次重入", map[string]any{"task_id": taskID})
			return nil
		}
		return err
	}
	return nil
}

// OnEvent 响应宿主订阅的异步事件。
func (p *Plugin) OnEvent(ctx context.Context, ev pluginsdk.PluginEvent) error {
	switch ev.Type {
	case pluginsdk.EventTransferComplete:
		return p.handleTransferComplete(ctx, ev.Payload)
	case pluginsdk.EventMediaScraped:
		return p.handleMediaScraped(ctx, ev.Payload)
	case pluginsdk.EventDownloadFileDeleted:
		return p.handleFileDeleted(ctx, ev.Payload)
	default:
		return nil
	}
}

// OnPluginDataReset 响应管理员重置/清数据卸载前置 Hook，先取消后台补拉并排干所有在途事件与任务，再清空本地 SQLite、游标与密钥。
func (p *Plugin) OnPluginDataReset(ctx context.Context, req pluginsdk.PluginDataResetRequest) (pluginsdk.PluginDataResetResponse, error) {
	p.cfgOpMu.Lock()
	defer p.cfgOpMu.Unlock()

	// 先取消正在运行的异步补拉并等待其彻底退出（不可持有 eventMu 等待，避免死锁）
	p.mu.Lock()
	bgCancel := p.bgCancel
	p.bgCancel = nil
	p.mu.Unlock()
	if bgCancel != nil {
		bgCancel()
	}
	p.bgWG.Wait()

	// 获取事件写锁与游标锁，保证重置期间无任何事件/补拉并发写 SQLite 或重设游标
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	p.transferMu.Lock()
	defer p.transferMu.Unlock()

	if mgr := p.getManager(); mgr != nil {
		mgr.StopAll()
	}
	if st := p.getStore(); st != nil {
		if err := st.PurgeAll(ctx); err != nil {
			return pluginsdk.PluginDataResetResponse{OK: false, Message: err.Error()}, err
		}
	}
	if p.secrets != nil && req.ResetScope == "uninstall_purge" {
		_ = p.secrets.PurgeAll()
	}
	p.mu.Lock()
	p.lastTransferID = 0
	p.cursorInitialized = false
	host := p.host
	p.mu.Unlock()
	p.invalidateHostDirsCache()
	if host != nil {
		_ = host.KVDelete(ctx, kvKeyLastTransferID)
	}
	p.log.Log("INFO", "已响应宿主数据重置清理插件状态", map[string]any{"scope": req.ResetScope})
	return pluginsdk.PluginDataResetResponse{
		OK:      true,
		Message: "已清空 StrmSync 本地索引与扫描历史",
	}, nil
}

// UISchema 提供声明式降级面板（当管理员尚未授予 ui:esm 权限时仍可查看状态与修改基础开关）。
func (p *Plugin) UISchema(_ context.Context) (*pluginsdk.UISchema, error) {
	cfg := p.getConfig()
	return &pluginsdk.UISchema{
		SchemaVersion: pluginsdk.UISchemaVersion,
		PluginID:      "StrmSync",
		Title:         "多源 STRM 同步",
		RenderMode:    pluginsdk.RenderModeHybrid,
		ESMEntry:      "ui/dist/index.mjs",
		Tabs: []pluginsdk.UITab{
			{
				ID:    "basic",
				Label: "基础设置（请授予 ui:esm 权限加载完整可视化面板）",
				Sections: []pluginsdk.UISection{
					{
						ID:    "basic",
						Title: "基础设置",
						Kind:  pluginsdk.SectionKindForm,
						Fields: []pluginsdk.UIFormField{
							{Key: "enabled", Label: "启用插件", Type: "boolean", Default: cfg.Enabled},
							{Key: "workers", Label: "全局并发协程数", Type: "number", Default: cfg.Workers},
						},
					},
				},
			},
		},
	}, nil
}

func (p *Plugin) sendHostNotify(ctx context.Context, title, text string, _ bool) {
	host := p.getHost()
	if host == nil {
		return
	}
	// 无论普通结果还是异常告警均统一使用 "Plugin"，确保宿主按「系统与插件」全局开关
	// （如「仅管理员」定向私聊）统一路由，不因 "Manual" 绕过开关落回全员/频道广播。
	_, err := host.SendMessage(ctx, pluginsdk.NotifyMessageRequest{
		MType: "Plugin",
		Title: title,
		Text:  text,
	})
	if err != nil {
		p.log.Log("WARN", "发送宿主通知失败", map[string]any{"title": title, "error": err.Error()})
	}
}

func (p *Plugin) getHost() *pluginsdk.HostClient {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.host
}

func (p *Plugin) getConfig() config.Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg.Clone()
}

func (p *Plugin) getManager() *core.Manager {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.manager
}

func (p *Plugin) getMigrateErr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.migrateErr
}

func (p *Plugin) getStore() *store.Store {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.store
}

func (p *Plugin) getGDriveProvider() *gdrive.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.gdriveProvider
}

func (p *Plugin) getRcloneProvider() *rclone.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.rcloneProvider
}

func (p *Plugin) getOpenListProvider() *openlist.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.openlistProvider
}

func (p *Plugin) getCloudDrive2Provider() *clouddrive2.Provider {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cd2Provider
}

func stripConfigSecrets(cfg *config.Config) {
	if cfg == nil {
		return
	}
	cfg.GDrive.ClientSecretInput = ""
	cfg.Rclone.PasswordInput = ""
	cfg.OpenList.PasswordInput = ""
	cfg.OpenList.TokenInput = ""
	cfg.CloudDrive2.PasswordInput = ""
	cfg.CloudDrive2.TokenInput = ""
}

func (p *Plugin) applyNewConfig(ctx context.Context, next config.Config) error {
	p.cfgOpMu.Lock()
	defer p.cfgOpMu.Unlock()

	// Validate 内部先校验原始路径（防 ".." 被 Clean 折叠），再执行 Normalize
	if err := next.Validate(); err != nil {
		return err
	}
	// 保存前做宿主原生目录冲突检测（严格 fail-closed：宿主桥缺失或读取宿主目录失败均拒绝保存任务配置）
	host := p.getHost()
	if len(next.Tasks) > 0 {
		if host == nil {
			return errors.New("宿主能力桥不可用，无法完成 MoviePilot 原生 STRM 目录冲突校验，已拒绝保存任务配置")
		}
		dirs, err := host.ListDirectories(ctx)
		if err != nil {
			return fmt.Errorf("无法完成 MoviePilot 原生 STRM 目录冲突校验，已拒绝保存任务配置（请确认已授予 storage:read 权限）: %w", err)
		}
		if conflicts := CheckHostDirConflicts(next.Tasks, dirs); len(conflicts) > 0 {
			c := conflicts[0]
			return fmt.Errorf(
				"任务 %q 的输出目录 (%s) 与 MoviePilot 原生 STRM 目录 %q (%s) 存在冲突，请更换输出目录",
				c.TaskName, c.TaskDst, c.NativeDirName, c.NativeStrmPath,
			)
		}
	}

	p.mu.RLock()
	secrets := p.secrets
	oldCfg := p.cfg.Clone()
	mgr := p.manager
	st := p.store
	ref := p.refresher
	gdProv := p.gdriveProvider
	rcProv := p.rcloneProvider
	olProv := p.openlistProvider
	cd2Prov := p.cd2Provider
	p.mu.RUnlock()

	// 识别被删除或核心路径/数据源已变更的任务：先阻塞并等待在途任务退出，防止旧任务继续写索引。
	nextByID := make(map[string]config.TaskConfig, len(next.Tasks))
	for _, t := range next.Tasks {
		nextByID[t.ID] = t
	}
	var tasksToClean []string
	for _, oldT := range oldCfg.Tasks {
		newT, exists := nextByID[oldT.ID]
		if !exists || oldT.Src != newT.Src || oldT.Dst != newT.Dst || oldT.SourceType != newT.SourceType {
			tasksToClean = append(tasksToClean, oldT.ID)
		}
	}
	if mgr != nil && len(tasksToClean) > 0 {
		for _, tid := range tasksToClean {
			mgr.BlockTask(tid)
			defer mgr.UnblockTask(tid)
		}
		for _, tid := range tasksToClean {
			if err := mgr.StopTaskAndWait(ctx, tid); err != nil {
				return fmt.Errorf("等待在途任务 %s 停止失败，配置未生效: %w", tid, err)
			}
		}
	}

	// 准备密钥变更（先读取旧值，用于任何后续失败时精确回滚；直连凭据仅判空不裁剪首尾空格）
	newSecretInput := strings.TrimSpace(next.GDrive.ClientSecretInput)
	rcPassInput := next.Rclone.PasswordInput
	olPassInput := next.OpenList.PasswordInput
	olTokenInput := next.OpenList.TokenInput
	cd2PassInput := next.CloudDrive2.PasswordInput
	cd2TokenInput := next.CloudDrive2.TokenInput

	var prevSecret string
	var saJSON []byte
	var prevRemoteSec config.RemoteSecrets
	if secrets != nil {
		prevSecret, _ = secrets.LoadGDriveClientSecret()
		saJSON, _ = secrets.LoadGDriveServiceAccount()
		prevRemoteSec, _ = secrets.LoadRemoteSecrets()
	}
	finalSecret := prevSecret
	if newSecretInput != "" {
		finalSecret = newSecretInput
	}
	nextRemoteSec := prevRemoteSec
	if rcPassInput != "" {
		nextRemoteSec.RclonePassword = rcPassInput
	}
	if olPassInput != "" {
		nextRemoteSec.OpenListPassword = olPassInput
	}
	if olTokenInput != "" {
		nextRemoteSec.OpenListToken = olTokenInput
	}
	if cd2PassInput != "" {
		nextRemoteSec.CloudDrive2Password = cd2PassInput
	}
	if cd2TokenInput != "" {
		nextRemoteSec.CloudDrive2Token = cd2TokenInput
	}
	remoteSecChanged := nextRemoteSec != prevRemoteSec

	next.GDrive.HasClientSecret = finalSecret != ""
	next.GDrive.HasServiceAccount = len(saJSON) > 0
	next.GDrive.ServiceAccountEmail = gdrive.ExtractServiceAccountEmail(saJSON)
	next.Rclone.HasPassword = nextRemoteSec.RclonePassword != ""
	next.OpenList.HasPassword = nextRemoteSec.OpenListPassword != ""
	next.OpenList.HasToken = nextRemoteSec.OpenListToken != ""
	next.CloudDrive2.HasPassword = nextRemoteSec.CloudDrive2Password != ""
	next.CloudDrive2.HasToken = nextRemoteSec.CloudDrive2Token != ""
	stripConfigSecrets(&next)

	// 1. 先持久化配置到宿主；若失败，本地密钥与 SQLite 均保持原样零破坏。
	if host != nil {
		if err := host.ConfigSave(ctx, next.ToMap()); err != nil {
			return fmt.Errorf("持久化插件配置到宿主失败: %w", err)
		}
	}

	rollbackHost := func() {
		if host != nil {
			_ = host.ConfigSave(ctx, oldCfg.ToMap())
		}
	}
	rollbackSecret := func() {
		if secrets == nil || newSecretInput == "" {
			return
		}
		if prevSecret != "" {
			_ = secrets.SaveGDriveClientSecret(prevSecret)
		} else {
			_ = secrets.DeleteGDriveClientSecret()
		}
	}
	rollbackRemoteSec := func() {
		if secrets == nil || !remoteSecChanged {
			return
		}
		_ = secrets.SaveRemoteSecrets(prevRemoteSec)
	}

	// 2. 落盘新 GDrive client_secret 与直连数据源凭据；失败时按逆序精确回滚。
	if secrets != nil && newSecretInput != "" {
		if err := secrets.SaveGDriveClientSecret(newSecretInput); err != nil {
			rollbackHost()
			return fmt.Errorf("保存 GDrive 密钥失败: %w", err)
		}
	}
	if secrets != nil && remoteSecChanged {
		if err := secrets.SaveRemoteSecrets(nextRemoteSec); err != nil {
			rollbackSecret()
			rollbackHost()
			return fmt.Errorf("保存直连数据源凭据失败: %w", err)
		}
	}

	// 3. 在单事务内原子清理被删除/改路径任务的旧索引；失败时 SQLite 事务回滚，并同步回滚密钥与宿主配置。
	if st != nil && len(tasksToClean) > 0 {
		cleanFn := func() error {
			return st.DeleteTasksData(ctx, tasksToClean)
		}
		var cleanErr error
		if mgr != nil {
			cleanErr = mgr.WithTasksLock(tasksToClean, cleanFn)
		} else {
			cleanErr = cleanFn()
		}
		if cleanErr != nil {
			rollbackRemoteSec()
			rollbackSecret()
			rollbackHost()
			return fmt.Errorf("清理任务旧索引状态失败，配置已回滚: %w", cleanErr)
		}
	}

	p.mu.Lock()
	p.cfg = next.Clone()
	p.mu.Unlock()
	p.invalidateHostDirsCache()

	if mgr != nil {
		mgr.UpdateConfig(next)
	}
	if ref != nil {
		ref.UpdateConfig(next.MediaRefresh)
	}
	if gdProv != nil {
		if oldCfg.GDrive.ClientID != "" && next.GDrive.ClientID != oldCfg.GDrive.ClientID {
			// Google OAuth2 refresh_token 与签发它的 Client ID 强绑定；更换 Client ID 时自动清理旧令牌，
			// 避免界面误显示已授权以及 1 小时后刷新报 unauthorized_client。
			_ = gdProv.RevokeAuth()
		}
		gdProv.UpdateConfig(buildGDriveConfig(next.GDrive, finalSecret, saJSON))
	}
	if rcProv != nil {
		rcProv.UpdateConfig(buildRcloneConfig(next.Rclone, nextRemoteSec.RclonePassword))
	}
	if olProv != nil {
		olProv.UpdateConfig(buildOpenListConfig(next.OpenList, nextRemoteSec.OpenListPassword, nextRemoteSec.OpenListToken))
	}
	if cd2Prov != nil {
		cd2Prov.UpdateConfig(buildCloudDrive2Config(next.CloudDrive2, nextRemoteSec.CloudDrive2Password, nextRemoteSec.CloudDrive2Token))
	}
	return nil
}

// importGoogleCredentialsJSON 解析并导入 Google Cloud 下载的 OAuth JSON（桌面/Web）或 Service Account JSON。
func (p *Plugin) importGoogleCredentialsJSON(ctx context.Context, rawJSON []byte) (*gdrive.ParsedCredentials, error) {
	parsed, err := gdrive.ParseGoogleCredentialsJSON(rawJSON)
	if err != nil {
		return nil, err
	}
	p.mu.RLock()
	secrets := p.secrets
	cur := p.cfg.Clone()
	p.mu.RUnlock()

	if parsed.AuthType == config.GDriveAuthTypeServiceAccount {
		if secrets == nil {
			return nil, errors.New("密钥存储未就绪")
		}
		prevSA, _ := secrets.LoadGDriveServiceAccount()
		if err := secrets.SaveGDriveServiceAccount(parsed.RawSAJSON); err != nil {
			return nil, fmt.Errorf("保存服务账号密钥失败: %w", err)
		}
		cur.GDrive.Enabled = true
		cur.GDrive.AuthType = config.GDriveAuthTypeServiceAccount
		cur.GDrive.HasServiceAccount = true
		cur.GDrive.ServiceAccountEmail = parsed.ClientEmail
		if err := p.applyNewConfig(ctx, cur); err != nil {
			if len(prevSA) > 0 {
				_ = secrets.SaveGDriveServiceAccount(prevSA)
			} else {
				_ = secrets.DeleteGDriveServiceAccount()
			}
			return nil, err
		}
		return parsed, nil
	}

	cur.GDrive.Enabled = true
	cur.GDrive.AuthType = config.GDriveAuthTypeOAuth
	cur.GDrive.ClientID = parsed.ClientID
	cur.GDrive.ClientSecretInput = parsed.ClientSecret
	cur.GDrive.RedirectURL = parsed.RedirectURL
	if err := p.applyNewConfig(ctx, cur); err != nil {
		return nil, err
	}
	return parsed, nil
}

// revokeGDriveCredentials 清除当前授权状态（OAuth 令牌，或在服务账号模式/显式要求时清除 SA 密钥）。
func (p *Plugin) revokeGDriveCredentials(ctx context.Context, clearSA bool) error {
	gd := p.getGDriveProvider()
	if gd == nil {
		return errors.New("GDrive 模块未就绪")
	}
	if err := gd.RevokeAuth(); err != nil {
		return err
	}
	cfg := p.getConfig()
	if clearSA || cfg.GDrive.AuthType == config.GDriveAuthTypeServiceAccount {
		p.mu.RLock()
		secrets := p.secrets
		p.mu.RUnlock()
		if secrets != nil {
			if err := secrets.DeleteGDriveServiceAccount(); err != nil {
				return fmt.Errorf("删除服务账号密钥失败: %w", err)
			}
		}
		cfg.GDrive.HasServiceAccount = false
		cfg.GDrive.ServiceAccountEmail = ""
		if err := p.applyNewConfig(ctx, cfg); err != nil {
			return err
		}
	}
	return nil
}

func buildGDriveConfig(cfg config.GDriveConfig, clientSecret string, saJSON []byte) gdrive.Config {
	return gdrive.Config{
		Enabled:            cfg.Enabled,
		AuthType:           cfg.AuthType,
		ClientID:           cfg.ClientID,
		ClientSecret:       clientSecret,
		ServiceAccountJSON: saJSON,
		RedirectURL:        cfg.RedirectURL,
		ProxyURL:           cfg.ProxyURL,
		ParallelWorkers:    cfg.ParallelWorkers,
		TimeoutSec:         cfg.RequestTimeoutSec,
		MaxRetries:         cfg.MaxRetries,
		RootMappings:       append([]config.GDriveRootMapping(nil), cfg.RootMappings...),
	}
}

func buildRcloneConfig(cfg config.RcloneConfig, password string) rclone.Config {
	return rclone.Config{
		Enabled:           cfg.Enabled,
		Endpoint:          cfg.Endpoint,
		Username:          cfg.Username,
		Password:          password,
		ServeEnabled:      cfg.ServeEnabled,
		FastList:          cfg.FastList,
		ParallelWorkers:   cfg.ParallelWorkers,
		RequestTimeoutSec: cfg.RequestTimeoutSec,
		MaxRetries:        cfg.MaxRetries,
		RootMappings:      append([]config.RcloneRootMapping(nil), cfg.RootMappings...),
	}
}

func buildOpenListConfig(cfg config.OpenListConfig, password, token string) openlist.Config {
	return openlist.Config{
		Enabled:           cfg.Enabled,
		Endpoint:          cfg.Endpoint,
		AuthType:          cfg.AuthType,
		Username:          cfg.Username,
		Password:          password,
		Token:             token,
		RefreshCache:      cfg.RefreshCache,
		PerPage:           cfg.PerPage,
		ParallelWorkers:   cfg.ParallelWorkers,
		RequestTimeoutSec: cfg.RequestTimeoutSec,
		MaxRetries:        cfg.MaxRetries,
		RootMappings:      append([]config.OpenListRootMapping(nil), cfg.RootMappings...),
	}
}

func buildCloudDrive2Config(cfg config.CloudDrive2Config, password, token string) clouddrive2.Config {
	return clouddrive2.Config{
		Enabled:           cfg.Enabled,
		Endpoint:          cfg.Endpoint,
		AuthType:          cfg.AuthType,
		Username:          cfg.Username,
		Password:          password,
		Token:             token,
		ForceRefresh:      cfg.ForceRefresh,
		ParallelWorkers:   cfg.ParallelWorkers,
		RequestTimeoutSec: cfg.RequestTimeoutSec,
		MaxRetries:        cfg.MaxRetries,
		RootMappings:      append([]config.CloudDrive2RootMapping(nil), cfg.RootMappings...),
	}
}

// applySeedConfigIfPresent 在插件数据目录存在一次性迁移文件 seed_config.json 时，
// 通过官方 HostClient.ConfigSave 与隔离 SecretStore 导入 Google Drive 凭据、全局并发或任务列表，成功后立即删除源文件。
func (p *Plugin) applySeedConfigIfPresent(
	ctx context.Context,
	host *pluginsdk.HostClient,
	dataDir string,
	secrets *config.SecretStore,
	cfg config.Config,
) config.Config {
	seedPath := filepath.Join(dataDir, seedConfigFileName)
	raw, err := os.ReadFile(seedPath)
	if err != nil {
		return cfg
	}
	var seed struct {
		Workers int                  `json:"workers,omitempty"`
		GDrive  *config.GDriveConfig `json:"gdrive,omitempty"`
		Tasks   []config.TaskConfig  `json:"tasks,omitempty"`
	}
	if err := json.Unmarshal(raw, &seed); err != nil || (seed.GDrive == nil && len(seed.Tasks) == 0 && seed.Workers <= 0) {
		p.log.Log("WARN", "忽略格式无效的一次性迁移文件 seed_config.json", nil)
		return cfg
	}

	next := cfg.Clone()
	if seed.Workers > 0 {
		next.Workers = seed.Workers
	}
	var secretInput string
	if seed.GDrive != nil {
		next.GDrive.Enabled = seed.GDrive.Enabled
		if v := strings.TrimSpace(seed.GDrive.AuthType); v != "" {
			next.GDrive.AuthType = v
		}
		if v := strings.TrimSpace(seed.GDrive.ClientID); v != "" {
			next.GDrive.ClientID = v
		}
		if v := strings.TrimSpace(seed.GDrive.RedirectURL); v != "" {
			next.GDrive.RedirectURL = v
		}
		if v := strings.TrimSpace(seed.GDrive.ProxyURL); v != "" {
			next.GDrive.ProxyURL = v
		}
		if seed.GDrive.ParallelWorkers > 0 {
			next.GDrive.ParallelWorkers = seed.GDrive.ParallelWorkers
		}
		if seed.GDrive.RequestTimeoutSec > 0 {
			next.GDrive.RequestTimeoutSec = seed.GDrive.RequestTimeoutSec
		}
		if seed.GDrive.MaxRetries >= 0 {
			next.GDrive.MaxRetries = seed.GDrive.MaxRetries
		}
		if len(seed.GDrive.RootMappings) > 0 {
			next.GDrive.RootMappings = append([]config.GDriveRootMapping(nil), seed.GDrive.RootMappings...)
		}
		secretInput = strings.TrimSpace(seed.GDrive.ClientSecretInput)
		next.GDrive.ClientSecretInput = ""
	}
	if len(seed.Tasks) > 0 {
		for _, incoming := range seed.Tasks {
			replaced := false
			for i := range next.Tasks {
				if (incoming.ID != "" && next.Tasks[i].ID == incoming.ID) ||
					(incoming.Name != "" && strings.EqualFold(next.Tasks[i].Name, incoming.Name)) {
					next.Tasks[i] = incoming
					replaced = true
					break
				}
			}
			if !replaced {
				next.Tasks = append(next.Tasks, incoming)
			}
		}
	}

	if err := next.Validate(); err != nil {
		p.log.Log("WARN", "一次性迁移配置校验失败，已跳过", map[string]any{"error": err.Error()})
		return cfg
	}

	// 导入任务时同样执行原生 STRM 共存冲突护栏（fail-closed）
	if len(seed.Tasks) > 0 {
		if host == nil {
			p.log.Log("WARN", "一次性迁移任务失败：宿主能力桥不可用，无法执行原生 STRM 冲突校验", nil)
			return cfg
		}
		dirs, dErr := host.ListDirectories(ctx)
		if dErr != nil {
			p.log.Log("WARN", "一次性迁移任务等待宿主目录冲突校验就绪", map[string]any{"error": dErr.Error()})
			return cfg
		}
		if conflicts := CheckHostDirConflicts(next.Tasks, dirs); len(conflicts) > 0 {
			p.log.Log("WARN", "一次性迁移任务命中原生 STRM 冲突，已拦截", map[string]any{
				"task":   conflicts[0].TaskName,
				"dst":    conflicts[0].TaskDst,
				"native": conflicts[0].NativeStrmPath,
			})
			return cfg
		}
	}

	if secretInput != "" && secrets != nil {
		if err := secrets.SaveGDriveClientSecret(secretInput); err != nil {
			p.log.Log("WARN", "一次性迁移保存 GDrive 密钥失败", map[string]any{"error": err.Error()})
			return cfg
		}
		next.GDrive.HasClientSecret = true
	}

	if host != nil {
		if err := host.ConfigSave(ctx, next.ToMap()); err != nil {
			p.log.Log("WARN", "一次性迁移写回宿主配置失败（等待授权或重试）", map[string]any{"error": err.Error()})
			return next
		}
	}
	_ = os.Remove(seedPath)
	p.log.Log("INFO", "已从 seed_config.json 导入配置并清理迁移文件", map[string]any{
		"gdrive_enabled": next.GDrive.Enabled,
		"root_mappings":  len(next.GDrive.RootMappings),
		"tasks":          len(next.Tasks),
	})
	return next
}
