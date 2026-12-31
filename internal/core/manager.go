package core

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/refresher"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
)

var (
	ErrTaskRunning     = errors.New("该任务正在运行中")
	ErrTaskNotFound    = errors.New("任务不存在")
	videoFetchBatchMax = 512 // 每目录分片触发单次批量读库的条目阈值（包级变量便于确定性单测控制）
)

// RunOptions 控制单次任务执行模式。
type RunOptions struct {
	Trigger     string // manual | cron | event | workflow | mcp
	DryRun      bool
	RewriteOnly bool
	ForceFull   bool
}

// ProgressSnapshot 表示正在运行任务的实时状态（供前端轻量 /progress 轮询展示）。
type ProgressSnapshot struct {
	TaskID         string `json:"task_id"`
	TaskName       string `json:"task_name"`
	Running        bool   `json:"running"`
	Trigger        string `json:"trigger"`
	ScanMode       string `json:"scan_mode"`
	DryRun         bool   `json:"dry_run"`
	StartedAt      int64  `json:"started_at"`
	Scanned        int64  `json:"scanned"`
	Processed      int64  `json:"processed"`
	Skipped        int64  `json:"skipped"`
	MetadataSynced int64  `json:"metadata_synced"`
	Errors         int64  `json:"errors"`
	CurrentFile    string `json:"current_file,omitempty"`
}

// NotifyFunc 由插件层注入，用于按通知策略将告警/结果发往 MP 宿主通知渠道。
type NotifyFunc func(ctx context.Context, title, text string, isError bool)

// ConflictCheckFunc 由插件层注入，执行前复核任务输出目录是否与 MP 原生 STRM 冲突。
type ConflictCheckFunc func(ctx context.Context, task *config.TaskConfig) error

type activeRun struct {
	taskID    string
	taskName  string
	trigger   string
	scanMode  atomic.Value
	dryRun    bool
	startedAt int64
	cancel    context.CancelFunc
	done      chan struct{}

	scanned         atomic.Int64
	processed       atomic.Int64
	skipped         atomic.Int64
	metadataSynced  atomic.Int64
	errCount        atomic.Int64
	currentFile     atomic.Value
	lastProgressNS  atomic.Int64
}

func (r *activeRun) maybeUpdateCurrentFile(srcPath string) {
	n := r.scanned.Add(1)
	if n == 1 || n&255 == 0 {
		r.currentFile.Store(path.Base(srcPath))
		r.lastProgressNS.Store(time.Now().UnixNano())
		return
	}
	now := time.Now().UnixNano()
	prev := r.lastProgressNS.Load()
	if now-prev >= int64(100*time.Millisecond) && r.lastProgressNS.CompareAndSwap(prev, now) {
		r.currentFile.Store(path.Base(srcPath))
	}
}

// Manager 负责单飞任务编排、目录分片并发、任务内双池调度、稳态零写盘扫描与事件驱动单文件处理。
type Manager struct {
	mu           sync.RWMutex
	cfgPtr       atomic.Pointer[config.Config]
	store        *store.Store
	refresher    *refresher.Debouncer
	providers    map[string]source.Provider
	log          *pluginsdk.Logger
	notify       NotifyFunc
	conflictFn   ConflictCheckFunc
	tempDir      string
	eventWriter  *Writer
	rootCtx      context.Context
	rootCancel   context.CancelFunc
	running      map[string]*activeRun
	blockedTasks map[string]bool
	wg           sync.WaitGroup

	taskLocksMu sync.Mutex
	taskLocks   map[string]*sync.RWMutex

	activeBatchersMu sync.Mutex
	activeBatchers   map[string]*dbBatcher
	deleteEpoch      atomic.Int64 // 任意任务发生删除事件时递增，用于零查询判断是否需要复查墓碑
}

func NewManager(
	cfg config.Config,
	st *store.Store,
	ref *refresher.Debouncer,
	log *pluginsdk.Logger,
) *Manager {
	if log == nil {
		log = pluginsdk.NewLogger(nil)
	}
	rootCtx, rootCancel := context.WithCancel(context.Background())
	cloned := cfg.Clone()
	m := &Manager{
		store:          st,
		refresher:      ref,
		providers:      make(map[string]source.Provider),
		log:            log,
		eventWriter:    NewWriter(),
		rootCtx:        rootCtx,
		rootCancel:     rootCancel,
		running:        make(map[string]*activeRun),
		blockedTasks:   make(map[string]bool),
		taskLocks:      make(map[string]*sync.RWMutex),
		activeBatchers: make(map[string]*dbBatcher),
	}
	m.cfgPtr.Store(&cloned)
	return m
}

// SetTempDir 设置插件临时目录（用于 SeenTracker 超 4MiB 辅助库并启动时清理残留文件）。
func (m *Manager) SetTempDir(dir string) {
	m.mu.Lock()
	m.tempDir = strings.TrimSpace(dir)
	m.mu.Unlock()
	store.CleanupStaleSeenFiles(dir)
}

func (m *Manager) getTempDir() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tempDir
}

func (m *Manager) setActiveBatcher(taskID string, b *dbBatcher) {
	m.activeBatchersMu.Lock()
	m.activeBatchers[taskID] = b
	m.activeBatchersMu.Unlock()
}

func (m *Manager) clearActiveBatcher(taskID string, b *dbBatcher) {
	m.activeBatchersMu.Lock()
	if m.activeBatchers[taskID] == b {
		delete(m.activeBatchers, taskID)
	}
	m.activeBatchersMu.Unlock()
}

// dropPendingBatchEntry 须在调用方已持有 taskLock(taskID).Lock() 时调用，剔除扫描缓冲中同路径的旧待提交项并返回被剔除记录及是否由本轮实际写盘创建。
func (m *Manager) dropPendingBatchEntry(taskID, srcPath string) (*store.FileRecord, bool) {
	m.activeBatchersMu.Lock()
	b := m.activeBatchers[taskID]
	m.activeBatchersMu.Unlock()
	if b != nil {
		return b.RemoveSrcPath(srcPath)
	}
	return nil, false
}

func (m *Manager) taskLock(taskID string) *sync.RWMutex {
	m.taskLocksMu.Lock()
	defer m.taskLocksMu.Unlock()
	lk, ok := m.taskLocks[taskID]
	if !ok {
		lk = &sync.RWMutex{}
		m.taskLocks[taskID] = lk
	}
	return lk
}

func (m *Manager) RegisterProvider(p source.Provider) {
	if p == nil {
		return
	}
	m.mu.Lock()
	m.providers[p.Name()] = p
	m.mu.Unlock()
}

func (m *Manager) SetNotifyFunc(fn NotifyFunc) {
	m.mu.Lock()
	m.notify = fn
	m.mu.Unlock()
}

func (m *Manager) SetConflictCheckFunc(fn ConflictCheckFunc) {
	m.mu.Lock()
	m.conflictFn = fn
	m.mu.Unlock()
}

func (m *Manager) UpdateConfig(cfg config.Config) {
	cloned := cfg.Clone()
	m.cfgPtr.Store(&cloned)
}

func (m *Manager) Config() config.Config {
	ptr := m.cfgPtr.Load()
	if ptr == nil {
		return config.Default()
	}
	return ptr.Clone()
}

// StartTaskAsync 异步单飞启动指定任务（供 HTTP、Cron、MCP 调用，避免长扫描撞上 10 分钟 Cron 超时）。
func (m *Manager) StartTaskAsync(idOrName string, opts RunOptions) (*ProgressSnapshot, error) {
	cfg := m.Config()
	task, ok := cfg.FindTask(idOrName)
	if !ok {
		return nil, ErrTaskNotFound
	}
	run, taskCtx, err := m.acquireRun(task, opts)
	if err != nil {
		return nil, err
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer m.releaseRun(task.ID)
		_, _ = m.executeTask(taskCtx, cfg, task, opts, run)
	}()
	snap := run.snapshot()
	return &snap, nil
}

// RunTaskSync 同步执行单任务（供工作流节点或测试需要等待结果时调用）。
func (m *Manager) RunTaskSync(ctx context.Context, idOrName string, opts RunOptions) (*store.ScanHistory, error) {
	cfg := m.Config()
	task, ok := cfg.FindTask(idOrName)
	if !ok {
		return nil, ErrTaskNotFound
	}
	run, taskCtx, err := m.acquireRun(task, opts)
	if err != nil {
		return nil, err
	}
	stopLink := context.AfterFunc(ctx, run.cancel)
	defer stopLink()
	defer m.releaseRun(task.ID)
	return m.executeTask(taskCtx, cfg, task, opts, run)
}

// StopTask 停止正在运行的任务。
func (m *Manager) StopTask(idOrName string) bool {
	cfg := m.Config()
	taskID := idOrName
	if t, ok := cfg.FindTask(idOrName); ok {
		taskID = t.ID
	}
	m.mu.RLock()
	run := m.running[taskID]
	m.mu.RUnlock()
	if run == nil {
		return false
	}
	run.cancel()
	return true
}

// BlockTask 暂时禁止指定任务新启动（用于配置更新删除/改路径期间防重入）。
func (m *Manager) BlockTask(taskID string) {
	m.mu.Lock()
	m.blockedTasks[taskID] = true
	m.mu.Unlock()
}

// UnblockTask 解除指定任务的启动阻塞。
func (m *Manager) UnblockTask(taskID string) {
	m.mu.Lock()
	delete(m.blockedTasks, taskID)
	m.mu.Unlock()
}

func (m *Manager) isTaskBlocked(taskID string) bool {
	m.mu.RLock()
	blocked := m.blockedTasks[taskID]
	m.mu.RUnlock()
	return blocked
}

// WithTaskLock 在指定任务的写锁保护下执行回调（用于配置清理时与并发实时事件互斥）。
func (m *Manager) WithTaskLock(taskID string, fn func() error) error {
	lk := m.taskLock(taskID)
	lk.Lock()
	defer lk.Unlock()
	return fn()
}

// WithTasksLock 按固定排序依次获取多个任务的写锁，保证多任务原子清理无死锁。
func (m *Manager) WithTasksLock(taskIDs []string, fn func() error) error {
	if len(taskIDs) == 0 {
		return fn()
	}
	uniq := make([]string, 0, len(taskIDs))
	seen := make(map[string]bool, len(taskIDs))
	for _, id := range taskIDs {
		if !seen[id] {
			seen[id] = true
			uniq = append(uniq, id)
		}
	}
	sort.Strings(uniq)
	locks := make([]*sync.RWMutex, 0, len(uniq))
	for _, id := range uniq {
		lk := m.taskLock(id)
		lk.Lock()
		locks = append(locks, lk)
	}
	defer func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].Unlock()
		}
	}()
	return fn()
}

// StopTaskAndWait 取消正在运行的指定任务并阻塞等待其彻底退出。
func (m *Manager) StopTaskAndWait(ctx context.Context, idOrName string) error {
	cfg := m.Config()
	taskID := idOrName
	if t, ok := cfg.FindTask(idOrName); ok {
		taskID = t.ID
	}
	m.mu.RLock()
	run := m.running[taskID]
	m.mu.RUnlock()
	if run == nil {
		return nil
	}
	run.cancel()
	select {
	case <-run.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StopAll 取消全部在途任务并等待收尾（供 Stop / plugin.data.reset 调用）。
func (m *Manager) StopAll() {
	m.rootCancel()
	m.wg.Wait()
}

// ActiveSnapshots 返回所有运行中任务的实时进度快照（纯内存原子读取，零 DB 与宿主 RPC）。
func (m *Manager) ActiveSnapshots() map[string]ProgressSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]ProgressSnapshot, len(m.running))
	for id, r := range m.running {
		out[id] = r.snapshot()
	}
	return out
}

func (m *Manager) acquireRun(task *config.TaskConfig, opts RunOptions) (*activeRun, context.Context, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.blockedTasks[task.ID] {
		return nil, nil, errors.New("该任务配置正在变更，请稍后重试")
	}
	if _, exists := m.running[task.ID]; exists {
		return nil, nil, ErrTaskRunning
	}
	taskCtx, cancel := context.WithCancel(m.rootCtx)
	mode := "full"
	if opts.RewriteOnly {
		mode = "rewrite"
	} else if task.SourceType == config.SourceTypeGDrive && !opts.ForceFull {
		mode = task.GDriveScanMode
	}
	trig := opts.Trigger
	if trig == "" {
		trig = "manual"
	}
	run := &activeRun{
		taskID:    task.ID,
		taskName:  task.Name,
		trigger:   trig,
		dryRun:    opts.DryRun,
		startedAt: time.Now().Unix(),
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	run.scanMode.Store(mode)
	m.running[task.ID] = run
	return run, taskCtx, nil
}

func (m *Manager) releaseRun(taskID string) {
	m.mu.Lock()
	r, ok := m.running[taskID]
	if ok {
		r.cancel()
		delete(m.running, taskID)
	}
	m.mu.Unlock()
	if ok && r.done != nil {
		close(r.done)
	}
}

func (r *activeRun) snapshot() ProgressSnapshot {
	cur, _ := r.currentFile.Load().(string)
	mode, _ := r.scanMode.Load().(string)
	return ProgressSnapshot{
		TaskID:         r.taskID,
		TaskName:       r.taskName,
		Running:        true,
		Trigger:        r.trigger,
		ScanMode:       mode,
		DryRun:         r.dryRun,
		StartedAt:      r.startedAt,
		Scanned:        r.scanned.Load(),
		Processed:      r.processed.Load(),
		Skipped:        r.skipped.Load(),
		MetadataSynced: r.metadataSynced.Load(),
		Errors:         r.errCount.Load(),
		CurrentFile:    cur,
	}
}

// shouldBlockByTombstone 按数据源类型执行分层墓碑判定：
// - deleted_rev > scanRev（本轮在途扫描期间被外部并发事件删除）：一律拦截防复活；
// - inScanDeleted && deleted_rev == scanRev（本轮扫描自身先删后增的同路径替换）：放行并清除该扫描内墓碑；
// - GDrive（权威云端 API，provider_token 仅不透明诊断）：scanRev > deleted_rev 时允许同 file_id 从回收站合法还原；
// - 本地 / FUSE 挂载盘：指纹完全一致（疑似过期缓存）则继续拦截；新文件指纹（不同 size/mod_time 且 mod_time >= deleted_at）则放行并清除墓碑。
func shouldBlockByTombstone(task *config.TaskConfig, entry source.Entry, tomb store.Tombstone, scanRev int64, inScanDeleted bool) (block bool, clearTomb bool) {
	if tomb.DeletedRev > scanRev {
		return true, false
	}
	if inScanDeleted && tomb.DeletedRev == scanRev {
		return false, true
	}
	if task.SourceType == config.SourceTypeGDrive {
		// 权威云端 API 在 scanRev > deleted_rev 再次返回未删除/非回收站活跃项，合法放行（支持同 file_id 回收站还原）
		return false, true
	}
	// 本地 / FUSE 挂载盘：核对文件指纹是否明确更新
	if entry.FileID != "" && tomb.FileID != "" && entry.FileID != tomb.FileID {
		return false, true
	}
	if (entry.Size != tomb.FileSize || entry.ModTime != tomb.ModTime) && entry.ModTime >= tomb.DeletedAt {
		return false, true
	}
	// 指纹完全一致，疑似 FUSE/SMB 过期缓存，拒绝复活
	return true, false
}

func (m *Manager) executeTask(ctx context.Context, cfg config.Config, task *config.TaskConfig, opts RunOptions, run *activeRun) (*store.ScanHistory, error) {
	started := time.Now()
	initMode, _ := run.scanMode.Load().(string)
	hist := store.ScanHistory{
		TaskID:      task.ID,
		TaskName:    task.Name,
		TriggerType: run.trigger,
		ScanMode:    initMode,
		DryRun:      opts.DryRun,
		StartedAt:   started.Unix(),
		Status:      "success",
	}

	m.mu.RLock()
	conflictFn := m.conflictFn
	notifyFn := m.notify
	provider := m.providers[task.SourceType]
	m.mu.RUnlock()

	if conflictFn != nil {
		if err := conflictFn(ctx, task); err != nil {
			return m.finishHistory(ctx, hist, started, "failed", err.Error(), notifyFn, true), err
		}
	}

	writer := NewWriter()
	var notes []string

	// 所有执行模式（含 RewriteOnly 与 DryRun）共用 fail-closed 墓碑预检，杜绝读库失败被当成无墓碑（修复 H1）
	preTombsEpoch := m.deleteEpoch.Load()
	tombs, tErr := m.store.ListTaskTombstones(ctx, task.ID)
	if tErr != nil {
		return m.finishHistory(ctx, hist, started, "failed", "读取任务删除墓碑失败: "+tErr.Error(), notifyFn, true), tErr
	}

	if opts.RewriteOnly {
		initialTombs := make(map[string]store.Tombstone, len(tombs))
		for _, tb := range tombs {
			initialTombs[tb.SrcPath] = tb
		}
		if err := m.runRewriteOnly(ctx, cfg, task, opts.DryRun, initialTombs, preTombsEpoch, writer, run); err != nil {
			hist.Processed = run.processed.Load()
			hist.Skipped = run.skipped.Load()
			hist.Errors = run.errCount.Load()
			if hist.Errors == 0 {
				hist.Errors = 1
			}
			status := "failed"
			if errors.Is(err, context.Canceled) {
				status = "canceled"
			}
			return m.finishHistory(ctx, hist, started, status, err.Error(), notifyFn, status == "failed"), err
		}
		hist.Processed = run.processed.Load()
		hist.Skipped = run.skipped.Load()
		hist.Errors = run.errCount.Load()
		return m.finishHistory(ctx, hist, started, "success", "存量 STRM 重写完成", notifyFn, false), nil
	}

	if provider == nil {
		err := fmt.Errorf("未注册数据源驱动: %s", task.SourceType)
		return m.finishHistory(ctx, hist, started, "failed", err.Error(), notifyFn, true), err
	}

	m.log.Log("INFO", "开始执行 STRM 同步任务", map[string]any{
		"task":    task.Name,
		"source":  task.SourceType,
		"dry_run": opts.DryRun,
		"trigger": run.trigger,
	})

	scanStart := started.Unix()
	taskCopy := *task
	if opts.ForceFull && taskCopy.SourceType == config.SourceTypeGDrive {
		taskCopy.GDriveScanMode = config.GDriveScanModeFull
	}
	plan := CompileTaskPlan(&taskCopy)

	// 分配任务级单调扫描快照 revision（全程固定不抬升）；DryRun 只读获取当前 revision+1 模拟真实墓碑判定（修复 M3）
	var scanRev int64
	if !opts.DryRun {
		rev, rErr := m.store.NextTaskRevision(ctx, task.ID)
		if rErr != nil {
			return m.finishHistory(ctx, hist, started, "failed", "分配任务 revision 失败: "+rErr.Error(), notifyFn, true), rErr
		}
		scanRev = rev
	} else {
		curRev, rErr := m.store.GetTaskRevision(ctx, task.ID)
		if rErr != nil {
			return m.finishHistory(ctx, hist, started, "failed", "读取任务 revision 失败: "+rErr.Error(), notifyFn, true), rErr
		}
		scanRev = curRev + 1
	}

	// 检查数据源是否已在单遍扫描中产出伴生元数据（避免本地扫描重复 ReadDir）
	providerEmitsMeta := false
	if mep, ok := provider.(source.MetadataEmitProvider); ok && mep.EmitsMetadata() {
		providerEmitsMeta = true
	}

	var videoLimiter *rate.Limiter
	var metaLimiter *rate.Limiter
	if cfg.RateLimit > 0 {
		videoLimiter = rate.NewLimiter(rate.Limit(cfg.RateLimit), max(1, cfg.RateLimit))
		metaLimiter = rate.NewLimiter(rate.Limit(cfg.RateLimit), max(1, cfg.RateLimit))
	}
	var metaDownloader source.MetadataDownloader
	if dl, ok := provider.(source.MetadataDownloader); ok {
		metaDownloader = dl
	}

	batcher := newDBBatcher(m.store, task.ID, 500)
	taskMu := m.taskLock(task.ID)
	m.setActiveBatcher(task.ID, batcher)
	defer m.clearActiveBatcher(task.ID, batcher)

	seen := store.NewSeenTracker(m.getTempDir(), 0)
	defer func() { _ = seen.Close() }()

	// 复用上方预检已读取的墓碑集合构建本轮扫描观测索引（内存极小：仅追踪命中已有墓碑的路径）
	var existingTombPaths map[string]struct{}
	var existingTombFileIDs map[string]struct{}
	var seenTombPathsMu sync.Mutex
	seenTombPaths := make(map[string]struct{})
	seenTombFileIDs := make(map[string]struct{})
	if len(tombs) > 0 {
		existingTombPaths = make(map[string]struct{}, len(tombs))
		existingTombFileIDs = make(map[string]struct{}, len(tombs))
		for _, tb := range tombs {
			existingTombPaths[tb.SrcPath] = struct{}{}
			if tb.FileID != "" {
				existingTombFileIDs[tb.FileID] = struct{}{}
			}
		}
	}
	markTombObserved := func(srcPath, fileID string) {
		if len(existingTombPaths) == 0 {
			return
		}
		_, hitPath := existingTombPaths[srcPath]
		_, hitFID := existingTombFileIDs[fileID]
		if !hitPath && !hitFID {
			return
		}
		seenTombPathsMu.Lock()
		if hitPath {
			seenTombPaths[srcPath] = struct{}{}
		}
		if hitFID {
			seenTombFileIDs[fileID] = struct{}{}
		}
		seenTombPathsMu.Unlock()
	}

	var localSyncedDirs sync.Map
	var incrDeleted atomic.Int64
	var incrDeleteErrs atomic.Int64
	var videoErrs atomic.Int64
	var metaErrs atomic.Int64
	var seenErrs atomic.Int64

	// 仅记录本轮扫描自身执行过 KindDelete 的路径（用于允许同路径先删后增替换，绝不抬升全局 revision）
	var inScanDelMu sync.RWMutex
	inScanDeleted := make(map[string]bool)
	isInScanDeleted := func(srcPath string) bool {
		inScanDelMu.RLock()
		ok := inScanDeleted[srcPath]
		inScanDelMu.RUnlock()
		return ok
	}

	// 任务内双并发池：
	// 1) 视频池采用有界确定性目录分片队列（FNV-32a(dir)%workers），保证交错 A/B/A 目录流仍 100% 单 worker 亲和且单目录严控内存上限（修复 M5）；
	// 2) 伴生元数据池独立限流，两者共享完成屏障（必须全部完成才推进游标/GC/返回）。
	videoPool := newVideoShardPool(ctx, max(1, cfg.Workers), videoFetchBatchMax, func(batch []source.Entry) {
		m.processVideoDirBatch(
			ctx, plan, batch, scanRev, scanStart, opts.DryRun,
			providerEmitsMeta, len(existingTombPaths) > 0, isInScanDeleted,
			writer, batcher, seen, run,
			&localSyncedDirs, taskMu, videoLimiter, &videoErrs, &seenErrs,
		)
	})
	defer videoPool.Close()

	var metaEG errgroup.Group
	metaWorkers := max(1, cfg.Workers)
	metaEG.SetLimit(metaWorkers)
	var remoteDlSem chan struct{}
	if metaDownloader != nil || taskCopy.SourceType != config.SourceTypeLocal {
		remoteDlSem = make(chan struct{}, max(1, min(cfg.Workers, 4)))
	}

	// 按目录聚批伴生元数据条目（送入独立 metaEG 池，不阻塞主车道）
	const metaBatchMax = 128
	var pendingMetaDir string
	var pendingMetas []source.Entry
	flushPendingMetas := func() {
		if len(pendingMetas) == 0 {
			return
		}
		batch := pendingMetas
		pendingMetas = nil
		pendingMetaDir = ""
		metaEG.Go(func() error {
			m.processMetadataDirBatch(
				ctx, plan, batch, scanRev, opts.DryRun,
				metaDownloader, remoteDlSem, writer, batcher, run,
				taskMu, metaLimiter, &metaErrs,
			)
			return nil
		})
	}

	scanCtx := source.WithDeferredFolderCommit(source.WithDryRun(ctx, opts.DryRun))
	emitEntry := func(entry source.Entry) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		run.maybeUpdateCurrentFile(entry.SrcPath)

		// 删除事件必须排干先前的在途视频/伴生任务与批量写入后同步串行执行，使用扫描快照 scanRev 防覆盖更新的实时事件。
		if entry.Kind == source.KindDelete {
			videoPool.Drain()
			flushPendingMetas()
			_ = metaEG.Wait()
			if !opts.DryRun {
				taskMu.RLock()
				fErr := batcher.Flush(ctx)
				taskMu.RUnlock()
				if fErr != nil {
					run.errCount.Add(1)
					notes = append(notes, "批量提交索引失败: "+fErr.Error())
				}
			}
			taskMu.Lock()
			dropped, writtenByPlugin := batcher.RemoveSrcPath(entry.SrcPath)
			var fallback *store.FileRecord
			if writtenByPlugin {
				fallback = dropped
			}
			del, err := DeleteSingleEntryWithFallback(ctx, m.store, &taskCopy, entry.SrcPath, fallback, scanRev, "", opts.DryRun, m.log, func(p string) {
				if m.refresher != nil && !opts.DryRun {
					m.refresher.Add(p)
				}
			})
			// 严格在任务写锁内、墓碑提交之后再发布 deleteEpoch（修复 B1）
			m.deleteEpoch.Add(1)
			taskMu.Unlock()
			if err != nil {
				run.errCount.Add(1)
				incrDeleteErrs.Add(1)
				m.log.Log("WARN", "处理增量删除失败", map[string]any{"src": entry.SrcPath, "error": err.Error()})
				return err
			}
			if del {
				incrDeleted.Add(1)
				if m.eventWriter != nil {
					m.eventWriter.ClearDirCache()
				}
			}
			inScanDelMu.Lock()
			inScanDeleted[entry.SrcPath] = true
			inScanDelMu.Unlock()
			return nil
		}

		// 伴生元数据条目（LocalFS 单遍扫描、GDrive 或原生直连数据源直接流式产出）
		if entry.IsMetadata {
			if !plan.MatchesMetadata(entry.RelPath) {
				return nil
			}
			dir := path.Dir(entry.RelPath)
			if len(pendingMetas) > 0 && (dir != pendingMetaDir || len(pendingMetas) >= metaBatchMax) {
				flushPendingMetas()
			}
			pendingMetaDir = dir
			pendingMetas = append(pendingMetas, entry)
			return nil
		}

		// 视频条目过滤（使用预编译计划，零每文件正则开销）
		if !plan.MatchesVideo(entry) {
			return nil
		}
		markTombObserved(entry.SrcPath, entry.FileID)
		videoPool.Submit(entry)
		return nil
	}

	var (
		summary source.ScanSummary
		scanErr error
	)
	if bp, ok := provider.(source.BatchProvider); ok {
		summary, scanErr = bp.ScanBatches(scanCtx, &taskCopy, func(b source.DirBatch) error {
			for _, entry := range b.Entries {
				if err := emitEntry(entry); err != nil {
					return err
				}
			}
			return nil
		})
	} else {
		summary, scanErr = provider.Scan(scanCtx, &taskCopy, emitEntry)
	}

	// 排干双并发池（共享完成屏障：视频与伴生全部完成后才可继续提交、推游标与 GC）
	videoPool.Close()
	flushPendingMetas()
	_ = metaEG.Wait()

	hist.GCDeleted += incrDeleted.Load()
	if !opts.DryRun {
		taskMu.RLock()
		flushErr := batcher.Flush(ctx)
		taskMu.RUnlock()
		if flushErr != nil {
			run.errCount.Add(1)
			notes = append(notes, "批量提交索引失败: "+flushErr.Error())
		}
	}

	if summary.ScanMode != "" {
		hist.ScanMode = summary.ScanMode
		run.scanMode.Store(summary.ScanMode)
	}

	if scanErr != nil {
		hist.Processed = run.processed.Load()
		hist.Skipped = run.skipped.Load()
		hist.MetadataSynced = run.metadataSynced.Load()
		hist.Errors = run.errCount.Load() + 1
		status := "failed"
		if errors.Is(scanErr, context.Canceled) {
			status = "canceled"
		}
		return m.finishHistory(ctx, hist, started, status, scanErr.Error(), notifyFn, status == "failed"), scanErr
	}

	if summary.DuplicateCollisions > 0 {
		msg := fmt.Sprintf("检测到 %d 处远端同目录重名/同基名碰撞文件，已按确定性规则保留唯一胜出者", summary.DuplicateCollisions)
		notes = append(notes, msg)
		m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name, "duplicate_collisions": summary.DuplicateCollisions})
	}

	batchFailed := batcher.HasUncommittedFailure()
	if batchFailed {
		msg := "SQLite 批量索引写入存在未提交失败，已阻止推进增量游标并熔断跳过 GC"
		notes = append(notes, msg)
		m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name, "error": fmt.Sprint(batcher.Err())})
	}

	// 安全 GC：仅全量扫描且无目录列举错误、无批量落库失败、无视频/伴生/已见集合错误且未取消时执行（先于推进 ChangeToken！）
	gcFailed := false
	gcBypassed := false
	if summary.FullScan && taskCopy.GC.DeleteInvalidStrm {
		if summary.ListErrors > 0 {
			msg := fmt.Sprintf("本轮扫描发生 %d 次目录列举错误，已熔断跳过 GC 防止误删", summary.ListErrors)
			notes = append(notes, msg)
			m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name})
		} else if batchFailed {
			// 已记录熔断日志
		} else if videoErrs.Load() > 0 || metaErrs.Load() > 0 || seenErrs.Load() > 0 {
			msg := fmt.Sprintf("本轮扫描存在处理异常（视频错误 %d / 伴生错误 %d / 已见集合错误 %d），已熔断跳过 GC 防止误删",
				videoErrs.Load(), metaErrs.Load(), seenErrs.Load())
			notes = append(notes, msg)
			m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name})
		} else if ctx.Err() == nil {
			gcRes, gcErr := RunSafeGCWithSeen(ctx, m.store, &taskCopy, scanRev, scanStart, seen, opts.DryRun, taskMu, m.log, func(p string) {
				if m.refresher != nil && !opts.DryRun {
					m.refresher.Add(p)
				}
			})
			if gcErr != nil {
				gcFailed = true
				run.errCount.Add(1)
				notes = append(notes, "GC 异常: "+gcErr.Error())
			} else if gcRes != nil {
				hist.GCDeleted += gcRes.DeletedStrm
				hist.GCDirsDeleted += gcRes.DeletedDirs
				if gcRes.DeletedDirs > 0 && m.eventWriter != nil {
					m.eventWriter.ClearDirCache()
				}
				if gcRes.Bypassed {
					gcBypassed = true
					notes = append(notes, gcRes.BypassReason)
				}
				if gcRes.SkippedNativeMP > 0 {
					notes = append(notes, fmt.Sprintf("已自动保护跳过 %d 个 MP 原生 STRM", gcRes.SkippedNativeMP))
				}
				for _, ge := range gcRes.Errors {
					gcFailed = true
					run.errCount.Add(1)
					m.log.Log("WARN", "GC 单项错误", map[string]any{"task": taskCopy.Name, "error": ge.Error()})
				}
			}
		}
	}

	// 无错全量扫描后的分层墓碑清理（在任务锁内按精确 revision 核对后删除，远程挂载盘默认永不因缺席自动过期）
	if summary.FullScan && !opts.DryRun && summary.ListErrors == 0 && !batchFailed && !gcFailed && !gcBypassed &&
		videoErrs.Load() == 0 && metaErrs.Load() == 0 && seenErrs.Load() == 0 && len(existingTombPaths) > 0 && ctx.Err() == nil {
		m.reconcileTombstonesAfterFullScan(ctx, plan, scanRev, taskMu, seenTombPaths, seenTombFileIDs)
	}

	// 保存 GDrive 目录映射与增量游标（共享同一成功屏障：双池、索引提交与 GC 全部零错误且未触发保护熔断后先落目录映射、再推 ChangeToken）
	canAdvanceToken := !opts.DryRun &&
		summary.ListErrors == 0 &&
		!batchFailed &&
		!gcFailed &&
		!gcBypassed &&
		incrDeleteErrs.Load() == 0 &&
		videoErrs.Load() == 0 &&
		metaErrs.Load() == 0 &&
		seenErrs.Load() == 0 &&
		summary.NextChangeToken != ""
	if taskCopy.SourceType == config.SourceTypeGDrive && canAdvanceToken {
		if summary.CommitFolders != nil {
			if fErr := summary.CommitFolders(ctx); fErr != nil {
				canAdvanceToken = false
				run.errCount.Add(1)
				notes = append(notes, "持久化 GDrive 文件夹映射失败: "+fErr.Error())
				m.log.Log("WARN", "持久化 GDrive 文件夹映射失败，已阻止推进增量游标", map[string]any{"task": taskCopy.Name, "error": fErr.Error()})
			}
		}
	}
	if taskCopy.SourceType == config.SourceTypeGDrive && canAdvanceToken {
		prev, _ := m.store.GetGDriveState(ctx, taskCopy.ID)
		nextSt := store.GDriveState{
			TaskID:       taskCopy.ID,
			DriveID:      summary.DriveID,
			FolderID:     summary.FolderID,
			ChangeToken:  summary.NextChangeToken,
			LastIncrScan: time.Now().Unix(),
		}
		if prev != nil {
			if nextSt.DriveID == "" {
				nextSt.DriveID = prev.DriveID
			}
			if nextSt.FolderID == "" {
				nextSt.FolderID = prev.FolderID
			}
			nextSt.LastFullScan = prev.LastFullScan
		}
		if summary.FullScan {
			nextSt.LastFullScan = time.Now().Unix()
		}
		if err := m.store.SaveGDriveState(ctx, nextSt); err != nil {
			m.log.Log("WARN", "持久化 GDrive ChangeToken 失败", map[string]any{"task": taskCopy.Name, "error": err.Error()})
		}
	}

	hist.Processed = run.processed.Load()
	hist.Skipped = run.skipped.Load()
	hist.MetadataSynced = run.metadataSynced.Load()
	hist.Errors = run.errCount.Load() + summary.ListErrors

	status := "success"
	if hist.Errors > 0 || len(notes) > 0 {
		status = "warning"
	}
	summaryText := strings.Join(notes, "；")
	isErr := status == "warning" && (hist.Errors > 0 || strings.Contains(summaryText, "保护") || strings.Contains(summaryText, "熔断"))
	return m.finishHistory(ctx, hist, started, status, summaryText, notifyFn, isErr), nil
}

func (m *Manager) reconcileTombstonesAfterFullScan(
	ctx context.Context,
	plan *CompiledTaskPlan,
	scanRev int64,
	taskMu *sync.RWMutex,
	seenPaths map[string]struct{},
	seenFileIDs map[string]struct{},
) {
	if taskMu != nil {
		taskMu.Lock()
		defer taskMu.Unlock()
	}
	tombs, err := m.store.ListTaskTombstones(ctx, plan.Task.ID)
	if err != nil || len(tombs) == 0 {
		return
	}
	now := time.Now().Unix()
	toClear := make(map[string]int64)
	for _, tb := range tombs {
		if tb.DeletedRev >= scanRev {
			continue
		}
		if _, present := seenPaths[tb.SrcPath]; present {
			continue
		}
		switch {
		case plan.Task.SourceType == config.SourceTypeGDrive:
			// GDrive 权威全量 + Changes overlay 已确认该路径与旧 FileID 均缺席
			if tb.FileID != "" {
				if _, presentID := seenFileIDs[tb.FileID]; presentID {
					continue
				}
			}
			toClear[tb.SrcPath] = tb.DeletedRev
		case plan.TrustedSrcFS:
			// 可信本地 POSIX 文件系统，VFS 强一致，缺席即确认已删除
			toClear[tb.SrcPath] = tb.DeletedRev
		default:
			// 远程挂载盘（FUSE/SMB/NFS）：默认永不因缺席自动清除；仅当用户显式开启非安全 TTL 且已超期才清理
			if plan.Task.UnsafeTombstoneTTLHours > 0 {
				ttlSec := int64(plan.Task.UnsafeTombstoneTTLHours) * 3600
				if now-tb.DeletedAt > ttlSec {
					toClear[tb.SrcPath] = tb.DeletedRev
				}
			}
		}
	}
	if len(toClear) > 0 {
		_ = m.store.DeleteTombstonesByRev(ctx, plan.Task.ID, toClear)
	}
}

// processVideoDirBatch 按目录批处理视频条目：
// 1. 1 次 readDB 批量查询全部已有索引与墓碑（取代每文件 GetFile）；
// 2. 1 次目标目录 ReadDir 快速判断文件存在性（取代每文件 os.Stat）；
// 3. 稳态未变文件零 SQLite 写盘，仅在 SeenTracker 中登记稳定 record_id。
func (m *Manager) processVideoDirBatch(
	ctx context.Context,
	plan *CompiledTaskPlan,
	batch []source.Entry,
	scanRev int64,
	scanStart int64,
	dryRun bool,
	providerEmitsMeta bool,
	hadInitialTombs bool,
	isInScanDeleted func(string) bool,
	writer *Writer,
	batcher *dbBatcher,
	seen *store.SeenTracker,
	run *activeRun,
	localSyncedDirs *sync.Map,
	taskMu *sync.RWMutex,
	limiter *rate.Limiter,
	videoErrs *atomic.Int64,
	seenErrs *atomic.Int64,
) {
	task := plan.Task
	srcPaths := make([]string, len(batch))
	for i, e := range batch {
		srcPaths[i] = e.SrcPath
	}

	// 批量查只读连接池（512 条/次，不抢写锁）
	existingMap, err := m.store.GetFilesBySrcPaths(ctx, task.ID, srcPaths)
	if err != nil {
		seenErrs.Add(1)
		for _, e := range batch {
			run.errCount.Add(1)
			videoErrs.Add(1)
			m.log.Log("WARN", "批量读取文件索引失败", map[string]any{"src": e.SrcPath, "error": err.Error()})
		}
		return
	}
	preEpoch := m.deleteEpoch.Load()
	var tombMap map[string]store.Tombstone
	if hadInitialTombs || preEpoch > 0 {
		tm, tErr := m.store.GetTombstonesBySrcPaths(ctx, task.ID, srcPaths)
		if tErr != nil {
			seenErrs.Add(1)
			for _, e := range batch {
				run.errCount.Add(1)
				videoErrs.Add(1)
				m.log.Log("WARN", "批量读取删除墓碑失败", map[string]any{"src": e.SrcPath, "error": tErr.Error()})
			}
			return
		}
		tombMap = tm
	}

	// 对同批次目标目录做有界缓存（最多 64 目录），即使遇到交错目录流也无需重复 ReadDir(-1)
	const maxDstDirCache = 64
	dstDirCache := make(map[string]map[string]struct{}, 8)
	ensureDstDirSet := func(strmPath string) bool {
		dir := filepath.Dir(strmPath)
		names, cached := dstDirCache[dir]
		if !cached {
			if len(dstDirCache) >= maxDstDirCache {
				clear(dstDirCache)
			}
			names = make(map[string]struct{})
			if f, oErr := os.Open(dir); oErr == nil {
				if des, rErr := f.ReadDir(-1); rErr == nil {
					for _, de := range des {
						names[de.Name()] = struct{}{}
					}
				}
				_ = f.Close()
			}
			dstDirCache[dir] = names
		}
		_, exists := names[filepath.Base(strmPath)]
		return exists
	}

	markDstDirExists := func(strmPath string) {
		dir := filepath.Dir(strmPath)
		if names, cached := dstDirCache[dir]; cached {
			names[filepath.Base(strmPath)] = struct{}{}
		}
	}

	for _, entry := range batch {
		if ctx.Err() != nil {
			return
		}
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				return
			}
		}

		// 检查删除事件墓碑防复活
		if tomb, hasTomb := tombMap[entry.SrcPath]; hasTomb {
			block, clearTomb := shouldBlockByTombstone(task, entry, tomb, scanRev, isInScanDeleted(entry.SrcPath))
			if block {
				run.skipped.Add(1)
				continue
			}
			if clearTomb && !dryRun {
				_ = m.store.DeleteTombstoneIfRevLE(ctx, task.ID, entry.SrcPath, scanRev)
			}
		}

		strmPath, pErr := plan.ComputeStrmPath(entry.RelPath)
		if pErr != nil {
			run.errCount.Add(1)
			videoErrs.Add(1)
			m.log.Log("WARN", "计算 STRM 路径失败", map[string]any{"src": entry.SrcPath, "error": pErr.Error()})
			continue
		}

		if err := m.processSingleVideoInBatch(
			ctx, plan, entry, strmPath, existingMap, ensureDstDirSet, markDstDirExists,
			scanRev, scanStart, preEpoch, dryRun, providerEmitsMeta,
			isInScanDeleted, writer, batcher, seen, run, localSyncedDirs, taskMu, seenErrs,
		); err != nil {
			run.errCount.Add(1)
			videoErrs.Add(1)
			m.log.Log("WARN", "处理视频条目失败", map[string]any{"src": entry.SrcPath, "error": err.Error()})
		}
	}
}

func (m *Manager) processSingleVideoInBatch(
	ctx context.Context,
	plan *CompiledTaskPlan,
	entry source.Entry,
	strmPath string,
	existingMap map[string]store.FileRecord,
	existsInDstDir func(string) bool,
	markDstDirExists func(string),
	scanRev int64,
	scanStart int64,
	preEpoch int64,
	dryRun bool,
	providerEmitsMeta bool,
	isInScanDeleted func(string) bool,
	writer *Writer,
	batcher *dbBatcher,
	seen *store.SeenTracker,
	run *activeRun,
	localSyncedDirs *sync.Map,
	taskMu *sync.RWMutex,
	seenErrs *atomic.Int64,
) error {
	task := plan.Task
	if taskMu != nil {
		taskMu.RLock()
		defer taskMu.RUnlock()
	}

	// 若批查询之后并发发生了删除事件，在 taskMu.RLock 内二次核验墓碑，杜绝写盘复活（查询失败按 fail-closed 中止本条目）
	if m.deleteEpoch.Load() != preEpoch {
		tm, tErr := m.store.GetTombstonesBySrcPaths(ctx, task.ID, []string{entry.SrcPath})
		if tErr != nil {
			seenErrs.Add(1)
			return fmt.Errorf("二次核验删除墓碑失败: %w", tErr)
		}
		if tomb, hasTomb := tm[entry.SrcPath]; hasTomb {
			block, clearTomb := shouldBlockByTombstone(task, entry, tomb, scanRev, isInScanDeleted(entry.SrcPath))
			if block {
				run.skipped.Add(1)
				return nil
			}
			if clearTomb && !dryRun {
				_ = m.store.DeleteTombstoneIfRevLE(ctx, task.ID, entry.SrcPath, scanRev)
			}
		}
	}

	var existing *store.FileRecord
	if rec, ok := existingMap[entry.SrcPath]; ok {
		rCopy := rec
		existing = &rCopy
	}
	strmExistsOnDisk := existsInDstDir(strmPath)

	sourceChanged := existing == nil ||
		existing.FileSize != entry.Size ||
		existing.ModTime != entry.ModTime ||
		existing.StrmPath != strmPath

	// 稳态未变快路径：零 SQLite 写盘（仅登记 SeenTracker，DryRun 也必须登记以便模拟 GC 准确计缺席）
	if existing != nil && !sourceChanged && strmExistsOnDisk && !task.OverwriteExisting {
		run.skipped.Add(1)
		if existing.RecordID > 0 {
			if err := seen.Mark(existing.RecordID); err != nil {
				seenErrs.Add(1)
				return err
			}
		}
		if !dryRun {
			// 若记录由 transfer.complete 秒级创建（file_id 为空），无损回填 GDrive FileID 且不重写 .strm
			if entry.FileID != "" && existing.FileID != entry.FileID {
				return batcher.AddUpsert(ctx, store.FileRecord{
					TaskID:      task.ID,
					SrcPath:     entry.SrcPath,
					StrmPath:    strmPath,
					FileID:      entry.FileID,
					FileSize:    entry.Size,
					ModTime:     entry.ModTime,
					LastSeen:    scanStart,
					SeenRev:     scanRev,
					StrmSize:    existing.StrmSize,
					StrmMtimeNS: existing.StrmMtimeNS,
					ContentHash: existing.ContentHash,
					UpdatedAt:   time.Now().Unix(),
				}, false)
			}
			if existing.MissCount > 0 || existing.GCStatus != store.GCStatusActive {
				return batcher.AddResetMiss(ctx, existing.RecordID)
			}
		}
		return nil
	}

	if existing == nil && strmExistsOnDisk && !task.OverwriteExisting {
		run.skipped.Add(1)
		if !dryRun {
			var strmSize, strmMtimeNS int64
			if fi, sErr := os.Stat(strmPath); sErr == nil {
				strmSize = fi.Size()
				strmMtimeNS = fi.ModTime().UnixNano()
			}
			// 仅回填磁盘既有未入库 STRM 的索引，writtenByPlugin=false 绝不授权删除事件误删原有文件（修复 H7）
			return batcher.AddUpsert(ctx, store.FileRecord{
				TaskID:      task.ID,
				SrcPath:     entry.SrcPath,
				StrmPath:    strmPath,
				FileID:      entry.FileID,
				FileSize:    entry.Size,
				ModTime:     entry.ModTime,
				LastSeen:    scanStart,
				SeenRev:     scanRev,
				StrmSize:    strmSize,
				StrmMtimeNS: strmMtimeNS,
				UpdatedAt:   time.Now().Unix(),
			}, false)
		}
		return nil
	}

	content, err := plan.RenderContent(entry.SrcPath, entry.RelPath)
	if err != nil {
		return err
	}
	contentHash := HashContent(content)
	written, strmSize, strmMtimeNS, err := writer.WriteAtomicChecked(
		strmPath, content, contentHash, existing, plan.TrustedDstFS, dryRun,
	)
	if err != nil {
		return err
	}
	if written {
		run.processed.Add(1)
		if !dryRun {
			if markDstDirExists != nil {
				markDstDirExists(strmPath)
			}
			if m.refresher != nil {
				m.refresher.Add(strmPath)
			}
		}
	} else {
		run.skipped.Add(1)
	}

	// 仅当数据源未在单遍扫描产出伴生元数据时，回退按目录同步（兼容自定义/测试本地 Provider）
	if !providerEmitsMeta && task.SourceType == config.SourceTypeLocal && task.HasCompanionSync() {
		srcDir := filepath.Dir(entry.SrcPath)
		if _, already := localSyncedDirs.LoadOrStore(srcDir, struct{}{}); !already {
			synced, errs := writer.SyncLocalDirCompanions(task, srcDir, dryRun)
			if synced > 0 {
				run.metadataSynced.Add(synced)
			}
			for _, me := range errs {
				m.log.Log("WARN", "本地伴生文件同步失败", map[string]any{"dir": srcDir, "error": me.Error()})
			}
		}
	}

	if existing != nil && existing.RecordID > 0 {
		if err := seen.Mark(existing.RecordID); err != nil {
			seenErrs.Add(1)
			return err
		}
	}
	if !dryRun {
		return batcher.AddUpsert(ctx, store.FileRecord{
			TaskID:      task.ID,
			SrcPath:     entry.SrcPath,
			StrmPath:    strmPath,
			FileID:      entry.FileID,
			FileSize:    entry.Size,
			ModTime:     entry.ModTime,
			LastSeen:    scanStart,
			SeenRev:     scanRev,
			StrmSize:    strmSize,
			StrmMtimeNS: strmMtimeNS,
			ContentHash: contentHash,
			UpdatedAt:   time.Now().Unix(),
		}, written)
	}
	return nil
}

// processMetadataDirBatch 在独立的伴生元数据并发池中同步一批伴生文件，并在 metadata_index 中追踪 pending->synced/failed 状态。
func (m *Manager) processMetadataDirBatch(
	ctx context.Context,
	plan *CompiledTaskPlan,
	batch []source.Entry,
	scanRev int64,
	dryRun bool,
	dl source.MetadataDownloader,
	remoteDlSem chan struct{},
	writer *Writer,
	batcher *dbBatcher,
	run *activeRun,
	taskMu *sync.RWMutex,
	limiter *rate.Limiter,
	metaErrs *atomic.Int64,
) {
	task := plan.Task
	relPaths := make([]string, len(batch))
	for i, e := range batch {
		relPaths[i] = e.RelPath
	}
	existingMap, _ := m.store.GetMetadataByRelPaths(ctx, task.ID, relPaths)

	acquireRemoteSem := func() bool {
		if remoteDlSem == nil {
			return true
		}
		select {
		case remoteDlSem <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	releaseRemoteSem := func() {
		if remoteDlSem != nil {
			<-remoteDlSem
		}
	}

	for _, e := range batch {
		if ctx.Err() != nil {
			return
		}
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				return
			}
		}
		var existing *store.MetadataRecord
		if rec, ok := existingMap[e.RelPath]; ok {
			rc := rec
			existing = &rc
		}
		scope, ownerRel := ClassifyCompanionScope(e.RelPath)
		_, compMode := plan.CompanionMode(e.RelPath)
		if compMode == "" {
			compMode = ResolveCompanionMode(task, e.RelPath)
		}

		var (
			synced     bool
			dstPath    string
			dstSize    int64
			dstMtimeNS int64
			syncErr    error
		)
		if task.SourceType != config.SourceTypeLocal {
			if compMode == config.MetadataModeSymlink {
				linkTarget := plan.ResolveCompanionSymlinkTarget(e.SrcPath)
				var fallbackCopy bool
				taskMu.RLock()
				synced, dstPath, dstSize, dstMtimeNS, fallbackCopy, syncErr = writer.SyncCompanionSymlinkTracked(
					task, linkTarget, e.RelPath, e.FileID, e.Size, e.ModTime, existing, dryRun,
				)
				taskMu.RUnlock()
				if fallbackCopy && dl != nil {
					if !acquireRemoteSem() {
						return
					}
					taskMu.RLock()
					synced, dstPath, dstSize, dstMtimeNS, syncErr = writer.SyncRemoteCompanionFileTracked(
						ctx, dl, task, e.FileID, e.RelPath, e.Size, e.ModTime, existing, dryRun,
					)
					taskMu.RUnlock()
					releaseRemoteSem()
				}
			} else {
				if dl == nil {
					syncErr = fmt.Errorf("远程数据源 %s 未实现伴生下载接口", task.SourceType)
				} else {
					if !acquireRemoteSem() {
						return
					}
					taskMu.RLock()
					synced, dstPath, dstSize, dstMtimeNS, syncErr = writer.SyncRemoteCompanionFileTracked(
						ctx, dl, task, e.FileID, e.RelPath, e.Size, e.ModTime, existing, dryRun,
					)
					taskMu.RUnlock()
					releaseRemoteSem()
				}
			}
		} else {
			taskMu.RLock()
			synced, dstPath, dstSize, dstMtimeNS, syncErr = writer.SyncLocalCompanionFileTracked(
				task, e.SrcPath, e.RelPath, e.Size, e.ModTime, existing, dryRun,
			)
			taskMu.RUnlock()
		}

		now := time.Now().Unix()
		if syncErr != nil {
			run.errCount.Add(1)
			metaErrs.Add(1)
			m.log.Log("WARN", "同步伴生元数据失败", map[string]any{"rel": e.RelPath, "error": syncErr.Error()})
			if !dryRun && dstPath != "" {
				attempt := 1
				if existing != nil {
					attempt = existing.Attempt + 1
				}
				_ = batcher.AddMetadata(ctx, store.MetadataRecord{
					TaskID:       task.ID,
					RelPath:      e.RelPath,
					DstPath:      dstPath,
					FileID:       e.FileID,
					Scope:        scope,
					OwnerRelPath: ownerRel,
					SrcSize:      e.Size,
					SrcModTime:   e.ModTime,
					Status:       store.MetaStatusFailed,
					Attempt:      attempt,
					LastError:    syncErr.Error(),
					SeenRev:      scanRev,
					UpdatedAt:    now,
				})
			}
			continue
		}

		if synced {
			run.metadataSynced.Add(1)
		}
		if !dryRun && dstPath != "" && (synced || existing == nil || existing.Status != store.MetaStatusSynced) {
			_ = batcher.AddMetadata(ctx, store.MetadataRecord{
				TaskID:       task.ID,
				RelPath:      e.RelPath,
				DstPath:      dstPath,
				FileID:       e.FileID,
				Scope:        scope,
				OwnerRelPath: ownerRel,
				SrcSize:      e.Size,
				SrcModTime:   e.ModTime,
				DstSize:      dstSize,
				DstMtimeNS:   dstMtimeNS,
				Status:       store.MetaStatusSynced,
				Attempt:      0,
				LastError:    "",
				SeenRev:      scanRev,
				UpdatedAt:    now,
			})
		}
	}
}

func (m *Manager) runRewriteOnly(ctx context.Context, cfg config.Config, task *config.TaskConfig, dryRun bool, initialTombs map[string]store.Tombstone, startDelEpoch int64, writer *Writer, run *activeRun) error {
	plan := CompileTaskPlan(task)
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(cfg.Workers)
	batcher := newDBBatcher(m.store, task.ID, 500)
	taskMu := m.taskLock(task.ID)
	m.setActiveBatcher(task.ID, batcher)
	defer m.clearActiveBatcher(task.ID, batcher)

	// 按 record_id 顺序分页流式读取，并按页内目录分片交给 worker；首个墓碑读取或写盘错误立即取消其余 worker（修复 H1）
	iterErr := m.store.IterateTaskFilesByRecordID(egCtx, task.ID, 1000, func(page []store.FileRecord) error {
		if egCtx.Err() != nil {
			return egCtx.Err()
		}
		// 按目标目录分组，确保同目录串行写盘不争抢 i_rwsem
		groups := make(map[string][]store.FileRecord)
		order := make([]string, 0)
		for _, rec := range page {
			dir := filepath.Dir(rec.StrmPath)
			if _, ok := groups[dir]; !ok {
				order = append(order, dir)
			}
			groups[dir] = append(groups[dir], rec)
		}
		for _, dir := range order {
			recs := groups[dir]
			eg.Go(func() error {
				for _, r := range recs {
					if egCtx.Err() != nil {
						return nil
					}
					run.maybeUpdateCurrentFile(r.SrcPath)
					if tb, hasInitTomb := initialTombs[r.SrcPath]; hasInitTomb && tb.DeletedRev > 0 && tb.DeletedRev >= r.SeenRev {
						continue
					}
					rel, rErr := filepath.Rel(plan.SrcRoot, r.SrcPath)
					if rErr != nil {
						run.errCount.Add(1)
						return fmt.Errorf("计算重写相对路径失败 (%s): %w", r.SrcPath, rErr)
					}
					relSlash := filepath.ToSlash(rel)
					strmPath, pErr := plan.ComputeStrmPath(relSlash)
					if pErr != nil {
						run.errCount.Add(1)
						return fmt.Errorf("计算重写目标路径失败 (%s): %w", r.SrcPath, pErr)
					}
					content, cErr := plan.RenderContent(r.SrcPath, relSlash)
					if cErr != nil {
						run.errCount.Add(1)
						return fmt.Errorf("渲染重写内容失败 (%s): %w", r.SrcPath, cErr)
					}
					contentHash := HashContent(content)

					taskMu.RLock()
					if egCtx.Err() != nil {
						taskMu.RUnlock()
						return nil
					}
					// 仅当预检开始后发生过删除事件时才二次查询墓碑，查询失败严格 fail-closed 立即取消其余 worker 停止写入（修复 B1/H1）
					if m.deleteEpoch.Load() != startDelEpoch {
						cur, gErr := m.store.GetTombstonesBySrcPaths(egCtx, task.ID, []string{r.SrcPath})
						if gErr != nil {
							taskMu.RUnlock()
							run.errCount.Add(1)
							return fmt.Errorf("重写期间读取删除墓碑失败 (%s): %w", r.SrcPath, gErr)
						}
						if tb, deleted := cur[r.SrcPath]; deleted && tb.DeletedRev > 0 && tb.DeletedRev >= r.SeenRev {
							taskMu.RUnlock()
							continue
						}
					}
					written, strmSize, strmMtimeNS, wErr := writer.WriteAtomicChecked(
						strmPath, content, contentHash, &r, plan.TrustedDstFS, dryRun,
					)
					if wErr != nil {
						taskMu.RUnlock()
						run.errCount.Add(1)
						return fmt.Errorf("重写 STRM 失败 (%s): %w", strmPath, wErr)
					}
					if written {
						run.processed.Add(1)
						if !dryRun {
							cur := r
							cur.StrmPath = strmPath
							cur.StrmSize = strmSize
							cur.StrmMtimeNS = strmMtimeNS
							cur.ContentHash = contentHash
							cur.UpdatedAt = time.Now().Unix()
							if bErr := batcher.AddUpsert(egCtx, cur, true); bErr != nil {
								taskMu.RUnlock()
								run.errCount.Add(1)
								return fmt.Errorf("重写期间提交索引失败 (%s): %w", r.SrcPath, bErr)
							}
						}
					} else {
						run.skipped.Add(1)
						// 若存量记录尚未缓存三元摘要，则顺便补齐以加速后续所有重写与扫描
						if !dryRun && (r.ContentHash != contentHash || r.StrmSize != strmSize || r.StrmMtimeNS != strmMtimeNS || strmPath != r.StrmPath) {
							cur := r
							cur.StrmPath = strmPath
							cur.StrmSize = strmSize
							cur.StrmMtimeNS = strmMtimeNS
							cur.ContentHash = contentHash
							cur.UpdatedAt = time.Now().Unix()
							if bErr := batcher.AddUpsert(egCtx, cur, false); bErr != nil {
								taskMu.RUnlock()
								run.errCount.Add(1)
								return fmt.Errorf("重写期间回填索引失败 (%s): %w", r.SrcPath, bErr)
							}
						}
					}
					taskMu.RUnlock()
				}
				return nil
			})
		}
		return nil
	})
	workerErr := eg.Wait()
	err := workerErr
	if err == nil {
		err = iterErr
	}
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if !dryRun && err == nil {
		taskMu.RLock()
		flushErr := batcher.Flush(ctx)
		taskMu.RUnlock()
		if flushErr != nil {
			err = fmt.Errorf("重写后提交索引失败: %w", flushErr)
		}
	}
	if err == nil && batcher.HasUncommittedFailure() {
		err = fmt.Errorf("重写后存在未提交索引失败: %w", batcher.Err())
	}
	return err
}

// HandleSingleLocalFile 供 MoviePilot transfer.complete 事件秒级生成单文件 STRM 并同步伴生文件。
func (m *Manager) HandleSingleLocalFile(ctx context.Context, task *config.TaskConfig, srcPath string) (bool, error) {
	cleanSrc := config.CleanPosixPath(srcPath)
	if !config.PathSameOrUnder(cleanSrc, task.Src) {
		return false, nil
	}
	m.mu.RLock()
	conflictFn := m.conflictFn
	m.mu.RUnlock()
	if conflictFn != nil {
		if err := conflictFn(ctx, task); err != nil {
			return false, err
		}
	}

	fi, err := os.Stat(cleanSrc)
	if err != nil || fi.IsDir() {
		return false, err
	}
	rel, err := filepath.Rel(task.Src, cleanSrc)
	if err != nil {
		return false, err
	}
	entry := source.Entry{
		Kind:    source.KindUpsert,
		SrcPath: cleanSrc,
		RelPath: filepath.ToSlash(rel),
		Size:    fi.Size(),
		ModTime: fi.ModTime().Unix(),
	}
	plan := CompileTaskPlan(task)
	if !plan.MatchesVideo(entry) {
		return false, nil
	}
	strmPath, err := plan.ComputeStrmPath(entry.RelPath)
	if err != nil {
		return false, err
	}
	content, err := plan.RenderContent(entry.SrcPath, entry.RelPath)
	if err != nil {
		return false, err
	}
	contentHash := HashContent(content)

	taskMu := m.taskLock(task.ID)
	taskMu.Lock()
	if m.isTaskBlocked(task.ID) {
		taskMu.Unlock()
		return false, errors.New("任务配置正在变更，已拒绝写入")
	}
	// 持锁后复检源文件仍在磁盘，并严格在任务锁内分配单调 revision，杜绝与 HandleFileDeleted 乱序
	curFI, statErr := os.Stat(cleanSrc)
	if statErr != nil || curFI.IsDir() {
		taskMu.Unlock()
		return false, statErr
	}
	entry.Size = curFI.Size()
	entry.ModTime = curFI.ModTime().Unix()
	if !plan.MatchesVideo(entry) {
		taskMu.Unlock()
		return false, nil
	}
	eventRev, err := m.store.NextTaskRevision(ctx, task.ID)
	if err != nil {
		taskMu.Unlock()
		return false, fmt.Errorf("分配事件 revision 失败: %w", err)
	}
	// 剔除在途扫描缓冲区中同路径的旧记录，防止稍后 Flush 覆盖本次实时更新。
	m.dropPendingBatchEntry(task.ID, entry.SrcPath)
	writer := m.eventWriter
	if writer == nil {
		writer = NewWriter()
	}
	written, strmSize, strmMtimeNS, err := writer.WriteAtomicChecked(strmPath, content, contentHash, nil, false, false)
	if err != nil {
		taskMu.Unlock()
		return false, err
	}
	if task.HasCompanionSync() {
		_, _ = writer.SyncLocalDirCompanions(task, filepath.Dir(cleanSrc), false)
	}
	now := time.Now().Unix()
	dbErr := m.store.UpsertFileAndClearTombstone(ctx, store.FileRecord{
		TaskID:      task.ID,
		SrcPath:     entry.SrcPath,
		StrmPath:    strmPath,
		FileSize:    entry.Size,
		ModTime:     entry.ModTime,
		LastSeen:    now,
		UpdatedAt:   now,
		SeenRev:     eventRev,
		StrmSize:    strmSize,
		StrmMtimeNS: strmMtimeNS,
		ContentHash: contentHash,
	})
	taskMu.Unlock()
	if dbErr != nil {
		return written, fmt.Errorf("写入单文件索引失败: %w", dbErr)
	}
	if written && m.refresher != nil {
		m.refresher.Add(strmPath)
	}
	return written, nil
}

// HandleMediaScraped 响应 MP media.scraped 事件，对命中挂载盘任务的目录补同步伴生 NFO/海报/字幕。
func (m *Manager) HandleMediaScraped(ctx context.Context, task *config.TaskConfig, targetPath string) (int64, error) {
	cleanTarget := config.CleanPosixPath(targetPath)
	if !task.HasCompanionSync() || !config.PathSameOrUnder(cleanTarget, task.Src) {
		return 0, nil
	}
	fi, err := os.Stat(cleanTarget)
	if err != nil {
		return 0, err
	}
	dir := cleanTarget
	if !fi.IsDir() {
		dir = filepath.Dir(cleanTarget)
	}
	taskMu := m.taskLock(task.ID)
	taskMu.Lock()
	defer taskMu.Unlock()
	if m.isTaskBlocked(task.ID) {
		return 0, nil
	}
	writer := m.eventWriter
	if writer == nil {
		writer = NewWriter()
	}
	synced, _ := writer.SyncLocalDirCompanions(task, dir, false)
	return synced, nil
}

// HandleFileDeleted 响应 MP download.file_deleted 事件，安全删除对应 STRM、写入墓碑并通知媒体服。
func (m *Manager) HandleFileDeleted(ctx context.Context, task *config.TaskConfig, srcPath string) (bool, error) {
	cleanSrc := config.CleanPosixPath(srcPath)
	if !config.PathSameOrUnder(cleanSrc, task.Src) {
		return false, nil
	}
	taskMu := m.taskLock(task.ID)
	taskMu.Lock()
	defer taskMu.Unlock()
	if m.isTaskBlocked(task.ID) {
		return false, nil
	}
	eventRev, err := m.store.NextTaskRevision(ctx, task.ID)
	if err != nil {
		return false, fmt.Errorf("分配删除事件 revision 失败: %w", err)
	}
	// 剔除在途扫描缓冲区中同路径的待写入索引，杜绝扫描收尾 Flush 把已删文件重新写回 SQLite；
	// 仅当该记录确由本轮实际写盘创建（writtenByPlugin=true）时才作为托管凭据安全清理，回填记录绝不授权物理删除（修复 H7）；
	// 严格在墓碑提交完成后、释放任务写锁前发布 deleteEpoch（修复 B1）。
	dropped, writtenByPlugin := m.dropPendingBatchEntry(task.ID, cleanSrc)
	var fallback *store.FileRecord
	if writtenByPlugin {
		fallback = dropped
	}
	del, delErr := DeleteSingleEntryWithFallback(ctx, m.store, task, cleanSrc, fallback, eventRev, "", false, m.log, func(p string) {
		if m.refresher != nil {
			m.refresher.Add(p)
		}
	})
	m.deleteEpoch.Add(1)
	if del && m.eventWriter != nil {
		m.eventWriter.ClearDirCache()
	}
	return del, delErr
}

// MatchesVideoFilter 检查视频文件是否满足扩展名、排除关键词和最小体积过滤。
func MatchesVideoFilter(task *config.TaskConfig, entry source.Entry) bool {
	if task == nil || entry.IsMetadata {
		return false
	}
	ext := lowerExtASCII(path.Ext(entry.RelPath))
	if ext == "" || ext == ".strm" {
		return false
	}
	extOK := false
	for _, allowed := range task.Extensions {
		if strings.EqualFold(ext, allowed) {
			extOK = true
			break
		}
	}
	if !extOK {
		return false
	}
	if minBytes := task.MinFileSizeBytes(); minBytes > 0 && entry.Size > 0 && entry.Size < minBytes {
		return false
	}
	if len(task.ExcludeKeywords) > 0 {
		lowerPath := strings.ToLower(entry.RelPath)
		for _, kw := range task.ExcludeKeywords {
			if kw != "" && strings.Contains(lowerPath, strings.ToLower(kw)) {
				return false
			}
		}
	}
	return true
}

func isNoopCronIncremental(hist store.ScanHistory) bool {
	return hist.TriggerType == "cron" &&
		hist.ScanMode == "incremental" &&
		!hist.DryRun &&
		hist.Status == "success" &&
		hist.Processed == 0 &&
		hist.Skipped == 0 &&
		hist.MetadataSynced == 0 &&
		hist.GCDeleted == 0 &&
		hist.GCDirsDeleted == 0 &&
		hist.Errors == 0
}

func (m *Manager) finishHistory(
	ctx context.Context,
	hist store.ScanHistory,
	started time.Time,
	status, summary string,
	notifyFn NotifyFunc,
	isErr bool,
) *store.ScanHistory {
	finished := time.Now()
	hist.FinishedAt = finished.Unix()
	hist.DurationMS = finished.Sub(started).Milliseconds()
	hist.Status = status
	hist.Summary = summary

	noopCron := isNoopCronIncremental(hist)

	saveCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !noopCron {
		if id, err := m.store.SaveHistory(saveCtx, hist, 500); err == nil {
			hist.ID = id
		}
	}

	logLevel := "INFO"
	if noopCron {
		logLevel = "DEBUG"
	}
	m.log.Log(logLevel, "STRM 同步任务结束", map[string]any{
		"task":       hist.TaskName,
		"status":     hist.Status,
		"mode":       hist.ScanMode,
		"dry_run":    hist.DryRun,
		"processed":  hist.Processed,
		"skipped":    hist.Skipped,
		"metadata":   hist.MetadataSynced,
		"gc_deleted": hist.GCDeleted,
		"errors":     hist.Errors,
		"duration":   fmt.Sprintf("%dms", hist.DurationMS),
		"summary":    hist.Summary,
	})

	if notifyFn != nil && !hist.DryRun && !noopCron {
		cfg := m.Config()
		shouldSend := cfg.Notify.Mode == config.NotifyModeAll || (cfg.Notify.Mode == config.NotifyModeErrorOnly && isErr)
		if shouldSend {
			title := fmt.Sprintf("StrmSync · %s (%s)", hist.TaskName, hist.Status)
			text := fmt.Sprintf(
				"模式：%s | 触发：%s | 耗时：%s\n新建/更新：%d · 跳过：%d · 伴生：%d · GC清理：%d · 错误：%d",
				hist.ScanMode, hist.TriggerType, time.Duration(hist.DurationMS)*time.Millisecond,
				hist.Processed, hist.Skipped, hist.MetadataSynced, hist.GCDeleted, hist.Errors,
			)
			if hist.Summary != "" {
				text += "\n备注：" + hist.Summary
			}
			notifyFn(saveCtx, title, text, isErr)
		}
	}
	return &hist
}

// videoShardPool 按目录哈希（FNV-32a）将视频条目稳定分片到固定 worker，每片缓冲严控 batchMax，
// 即使面对 GDrive 扁平流交错的 A/B/A 目录顺序或超大单目录，仍保证 100% 同目录单 worker 亲和与有界内存占用。
type videoShardPool struct {
	ctx       context.Context
	batchMax  int
	bufs      [][]source.Entry
	ch        []chan []source.Entry
	inFlight  sync.WaitGroup
	workersWG sync.WaitGroup
	closed    bool
}

func newVideoShardPool(ctx context.Context, workers, batchMax int, fn func([]source.Entry)) *videoShardPool {
	if workers <= 0 {
		workers = 1
	}
	if batchMax <= 0 {
		batchMax = 512
	}
	p := &videoShardPool{
		ctx:      ctx,
		batchMax: batchMax,
		bufs:     make([][]source.Entry, workers),
		ch:       make([]chan []source.Entry, workers),
	}
	for i := range workers {
		c := make(chan []source.Entry, 2)
		p.ch[i] = c
		p.workersWG.Add(1)
		go func(ch <-chan []source.Entry) {
			defer p.workersWG.Done()
			for batch := range ch {
				fn(batch)
				p.inFlight.Done()
			}
		}(c)
	}
	return p
}

func (p *videoShardPool) shardForDir(dir string) int {
	if len(p.ch) == 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(dir))
	return int(h.Sum32() % uint32(len(p.ch)))
}

func (p *videoShardPool) dispatchShard(idx int) {
	if len(p.bufs[idx]) == 0 {
		return
	}
	batch := p.bufs[idx]
	p.bufs[idx] = nil
	p.inFlight.Add(1)
	select {
	case p.ch[idx] <- batch:
	case <-p.ctx.Done():
		p.inFlight.Done()
	}
}

func (p *videoShardPool) Submit(entry source.Entry) {
	idx := p.shardForDir(path.Dir(entry.RelPath))
	p.bufs[idx] = append(p.bufs[idx], entry)
	if len(p.bufs[idx]) >= p.batchMax {
		p.dispatchShard(idx)
	}
}

func (p *videoShardPool) Drain() {
	for i := range p.bufs {
		p.dispatchShard(i)
	}
	p.inFlight.Wait()
}

func (p *videoShardPool) Close() {
	if p.closed {
		return
	}
	p.closed = true
	p.Drain()
	for _, c := range p.ch {
		close(c)
	}
	p.workersWG.Wait()
}

type pendingUpsertItem struct {
	rec             store.FileRecord
	writtenByPlugin bool
}

// dbBatcher 聚合高频并发写入并在满批时单事务落库；事务失败时回填缓冲区重试并追踪未提交失败状态。
type dbBatcher struct {
	mu            sync.Mutex
	store         *store.Store
	taskID        string
	batchSize     int
	maxRetain     int
	upserts       []pendingUpsertItem
	resetMissIDs  []int64
	metaUpserts   []store.MetadataRecord
	permanentFail atomic.Bool
	flushFailed   atomic.Bool
	firstErr      error
}

func newDBBatcher(st *store.Store, taskID string, batchSize int) *dbBatcher {
	if batchSize <= 0 {
		batchSize = 500
	}
	return &dbBatcher{
		store:        st,
		taskID:       taskID,
		batchSize:    batchSize,
		maxRetain:    batchSize * 4,
		upserts:      make([]pendingUpsertItem, 0, batchSize),
		resetMissIDs: make([]int64, 0, 64),
		metaUpserts:  make([]store.MetadataRecord, 0, 128),
	}
}

func (b *dbBatcher) HasUncommittedFailure() bool {
	return b.permanentFail.Load() || b.flushFailed.Load()
}

func (b *dbBatcher) Err() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.firstErr
}

// RemoveSrcPath 从待提交的内存缓冲中剔除指定 srcPath，返回最后一条记录及该记录是否由本轮实际写盘创建。
func (b *dbBatcher) RemoveSrcPath(srcPath string) (*store.FileRecord, bool) {
	if b == nil || srcPath == "" {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var dropped *store.FileRecord
	written := false
	if len(b.upserts) > 0 {
		dst := b.upserts[:0]
		for _, item := range b.upserts {
			if item.rec.SrcPath == srcPath {
				rc := item.rec
				dropped = &rc
				if item.writtenByPlugin {
					written = true
				}
				continue
			}
			dst = append(dst, item)
		}
		b.upserts = dst
	}
	return dropped, written
}

func extractFileRecords(items []pendingUpsertItem) []store.FileRecord {
	out := make([]store.FileRecord, len(items))
	for i, it := range items {
		out[i] = it.rec
	}
	return out
}

func (b *dbBatcher) AddUpsert(ctx context.Context, rec store.FileRecord, writtenByPlugin bool) error {
	b.mu.Lock()
	b.upserts = append(b.upserts, pendingUpsertItem{rec: rec, writtenByPlugin: writtenByPlugin})
	if len(b.upserts) < b.batchSize {
		b.mu.Unlock()
		return nil
	}
	batch := b.upserts
	b.upserts = make([]pendingUpsertItem, 0, b.batchSize)
	b.mu.Unlock()

	if err := b.store.BatchUpsertFilesSafeWithTombstone(ctx, extractFileRecords(batch)); err != nil {
		b.mu.Lock()
		if b.firstErr == nil {
			b.firstErr = err
		}
		if len(b.upserts)+len(batch) <= b.maxRetain {
			b.upserts = append(batch, b.upserts...)
		} else {
			b.permanentFail.Store(true)
		}
		b.mu.Unlock()
		return err
	}
	return nil
}

func (b *dbBatcher) AddResetMiss(ctx context.Context, recordID int64) error {
	if recordID <= 0 {
		return nil
	}
	b.mu.Lock()
	b.resetMissIDs = append(b.resetMissIDs, recordID)
	if len(b.resetMissIDs) < b.batchSize {
		b.mu.Unlock()
		return nil
	}
	batch := b.resetMissIDs
	b.resetMissIDs = make([]int64, 0, 64)
	b.mu.Unlock()

	if err := b.store.BatchResetMissByRecordIDs(ctx, b.taskID, batch); err != nil {
		b.mu.Lock()
		if b.firstErr == nil {
			b.firstErr = err
		}
		if len(b.resetMissIDs)+len(batch) <= b.maxRetain {
			b.resetMissIDs = append(batch, b.resetMissIDs...)
		} else {
			b.permanentFail.Store(true)
		}
		b.mu.Unlock()
		return err
	}
	return nil
}

func (b *dbBatcher) AddMetadata(ctx context.Context, rec store.MetadataRecord) error {
	b.mu.Lock()
	b.metaUpserts = append(b.metaUpserts, rec)
	if len(b.metaUpserts) < b.batchSize {
		b.mu.Unlock()
		return nil
	}
	batch := b.metaUpserts
	b.metaUpserts = make([]store.MetadataRecord, 0, 128)
	b.mu.Unlock()

	if err := b.store.BatchUpsertMetadata(ctx, batch); err != nil {
		b.mu.Lock()
		if b.firstErr == nil {
			b.firstErr = err
		}
		if len(b.metaUpserts)+len(batch) <= b.maxRetain {
			b.metaUpserts = append(batch, b.metaUpserts...)
		} else {
			b.permanentFail.Store(true)
		}
		b.mu.Unlock()
		return err
	}
	return nil
}

func (b *dbBatcher) Flush(ctx context.Context) error {
	b.mu.Lock()
	upserts := b.upserts
	resets := b.resetMissIDs
	metas := b.metaUpserts
	b.upserts = nil
	b.resetMissIDs = nil
	b.metaUpserts = nil
	b.mu.Unlock()

	var firstErr error
	if len(upserts) > 0 {
		if err := b.store.BatchUpsertFilesSafeWithTombstone(ctx, extractFileRecords(upserts)); err != nil {
			firstErr = err
			b.flushFailed.Store(true)
			b.mu.Lock()
			if b.firstErr == nil {
				b.firstErr = err
			}
			if len(b.upserts)+len(upserts) <= b.maxRetain {
				b.upserts = append(upserts, b.upserts...)
			} else {
				b.permanentFail.Store(true)
			}
			b.mu.Unlock()
		}
	}
	if len(resets) > 0 {
		if err := b.store.BatchResetMissByRecordIDs(ctx, b.taskID, resets); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			b.flushFailed.Store(true)
			b.mu.Lock()
			if b.firstErr == nil {
				b.firstErr = err
			}
			if len(b.resetMissIDs)+len(resets) <= b.maxRetain {
				b.resetMissIDs = append(resets, b.resetMissIDs...)
			} else {
				b.permanentFail.Store(true)
			}
			b.mu.Unlock()
		}
	}
	if len(metas) > 0 {
		if err := b.store.BatchUpsertMetadata(ctx, metas); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			b.flushFailed.Store(true)
			b.mu.Lock()
			if b.firstErr == nil {
				b.firstErr = err
			}
			if len(b.metaUpserts)+len(metas) <= b.maxRetain {
				b.metaUpserts = append(metas, b.metaUpserts...)
			} else {
				b.permanentFail.Store(true)
			}
			b.mu.Unlock()
		}
	}
	if firstErr == nil {
		b.flushFailed.Store(false)
	}
	return firstErr
}
