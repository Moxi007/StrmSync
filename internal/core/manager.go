package core

import (
	"context"
	"errors"
	"fmt"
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
	ErrTaskRunning  = errors.New("该任务正在运行中")
	ErrTaskNotFound = errors.New("任务不存在")
)

// RunOptions 控制单次任务执行模式。
type RunOptions struct {
	Trigger     string // manual | cron | event | workflow | mcp
	DryRun      bool
	RewriteOnly bool
	ForceFull   bool
}

// ProgressSnapshot 表示正在运行任务的实时状态（供前端短轮询展示）。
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

	scanned        atomic.Int64
	processed      atomic.Int64
	skipped        atomic.Int64
	metadataSynced atomic.Int64
	errCount       atomic.Int64
	currentFile    atomic.Value
}

// Manager 负责单飞任务编排、并发限流、存量重写与事件驱动单文件处理。
type Manager struct {
	mu           sync.RWMutex
	cfg          config.Config
	store        *store.Store
	refresher    *refresher.Debouncer
	providers    map[string]source.Provider
	log          *pluginsdk.Logger
	notify       NotifyFunc
	conflictFn   ConflictCheckFunc
	rootCtx      context.Context
	rootCancel   context.CancelFunc
	running      map[string]*activeRun
	blockedTasks map[string]bool
	wg           sync.WaitGroup

	taskLocksMu sync.Mutex
	taskLocks   map[string]*sync.RWMutex

	activeBatchersMu sync.Mutex
	activeBatchers   map[string]*dbBatcher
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
	return &Manager{
		cfg:            cfg.Clone(),
		store:          st,
		refresher:      ref,
		providers:      make(map[string]source.Provider),
		log:            log,
		rootCtx:        rootCtx,
		rootCancel:     rootCancel,
		running:        make(map[string]*activeRun),
		blockedTasks:   make(map[string]bool),
		taskLocks:      make(map[string]*sync.RWMutex),
		activeBatchers: make(map[string]*dbBatcher),
	}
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

// dropPendingBatchEntry 须在调用方已持有 taskLock(taskID).Lock() 时调用，剔除扫描缓冲中同路径的旧待提交项。
func (m *Manager) dropPendingBatchEntry(taskID, srcPath string) {
	m.activeBatchersMu.Lock()
	b := m.activeBatchers[taskID]
	m.activeBatchersMu.Unlock()
	if b != nil {
		b.RemoveSrcPath(srcPath)
	}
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
	m.mu.Lock()
	m.cfg = cfg.Clone()
	m.mu.Unlock()
}

func (m *Manager) Config() config.Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg.Clone()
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
	// 上游 ctx 取消时联动取消任务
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

// ActiveSnapshots 返回所有运行中任务的实时进度快照。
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

	if opts.RewriteOnly {
		if err := m.runRewriteOnly(ctx, cfg, task, opts.DryRun, writer, run); err != nil {
			hist.Processed = run.processed.Load()
			hist.Skipped = run.skipped.Load()
			hist.Errors = run.errCount.Load() + 1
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

	var limiter *rate.Limiter
	if cfg.RateLimit > 0 {
		limiter = rate.NewLimiter(rate.Limit(cfg.RateLimit), max(1, cfg.RateLimit))
	}
	var metaDownloader source.MetadataDownloader
	if dl, ok := provider.(source.MetadataDownloader); ok {
		metaDownloader = dl
	}

	batcher := newDBBatcher(m.store, task.ID, 500)
	taskMu := m.taskLock(task.ID)
	m.setActiveBatcher(task.ID, batcher)
	defer m.clearActiveBatcher(task.ID, batcher)
	var localSyncedDirs sync.Map
	var incrDeleted atomic.Int64
	var incrDeleteErrs atomic.Int64
	var videoErrs atomic.Int64
	var eg errgroup.Group
	eg.SetLimit(cfg.Workers)

	scanCtx := source.WithDryRun(ctx, opts.DryRun)
	summary, scanErr := provider.Scan(scanCtx, &taskCopy, func(entry source.Entry) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		run.scanned.Add(1)
		run.currentFile.Store(path.Base(entry.SrcPath))

		// 删除事件必须排干先前的在途更新与批量写入后同步串行执行，杜绝与 Upsert 竞态。
		if entry.Kind == source.KindDelete {
			_ = eg.Wait()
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
			batcher.RemoveSrcPath(entry.SrcPath)
			del, err := DeleteSingleEntry(ctx, m.store, &taskCopy, entry.SrcPath, opts.DryRun, m.log, func(p string) {
				if m.refresher != nil && !opts.DryRun {
					m.refresher.Add(p)
				}
			})
			taskMu.Unlock()
			if err != nil {
				run.errCount.Add(1)
				incrDeleteErrs.Add(1)
				m.log.Log("WARN", "处理增量删除失败", map[string]any{"src": entry.SrcPath, "error": err.Error()})
				return err
			}
			if del {
				incrDeleted.Add(1)
			}
			return nil
		}

		// 伴生元数据条目（由远程数据源如 GDrive 直接流式产出）
		if entry.IsMetadata {
			if !taskCopy.SyncMetadata || !IsMetadataMatch(&taskCopy, entry.RelPath) {
				return nil
			}
			e := entry
			eg.Go(func() error {
				if limiter != nil {
					if err := limiter.Wait(ctx); err != nil {
						return nil
					}
				}
				synced, err := writer.SyncRemoteCompanionFile(ctx, metaDownloader, &taskCopy, e.FileID, e.RelPath, opts.DryRun)
				if err != nil {
					run.errCount.Add(1)
					m.log.Log("WARN", "同步远程伴生元数据失败", map[string]any{"rel": e.RelPath, "error": err.Error()})
				} else if synced {
					run.metadataSynced.Add(1)
				}
				return nil
			})
			return nil
		}

		// 视频条目过滤
		if !MatchesVideoFilter(&taskCopy, entry) {
			return nil
		}

		e := entry
		eg.Go(func() error {
			if limiter != nil {
				if err := limiter.Wait(ctx); err != nil {
					return nil
				}
			}
			if err := m.processVideoEntry(ctx, &taskCopy, e, scanStart, opts.DryRun, writer, batcher, run, &localSyncedDirs, taskMu); err != nil {
				run.errCount.Add(1)
				videoErrs.Add(1)
				m.log.Log("WARN", "处理视频条目失败", map[string]any{"src": e.SrcPath, "error": err.Error()})
			}
			return nil
		})
		return nil
	})

	_ = eg.Wait()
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

	batchFailed := batcher.HasUncommittedFailure()
	if batchFailed {
		msg := "SQLite 批量索引写入存在未提交失败，已阻止推进增量游标并熔断跳过 GC"
		notes = append(notes, msg)
		m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name, "error": fmt.Sprint(batcher.Err())})
	}

	// 保存 GDrive 增量游标（仅在无列举错误、无批量索引失败、无删除/视频错误且非演练时推进）
	canAdvanceToken := !opts.DryRun &&
		summary.ListErrors == 0 &&
		!batchFailed &&
		incrDeleteErrs.Load() == 0 &&
		videoErrs.Load() == 0 &&
		summary.NextChangeToken != ""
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

	// 安全 GC：仅全量扫描且无目录列举错误、无批量落库失败且未取消时执行，否则自动熔断跳过
	if summary.FullScan && taskCopy.GC.DeleteInvalidStrm {
		if summary.ListErrors > 0 {
			msg := fmt.Sprintf("本轮扫描发生 %d 次目录列举错误，已熔断跳过 GC 防止误删", summary.ListErrors)
			notes = append(notes, msg)
			m.log.Log("WARN", msg, map[string]any{"task": taskCopy.Name})
		} else if batchFailed {
			// 已在上方写入熔断日志和备注，跳过 GC
		} else if ctx.Err() == nil {
			gcRes, gcErr := RunSafeGCWithLock(ctx, m.store, &taskCopy, scanStart, opts.DryRun, taskMu, m.log, func(p string) {
				if m.refresher != nil && !opts.DryRun {
					m.refresher.Add(p)
				}
			})
			if gcErr != nil {
				run.errCount.Add(1)
				notes = append(notes, "GC 异常: "+gcErr.Error())
			} else if gcRes != nil {
				hist.GCDeleted += gcRes.DeletedStrm
				hist.GCDirsDeleted += gcRes.DeletedDirs
				if gcRes.Bypassed {
					notes = append(notes, gcRes.BypassReason)
				}
				if gcRes.SkippedNativeMP > 0 {
					notes = append(notes, fmt.Sprintf("已自动保护跳过 %d 个 MP 原生 STRM", gcRes.SkippedNativeMP))
				}
				for _, ge := range gcRes.Errors {
					run.errCount.Add(1)
					m.log.Log("WARN", "GC 单项错误", map[string]any{"task": taskCopy.Name, "error": ge.Error()})
				}
			}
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

func (m *Manager) runRewriteOnly(ctx context.Context, cfg config.Config, task *config.TaskConfig, dryRun bool, writer *Writer, run *activeRun) error {
	var eg errgroup.Group
	eg.SetLimit(cfg.Workers)
	batcher := newDBBatcher(m.store, task.ID, 500)
	taskMu := m.taskLock(task.ID)
	m.setActiveBatcher(task.ID, batcher)
	defer m.clearActiveBatcher(task.ID, batcher)

	err := m.store.IterateTaskFiles(ctx, task.ID, 1000, func(rec store.FileRecord) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r := rec
		run.scanned.Add(1)
		run.currentFile.Store(path.Base(r.SrcPath))
		eg.Go(func() error {
			rel, rErr := filepath.Rel(task.Src, r.SrcPath)
			if rErr != nil {
				run.errCount.Add(1)
				return nil
			}
			relSlash := filepath.ToSlash(rel)
			strmPath, pErr := ComputeStrmPath(task, relSlash)
			if pErr != nil {
				run.errCount.Add(1)
				return nil
			}
			content, cErr := RenderContent(task, r.SrcPath, relSlash)
			if cErr != nil {
				run.errCount.Add(1)
				return nil
			}
			taskMu.RLock()
			defer taskMu.RUnlock()
			// 若并发删除事件已移除该索引，则跳过重写，防止死灰复燃
			cur, gErr := m.store.GetFile(ctx, task.ID, r.SrcPath)
			if gErr != nil {
				run.errCount.Add(1)
				return nil
			}
			if cur == nil {
				return nil
			}
			written, wErr := writer.WriteAtomic(strmPath, content, dryRun)
			if wErr != nil {
				run.errCount.Add(1)
				return nil
			}
			if written {
				run.processed.Add(1)
				if !dryRun && strmPath != cur.StrmPath {
					cur.StrmPath = strmPath
					cur.UpdatedAt = time.Now().Unix()
					if bErr := batcher.AddUpsert(ctx, *cur); bErr != nil {
						run.errCount.Add(1)
					}
				}
			} else {
				run.skipped.Add(1)
			}
			return nil
		})
		return nil
	})
	_ = eg.Wait()
	if !dryRun {
		taskMu.RLock()
		flushErr := batcher.Flush(ctx)
		taskMu.RUnlock()
		if flushErr != nil && err == nil {
			err = fmt.Errorf("重写后提交索引失败: %w", flushErr)
		}
	}
	if err == nil && batcher.HasUncommittedFailure() {
		err = fmt.Errorf("重写后存在未提交索引失败: %w", batcher.Err())
	}
	return err
}

func (m *Manager) processVideoEntry(
	ctx context.Context,
	task *config.TaskConfig,
	entry source.Entry,
	scanStart int64,
	dryRun bool,
	writer *Writer,
	batcher *dbBatcher,
	run *activeRun,
	localSyncedDirs *sync.Map,
	taskMu *sync.RWMutex,
) error {
	strmPath, err := ComputeStrmPath(task, entry.RelPath)
	if err != nil {
		return err
	}
	if taskMu != nil {
		taskMu.RLock()
		defer taskMu.RUnlock()
	}
	existing, err := m.store.GetFile(ctx, task.ID, entry.SrcPath)
	if err != nil {
		return err
	}
	_, diskErr := os.Stat(strmPath)
	strmExistsOnDisk := diskErr == nil

	// 准确处理 overwrite_existing 语义：
	// 1. 源文件未变化且目标 .strm 存在且未要求强覆写 -> 仅续期 last_seen；
	// 2. 首次扫描（索引无记录）但目标 .strm 已存在且 overwrite_existing=false -> 跳过写盘并回填索引；
	// 3. 源文件已变更（size/mtime 变化）、目标文件缺失或 overwrite_existing=true -> 原子生成/更新！
	sourceChanged := existing == nil || existing.FileSize != entry.Size || existing.ModTime != entry.ModTime || existing.StrmPath != strmPath

	if existing != nil && !sourceChanged && strmExistsOnDisk && !task.OverwriteExisting {
		run.skipped.Add(1)
		if !dryRun {
			// 若记录由 transfer.complete 秒级创建（file_id 为空），此处无损回填 GDrive FileID 且不重写 .strm
			if entry.FileID != "" && existing.FileID != entry.FileID {
				return batcher.AddUpsert(ctx, store.FileRecord{
					TaskID:    task.ID,
					SrcPath:   entry.SrcPath,
					StrmPath:  strmPath,
					FileID:    entry.FileID,
					FileSize:  entry.Size,
					ModTime:   entry.ModTime,
					LastSeen:  scanStart,
					UpdatedAt: time.Now().Unix(),
				})
			}
			return batcher.AddTouch(ctx, entry.SrcPath, scanStart)
		}
		return nil
	}
	if existing == nil && strmExistsOnDisk && !task.OverwriteExisting {
		run.skipped.Add(1)
		if !dryRun {
			return batcher.AddUpsert(ctx, store.FileRecord{
				TaskID:    task.ID,
				SrcPath:   entry.SrcPath,
				StrmPath:  strmPath,
				FileID:    entry.FileID,
				FileSize:  entry.Size,
				ModTime:   entry.ModTime,
				LastSeen:  scanStart,
				UpdatedAt: time.Now().Unix(),
			})
		}
		return nil
	}

	content, err := RenderContent(task, entry.SrcPath, entry.RelPath)
	if err != nil {
		return err
	}
	written, err := writer.WriteAtomic(strmPath, content, dryRun)
	if err != nil {
		return err
	}
	if written {
		run.processed.Add(1)
		if !dryRun && m.refresher != nil {
			m.refresher.Add(strmPath)
		}
	} else {
		run.skipped.Add(1)
	}

	// 本地数据源同步该视频所在目录的伴生元数据（同目录每轮仅扫一次）
	if task.SourceType == config.SourceTypeLocal && task.SyncMetadata {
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

	if !dryRun {
		return batcher.AddUpsert(ctx, store.FileRecord{
			TaskID:    task.ID,
			SrcPath:   entry.SrcPath,
			StrmPath:  strmPath,
			FileID:    entry.FileID,
			FileSize:  entry.Size,
			ModTime:   entry.ModTime,
			LastSeen:  scanStart,
			UpdatedAt: time.Now().Unix(),
		})
	}
	return nil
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
	if !MatchesVideoFilter(task, entry) {
		return false, nil
	}
	strmPath, err := ComputeStrmPath(task, entry.RelPath)
	if err != nil {
		return false, err
	}
	content, err := RenderContent(task, entry.SrcPath, entry.RelPath)
	if err != nil {
		return false, err
	}
	taskMu := m.taskLock(task.ID)
	taskMu.Lock()
	if m.isTaskBlocked(task.ID) {
		taskMu.Unlock()
		return false, errors.New("任务配置正在变更，已拒绝写入")
	}
	// 剔除在途扫描缓冲区中同路径的旧记录，防止稍后 Flush 覆盖本次实时更新。
	m.dropPendingBatchEntry(task.ID, entry.SrcPath)
	writer := NewWriter()
	written, err := writer.WriteAtomic(strmPath, content, false)
	if err != nil {
		taskMu.Unlock()
		return false, err
	}
	if task.SyncMetadata {
		_, _ = writer.SyncLocalDirCompanions(task, filepath.Dir(cleanSrc), false)
	}
	now := time.Now().Unix()
	dbErr := m.store.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID:    task.ID,
		SrcPath:   entry.SrcPath,
		StrmPath:  strmPath,
		FileSize:  entry.Size,
		ModTime:   entry.ModTime,
		LastSeen:  now,
		UpdatedAt: now,
	}})
	taskMu.Unlock()
	if dbErr != nil {
		return written, fmt.Errorf("写入单文件索引失败: %w", dbErr)
	}
	if written && m.refresher != nil {
		m.refresher.Add(strmPath)
	}
	return written, nil
}

// HandleMediaScraped 响应 MP media.scraped 事件，对命中挂载盘任务的目录补同步伴生 NFO/海报。
func (m *Manager) HandleMediaScraped(ctx context.Context, task *config.TaskConfig, targetPath string) (int64, error) {
	cleanTarget := config.CleanPosixPath(targetPath)
	if !task.SyncMetadata || !config.PathSameOrUnder(cleanTarget, task.Src) {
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
	writer := NewWriter()
	synced, _ := writer.SyncLocalDirCompanions(task, dir, false)
	return synced, nil
}

// HandleFileDeleted 响应 MP download.file_deleted 事件，安全删除对应 STRM 并通知媒体服。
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
	// 剔除在途扫描缓冲区中同路径的待写入索引，杜绝扫描收尾 Flush 把已删文件重新写回 SQLite。
	m.dropPendingBatchEntry(task.ID, cleanSrc)
	return DeleteSingleEntry(ctx, m.store, task, cleanSrc, false, m.log, func(p string) {
		if m.refresher != nil {
			m.refresher.Add(p)
		}
	})
}

// MatchesVideoFilter 检查视频文件是否满足扩展名、排除关键词和最小体积过滤。
func MatchesVideoFilter(task *config.TaskConfig, entry source.Entry) bool {
	if task == nil || entry.IsMetadata {
		return false
	}
	ext := strings.ToLower(path.Ext(entry.RelPath))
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

// dbBatcher 聚合高频并发写入并在满批时单事务落库；事务失败时回填缓冲区重试并追踪未提交失败状态。
type dbBatcher struct {
	mu            sync.Mutex
	store         *store.Store
	taskID        string
	batchSize     int
	maxRetain     int
	upserts       []store.FileRecord
	touches       []string
	lastSeen      int64
	permanentFail atomic.Bool
	flushFailed   atomic.Bool
	firstErr      error
}

func newDBBatcher(st *store.Store, taskID string, batchSize int) *dbBatcher {
	if batchSize <= 0 {
		batchSize = 500
	}
	return &dbBatcher{
		store:     st,
		taskID:    taskID,
		batchSize: batchSize,
		maxRetain: batchSize * 4,
		upserts:   make([]store.FileRecord, 0, batchSize),
		touches:   make([]string, 0, batchSize),
	}
}

func (b *dbBatcher) recordErr(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	if b.firstErr == nil {
		b.firstErr = err
	}
	b.mu.Unlock()
}

func (b *dbBatcher) HasUncommittedFailure() bool {
	return b.permanentFail.Load() || b.flushFailed.Load()
}

func (b *dbBatcher) Err() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.firstErr
}

// RemoveSrcPath 从待提交的内存缓冲中剔除指定 srcPath，防止已删或实时更新的条目被旧扫描批次覆写。
func (b *dbBatcher) RemoveSrcPath(srcPath string) {
	if b == nil || srcPath == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.upserts) > 0 {
		dst := b.upserts[:0]
		for _, rec := range b.upserts {
			if rec.SrcPath != srcPath {
				dst = append(dst, rec)
			}
		}
		b.upserts = dst
	}
	if len(b.touches) > 0 {
		dst := b.touches[:0]
		for _, p := range b.touches {
			if p != srcPath {
				dst = append(dst, p)
			}
		}
		b.touches = dst
	}
}

func (b *dbBatcher) AddUpsert(ctx context.Context, rec store.FileRecord) error {
	b.mu.Lock()
	b.upserts = append(b.upserts, rec)
	if len(b.upserts) < b.batchSize {
		b.mu.Unlock()
		return nil
	}
	batch := b.upserts
	b.upserts = make([]store.FileRecord, 0, b.batchSize)
	b.mu.Unlock()

	if err := b.store.BatchUpsertFiles(ctx, batch); err != nil {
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

func (b *dbBatcher) AddTouch(ctx context.Context, srcPath string, lastSeen int64) error {
	b.mu.Lock()
	b.touches = append(b.touches, srcPath)
	b.lastSeen = lastSeen
	if len(b.touches) < b.batchSize {
		b.mu.Unlock()
		return nil
	}
	batch := b.touches
	ts := b.lastSeen
	b.touches = make([]string, 0, b.batchSize)
	b.mu.Unlock()

	if err := b.store.BatchTouchLastSeen(ctx, b.taskID, batch, ts); err != nil {
		b.mu.Lock()
		if b.firstErr == nil {
			b.firstErr = err
		}
		if len(b.touches)+len(batch) <= b.maxRetain {
			b.touches = append(batch, b.touches...)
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
	touches := b.touches
	ts := b.lastSeen
	b.upserts = nil
	b.touches = nil
	b.mu.Unlock()

	var firstErr error
	if len(upserts) > 0 {
		if err := b.store.BatchUpsertFiles(ctx, upserts); err != nil {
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
	if len(touches) > 0 {
		if err := b.store.BatchTouchLastSeen(ctx, b.taskID, touches, ts); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			b.flushFailed.Store(true)
			b.mu.Lock()
			if b.firstErr == nil {
				b.firstErr = err
			}
			if len(b.touches)+len(touches) <= b.maxRetain {
				b.touches = append(touches, b.touches...)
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
