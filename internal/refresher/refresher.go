package refresher

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
)

// RefreshClient 抽象宿主媒体服刷新接口（便于单测 mock）。
type RefreshClient interface {
	RefreshMediaServer(ctx context.Context, req pluginsdk.MediaServerRefreshRequest) (*pluginsdk.MediaServerRefreshResponse, error)
}

const (
	maxRefreshRetries     = 3
	maxRefreshConcurrency = 4
	refreshRequestTimeout = 15 * time.Second
	refreshBatchTimeout   = 2 * time.Minute
)

// Debouncer 按父目录收敛去重并防抖调用 MoviePilot 宿主 /host/v1/mediaserver/refresh。
// 复用宿主已配置的 Emby / Jellyfin / Plex 连接与凭据，API Key 永不出宿主。
type Debouncer struct {
	mu              sync.Mutex
	client          RefreshClient
	cfg             config.MediaRefreshConfig
	pending         map[string]int // dir -> 已失败次数（0 表示待首次刷新）
	inFlightDirs    map[string]int // 正在途刷新尚未确认完成的目录引用计数（关闭超时时全部返回防丢失）
	closedRemaining map[string]struct{}
	timer           *time.Timer
	closed          bool
	log             *pluginsdk.Logger

	// 实例级并发闸门与在途批次跟踪：跨重叠 Flush 严格限流 <= maxRefreshConcurrency，关闭时等待排空。
	slotMu      sync.Mutex
	slotCond    *sync.Cond
	activeCalls int
	inFlightWG  sync.WaitGroup
}

// New 创建防抖媒体服刷新器。
func New(client RefreshClient, cfg config.MediaRefreshConfig, log *pluginsdk.Logger) *Debouncer {
	if log == nil {
		log = pluginsdk.NewLogger(nil)
	}
	d := &Debouncer{
		client:          client,
		cfg:             cfg,
		pending:         make(map[string]int),
		inFlightDirs:    make(map[string]int),
		closedRemaining: make(map[string]struct{}),
		log:             log,
	}
	d.slotCond = sync.NewCond(&d.slotMu)
	return d
}

// RequeueDirs 直接把此前未完成刷新的目录路径重新入队（供插件重启恢复未完成刷新目录）。
func (d *Debouncer) RequeueDirs(dirs []string) {
	if d == nil || len(dirs) == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || !d.cfg.Enabled || d.client == nil {
		return
	}
	added := false
	for _, raw := range dirs {
		dir := strings.TrimSpace(raw)
		if dir == "" || dir == "." || dir == "/" {
			continue
		}
		d.pending[dir] = 0
		added = true
	}
	if added {
		d.scheduleLocked(true)
	}
}

func (d *Debouncer) acquireCallSlot(ctx context.Context, limit int) bool {
	if limit < 1 {
		limit = 1
	}
	if limit > maxRefreshConcurrency {
		limit = maxRefreshConcurrency
	}
	stop := context.AfterFunc(ctx, func() {
		d.slotMu.Lock()
		d.slotCond.Broadcast()
		d.slotMu.Unlock()
	})
	defer stop()

	d.slotMu.Lock()
	defer d.slotMu.Unlock()
	for d.activeCalls >= limit && ctx.Err() == nil {
		d.slotCond.Wait()
	}
	if ctx.Err() != nil {
		return false
	}
	d.activeCalls++
	return true
}

func (d *Debouncer) releaseCallSlot() {
	d.slotMu.Lock()
	if d.activeCalls > 0 {
		d.activeCalls--
	}
	d.slotCond.Broadcast()
	d.slotMu.Unlock()
}

// UpdateConfig 线程安全热更新媒体服刷新配置。
func (d *Debouncer) UpdateConfig(cfg config.MediaRefreshConfig) {
	d.mu.Lock()
	d.cfg = cfg
	d.mu.Unlock()
}

// Add 登记一个已变更或删除的 .strm 文件路径（自动收敛为父目录并启动防抖窗口）。
func (d *Debouncer) Add(strmPath string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || !d.cfg.Enabled || d.client == nil {
		return
	}
	dir := filepath.ToSlash(filepath.Dir(config.CleanPosixPath(strmPath)))
	if dir == "" || dir == "." || dir == "/" {
		return
	}
	mapped := ApplyPathMappings(dir, d.cfg.PathMappings)
	d.pending[mapped] = 0
	d.scheduleLocked(true)
}

func (d *Debouncer) scheduleLocked(reset bool) {
	if d.closed || !d.cfg.Enabled || d.client == nil || len(d.pending) == 0 {
		return
	}
	window := time.Duration(d.cfg.DebounceSec) * time.Second
	if window <= 0 {
		window = 5 * time.Second
	}
	if d.timer == nil {
		d.timer = time.AfterFunc(window, func() {
			ctx, cancel := context.WithTimeout(context.Background(), refreshBatchTimeout)
			defer cancel()
			d.Flush(ctx)
		})
	} else if reset {
		d.timer.Reset(window)
	}
}

// PendingCount 返回当前待刷新目录数（供测试与状态排查使用）。
func (d *Debouncer) PendingCount() int {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pending)
}

// Flush 立即发送当前积压的所有唯一目录刷新请求；失败或取消的目录自动回队并按上限重试。
func (d *Debouncer) Flush(ctx context.Context) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	if len(d.pending) == 0 || !d.cfg.Enabled || d.client == nil {
		d.pending = make(map[string]int)
		d.mu.Unlock()
		return
	}
	batch := d.pending
	d.pending = make(map[string]int)
	for dir := range batch {
		d.inFlightDirs[dir]++
	}
	server := strings.TrimSpace(d.cfg.Server)
	client := d.client
	concurrency := d.cfg.Concurrency
	d.inFlightWG.Add(1)
	d.mu.Unlock()
	defer d.inFlightWG.Done()

	dirs := make([]string, 0, len(batch))
	for dir := range batch {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)

	if concurrency <= 1 {
		d.flushSerial(ctx, dirs, batch, server, client)
		return
	}
	if concurrency > maxRefreshConcurrency {
		concurrency = maxRefreshConcurrency
	}
	d.flushConcurrent(ctx, dirs, batch, server, client, concurrency)
}

func (d *Debouncer) refreshDir(ctx context.Context, client RefreshClient, server, dir string, limit int) error {
	if !d.acquireCallSlot(ctx, limit) {
		return ctx.Err()
	}
	defer d.releaseCallSlot()
	reqCtx, cancel := context.WithTimeout(ctx, refreshRequestTimeout)
	defer cancel()
	_, err := client.RefreshMediaServer(reqCtx, pluginsdk.MediaServerRefreshRequest{
		Server: server,
		Mode:   pluginsdk.RefreshModeByPath,
		Path:   dir,
	})
	return err
}

func (d *Debouncer) finishBatch(dirs []string, requeue map[string]int, okCount, failCount int) {
	d.mu.Lock()
	for _, dir := range dirs {
		if cnt := d.inFlightDirs[dir]; cnt <= 1 {
			delete(d.inFlightDirs, dir)
		} else {
			d.inFlightDirs[dir] = cnt - 1
		}
	}
	if len(requeue) > 0 {
		if d.closed {
			for dir := range requeue {
				d.closedRemaining[dir] = struct{}{}
			}
		} else {
			for dir, attempts := range requeue {
				// 若期间 Add 已重新登记该目录（attempts==0），保留更新的 0 计数
				if _, exists := d.pending[dir]; !exists {
					d.pending[dir] = attempts
				}
			}
			d.scheduleLocked(false)
		}
	}
	d.mu.Unlock()

	if okCount > 0 || failCount > 0 {
		d.log.Log("INFO", "宿主媒体服局部刷新批次完成", map[string]any{
			"dirs":    len(dirs),
			"ok":      okCount,
			"failed":  failCount,
			"requeue": len(requeue),
		})
	}
}

func (d *Debouncer) flushSerial(ctx context.Context, dirs []string, batch map[string]int, server string, client RefreshClient) {
	okCount, failCount := 0, 0
	requeue := make(map[string]int)

	for i, dir := range dirs {
		if ctx.Err() != nil {
			// 上下文已取消：保留未遍历尾部目录，不消耗重试次数
			for _, rest := range dirs[i:] {
				requeue[rest] = batch[rest]
			}
			break
		}
		err := d.refreshDir(ctx, client, server, dir, 1)
		if err != nil {
			failCount++
			attempts := batch[dir]
			if ctx.Err() != nil {
				// 本次调用因父上下文取消中断：回队且不消耗重试额度
				requeue[dir] = attempts
				for _, rest := range dirs[i+1:] {
					requeue[rest] = batch[rest]
				}
				break
			}
			if attempts+1 < maxRefreshRetries {
				requeue[dir] = attempts + 1
				d.log.Log("WARN", "调用宿主媒体服局部刷新失败，已回队等待重试", map[string]any{
					"server":  server,
					"path":    dir,
					"attempt": attempts + 1,
					"error":   err.Error(),
				})
			} else {
				d.log.Log("WARN", "调用宿主媒体服局部刷新多次失败，已放弃该目录", map[string]any{
					"server":  server,
					"path":    dir,
					"attempt": attempts + 1,
					"error":   err.Error(),
				})
			}
		} else {
			okCount++
		}
	}

	d.finishBatch(dirs, requeue, okCount, failCount)
}

func (d *Debouncer) flushConcurrent(ctx context.Context, dirs []string, batch map[string]int, server string, client RefreshClient, workers int) {
	jobs := make(chan string)
	var resMu sync.Mutex
	requeue := make(map[string]int)
	okCount, failCount := 0, 0

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for dir := range jobs {
				if ctx.Err() != nil {
					// 父上下文已取消：未开始的目录原样回队，不消耗重试次数
					resMu.Lock()
					requeue[dir] = batch[dir]
					resMu.Unlock()
					continue
				}
				err := d.refreshDir(ctx, client, server, dir, workers)
				if err != nil {
					attempts := batch[dir]
					if ctx.Err() != nil {
						// 本次调用因父上下文取消中断：回队且不消耗重试额度
						resMu.Lock()
						failCount++
						requeue[dir] = attempts
						resMu.Unlock()
						continue
					}
					resMu.Lock()
					failCount++
					if attempts+1 < maxRefreshRetries {
						requeue[dir] = attempts + 1
						resMu.Unlock()
						d.log.Log("WARN", "调用宿主媒体服局部刷新失败，已回队等待重试", map[string]any{
							"server":  server,
							"path":    dir,
							"attempt": attempts + 1,
							"error":   err.Error(),
						})
					} else {
						resMu.Unlock()
						d.log.Log("WARN", "调用宿主媒体服局部刷新多次失败，已放弃该目录", map[string]any{
							"server":  server,
							"path":    dir,
							"attempt": attempts + 1,
							"error":   err.Error(),
						})
					}
					continue
				}
				resMu.Lock()
				okCount++
				resMu.Unlock()
			}
		}()
	}

	for _, dir := range dirs {
		jobs <- dir
	}
	close(jobs)
	wg.Wait()

	d.finishBatch(dirs, requeue, okCount, failCount)
}

// CloseWithFlush 标记关闭、等待在途批次完成并排空当前积压目录；返回未能成功刷新的目录列表（不静默丢弃）。
func (d *Debouncer) CloseWithFlush(ctx context.Context) []string {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	d.closed = true
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	batch := d.pending
	d.pending = make(map[string]int)
	enabled := d.cfg.Enabled
	server := strings.TrimSpace(d.cfg.Server)
	client := d.client
	d.mu.Unlock()

	// 等待在途 Flush 完成（受 ctx 约束）
	waitDone := make(chan struct{})
	go func() {
		d.inFlightWG.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-ctx.Done():
	}

	// 合并本批积压、关闭后回传的失败目录以及超时仍未确认完成的在途目录（不丢弃任何未确认目录）
	dirSet := make(map[string]struct{}, len(batch))
	for dir := range batch {
		dirSet[dir] = struct{}{}
	}
	d.mu.Lock()
	for dir := range d.closedRemaining {
		dirSet[dir] = struct{}{}
	}
	d.closedRemaining = make(map[string]struct{})
	for dir := range d.inFlightDirs {
		dirSet[dir] = struct{}{}
	}
	d.mu.Unlock()

	if len(dirSet) == 0 || !enabled || client == nil {
		return nil
	}

	dirs := make([]string, 0, len(dirSet))
	for dir := range dirSet {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	if ctx.Err() != nil {
		return dirs
	}

	var remaining []string
	for i, dir := range dirs {
		if ctx.Err() != nil {
			remaining = append(remaining, dirs[i:]...)
			break
		}
		err := d.refreshDir(ctx, client, server, dir, 1)
		if err != nil {
			remaining = append(remaining, dir)
			d.log.Log("WARN", "关闭前排空媒体服刷新失败", map[string]any{
				"server": server,
				"path":   dir,
				"error":  err.Error(),
			})
			if ctx.Err() != nil {
				remaining = append(remaining, dirs[i+1:]...)
				break
			}
		}
	}
	return remaining
}

// Close 停止定时器并在 5 秒超时内排空残余待刷新目录。
func (d *Debouncer) Close() {
	if d == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.CloseWithFlush(ctx)
}

// ApplyPathMappings 按最长前缀优先规则替换路径前缀（严格按路径分隔符边界匹配）。
func ApplyPathMappings(rawPath string, mappings []config.PathMapping) string {
	if len(mappings) == 0 || rawPath == "" {
		return rawPath
	}
	norm := strings.ReplaceAll(rawPath, `\`, "/")
	bestIdx := -1
	bestLen := -1
	for i, m := range mappings {
		from := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(m.From), `\`, "/"), "/")
		if from == "" {
			continue
		}
		if norm == from || strings.HasPrefix(norm, from+"/") {
			if len(from) > bestLen {
				bestLen = len(from)
				bestIdx = i
			}
		}
	}
	if bestIdx < 0 {
		return rawPath
	}
	from := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(mappings[bestIdx].From), `\`, "/"), "/")
	to := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(mappings[bestIdx].To), `\`, "/"), "/")
	return to + norm[len(from):]
}
