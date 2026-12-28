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

const maxRefreshRetries = 3

// Debouncer 按父目录收敛去重并防抖调用 MoviePilot 宿主 /host/v1/mediaserver/refresh。
// 复用宿主已配置的 Emby / Jellyfin / Plex 连接与凭据，API Key 永不出宿主。
type Debouncer struct {
	mu      sync.Mutex
	client  RefreshClient
	cfg     config.MediaRefreshConfig
	pending map[string]int // dir -> 已失败次数（0 表示待首次刷新）
	timer   *time.Timer
	closed  bool
	log     *pluginsdk.Logger
}

// New 创建防抖媒体服刷新器。
func New(client RefreshClient, cfg config.MediaRefreshConfig, log *pluginsdk.Logger) *Debouncer {
	if log == nil {
		log = pluginsdk.NewLogger(nil)
	}
	return &Debouncer{
		client:  client,
		cfg:     cfg,
		pending: make(map[string]int),
		log:     log,
	}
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
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
	server := strings.TrimSpace(d.cfg.Server)
	client := d.client
	d.mu.Unlock()

	dirs := make([]string, 0, len(batch))
	for dir := range batch {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)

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
		_, err := client.RefreshMediaServer(ctx, pluginsdk.MediaServerRefreshRequest{
			Server: server,
			Mode:   pluginsdk.RefreshModeByPath,
			Path:   dir,
		})
		if err != nil {
			failCount++
			attempts := batch[dir]
			if ctx.Err() != nil {
				// 本次调用因取消中断：回队且不消耗重试额度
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

	if len(requeue) > 0 {
		d.mu.Lock()
		for dir, attempts := range requeue {
			// 若期间 Add 已重新登记该目录（attempts==0），保留更新的 0 计数
			if _, exists := d.pending[dir]; !exists {
				d.pending[dir] = attempts
			}
		}
		d.scheduleLocked(false)
		d.mu.Unlock()
	}

	if okCount > 0 || failCount > 0 {
		d.log.Log("INFO", "宿主媒体服局部刷新批次完成", map[string]any{
			"dirs":    len(dirs),
			"ok":      okCount,
			"failed":  failCount,
			"requeue": len(requeue),
		})
	}
}

// CloseWithFlush 标记关闭并排空当前积压目录；返回未能成功刷新的目录列表（不静默丢弃）。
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
	if len(d.pending) == 0 || !d.cfg.Enabled || d.client == nil {
		d.pending = make(map[string]int)
		d.mu.Unlock()
		return nil
	}
	batch := d.pending
	d.pending = make(map[string]int)
	server := strings.TrimSpace(d.cfg.Server)
	client := d.client
	d.mu.Unlock()

	dirs := make([]string, 0, len(batch))
	for dir := range batch {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)

	var remaining []string
	for i, dir := range dirs {
		if ctx.Err() != nil {
			remaining = append(remaining, dirs[i:]...)
			break
		}
		_, err := client.RefreshMediaServer(ctx, pluginsdk.MediaServerRefreshRequest{
			Server: server,
			Mode:   pluginsdk.RefreshModeByPath,
			Path:   dir,
		})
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
	if len(remaining) > 0 {
		d.mu.Lock()
		for _, dir := range remaining {
			d.pending[dir] = batch[dir]
		}
		d.mu.Unlock()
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
