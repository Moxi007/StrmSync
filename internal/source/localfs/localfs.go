package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

// Provider 实现本地挂载盘（rclone / CloudDrive2 / OpenList / SMB）的流式扫描驱动。
type Provider struct {
	log *pluginsdk.Logger
}

// NewProvider 创建本地文件系统数据源驱动。
func NewProvider(log *pluginsdk.Logger) *Provider {
	return &Provider{log: log}
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string {
	return config.SourceTypeLocal
}

// EmitsMetadata 标识本地源在 SyncMetadata=true 时于单遍扫描中直接产出伴生元数据条目。
func (p *Provider) EmitsMetadata() bool {
	return true
}

type dirNode struct {
	path string
	rel  string
}

type scanFilters struct {
	videoExts       map[string]bool
	metaExts        map[string]bool
	excludeKeywords []string
	metaBlacklist   []string
	minBytes        int64
	syncMetadata    bool
}

func compileScanFilters(task *config.TaskConfig) scanFilters {
	return scanFilters{
		videoExts:       buildExtSet(task.Extensions, config.DefaultVideoExtensions),
		metaExts:        buildExtSet(task.MetadataExtensions, config.DefaultMetadataExtensions),
		excludeKeywords: buildLowerKeywords(task.ExcludeKeywords),
		metaBlacklist:   buildLowerKeywords(task.MetadataBlacklist),
		minBytes:        task.MinFileSizeBytes(),
		syncMetadata:    task.SyncMetadata,
	}
}

type scanState struct {
	parent context.Context
	ctx    context.Context
	cancel context.CancelFunc
	emit   func(source.Entry) error
	log    *pluginsdk.Logger

	filters scanFilters
	follow  bool

	emitMu sync.Mutex

	mu       sync.Mutex
	cond     *sync.Cond
	queue    []dirNode
	pending  int
	finished bool

	visitedMu sync.Mutex
	visited   map[string]bool

	errMu sync.Mutex
	err   error

	scanned    atomic.Int64
	listErrors atomic.Int64
}

func (s *scanState) ctxErr() error {
	if err := s.parent.Err(); err != nil {
		return err
	}
	return s.ctx.Err()
}

func (s *scanState) fail(err error) {
	if err == nil {
		err = context.Canceled
	}
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.errMu.Unlock()

	s.cancel()

	s.mu.Lock()
	if !s.finished {
		s.finished = true
		s.queue = nil
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

func (s *scanState) errValue() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (s *scanState) next() (dirNode, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.queue) == 0 && !s.finished {
		s.cond.Wait()
	}
	if s.finished {
		return dirNode{}, false
	}
	last := len(s.queue) - 1
	node := s.queue[last]
	s.queue = s.queue[:last]
	return node, true
}

func (s *scanState) finishNode(children []dirNode) {
	s.mu.Lock()
	if !s.finished {
		if len(children) > 0 {
			s.queue = append(s.queue, children...)
			s.pending += len(children)
		}
		s.pending--
		if s.pending <= 0 {
			s.finished = true
		}
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

func (s *scanState) worker() {
	for {
		node, ok := s.next()
		if !ok {
			return
		}
		children, err := s.processDir(node)
		if err != nil {
			s.fail(err)
			return
		}
		s.finishNode(children)
	}
}

func (s *scanState) logWarn(msg, path string, err error) {
	if s.log == nil {
		return
	}
	s.log.Log("WARN", msg, map[string]any{
		"path":  config.CleanPosixPath(path),
		"error": err.Error(),
	})
}

func (s *scanState) addChildDir(children *[]dirNode, fullPath, relPath, relSlash string) {
	if matchesExcludeLower(relSlash, s.filters.excludeKeywords) {
		return
	}
	realPath := filepath.Clean(fullPath)
	if s.follow {
		if real, evalErr := filepath.EvalSymlinks(fullPath); evalErr == nil {
			realPath = filepath.Clean(real)
		}
		s.visitedMu.Lock()
		if s.visited[realPath] {
			s.visitedMu.Unlock()
			return
		}
		s.visited[realPath] = true
		s.visitedMu.Unlock()
	}
	*children = append(*children, dirNode{path: fullPath, rel: relPath})
}

func (s *scanState) processDir(node dirNode) ([]dirNode, error) {
	if err := s.ctxErr(); err != nil {
		return nil, err
	}

	f, err := os.Open(node.path)
	if err != nil {
		s.listErrors.Add(1)
		s.logWarn("本地目录读取失败，已跳过该目录", node.path, err)
		return nil, nil
	}
	entries, readErr := f.ReadDir(-1)
	_ = f.Close()
	if readErr != nil {
		s.listErrors.Add(1)
		s.logWarn("本地目录读取失败，已跳过该目录", node.path, readErr)
		return nil, nil
	}

	var batch []source.Entry
	var children []dirNode

	for _, de := range entries {
		if err := s.ctxErr(); err != nil {
			return nil, err
		}
		name := de.Name()
		mode := de.Type()

		if mode&os.ModeSymlink != 0 {
			fullPath := filepath.Join(node.path, name)
			relPath := filepath.Join(node.rel, name)
			relSlash := filepath.ToSlash(relPath)
			targetInfo, statErr := os.Stat(fullPath)
			if statErr != nil {
				// 悬空符号链接直接跳过，不影响整棵树
				continue
			}
			if targetInfo.IsDir() {
				if !s.follow {
					continue
				}
				if matchesExcludeLower(relSlash, s.filters.excludeKeywords) {
					continue
				}
				real, evalErr := filepath.EvalSymlinks(fullPath)
				if evalErr != nil {
					s.listErrors.Add(1)
					s.logWarn("解析符号链接目录失败，已跳过", fullPath, evalErr)
					continue
				}
				real = filepath.Clean(real)
				s.visitedMu.Lock()
				if s.visited[real] {
					s.visitedMu.Unlock()
					continue
				}
				s.visited[real] = true
				s.visitedMu.Unlock()
				children = append(children, dirNode{path: fullPath, rel: relPath})
				continue
			}
			if !targetInfo.Mode().IsRegular() {
				continue
			}
			if extAllowed(name, s.filters.videoExts) {
				if s.filters.minBytes > 0 && targetInfo.Size() > 0 && targetInfo.Size() < s.filters.minBytes {
					continue
				}
				batch = append(batch, source.Entry{
					Kind:    source.KindUpsert,
					SrcPath: config.CleanPosixPath(fullPath),
					RelPath: relSlash,
					Size:    targetInfo.Size(),
					ModTime: targetInfo.ModTime().Unix(),
				})
				continue
			}
			if s.filters.syncMetadata && metaAllowed(name, s.filters.metaExts, s.filters.metaBlacklist) {
				batch = append(batch, source.Entry{
					Kind:       source.KindUpsert,
					SrcPath:    config.CleanPosixPath(fullPath),
					RelPath:    relSlash,
					Size:       targetInfo.Size(),
					ModTime:    targetInfo.ModTime().Unix(),
					IsMetadata: true,
				})
			}
			continue
		}

		if mode.IsDir() {
			fullPath := filepath.Join(node.path, name)
			relPath := filepath.Join(node.rel, name)
			s.addChildDir(&children, fullPath, relPath, filepath.ToSlash(relPath))
			continue
		}

		if !mode.IsRegular() {
			continue
		}

		// Go os.File.ReadDir 已在底层对 DT_UNKNOWN 自动回退 lstat；此处 mode.IsRegular() (Type()==0) 必为普通文件。
		// 先按扩展名与伴生黑名单过滤，未命中绝不拼接路径也不调用 de.Info()，消除无效 stat 系统调用。
		isVideo := extAllowed(name, s.filters.videoExts)
		isMeta := !isVideo && s.filters.syncMetadata && metaAllowed(name, s.filters.metaExts, s.filters.metaBlacklist)
		if !isVideo && !isMeta {
			continue
		}

		info, infoErr := de.Info()
		if infoErr != nil {
			s.listErrors.Add(1)
			s.logWarn("读取本地文件信息失败，已跳过", filepath.Join(node.path, name), infoErr)
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}

		fullPath := filepath.Join(node.path, name)
		relSlash := filepath.ToSlash(filepath.Join(node.rel, name))
		if isVideo {
			if s.filters.minBytes > 0 && info.Size() > 0 && info.Size() < s.filters.minBytes {
				continue
			}
			batch = append(batch, source.Entry{
				Kind:    source.KindUpsert,
				SrcPath: config.CleanPosixPath(fullPath),
				RelPath: relSlash,
				Size:    info.Size(),
				ModTime: info.ModTime().Unix(),
			})
			continue
		}
		if isMeta {
			batch = append(batch, source.Entry{
				Kind:       source.KindUpsert,
				SrcPath:    config.CleanPosixPath(fullPath),
				RelPath:    relSlash,
				Size:       info.Size(),
				ModTime:    info.ModTime().Unix(),
				IsMetadata: true,
			})
		}
	}

	if err := s.emitBatch(batch); err != nil {
		return nil, err
	}
	if err := s.ctxErr(); err != nil {
		return nil, err
	}
	return children, nil
}

func (s *scanState) emitBatch(batch []source.Entry) error {
	if len(batch) == 0 {
		return nil
	}
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	for _, entry := range batch {
		if err := s.ctxErr(); err != nil {
			return err
		}
		if err := s.emit(entry); err != nil {
			return err
		}
		s.scanned.Add(1)
	}
	return nil
}

// Scan 以有界并发目录队列流式遍历任务源目录，绝不一性把全量文件装入内存切片。
func (p *Provider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}
	if task == nil {
		return summary, errors.New("localfs: 任务配置为空")
	}
	if emit == nil {
		return summary, errors.New("localfs: emit 回调不能为空")
	}

	cleanSrc := config.CleanPosixPath(task.Src)
	if cleanSrc == "" {
		return summary, errors.New("localfs: 源目录未配置")
	}
	rootPath := filepath.Clean(filepath.FromSlash(cleanSrc))

	fi, err := os.Stat(rootPath)
	if err != nil {
		return summary, fmt.Errorf("本地源目录不存在或不可访问 (%s): %w", cleanSrc, err)
	}
	if !fi.IsDir() {
		return summary, fmt.Errorf("本地源路径不是目录: %s", cleanSrc)
	}

	filters := compileScanFilters(task)
	follow := task.FollowSymlinks

	visited := make(map[string]bool)
	if follow {
		if realRoot, evalErr := filepath.EvalSymlinks(rootPath); evalErr == nil {
			visited[filepath.Clean(realRoot)] = true
		}
	}

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	st := &scanState{
		parent:  ctx,
		ctx:     scanCtx,
		cancel:  cancel,
		emit:    emit,
		log:     p.log,
		filters: filters,
		follow:  follow,
		queue:   []dirNode{{path: rootPath, rel: ""}},
		pending: 1,
		visited: visited,
	}
	st.cond = sync.NewCond(&st.mu)

	workers := runtime.NumCPU()
	if workers < 4 {
		workers = 4
	}
	if workers > 8 {
		workers = 8
	}

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			st.fail(ctx.Err())
		case <-stopWatch:
		}
	}()

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			st.worker()
		}()
	}
	wg.Wait()
	close(stopWatch)
	<-watchDone

	if err := st.errValue(); err != nil {
		return summary, err
	}
	if err := ctx.Err(); err != nil {
		return summary, err
	}
	summary.ScannedEntries = st.scanned.Load()
	summary.ListErrors = st.listErrors.Load()
	return summary, nil
}

func buildExtSet(in, fallback []string) map[string]bool {
	src := in
	if len(src) == 0 {
		src = fallback
	}
	out := make(map[string]bool, len(src))
	for _, raw := range src {
		for _, part := range strings.Split(raw, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			out[ext] = true
		}
	}
	if len(out) == 0 {
		for _, raw := range fallback {
			ext := strings.ToLower(strings.TrimSpace(raw))
			if ext != "" {
				if !strings.HasPrefix(ext, ".") {
					ext = "." + ext
				}
				out[ext] = true
			}
		}
	}
	return out
}

func buildLowerKeywords(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		kw := strings.ToLower(strings.TrimSpace(raw))
		if kw != "" {
			out = append(out, kw)
		}
	}
	return out
}

func extAllowed(name string, exts map[string]bool) bool {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == "" || ext == ".strm" {
		return false
	}
	return exts[ext]
}

func metaAllowed(name string, metaExts map[string]bool, blacklist []string) bool {
	if !extAllowed(name, metaExts) {
		return false
	}
	if len(blacklist) == 0 {
		return true
	}
	lower := strings.ToLower(name)
	for _, kw := range blacklist {
		if strings.Contains(lower, kw) {
			return false
		}
	}
	return true
}

func matchesExcludeLower(relPath string, keywords []string) bool {
	if len(keywords) == 0 {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(relPath, `\`, "/"))
	for _, kw := range keywords {
		if kw != "" && strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func matchesExcludeKeyword(relPath string, keywords []string) bool {
	if len(keywords) == 0 {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(relPath, `\`, "/"))
	for _, kw := range keywords {
		k := strings.ToLower(strings.TrimSpace(kw))
		if k != "" && strings.Contains(lower, k) {
			return true
		}
	}
	return false
}
