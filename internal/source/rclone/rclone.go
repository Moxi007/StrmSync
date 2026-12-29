package rclone

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

const (
	maxRCErrorBodyBytes  = 16 << 10
	maxRCNormalBodyBytes = 8 << 20
	fastListBatchLimit   = 512
)

// FastList 流式解析的累计条目数与累计响应字节硬上限（变量形式便于单测覆盖，超限立即 fail-closed）。
var (
	maxFastListEntries             = 2_000_000
	maxFastListResponseBytes int64 = 512 << 20
)

type boundedStreamReader struct {
	r    io.Reader
	read int64
	max  int64
}

func (b *boundedStreamReader) Read(p []byte) (int, error) {
	if b.max > 0 && b.read > b.max {
		return 0, fmt.Errorf("rclone FastList 响应流超过安全体积上限 (%d 字节)", b.max)
	}
	if b.max > 0 {
		rem := b.max - b.read + 1
		if int64(len(p)) > rem {
			p = p[:rem]
		}
	}
	n, err := b.r.Read(p)
	b.read += int64(n)
	if b.max > 0 && b.read > b.max {
		return 0, fmt.Errorf("rclone FastList 响应流超过安全体积上限 (%d 字节)", b.max)
	}
	return n, err
}

// Config 描述 rclone RC（rclone rcd）直连数据源的运行时配置（含已从 SecretStore 解出的凭据）。
type Config struct {
	Enabled           bool
	Endpoint          string
	Username          string
	Password          string
	ServeEnabled      bool
	FastList          bool
	ParallelWorkers   int
	RequestTimeoutSec int
	MaxRetries        int
	RootMappings      []config.RcloneRootMapping
}

// Provider 实现基于 rclone RC HTTP API 的流式直连数据源，彻底绕过 FUSE 挂载。
type Provider struct {
	mu     sync.RWMutex
	cfg    Config
	client *http.Client
	log    *pluginsdk.Logger
}

var (
	_ source.Provider             = (*Provider)(nil)
	_ source.BatchProvider        = (*Provider)(nil)
	_ source.MetadataEmitProvider = (*Provider)(nil)
	_ source.MetadataDownloader   = (*Provider)(nil)
)

type rcloneListItem struct {
	Path    string `json:"Path"`
	Name    string `json:"Name"`
	Size    int64  `json:"Size"`
	ModTime string `json:"ModTime"`
	IsDir   bool   `json:"IsDir"`
	ID      string `json:"ID"`
	OrigID  string `json:"OrigID"`
}

type rcErrorPayload struct {
	Error  string `json:"error"`
	Status int    `json:"status"`
}

type rcHTTPError struct {
	Command string
	Status  int
	Body    string
}

func (e *rcHTTPError) Error() string {
	if e.Body != "" {
		return fmt.Sprintf("rclone RC %s 返回 HTTP %d: %s", e.Command, e.Status, e.Body)
	}
	return fmt.Sprintf("rclone RC %s 返回 HTTP %d", e.Command, e.Status)
}

// NewProvider 创建 rclone RC 直连数据源实例。
func NewProvider(cfg Config, log *pluginsdk.Logger) *Provider {
	p := &Provider{log: log}
	p.UpdateConfig(cfg)
	return p
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string { return config.SourceTypeRclone }

// EmitsMetadata 标识单遍扫描直接流式产出伴生元数据条目。
func (p *Provider) EmitsMetadata() bool { return true }

// UpdateConfig 热更新配置并重建 HTTP 客户端超时。
func (p *Provider) UpdateConfig(cfg Config) {
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.Username = strings.TrimSpace(cfg.Username)
	if cfg.ParallelWorkers <= 0 {
		cfg.ParallelWorkers = config.DefaultDirectWorkers
	}
	if cfg.ParallelWorkers > config.MaxDirectWorkers {
		cfg.ParallelWorkers = config.MaxDirectWorkers
	}
	if cfg.RequestTimeoutSec <= 0 {
		cfg.RequestTimeoutSec = config.DefaultRcloneTimeoutSec
	}
	if cfg.RequestTimeoutSec > config.MaxDirectTimeoutSec {
		cfg.RequestTimeoutSec = config.MaxDirectTimeoutSec
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = config.DefaultDirectMaxRetries
	}
	if cfg.MaxRetries > config.MaxDirectMaxRetries {
		cfg.MaxRetries = config.MaxDirectMaxRetries
	}
	cfg.RootMappings = append([]config.RcloneRootMapping(nil), cfg.RootMappings...)
	for i := range cfg.RootMappings {
		cfg.RootMappings[i].RemoteName = strings.TrimRight(strings.TrimSpace(cfg.RootMappings[i].RemoteName), ":")
	}

	timeout := time.Duration(cfg.RequestTimeoutSec) * time.Second
	client := source.NewSafeHTTPClient(timeout)

	p.mu.Lock()
	p.cfg = cfg
	p.client = client
	p.mu.Unlock()
}

func (p *Provider) snapshot() (Config, *http.Client) {
	p.mu.RLock()
	cfg := p.cfg
	client := p.client
	p.mu.RUnlock()
	return cfg, client
}

func applyAuth(req *http.Request, cfg Config) {
	if cfg.Username != "" || cfg.Password != "" {
		req.SetBasicAuth(cfg.Username, cfg.Password)
	}
}

func redactSecret(msg string, cfg Config) string {
	return source.RedactSecrets(source.SanitizeURLsInText(msg), cfg.Password, source.BasicAuthToken(cfg.Username, cfg.Password))
}

func sanitizeRCErr(err error, cfg Config) string {
	return source.SanitizeNetError(err, cfg.Password, source.BasicAuthToken(cfg.Username, cfg.Password))
}

func retryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || (code >= 500 && code <= 599)
}

func parseRetryAfter(raw string) (time.Duration, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(s); err == nil {
		if secs < 0 {
			secs = 0
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(s); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func backoffDelay(attempt int, retryAfter time.Duration, hasRetryAfter bool) time.Duration {
	if hasRetryAfter {
		const maxRetryAfter = 60 * time.Second
		if retryAfter < 0 {
			return 0
		}
		if retryAfter > maxRetryAfter {
			return maxRetryAfter
		}
		return retryAfter
	}
	base := time.Duration(200<<min(attempt, 4)) * time.Millisecond
	return base + time.Duration(rand.IntN(100))*time.Millisecond
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isTransientNetErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	low := strings.ToLower(err.Error())
	for _, needle := range []string{
		"connection reset", "connection refused", "broken pipe", "unexpected eof",
		"timeout", "temporary failure", "server closed", "eof",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func readLimitedString(r io.Reader, limit int64) string {
	b, _ := io.ReadAll(io.LimitReader(r, limit))
	return string(b)
}

func marshalPayload(payload any) ([]byte, error) {
	if payload == nil {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("序列化 rclone RC 请求失败: %w", err)
	}
	return raw, nil
}

// doRC 向 rclone RC 发送 POST JSON 请求；仅对 429/5xx 与瞬态网络错误重试，成功响应交给 onResp 消费。
func (p *Provider) doRC(ctx context.Context, cfg Config, client *http.Client, cmd string, payload []byte, onResp func(resp *http.Response) error) error {
	if client == nil {
		return errors.New("rclone HTTP 客户端不可用")
	}
	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Endpoint+"/"+cmd, bytes.NewReader(payload))
		if err != nil {
			return fmt.Errorf("构造 rclone RC %s 请求失败: %s", cmd, sanitizeRCErr(err, cfg))
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		applyAuth(req, cfg)

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			transient := isTransientNetErr(err)
			msg := sanitizeRCErr(err, cfg)
			if transient && attempt < cfg.MaxRetries {
				if sErr := sleepCtx(ctx, backoffDelay(attempt, 0, false)); sErr != nil {
					return sErr
				}
				continue
			}
			return fmt.Errorf("rclone RC %s 请求失败: %s", cmd, msg)
		}

		if retryableStatus(resp.StatusCode) {
			body := readLimitedString(resp.Body, maxRCErrorBodyBytes)
			resp.Body.Close()
			httpErr := &rcHTTPError{Command: cmd, Status: resp.StatusCode, Body: redactSecret(strings.TrimSpace(body), cfg)}
			if attempt < cfg.MaxRetries {
				delay, ok := parseRetryAfter(resp.Header.Get("Retry-After"))
				if sErr := sleepCtx(ctx, backoffDelay(attempt, delay, ok)); sErr != nil {
					return sErr
				}
				continue
			}
			return httpErr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body := readLimitedString(resp.Body, maxRCErrorBodyBytes)
			resp.Body.Close()
			return &rcHTTPError{Command: cmd, Status: resp.StatusCode, Body: redactSecret(strings.TrimSpace(body), cfg)}
		}

		cbErr := onResp(resp)
		_ = resp.Body.Close()
		return cbErr
	}
	return fmt.Errorf("rclone RC %s 重试次数耗尽", cmd)
}

// rcCall 发起普通（非流式）RC 调用并把 JSON 响应反序列化到 out。
func (p *Provider) rcCall(ctx context.Context, cfg Config, client *http.Client, cmd string, payload any, out any) error {
	body, err := marshalPayload(payload)
	if err != nil {
		return err
	}
	return p.doRC(ctx, cfg, client, cmd, body, func(resp *http.Response) error {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRCNormalBodyBytes))
		if err != nil {
			return fmt.Errorf("读取 rclone RC %s 响应失败: %s", cmd, redactSecret(err.Error(), cfg))
		}
		if len(raw) == 0 {
			if out == nil {
				return nil
			}
			return fmt.Errorf("rclone RC %s 返回空响应", cmd)
		}
		var env rcErrorPayload
		if err := json.Unmarshal(raw, &env); err == nil && strings.TrimSpace(env.Error) != "" {
			return fmt.Errorf("rclone RC %s 错误: %s", cmd, redactSecret(strings.TrimSpace(env.Error), cfg))
		}
		if out == nil {
			return nil
		}
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("解析 rclone RC %s 响应失败: %w", cmd, err)
		}
		return nil
	})
}

// Ping 探测 rclone RC 服务连通性并返回 rclone 版本号。
func (p *Provider) Ping(ctx context.Context) (string, error) {
	cfg, client := p.snapshot()
	if cfg.Endpoint == "" {
		return "", errors.New("未配置 rclone RC 服务地址")
	}
	var out struct {
		Version string `json:"version"`
	}
	if err := p.rcCall(ctx, cfg, client, "core/version", map[string]any{}, &out); err != nil {
		return "", fmt.Errorf("连接 rclone RC 失败: %w", err)
	}
	return out.Version, nil
}

// ListRemotes 返回 rclone 配置中全部 remote 名称（去除尾随冒号）。
func (p *Provider) ListRemotes(ctx context.Context) ([]string, error) {
	cfg, client := p.snapshot()
	if cfg.Endpoint == "" {
		return nil, errors.New("未配置 rclone RC 服务地址")
	}
	var out struct {
		Remotes []string `json:"remotes"`
	}
	if err := p.rcCall(ctx, cfg, client, "config/listremotes", map[string]any{}, &out); err != nil {
		return nil, fmt.Errorf("获取 rclone remote 列表失败: %w", err)
	}
	res := make([]string, 0, len(out.Remotes))
	for _, r := range out.Remotes {
		r = strings.TrimRight(strings.TrimSpace(r), ":")
		if r != "" {
			res = append(res, r)
		}
	}
	return res, nil
}

// TestMapping 校验指定 rclone remote 路径可读并返回非递归直属条目数。
func (p *Provider) TestMapping(ctx context.Context, remoteName, remotePath string) (int, error) {
	cfg, client := p.snapshot()
	if cfg.Endpoint == "" {
		return 0, errors.New("未配置 rclone RC 服务地址")
	}
	rname := strings.TrimRight(strings.TrimSpace(remoteName), ":")
	if rname == "" {
		return 0, errors.New("rclone remote 名称不能为空")
	}
	if strings.Contains(rname, ":") {
		return 0, fmt.Errorf("rclone remote 名称非法: %q", remoteName)
	}
	if err := source.ValidateRemoteName(rname); err != nil {
		return 0, fmt.Errorf("rclone remote 名称非法: %w", err)
	}
	remote, err := normalizeRemotePath(remotePath)
	if err != nil {
		return 0, err
	}
	fs := rname + ":"

	if err := p.rcCall(ctx, cfg, client, "operations/fsinfo", map[string]any{
		"fs":     fs,
		"remote": remote,
	}, nil); err != nil {
		return 0, fmt.Errorf("rclone 探测目录失败: %w", err)
	}

	var out struct {
		List []json.RawMessage `json:"list"`
	}
	if err := p.rcCall(ctx, cfg, client, "operations/list", map[string]any{
		"fs":     fs,
		"remote": remote,
		"opt": map[string]any{
			"recurse":     false,
			"noMimeType":  true,
			"showOrigIDs": true,
		},
	}, &out); err != nil {
		return 0, fmt.Errorf("rclone 列举目录失败: %w", err)
	}
	return len(out.List), nil
}

func normalizeRemotePath(raw string) (string, error) {
	p := strings.ReplaceAll(raw, `\`, "/")
	if strings.ContainsAny(p, "\x00\r\n") {
		return "", fmt.Errorf("rclone 远程路径包含控制字符: %q", raw)
	}
	parts := strings.Split(p, "/")
	clean := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", fmt.Errorf("rclone 远程路径禁止包含路径穿越段 '..': %q", raw)
		}
		clean = append(clean, seg)
	}
	return strings.Join(clean, "/"), nil
}

func joinRemotePath(base, sub string) string {
	b := strings.Trim(strings.ReplaceAll(base, `\`, "/"), "/")
	s := strings.Trim(strings.ReplaceAll(sub, `\`, "/"), "/")
	if b == "" {
		return s
	}
	if s == "" {
		return b
	}
	return b + "/" + s
}

type scanState struct {
	task        *config.TaskConfig
	srcRoot     string
	remoteName  string
	rootRemote  string
	filter      *source.EntryFilter
	log         *pluginsdk.Logger
	seenTargets map[string]string
	collMu      sync.Mutex
	emitMu      sync.Mutex
	scanned     atomic.Int64
	listErrors  atomic.Int64
}

func newScanState(task *config.TaskConfig, srcRoot, remoteName, rootRemote string, filter *source.EntryFilter, log *pluginsdk.Logger) *scanState {
	return &scanState{
		task:        task,
		srcRoot:     srcRoot,
		remoteName:  remoteName,
		rootRemote:  rootRemote,
		filter:      filter,
		log:         log,
		seenTargets: make(map[string]string),
	}
}

func (s *scanState) buildEntry(rel string, item *rcloneListItem, isMeta bool) source.Entry {
	fileID := item.ID
	if fileID == "" {
		fileID = item.OrigID
	}
	if isMeta {
		fileID = s.remoteName + ":" + joinRemotePath(s.rootRemote, rel)
	}
	return source.Entry{
		Kind:       source.KindUpsert,
		SrcPath:    source.JoinVirtualSrc(s.srcRoot, rel),
		RelPath:    rel,
		Size:       item.Size,
		ModTime:    source.ParseRFC3339Unix(item.ModTime),
		FileID:     fileID,
		IsMetadata: isMeta,
	}
}

func (s *scanState) checkCollision(rel string, isMeta bool) (string, bool) {
	key := source.CanonicalCollisionKey(rel, isMeta, store.NormalizePathKey)
	s.collMu.Lock()
	prev, dup := s.seenTargets[key]
	if !dup {
		s.seenTargets[key] = rel
	}
	s.collMu.Unlock()
	return prev, dup
}

func (s *scanState) warn(msg string, fields map[string]any) {
	if s.log == nil {
		return
	}
	if fields == nil {
		fields = map[string]any{}
	}
	if _, ok := fields["task"]; !ok && s.task != nil {
		fields["task"] = s.task.Name
	}
	s.log.Log("WARN", msg, fields)
}

// Scan 兼容 source.Provider 逐条回调接口，内部委托 ScanBatches。
func (p *Provider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	if emit == nil {
		return source.ScanSummary{FullScan: true, ScanMode: "full"}, errors.New("rclone: emit 回调不能为空")
	}
	return p.ScanBatches(ctx, task, func(batch source.DirBatch) error {
		for _, e := range batch.Entries {
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// ScanBatches 支持单次递归流式 operations/list（FastList）与有界并发 BFS 双模式扫描。
func (p *Provider) ScanBatches(ctx context.Context, task *config.TaskConfig, emit func(source.DirBatch) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}
	if task == nil {
		return summary, errors.New("rclone: 任务配置为空")
	}
	if emit == nil {
		return summary, errors.New("rclone: emit 回调不能为空")
	}
	cfg, client := p.snapshot()
	if !cfg.Enabled {
		return summary, errors.New("rclone 直连数据源未启用")
	}
	if cfg.Endpoint == "" {
		return summary, errors.New("未配置 rclone RC 服务地址")
	}

	mapping, subRel, ok := source.ResolvePrefixMapping(task.Src, cfg.RootMappings, func(m config.RcloneRootMapping) string {
		return m.LocalPath
	})
	if !ok {
		return summary, fmt.Errorf("未找到匹配 %q 的 rclone 根映射", task.Src)
	}
	remoteName := strings.TrimRight(strings.TrimSpace(mapping.RemoteName), ":")
	if remoteName == "" {
		return summary, fmt.Errorf("rclone 根映射 %q 未配置 remote_name", mapping.LocalPath)
	}
	if strings.Contains(remoteName, ":") {
		return summary, fmt.Errorf("rclone remote 名称非法: %q", mapping.RemoteName)
	}
	if err := source.ValidateRemoteName(remoteName); err != nil {
		return summary, fmt.Errorf("rclone remote 名称非法: %w", err)
	}
	baseRemote, err := normalizeRemotePath(mapping.RemotePath)
	if err != nil {
		return summary, err
	}
	subClean, err := normalizeRemotePath(subRel)
	if err != nil {
		return summary, err
	}
	remote := joinRemotePath(baseRemote, subClean)
	fs := remoteName + ":"

	filter := source.NewEntryFilter(task)
	srcRoot := config.CleanPosixPath(task.Src)
	st := newScanState(task, srcRoot, remoteName, remote, filter, p.log)

	if cfg.FastList {
		scanErr := p.scanFastList(ctx, cfg, client, fs, remote, emit, st)
		summary.ScannedEntries = st.scanned.Load()
		summary.ListErrors = st.listErrors.Load()
		if scanErr != nil {
			return summary, scanErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return summary, ctxErr
		}
		return summary, nil
	}
	return p.scanBFS(ctx, cfg, client, fs, remote, emit, st)
}

func (p *Provider) scanFastList(ctx context.Context, cfg Config, client *http.Client, fs, remote string, emit func(source.DirBatch) error, st *scanState) error {
	payload := map[string]any{
		"fs":     fs,
		"remote": remote,
		"opt": map[string]any{
			"recurse":     true,
			"noMimeType":  true,
			"showOrigIDs": true,
		},
	}
	body, err := marshalPayload(payload)
	if err != nil {
		return err
	}

	var (
		curDir       string
		batch        []source.Entry
		dirNormOwner = make(map[string]string) // store.NormalizePathKey(dir) -> first exact dir
	)
	checkDirCollision := func(dirRel string) bool {
		if dirRel == "" || dirRel == "." {
			return false
		}
		parts := strings.Split(dirRel, "/")
		var cur string
		for _, seg := range parts {
			if cur == "" {
				cur = seg
			} else {
				cur += "/" + seg
			}
			normKey := store.NormalizePathKey(cur)
			if prev, exists := dirNormOwner[normKey]; exists && prev != cur {
				return true
			}
			dirNormOwner[normKey] = cur
		}
		return false
	}
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		out := source.DirBatch{RelDir: curDir, Entries: batch}
		batch = nil
		if err := emit(out); err != nil {
			return err
		}
		return nil
	}

	handleItem := func(item *rcloneListItem) error {
		rel, vErr := source.ValidateRemoteRelPath(item.Path)
		if vErr != nil {
			st.listErrors.Add(1)
			st.warn("rclone 列表条目路径非法，已跳过", map[string]any{
				"path": item.Path, "error": vErr.Error(),
			})
			return nil
		}
		if item.IsDir {
			if !st.filter.MatchDirExcluded(rel) && checkDirCollision(rel) {
				st.listErrors.Add(1)
				st.warn("rclone FastList 检测到同名目录碰撞，已计入列举错误", map[string]any{"dir": rel})
			}
			return nil
		}
		parentDir := path.Dir(rel)
		if parentDir == "." {
			parentDir = ""
		}
		if parentDir != "" && !st.filter.MatchDirExcluded(parentDir) && checkDirCollision(parentDir) {
			st.listErrors.Add(1)
			st.warn("rclone FastList 检测到父目录路径碰撞，已跳过冲突条目并阻断 GC", map[string]any{"path": rel})
			return nil
		}
		name := path.Base(rel)
		isVideo, isMeta := st.filter.ClassifyFile(name, rel, item.Size)
		if !isVideo && !isMeta {
			return nil
		}
		if prevRel, dup := st.checkCollision(rel, isMeta); dup {
			st.listErrors.Add(1)
			st.warn("rclone 检测到目标路径碰撞，已跳过冲突条目并阻断 GC", map[string]any{
				"first": prevRel, "conflict": rel,
			})
			return nil
		}

		if len(batch) > 0 && parentDir != curDir {
			if err := flush(); err != nil {
				return err
			}
		}
		curDir = parentDir
		batch = append(batch, st.buildEntry(rel, item, isMeta))
		st.scanned.Add(1)
		if len(batch) >= fastListBatchLimit {
			return flush()
		}
		return nil
	}

	streamErr := p.doRC(ctx, cfg, client, "operations/list", body, func(resp *http.Response) error {
		br := &boundedStreamReader{r: resp.Body, max: maxFastListResponseBytes}
		dec := json.NewDecoder(br)
		tok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("解析 rclone 列表响应失败: %s", sanitizeRCErr(err, cfg))
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return errors.New("rclone 列表响应格式非法")
		}
		var decodedItems int
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return fmt.Errorf("解析 rclone 列表响应失败: %s", sanitizeRCErr(err, cfg))
			}
			key, _ := keyTok.(string)
			switch key {
			case "list":
				openTok, err := dec.Token()
				if err != nil {
					return fmt.Errorf("解析 rclone 列表响应失败: %s", sanitizeRCErr(err, cfg))
				}
				if delim, ok := openTok.(json.Delim); !ok || delim != '[' {
					return errors.New("rclone 列表响应 list 字段格式非法")
				}
				for dec.More() {
					if err := ctx.Err(); err != nil {
						return err
					}
					decodedItems++
					if maxFastListEntries > 0 && decodedItems > maxFastListEntries {
						return fmt.Errorf("rclone FastList 条目总数超过安全上限 (%d)", maxFastListEntries)
					}
					var item rcloneListItem
					if err := dec.Decode(&item); err != nil {
						return fmt.Errorf("解析 rclone 列表条目失败: %s", sanitizeRCErr(err, cfg))
					}
					if err := handleItem(&item); err != nil {
						return err
					}
				}
				closeTok, err := dec.Token()
				if err != nil {
					return fmt.Errorf("解析 rclone 列表响应失败: %s", sanitizeRCErr(err, cfg))
				}
				if delim, ok := closeTok.(json.Delim); !ok || delim != ']' {
					return errors.New("rclone 列表响应 list 字段未正确结束")
				}
			case "error":
				var msg string
				if err := dec.Decode(&msg); err == nil && strings.TrimSpace(msg) != "" {
					return fmt.Errorf("rclone operations/list 错误: %s", redactSecret(strings.TrimSpace(msg), cfg))
				}
			default:
				var discard json.RawMessage
				if err := dec.Decode(&discard); err != nil {
					return fmt.Errorf("解析 rclone 列表响应失败: %s", sanitizeRCErr(err, cfg))
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return streamErr
	}
	return flush()
}

func (p *Provider) listDirOnce(ctx context.Context, cfg Config, client *http.Client, fs, remote string) ([]rcloneListItem, error) {
	var out struct {
		List []rcloneListItem `json:"list"`
	}
	err := p.rcCall(ctx, cfg, client, "operations/list", map[string]any{
		"fs":     fs,
		"remote": remote,
		"opt": map[string]any{
			"recurse":     false,
			"noMimeType":  true,
			"showOrigIDs": true,
		},
	}, &out)
	if err != nil {
		return nil, err
	}
	return out.List, nil
}

type dirJob struct {
	remote string
	relDir string
}

type dirQueue struct {
	mu           sync.Mutex
	cond         *sync.Cond
	jobs         []dirJob
	pending      int
	visited      map[string]struct{}
	dirNormOwner map[string]string
	listErrors   *atomic.Int64
	finished     bool
	fatalErr     error
	cancel       context.CancelFunc
}

func newDirQueue(root dirJob, listErrors *atomic.Int64, cancel context.CancelFunc) *dirQueue {
	q := &dirQueue{
		jobs:         []dirJob{root},
		pending:      1,
		visited:      map[string]struct{}{root.remote: {}},
		dirNormOwner: map[string]string{store.NormalizePathKey(root.relDir): root.remote},
		listErrors:   listErrors,
		cancel:       cancel,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *dirQueue) pop() (dirJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.jobs) == 0 && !q.finished {
		q.cond.Wait()
	}
	if q.finished {
		return dirJob{}, false
	}
	j := q.jobs[0]
	q.jobs = q.jobs[1:]
	return j, true
}

func (q *dirQueue) complete(children []dirJob) {
	q.mu.Lock()
	if !q.finished {
		for _, ch := range children {
			if _, seen := q.visited[ch.remote]; seen {
				continue
			}
			normKey := store.NormalizePathKey(ch.relDir)
			if owner, clash := q.dirNormOwner[normKey]; clash && owner != ch.remote {
				if q.listErrors != nil {
					q.listErrors.Add(1)
				}
				continue
			}
			q.visited[ch.remote] = struct{}{}
			q.dirNormOwner[normKey] = ch.remote
			q.jobs = append(q.jobs, ch)
			q.pending++
		}
		q.pending--
		if q.pending <= 0 {
			q.finished = true
		}
		q.cond.Broadcast()
	}
	q.mu.Unlock()
}

func (q *dirQueue) fail(err error) {
	q.mu.Lock()
	if q.fatalErr == nil {
		q.fatalErr = err
	}
	if !q.finished {
		q.finished = true
		q.jobs = nil
		q.cond.Broadcast()
	}
	q.mu.Unlock()
	if q.cancel != nil {
		q.cancel()
	}
}

func (p *Provider) scanBFS(ctx context.Context, cfg Config, client *http.Client, fs, rootRemote string, emit func(source.DirBatch) error, st *scanState) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = config.DefaultDirectWorkers
	}

	q := newDirQueue(dirJob{remote: rootRemote, relDir: ""}, &st.listErrors, cancel)
	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-scanCtx.Done():
			q.fail(scanCtx.Err())
		case <-stopWatch:
		}
	}()

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				job, ok := q.pop()
				if !ok {
					return
				}
				items, err := p.listDirOnce(scanCtx, cfg, client, fs, job.remote)
				if err != nil {
					if scanCtx.Err() != nil {
						q.complete(nil)
						return
					}
					st.listErrors.Add(1)
					st.warn("rclone 列举目录失败", map[string]any{
						"path": job.remote, "error": redactSecret(err.Error(), cfg),
					})
					q.complete(nil)
					continue
				}

				var (
					childDirs []dirJob
					batch     []source.Entry
				)
				for i := range items {
					item := &items[i]
					name := item.Name
					if strings.TrimSpace(name) == "" {
						name = path.Base(item.Path)
					}
					if vErr := source.ValidateRemoteName(name); vErr != nil {
						st.listErrors.Add(1)
						st.warn("rclone 目录条目名称非法，已跳过", map[string]any{
							"path": job.remote, "name": name,
						})
						continue
					}
					childRel := source.JoinRelPath(job.relDir, name)
					if item.IsDir {
						if !st.filter.MatchDirExcluded(childRel) {
							childDirs = append(childDirs, dirJob{
								remote: joinRemotePath(job.remote, name),
								relDir: childRel,
							})
						}
						continue
					}
					isVideo, isMeta := st.filter.ClassifyFile(name, childRel, item.Size)
					if !isVideo && !isMeta {
						continue
					}
					if prevRel, dup := st.checkCollision(childRel, isMeta); dup {
						st.listErrors.Add(1)
						st.warn("rclone 检测到目标路径碰撞，已跳过冲突条目并阻断 GC", map[string]any{
							"first": prevRel, "conflict": childRel,
						})
						continue
					}
					batch = append(batch, st.buildEntry(childRel, item, isMeta))
				}

				if len(batch) > 0 {
					st.scanned.Add(int64(len(batch)))
					st.emitMu.Lock()
					eErr := emit(source.DirBatch{RelDir: job.relDir, Entries: batch})
					st.emitMu.Unlock()
					if eErr != nil {
						q.fail(eErr)
						return
					}
				}
				q.complete(childDirs)
			}
		}()
	}

	wg.Wait()
	close(stopWatch)
	<-watchDone

	summary.ScannedEntries = st.scanned.Load()
	summary.ListErrors = st.listErrors.Load()

	q.mu.Lock()
	fatal := q.fatalErr
	q.mu.Unlock()
	if fatal != nil {
		return summary, fatal
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return summary, ctxErr
	}
	return summary, nil
}

// DownloadFile 通过 rclone rcd --rc-serve 的 HTTP 内容服务流式下载伴生文件到 w。
func (p *Provider) DownloadFile(ctx context.Context, fileID string, w io.Writer) error {
	if w == nil {
		return errors.New("目标 writer 不能为空")
	}
	cfg, client := p.snapshot()
	if !cfg.ServeEnabled {
		return errors.New("rclone 伴生文件下载未启用：请使用 rclone rcd --rc-serve 启动服务并启用 serve_enabled")
	}
	if cfg.Endpoint == "" {
		return errors.New("未配置 rclone RC 服务地址")
	}
	remoteName, remoteRel, ok := strings.Cut(fileID, ":")
	if !ok {
		return fmt.Errorf("非法的 rclone 下载定位符: %q", fileID)
	}
	remoteName = strings.TrimSpace(remoteName)
	if remoteName == "" || strings.Contains(remoteName, ":") {
		return fmt.Errorf("非法的 rclone 下载定位符: %q", fileID)
	}
	if err := source.ValidateRemoteName(remoteName); err != nil {
		return fmt.Errorf("非法的 rclone remote 名称: %w", err)
	}
	rel, err := source.ValidateRemoteRelPath(remoteRel)
	if err != nil {
		return fmt.Errorf("非法的 rclone 下载路径: %w", err)
	}

	segments := strings.Split(rel, "/")
	escaped := make([]string, len(segments))
	for i, seg := range segments {
		escaped[i] = url.PathEscape(seg)
	}
	// rclone rcd --rc-serve 要求以方括号包裹 remote 标识：/[remote:]/path/to/object
	dlURL := cfg.Endpoint + "/[" + url.PathEscape(remoteName) + ":]/" + strings.Join(escaped, "/")

	if client == nil {
		return errors.New("rclone HTTP 客户端不可用")
	}
	var resp *http.Response
	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return fmt.Errorf("构造 rclone 下载请求失败: %s", sanitizeRCErr(err, cfg))
		}
		applyAuth(req, cfg)
		resp, err = client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			transient := isTransientNetErr(err)
			msg := sanitizeRCErr(err, cfg)
			if transient && attempt < cfg.MaxRetries {
				if sErr := sleepCtx(ctx, backoffDelay(attempt, 0, false)); sErr != nil {
					return sErr
				}
				continue
			}
			return fmt.Errorf("下载 rclone 文件失败: %s", msg)
		}
		if retryableStatus(resp.StatusCode) {
			body := readLimitedString(resp.Body, maxRCErrorBodyBytes)
			resp.Body.Close()
			if attempt < cfg.MaxRetries {
				delay, ok := parseRetryAfter(resp.Header.Get("Retry-After"))
				if sErr := sleepCtx(ctx, backoffDelay(attempt, delay, ok)); sErr != nil {
					return sErr
				}
				continue
			}
			return &rcHTTPError{Command: "serve " + rel, Status: resp.StatusCode, Body: redactSecret(strings.TrimSpace(body), cfg)}
		}
		break
	}
	if resp == nil {
		return errors.New("下载 rclone 文件失败：未收到响应")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body := readLimitedString(resp.Body, maxRCErrorBodyBytes)
		return &rcHTTPError{Command: "serve " + rel, Status: resp.StatusCode, Body: redactSecret(strings.TrimSpace(body), cfg)}
	}
	if _, err := source.CopyBounded(w, resp.Body, source.MaxRemoteDownloadBytes); err != nil {
		return fmt.Errorf("流式写入 rclone 文件失败: %s", redactSecret(err.Error(), cfg))
	}
	return nil
}
