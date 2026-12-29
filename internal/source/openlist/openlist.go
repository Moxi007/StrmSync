package openlist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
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
	apiAuthLogin = "/api/auth/login"
	apiMe        = "/api/me"
	apiFSList    = "/api/fs/list"
	apiFSGet     = "/api/fs/get"

	// maxAPIResponseBytes 限制单次 API 响应体大小，防止异常服务端 OOM。
	maxAPIResponseBytes = 64 << 20
	// maxListPagesPerDir 限制单目录最大翻页数，防止异常服务端分页死循环。
	maxListPagesPerDir = 4096
	// maxListEntriesPerDir 限制单目录累计条目数，防止异常服务端无限返回条目。
	maxListEntriesPerDir = 1_000_000
)

// Config 描述 OpenList / AList v3 HTTP API 直连数据源的运行时配置（含已从 SecretStore 解出的凭据）。
type Config struct {
	Enabled           bool
	Endpoint          string
	AuthType          string // token | password
	Username          string
	Password          string
	Token             string
	RefreshCache      bool
	PerPage           int
	ParallelWorkers   int
	RequestTimeoutSec int
	MaxRetries        int
	RootMappings      []config.OpenListRootMapping
}

// Provider 实现 OpenList / AList v3 HTTP API 直连数据源，绕过 FUSE 与本地挂载。
type Provider struct {
	mu     sync.RWMutex
	cfg    Config
	client *http.Client
	log    *pluginsdk.Logger

	authMu sync.Mutex
	jwt    string
}

var (
	_ source.Provider             = (*Provider)(nil)
	_ source.BatchProvider        = (*Provider)(nil)
	_ source.MetadataEmitProvider = (*Provider)(nil)
	_ source.MetadataDownloader   = (*Provider)(nil)
)

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type loginResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Token string `json:"token"`
	} `json:"data"`
}

type fsListRequest struct {
	Path     string `json:"path"`
	Password string `json:"password"`
	Page     int    `json:"page"`
	PerPage  int    `json:"per_page"`
	Refresh  bool   `json:"refresh"`
}

type fsListItem struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	IsDir    bool   `json:"is_dir"`
	Modified string `json:"modified"`
	Sign     string `json:"sign"`
	Type     int    `json:"type"`
	HashInfo string `json:"hashinfo"`
}

type fsListData struct {
	Content  []fsListItem `json:"content"`
	Total    int          `json:"total"`
	Readme   string       `json:"readme"`
	Write    bool         `json:"write"`
	Provider string       `json:"provider"`
}

type fsGetRequest struct {
	Path     string `json:"path"`
	Password string `json:"password"`
}

type fsGetData struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	RawURL string `json:"raw_url"`
	Sign   string `json:"sign"`
}

type apiError struct {
	HTTPStatus int
	Code       int
	Message    string
}

func (e *apiError) Error() string {
	var b strings.Builder
	b.WriteString("OpenList API 错误")
	if e.HTTPStatus != 0 && e.HTTPStatus != http.StatusOK {
		fmt.Fprintf(&b, " (HTTP %d", e.HTTPStatus)
		if e.Code != 0 && e.Code != e.HTTPStatus {
			fmt.Fprintf(&b, ", code=%d", e.Code)
		}
		b.WriteString(")")
	} else if e.Code != 0 {
		fmt.Fprintf(&b, " (code=%d)", e.Code)
	}
	if msg := strings.TrimSpace(e.Message); msg != "" {
		b.WriteString(": ")
		b.WriteString(msg)
	}
	return b.String()
}

// NewProvider 创建 OpenList / AList v3 HTTP API 直连数据源实例。
func NewProvider(cfg Config, log *pluginsdk.Logger) *Provider {
	p := &Provider{log: log}
	p.UpdateConfig(cfg)
	return p
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string { return config.SourceTypeOpenList }

// EmitsMetadata 标识单遍扫描直接流式产出伴生元数据条目。
func (p *Provider) EmitsMetadata() bool { return true }

// UpdateConfig 热更新配置并清空旧 JWT 缓存。
func (p *Provider) UpdateConfig(cfg Config) {
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.AuthType = strings.ToLower(strings.TrimSpace(cfg.AuthType))
	if cfg.AuthType != config.DirectAuthTypePassword {
		cfg.AuthType = config.DirectAuthTypeToken
	}
	cfg.Username = strings.TrimSpace(cfg.Username)
	tok := cfg.Token
	// 兼容用户误填的 "Bearer " 前缀：OpenList/AList 仅接受原始令牌，附加 Bearer 会被判无效，且不修改令牌内合法首尾空格。
	if len(tok) >= 7 && strings.EqualFold(tok[:7], "Bearer ") {
		tok = tok[7:]
	}
	cfg.Token = tok
	if cfg.PerPage < 0 {
		cfg.PerPage = 0
	}
	if cfg.ParallelWorkers <= 0 {
		cfg.ParallelWorkers = config.DefaultDirectWorkers
	}
	if cfg.ParallelWorkers > config.MaxDirectWorkers {
		cfg.ParallelWorkers = config.MaxDirectWorkers
	}
	if cfg.RequestTimeoutSec <= 0 {
		cfg.RequestTimeoutSec = config.DefaultDirectTimeoutSec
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
	cfg.RootMappings = append([]config.OpenListRootMapping(nil), cfg.RootMappings...)

	timeout := time.Duration(cfg.RequestTimeoutSec) * time.Second
	cl := source.NewSafeHTTPClient(timeout)

	p.mu.Lock()
	p.cfg = cfg
	p.client = cl
	p.mu.Unlock()

	p.authMu.Lock()
	p.jwt = ""
	p.authMu.Unlock()
}

func (p *Provider) snapshot() (Config, *http.Client) {
	p.mu.RLock()
	cfg := p.cfg
	cl := p.client
	p.mu.RUnlock()
	if cl == nil {
		timeout := time.Duration(cfg.RequestTimeoutSec) * time.Second
		cl = source.NewSafeHTTPClient(timeout)
	}
	return cfg, cl
}

func validateEndpoint(cfg Config) error {
	if cfg.Endpoint == "" {
		return errors.New("未配置 OpenList 服务地址")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return fmt.Errorf("无效的 OpenList Endpoint: %s", source.SanitizeNetError(err, cfg.Password, cfg.Token))
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return fmt.Errorf("OpenList Endpoint 必须为 http(s) 地址: %q", source.SanitizeURL(cfg.Endpoint))
	}
	return nil
}

func sleepBackoff(ctx context.Context, attempt int) error {
	exp := min(attempt, 4)
	backoff := time.Duration(250<<exp)*time.Millisecond + time.Duration(rand.IntN(150))*time.Millisecond
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// acquireToken 返回当前可用的认证令牌：token 模式直接透传配置令牌（空则不带头，按公开访问处理）；
// password 模式串行换取并缓存 JWT。
func (p *Provider) acquireToken(ctx context.Context, cfg Config, cl *http.Client) (string, error) {
	if cfg.AuthType != config.DirectAuthTypePassword {
		return cfg.Token, nil
	}
	if cfg.Username == "" || cfg.Password == "" {
		return "", errors.New("未配置 OpenList 用户名或密码")
	}
	p.authMu.Lock()
	defer p.authMu.Unlock()
	if p.jwt != "" {
		return p.jwt, nil
	}
	return p.loginLocked(ctx, cfg, cl)
}

// refreshToken 在旧令牌失效后刷新 JWT；并发调用时仅首个完成登录，其余复用新令牌避免雪崩。
func (p *Provider) refreshToken(ctx context.Context, cfg Config, cl *http.Client, staleToken string) (string, error) {
	if cfg.AuthType != config.DirectAuthTypePassword {
		return cfg.Token, nil
	}
	if cfg.Username == "" || cfg.Password == "" {
		return "", errors.New("未配置 OpenList 用户名或密码")
	}
	p.authMu.Lock()
	defer p.authMu.Unlock()
	if p.jwt != "" && p.jwt != staleToken {
		return p.jwt, nil
	}
	p.jwt = ""
	return p.loginLocked(ctx, cfg, cl)
}

func (p *Provider) cachedJWT() string {
	p.authMu.Lock()
	tok := p.jwt
	p.authMu.Unlock()
	return tok
}

func (p *Provider) redactText(msg string, cfg Config, extra ...string) string {
	secrets := make([]string, 0, 3+len(extra))
	secrets = append(secrets, cfg.Password, cfg.Token, p.cachedJWT())
	secrets = append(secrets, extra...)
	return source.RedactSecrets(source.SanitizeURLsInText(msg), secrets...)
}

func (p *Provider) redactTextLocked(msg string, cfg Config, curJWT string) string {
	return source.RedactSecrets(source.SanitizeURLsInText(msg), cfg.Password, cfg.Token, curJWT)
}

func (p *Provider) sanitizeErr(err error, cfg Config, extra ...string) string {
	secrets := make([]string, 0, 3+len(extra))
	secrets = append(secrets, cfg.Password, cfg.Token, p.cachedJWT())
	secrets = append(secrets, extra...)
	return source.SanitizeNetError(err, secrets...)
}

func (p *Provider) loginLocked(ctx context.Context, cfg Config, cl *http.Client) (string, error) {
	payload, err := json.Marshal(loginRequest{Username: cfg.Username, Password: cfg.Password})
	if err != nil {
		return "", fmt.Errorf("编码 OpenList 登录请求失败: %w", err)
	}
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		status, body, reqErr := p.rawRequest(ctx, cfg, cl, http.MethodPost, apiAuthLogin, "", payload)
		if reqErr != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			lastErr := fmt.Errorf("OpenList 登录请求失败: %s", source.SanitizeNetError(reqErr, cfg.Password, cfg.Token, p.jwt))
			if attempt >= cfg.MaxRetries {
				return "", lastErr
			}
			if err := sleepBackoff(ctx, attempt); err != nil {
				return "", err
			}
			continue
		}
		if status == http.StatusTooManyRequests || status >= 500 {
			lastErr := fmt.Errorf("OpenList 登录失败: HTTP %d", status)
			if attempt >= cfg.MaxRetries {
				return "", lastErr
			}
			if err := sleepBackoff(ctx, attempt); err != nil {
				return "", err
			}
			continue
		}
		var resp loginResponse
		if jErr := json.Unmarshal(body, &resp); jErr != nil {
			return "", fmt.Errorf("解析 OpenList 登录响应失败: %s", p.redactTextLocked(jErr.Error(), cfg, p.jwt))
		}
		redactedMsg := p.redactTextLocked(resp.Message, cfg, p.jwt)
		if status < 200 || status >= 300 {
			return "", errors.New((&apiError{HTTPStatus: status, Code: resp.Code, Message: redactedMsg}).Error() + "（登录失败）")
		}
		if resp.Code != http.StatusOK {
			return "", errors.New((&apiError{HTTPStatus: status, Code: resp.Code, Message: redactedMsg}).Error() + "（登录失败）")
		}
		if resp.Data.Token == "" {
			return "", errors.New("OpenList 登录响应缺少令牌")
		}
		p.jwt = resp.Data.Token
		return p.jwt, nil
	}
}

func (p *Provider) rawRequest(ctx context.Context, cfg Config, cl *http.Client, method, apiPath, token string, payload []byte) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		bodyReader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, cfg.Endpoint+apiPath, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// OpenList / AList v3 要求 Authorization 直接放原始令牌，不能加 Bearer 前缀。
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	resp, err := cl.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBytes+1))
	if err != nil {
		return 0, nil, err
	}
	if len(body) > maxAPIResponseBytes {
		return 0, nil, fmt.Errorf("OpenList 响应体超过大小上限 (%d 字节)", maxAPIResponseBytes)
	}
	return resp.StatusCode, body, nil
}

// doAPI 发起 OpenList v3 JSON API 请求：自动附加认证头，401 时（password 模式）刷新令牌重试 1 次，
// 瞬态错误（HTTP 429/5xx、网络错误）指数退避加抖动重试至多 MaxRetries 次。
func (p *Provider) doAPI(ctx context.Context, cfg Config, cl *http.Client, method, apiPath string, payload any, out any) error {
	var payloadBytes []byte
	if payload != nil {
		var err error
		payloadBytes, err = json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("编码 OpenList 请求失败 (%s): %w", apiPath, err)
		}
	}

	authRetried := false
	for attempt := 0; ; {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		tok, err := p.acquireToken(ctx, cfg, cl)
		if err != nil {
			return err
		}
		status, body, reqErr := p.rawRequest(ctx, cfg, cl, method, apiPath, tok, payloadBytes)
		if reqErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastErr := fmt.Errorf("OpenList 请求失败 (%s): %s", apiPath, p.sanitizeErr(reqErr, cfg, tok))
			if attempt >= cfg.MaxRetries {
				return lastErr
			}
			if err := sleepBackoff(ctx, attempt); err != nil {
				return err
			}
			attempt++
			continue
		}

		var probe struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &probe)
		redactedProbeMsg := p.redactText(probe.Message, cfg, tok)

		if status == http.StatusUnauthorized || probe.Code == http.StatusUnauthorized {
			if cfg.AuthType == config.DirectAuthTypePassword && !authRetried {
				authRetried = true
				if _, rErr := p.refreshToken(ctx, cfg, cl, tok); rErr != nil {
					return rErr
				}
				continue
			}
			if cfg.AuthType == config.DirectAuthTypeToken && cfg.Token == "" {
				return errors.New("OpenList 服务返回 401 未授权，请先配置有效 Token")
			}
			return &apiError{HTTPStatus: status, Code: probe.Code, Message: redactedProbeMsg}
		}

		if status == http.StatusTooManyRequests || status >= 500 {
			lastErr := error(&apiError{HTTPStatus: status, Code: probe.Code, Message: redactedProbeMsg})
			if attempt >= cfg.MaxRetries {
				return lastErr
			}
			if err := sleepBackoff(ctx, attempt); err != nil {
				return err
			}
			attempt++
			continue
		}

		if status < 200 || status >= 300 {
			return &apiError{HTTPStatus: status, Code: probe.Code, Message: redactedProbeMsg}
		}

		var env struct {
			Code    int             `json:"code"`
			Message string          `json:"message"`
			Data    json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return fmt.Errorf("解析 OpenList 响应失败 (%s): %s", apiPath, p.redactText(err.Error(), cfg, tok))
		}
		if env.Code != http.StatusOK {
			return &apiError{HTTPStatus: status, Code: env.Code, Message: p.redactText(env.Message, cfg, tok)}
		}
		if out != nil && len(env.Data) > 0 && !bytes.Equal(env.Data, []byte("null")) {
			if err := json.Unmarshal(env.Data, out); err != nil {
				return fmt.Errorf("解析 OpenList 响应数据失败 (%s): %w", apiPath, err)
			}
		}
		return nil
	}
}

// Ping 探测 OpenList 服务连通性并返回当前登录用户名。
func (p *Provider) Ping(ctx context.Context) (string, error) {
	cfg, cl := p.snapshot()
	if err := validateEndpoint(cfg); err != nil {
		return "", err
	}
	var data struct {
		Username string `json:"username"`
	}
	if err := p.doAPI(ctx, cfg, cl, http.MethodGet, apiMe, nil, &data); err != nil {
		return "", err
	}
	return data.Username, nil
}

// TestMapping 校验指定 OpenList 远端目录是否可读，并返回直属条目数与底层 provider。
func (p *Provider) TestMapping(ctx context.Context, remotePath string) (int, string, error) {
	cfg, cl := p.snapshot()
	if err := validateEndpoint(cfg); err != nil {
		return 0, "", err
	}
	if err := config.ValidateSafeRemoteDirPath(remotePath, "OpenList 目录路径"); err != nil {
		return 0, "", err
	}
	cleanRemote := config.CleanRemotePosixPath(remotePath)
	var data fsListData
	req := fsListRequest{Path: cleanRemote, Password: "", Page: 1, PerPage: 20, Refresh: false}
	if err := p.doAPI(ctx, cfg, cl, http.MethodPost, apiFSList, req, &data); err != nil {
		return 0, "", err
	}
	return len(data.Content), data.Provider, nil
}

// Scan 兼容 source.Provider 逐条回调接口，内部委托 ScanBatches。
func (p *Provider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	return p.ScanBatches(ctx, task, func(batch source.DirBatch) error {
		for _, e := range batch.Entries {
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	})
}

// listDir 拉取单个 OpenList 目录的全部条目，兼容服务端强制分页（忽略 per_page=0）并防止异常翻页死循环。
func (p *Provider) listDir(ctx context.Context, cfg Config, cl *http.Client, remoteDir string, perPage int, refresh bool) ([]fsListItem, string, error) {
	provider := ""
	seenNames := make(map[string]struct{}, 64)
	var all []fsListItem
	for page := 1; ; page++ {
		if page > maxListPagesPerDir {
			return nil, provider, fmt.Errorf("OpenList 目录 %s 分页超过上限 %d 页", remoteDir, maxListPagesPerDir)
		}
		req := fsListRequest{Path: remoteDir, Password: "", Page: page, PerPage: perPage, Refresh: refresh}
		var data fsListData
		if err := p.doAPI(ctx, cfg, cl, http.MethodPost, apiFSList, req, &data); err != nil {
			return nil, provider, err
		}
		if data.Provider != "" {
			provider = data.Provider
		}
		if len(data.Content) == 0 {
			break
		}
		newNames := 0
		for _, it := range data.Content {
			if _, dup := seenNames[it.Name]; !dup {
				seenNames[it.Name] = struct{}{}
				newNames++
			}
		}
		if page > 1 && newNames == 0 {
			return nil, provider, fmt.Errorf("OpenList 目录 %s 分页无新条目（服务端可能忽略 page 参数）", remoteDir)
		}
		all = append(all, data.Content...)
		if len(all) > maxListEntriesPerDir {
			return nil, provider, fmt.Errorf("OpenList 目录 %s 条目数超过上限 %d", remoteDir, maxListEntriesPerDir)
		}
		total := data.Total
		if perPage <= 0 {
			// 首次传 per_page=0；服务端若忽略它强制分页，则依据 total 递增 page 拉取直至 fetched >= total。
			if total <= 0 || len(all) >= total {
				break
			}
			continue
		}
		if total > 0 && len(all) >= total {
			break
		}
		if len(data.Content) < perPage {
			break
		}
	}
	return all, provider, nil
}

type olDirJob struct {
	remotePath string
	relDir     string
}

type olQueue struct {
	mu           sync.Mutex
	cond         *sync.Cond
	jobs         []olDirJob
	pending      int
	visited      map[string]struct{}
	dirNormOwner map[string]string
	listErrors   *atomic.Int64
	finished     bool
	fatalErr     error
	cancel       context.CancelFunc
}

func newOLQueue(root olDirJob, listErrors *atomic.Int64, cancel context.CancelFunc) *olQueue {
	q := &olQueue{
		jobs:         []olDirJob{root},
		pending:      1,
		visited:      map[string]struct{}{root.remotePath: {}},
		dirNormOwner: map[string]string{store.NormalizePathKey(root.relDir): root.remotePath},
		listErrors:   listErrors,
		cancel:       cancel,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *olQueue) pop() (olDirJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.jobs) == 0 && !q.finished {
		q.cond.Wait()
	}
	if q.finished {
		return olDirJob{}, false
	}
	j := q.jobs[0]
	q.jobs = q.jobs[1:]
	return j, true
}

func (q *olQueue) complete(children []olDirJob) {
	q.mu.Lock()
	if !q.finished {
		for _, ch := range children {
			if _, seen := q.visited[ch.remotePath]; seen {
				continue
			}
			normKey := store.NormalizePathKey(ch.relDir)
			if owner, clash := q.dirNormOwner[normKey]; clash && owner != ch.remotePath {
				if q.listErrors != nil {
					q.listErrors.Add(1)
				}
				continue
			}
			q.visited[ch.remotePath] = struct{}{}
			q.dirNormOwner[normKey] = ch.remotePath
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

func (q *olQueue) fail(err error) {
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
	q.cancel()
}

// ScanBatches 通过 OpenList / AList v3 /api/fs/list 有界并行 BFS 遍历目录树并按目录批量产出条目。
func (p *Provider) ScanBatches(ctx context.Context, task *config.TaskConfig, emit func(source.DirBatch) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}
	if task == nil {
		return summary, errors.New("任务配置为空")
	}
	if emit == nil {
		emit = func(source.DirBatch) error { return nil }
	}
	cfg, cl := p.snapshot()
	if !cfg.Enabled {
		return summary, errors.New("OpenList 直连数据源未启用")
	}
	if err := validateEndpoint(cfg); err != nil {
		return summary, err
	}
	mapping, subRel, ok := source.ResolvePrefixMapping(task.Src, cfg.RootMappings, func(m config.OpenListRootMapping) string {
		return m.LocalPath
	})
	if !ok {
		return summary, fmt.Errorf("未找到匹配 %q 的 OpenList 根映射", task.Src)
	}
	rootRemote := joinOpenListPath(mapping.RemotePath, subRel)

	// 主协程先完成一次认证预热，确保凭据/配置错误快速失败而非并发风暴报错。
	if _, err := p.acquireToken(ctx, cfg, cl); err != nil {
		return summary, err
	}

	filter := source.NewEntryFilter(task)
	srcRoot := config.CleanPosixPath(task.Src)

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		scannedEntries atomic.Int64
		listErrors     atomic.Int64
		emitMu         sync.Mutex
		collMu         sync.Mutex
		seenTargets    = make(map[string]string) // canonical target key -> first relPath
		wg             sync.WaitGroup
	)

	q := newOLQueue(olDirJob{remotePath: rootRemote, relDir: ""}, &listErrors, cancel)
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

	perPage := cfg.PerPage
	workers := cfg.ParallelWorkers
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				job, ok := q.pop()
				if !ok {
					return
				}
				items, _, err := p.listDir(scanCtx, cfg, cl, job.remotePath, perPage, cfg.RefreshCache)
				if err != nil {
					if scanCtx.Err() != nil {
						q.complete(nil)
						return
					}
					listErrors.Add(1)
					if p.log != nil {
						p.log.Log("WARN", "OpenList 列举目录失败", map[string]any{
							"task": task.Name, "path": job.remotePath, "error": err.Error(),
						})
					}
					q.complete(nil)
					continue
				}

				var (
					childDirs []olDirJob
					batch     []source.Entry
				)
				for _, it := range items {
					if vErr := source.ValidateRemoteName(it.Name); vErr != nil {
						listErrors.Add(1)
						if p.log != nil {
							p.log.Log("WARN", "OpenList 返回非法条目名称，已跳过", map[string]any{
								"task": task.Name, "path": job.remotePath, "name": it.Name,
							})
						}
						continue
					}
					childRel := source.JoinRelPath(job.relDir, it.Name)
					childRemote := joinOpenListPath(job.remotePath, it.Name)

					if it.IsDir {
						if !filter.MatchDirExcluded(childRel) {
							childDirs = append(childDirs, olDirJob{remotePath: childRemote, relDir: childRel})
						}
						continue
					}

					isVideo, isMeta := filter.ClassifyFile(it.Name, childRel, it.Size)
					if !isVideo && !isMeta {
						continue
					}

					collKey := source.CanonicalCollisionKey(childRel, isMeta, store.NormalizePathKey)
					collMu.Lock()
					prevRel, dup := seenTargets[collKey]
					if !dup {
						seenTargets[collKey] = childRel
					}
					collMu.Unlock()
					if dup {
						listErrors.Add(1)
						if p.log != nil {
							p.log.Log("WARN", "OpenList 检测到目标路径碰撞，已跳过冲突条目并阻断 GC", map[string]any{
								"task": task.Name, "first": prevRel, "conflict": childRel,
							})
						}
						continue
					}

					// 视频 FileID 留空避免易变 sign 污染增量判定；伴生文件用远端绝对路径定位下载。
					fileID := ""
					if isMeta {
						fileID = childRemote
					}
					batch = append(batch, source.Entry{
						Kind:       source.KindUpsert,
						SrcPath:    source.JoinVirtualSrc(srcRoot, childRel),
						RelPath:    childRel,
						Size:       it.Size,
						ModTime:    source.ParseRFC3339Unix(it.Modified),
						FileID:     fileID,
						IsMetadata: isMeta,
					})
				}

				if len(batch) > 0 {
					scannedEntries.Add(int64(len(batch)))
					emitMu.Lock()
					eErr := emit(source.DirBatch{RelDir: job.relDir, Entries: batch})
					emitMu.Unlock()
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

	summary.ScannedEntries = scannedEntries.Load()
	summary.ListErrors = listErrors.Load()

	q.mu.Lock()
	fatal := q.fatalErr
	q.mu.Unlock()
	if fatal != nil {
		return summary, fatal
	}
	if err := ctx.Err(); err != nil {
		return summary, err
	}
	return summary, nil
}

// DownloadFile 通过 /api/fs/get 获取直链或 /d/<path>?sign= 回退地址，并真正流式写入 w。
func (p *Provider) DownloadFile(ctx context.Context, remoteFilePath string, w io.Writer) error {
	if w == nil {
		return errors.New("目标 writer 不能为空")
	}
	if err := config.ValidateSafeRemoteAbsPath(remoteFilePath, "OpenList 文件路径"); err != nil {
		return err
	}
	cleanPath := config.CleanRemotePosixPath(remoteFilePath)
	if cleanPath == "" || cleanPath == "/" {
		return fmt.Errorf("非法的 OpenList 下载路径: %q", remoteFilePath)
	}
	cfg, cl := p.snapshot()
	if err := validateEndpoint(cfg); err != nil {
		return err
	}

	var data fsGetData
	req := fsGetRequest{Path: cleanPath, Password: ""}
	if err := p.doAPI(ctx, cfg, cl, http.MethodPost, apiFSGet, req, &data); err != nil {
		return fmt.Errorf("OpenList 获取下载信息失败 (%s): %w", cleanPath, err)
	}
	dlURL, err := resolveOpenListDownloadURL(cfg.Endpoint, cleanPath, data)
	if err != nil {
		return err
	}
	parsed, err := url.Parse(dlURL)
	if err != nil {
		return fmt.Errorf("无效的 OpenList 下载地址: %s", p.sanitizeErr(err, cfg))
	}
	// 仅当下载地址与 OpenList Endpoint 同 scheme 且同 host 时才附带认证头，并在 password 模式遇到 401 时单飞刷新重试 1 次。
	epURL, _ := url.Parse(cfg.Endpoint)
	sameOrigin := epURL != nil && strings.EqualFold(epURL.Scheme, parsed.Scheme) && strings.EqualFold(epURL.Host, parsed.Host)

	var (
		resp        *http.Response
		usedTok     string
		authRetried bool
	)
	for {
		reqHTTP, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return fmt.Errorf("构造 OpenList 下载请求失败: %s", p.sanitizeErr(err, cfg, usedTok))
		}
		if sameOrigin {
			tok, tErr := p.acquireToken(ctx, cfg, cl)
			if tErr != nil {
				return tErr
			}
			usedTok = tok
			if tok != "" {
				reqHTTP.Header.Set("Authorization", tok)
			}
		}
		resp, err = cl.Do(reqHTTP)
		if err != nil {
			return fmt.Errorf("下载 OpenList 文件失败: %s", p.sanitizeErr(err, cfg, usedTok))
		}
		if resp.StatusCode == http.StatusUnauthorized && sameOrigin && cfg.AuthType == config.DirectAuthTypePassword && !authRetried {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			authRetried = true
			if _, rErr := p.refreshToken(ctx, cfg, cl, usedTok); rErr != nil {
				return rErr
			}
			continue
		}
		break
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("下载 OpenList 文件返回 HTTP %d: %s", resp.StatusCode, p.redactText(strings.TrimSpace(string(body)), cfg, usedTok))
	}
	if _, err := source.CopyBounded(w, resp.Body, source.MaxRemoteDownloadBytes); err != nil {
		return fmt.Errorf("流式写入 OpenList 文件失败: %s", p.sanitizeErr(err, cfg, usedTok))
	}
	return nil
}

func resolveOpenListDownloadURL(endpoint, cleanPath string, data fsGetData) (string, error) {
	if raw := strings.TrimSpace(data.RawURL); raw != "" {
		return validateDownloadURL(raw)
	}
	escapedPath := (&url.URL{Path: cleanPath}).EscapedPath()
	dl := strings.TrimRight(endpoint, "/") + "/d" + escapedPath
	if sign := strings.TrimSpace(data.Sign); sign != "" {
		dl += "?sign=" + url.QueryEscape(sign)
	}
	return validateDownloadURL(dl)
}

func validateDownloadURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("无效的 OpenList 下载地址: %s", source.SanitizeNetError(err))
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("拒绝非 HTTP(S) OpenList 下载地址协议: %q", u.Scheme)
	}
	return raw, nil
}

func joinOpenListPath(base, sub string) string {
	b := config.CleanRemotePosixPath(base)
	if b == "" {
		b = "/"
	}
	s := strings.Trim(strings.ReplaceAll(sub, `\`, "/"), "/")
	if s == "" {
		return b
	}
	if b == "/" {
		return "/" + s
	}
	return b + "/" + s
}
