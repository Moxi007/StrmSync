package clouddrive2

import (
	"context"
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
	rpcGetSystemInfo      = "/clouddrive.CloudDriveFileSrv/GetSystemInfo"
	rpcGetToken           = "/clouddrive.CloudDriveFileSrv/GetToken"
	rpcGetSubFiles        = "/clouddrive.CloudDriveFileSrv/GetSubFiles"
	rpcGetDownloadURLPath = "/clouddrive.CloudDriveFileSrv/GetDownloadUrlPath"
)

// maxCD2EntriesPerDir 限制单目录累计解码文件条目上限，防止恶意流耗尽内存。
var maxCD2EntriesPerDir = 1_000_000

// safeDirectDownloadHeaders 为 CloudDrive2 第三方直链允许透传的安全 HTTP 请求头白名单（绝不转发 Authorization/Cookie 等敏感头）。
var safeDirectDownloadHeaders = map[string]bool{
	"referer":         true,
	"accept":          true,
	"accept-language": true,
	"origin":          true,
	"user-agent":      true,
}

// Config 描述 CloudDrive2 gRPC 直连数据源的运行时配置（含已从 SecretStore 解出的凭据）。
type Config struct {
	Enabled           bool
	Endpoint          string
	AuthType          string // token | password
	Username          string
	Password          string
	Token             string
	ForceRefresh      bool
	ParallelWorkers   int
	RequestTimeoutSec int
	MaxRetries        int
	RootMappings      []config.CloudDrive2RootMapping
}

// Provider 实现基于 CloudDrive2 原生 HTTP/2 gRPC 的流式直连数据源，彻底绕过 FUSE。
type Provider struct {
	mu      sync.RWMutex
	cfg     Config
	client  *grpcClient
	log     *pluginsdk.Logger
	authMu  sync.Mutex
	jwt     string
	jwtExp  time.Time
}

var (
	_ source.Provider             = (*Provider)(nil)
	_ source.BatchProvider        = (*Provider)(nil)
	_ source.MetadataEmitProvider = (*Provider)(nil)
	_ source.MetadataDownloader   = (*Provider)(nil)
)

// NewProvider 创建 CloudDrive2 gRPC 直连数据源实例。
func NewProvider(cfg Config, log *pluginsdk.Logger) *Provider {
	p := &Provider{log: log}
	p.UpdateConfig(cfg)
	return p
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string { return config.SourceTypeCloudDrive2 }

// EmitsMetadata 标识单遍扫描直接流式产出伴生元数据条目。
func (p *Provider) EmitsMetadata() bool { return true }

// UpdateConfig 热更新配置并清空旧 JWT 缓存。
func (p *Provider) UpdateConfig(cfg Config) {
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.Username = strings.TrimSpace(cfg.Username)
	if len(cfg.Token) >= 7 && strings.EqualFold(cfg.Token[:7], "Bearer ") {
		cfg.Token = cfg.Token[7:]
	}
	if cfg.AuthType != config.DirectAuthTypePassword {
		cfg.AuthType = config.DirectAuthTypeToken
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
	cfg.RootMappings = append([]config.CloudDrive2RootMapping(nil), cfg.RootMappings...)

	timeout := time.Duration(cfg.RequestTimeoutSec) * time.Second
	gc := newGRPCClient(timeout, source.NewSafeHTTPClient(timeout))

	p.mu.Lock()
	p.cfg = cfg
	p.client = gc
	p.mu.Unlock()

	p.authMu.Lock()
	p.jwt = ""
	p.jwtExp = time.Time{}
	p.authMu.Unlock()
}

func (p *Provider) snapshot() (Config, *grpcClient) {
	p.mu.RLock()
	cfg := p.cfg
	cl := p.client
	p.mu.RUnlock()
	return cfg, cl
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

func (p *Provider) redactErr(err error, cfg Config, extra ...string) error {
	if err == nil {
		return nil
	}
	secrets := make([]string, 0, 3+len(extra))
	secrets = append(secrets, cfg.Password, cfg.Token, p.cachedJWT())
	secrets = append(secrets, extra...)
	clean := source.SanitizeNetError(err, secrets...)
	if clean == err.Error() {
		return err
	}
	return errors.New(clean)
}

func (p *Provider) redactErrLocked(err error, cfg Config, curJWT string) error {
	if err == nil {
		return nil
	}
	clean := source.SanitizeNetError(err, cfg.Password, cfg.Token, curJWT)
	if clean == err.Error() {
		return err
	}
	return errors.New(clean)
}

func (p *Provider) ensureToken(ctx context.Context, cfg Config, cl *grpcClient, forceRefresh bool, staleToken string) (string, error) {
	if cfg.Endpoint == "" {
		return "", errors.New("未配置 CloudDrive2 gRPC 服务地址")
	}
	if cfg.AuthType == config.DirectAuthTypeToken {
		if cfg.Token == "" {
			return "", errors.New("未配置 CloudDrive2 API Token")
		}
		return cfg.Token, nil
	}
	if cfg.Username == "" || cfg.Password == "" {
		return "", errors.New("未配置 CloudDrive2 用户名或密码")
	}

	p.authMu.Lock()
	defer p.authMu.Unlock()

	hasFreshJWT := p.jwt != "" && (p.jwtExp.IsZero() || time.Now().Add(60*time.Second).Before(p.jwtExp))
	if hasFreshJWT && (!forceRefresh || (staleToken != "" && p.jwt != staleToken)) {
		return p.jwt, nil
	}
	reqBytes := encodeGetTokenRequest(cfg.Username, cfg.Password, "")
	respBytes, err := cl.unary(ctx, cfg.Endpoint, rpcGetToken, "", reqBytes)
	if err != nil {
		return "", p.redactErrLocked(fmt.Errorf("CloudDrive2 GetToken 认证失败: %w", err), cfg, p.jwt)
	}
	reply, err := decodeJWTToken(respBytes)
	if err != nil {
		return "", fmt.Errorf("解析 CloudDrive2 GetToken 响应失败: %w", err)
	}
	if !reply.Success || reply.Token == "" {
		msg := source.RedactSecrets(source.SanitizeURLsInText(strings.TrimSpace(reply.ErrorMessage)), cfg.Password, cfg.Token, p.jwt)
		if msg == "" {
			msg = "未知认证错误"
		}
		return "", fmt.Errorf("CloudDrive2 登录失败: %s", msg)
	}
	p.jwt = reply.Token
	if reply.ExpSeconds > 0 {
		p.jwtExp = time.Unix(reply.ExpSeconds, 0)
	} else {
		p.jwtExp = time.Now().Add(12 * time.Hour)
	}
	return p.jwt, nil
}

// Ping 探测 CloudDrive2 服务连通性并校验登录态。
func (p *Provider) Ping(ctx context.Context) (*SystemInfo, error) {
	cfg, cl := p.snapshot()
	if cfg.Endpoint == "" {
		return nil, errors.New("未配置 CloudDrive2 gRPC 服务地址")
	}
	respBytes, err := cl.unary(ctx, cfg.Endpoint, rpcGetSystemInfo, "", nil)
	if err != nil {
		return nil, p.redactErr(fmt.Errorf("连接 CloudDrive2 失败: %w", err), cfg)
	}
	info, err := decodeSystemInfo(respBytes)
	if err != nil {
		return nil, fmt.Errorf("解析 CloudDrive2 系统信息失败: %w", err)
	}
	if info.SystemMessage != "" {
		info.SystemMessage = p.redactText(info.SystemMessage, cfg)
	}
	if info.HasError && info.SystemMessage != "" {
		return &info, fmt.Errorf("CloudDrive2 报告状态异常: %s", info.SystemMessage)
	}
	// 同时校验凭据可用性（token 模式验证 GetSubFiles("/") 或 password 模式换取 JWT）
	tok, err := p.ensureToken(ctx, cfg, cl, true, "")
	if err != nil {
		return &info, err
	}
	if cfg.AuthType == config.DirectAuthTypeToken {
		// 验证静态 Token 是否具备目录列举权限
		req := encodeListSubFileRequest("/", false)
		if err := cl.serverStream(ctx, cfg.Endpoint, rpcGetSubFiles, tok, req, func([]byte) error { return nil }); err != nil {
			return &info, p.redactErr(fmt.Errorf("CloudDrive2 Token 鉴权验证失败: %w", err), cfg, tok)
		}
	}
	return &info, nil
}

// TestMapping 校验指定 CloudDrive2 远端目录是否可读，并返回直属条目数。
func (p *Provider) TestMapping(ctx context.Context, remotePath string) (int, error) {
	cfg, cl := p.snapshot()
	if err := config.ValidateSafeRemoteDirPath(remotePath, "CloudDrive2 目录路径"); err != nil {
		return 0, err
	}
	cleanRemote := config.CleanRemotePosixPath(remotePath)
	files, err := p.listDirWithRetry(ctx, cfg, cl, cleanRemote)
	if err != nil {
		return 0, err
	}
	return len(files), nil
}

func (p *Provider) listDirWithRetry(ctx context.Context, cfg Config, cl *grpcClient, remoteDir string) ([]cdFile, error) {
	var (
		lastErr     error
		authRetried bool
		needRefresh bool
		staleTok    string
	)
	for attempt := 0; ; {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tok, err := p.ensureToken(ctx, cfg, cl, needRefresh, staleTok)
		needRefresh = false
		staleTok = ""
		if err != nil {
			return nil, err
		}
		reqBytes := encodeListSubFileRequest(remoteDir, cfg.ForceRefresh)
		var out []cdFile
		err = cl.serverStream(ctx, cfg.Endpoint, rpcGetSubFiles, tok, reqBytes, func(frame []byte) error {
			batch, dErr := decodeSubFilesReply(frame)
			if dErr != nil {
				return dErr
			}
			if maxCD2EntriesPerDir > 0 && len(out)+len(batch) > maxCD2EntriesPerDir {
				return fmt.Errorf("CloudDrive2 目录 %s 条目数超过安全上限 (%d)", remoteDir, maxCD2EntriesPerDir)
			}
			out = append(out, batch...)
			return nil
		})
		if err == nil {
			return out, nil
		}
		lastErr = p.redactErr(err, cfg, tok)
		if isUnauthenticatedErr(err) && cfg.AuthType == config.DirectAuthTypePassword && !authRetried {
			authRetried = true
			needRefresh = true
			staleTok = tok
			continue
		}
		if !isRetryableGRPCError(err) || attempt >= cfg.MaxRetries {
			return nil, lastErr
		}
		backoff := time.Duration(250<<min(attempt, 4))*time.Millisecond + time.Duration(rand.IntN(150))*time.Millisecond
		attempt++
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
	}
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

type cd2DirJob struct {
	remotePath string
	relDir     string
}

type cd2Queue struct {
	mu           sync.Mutex
	cond         *sync.Cond
	jobs         []cd2DirJob
	pending      int
	visited      map[string]struct{}
	dirNormOwner map[string]string
	listErrors   *atomic.Int64
	finished     bool
	fatalErr     error
	cancel       context.CancelFunc
}

func newCD2Queue(root cd2DirJob, listErrors *atomic.Int64, cancel context.CancelFunc) *cd2Queue {
	q := &cd2Queue{
		jobs:         []cd2DirJob{root},
		pending:      1,
		visited:      map[string]struct{}{root.remotePath: {}},
		dirNormOwner: map[string]string{store.NormalizePathKey(root.relDir): root.remotePath},
		listErrors:   listErrors,
		cancel:       cancel,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *cd2Queue) pop() (cd2DirJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.jobs) == 0 && !q.finished {
		q.cond.Wait()
	}
	if q.finished {
		return cd2DirJob{}, false
	}
	j := q.jobs[0]
	q.jobs = q.jobs[1:]
	return j, true
}

func (q *cd2Queue) complete(children []cd2DirJob) {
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

func (q *cd2Queue) fail(err error) {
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

// ScanBatches 通过 CloudDrive2 gRPC server-streaming GetSubFiles 有界并行遍历目录树并按目录批量产出条目。
func (p *Provider) ScanBatches(ctx context.Context, task *config.TaskConfig, emit func(source.DirBatch) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}
	if task == nil {
		return summary, errors.New("任务配置为空")
	}
	cfg, cl := p.snapshot()
	if !cfg.Enabled {
		return summary, errors.New("CloudDrive2 直连数据源未启用")
	}
	if cfg.Endpoint == "" {
		return summary, errors.New("未配置 CloudDrive2 gRPC 服务地址")
	}
	mapping, subRel, ok := source.ResolvePrefixMapping(task.Src, cfg.RootMappings, func(m config.CloudDrive2RootMapping) string {
		return m.LocalPath
	})
	if !ok {
		return summary, fmt.Errorf("未找到匹配 %q 的 CloudDrive2 根映射", task.Src)
	}
	rootRemote := joinCD2Path(mapping.RemotePath, subRel)

	// 先在主协程完成一次认证预热，确保配置错误的任务快速失败而非并发风暴报错
	if _, err := p.ensureToken(ctx, cfg, cl, false, ""); err != nil {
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

	q := newCD2Queue(cd2DirJob{remotePath: rootRemote, relDir: ""}, &listErrors, cancel)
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
				files, err := p.listDirWithRetry(scanCtx, cfg, cl, job.remotePath)
				if err != nil {
					if scanCtx.Err() != nil {
						q.complete(nil)
						return
					}
					listErrors.Add(1)
					if p.log != nil {
						p.log.Log("WARN", "CloudDrive2 列举目录失败", map[string]any{
							"task": task.Name, "path": job.remotePath, "error": err.Error(),
						})
					}
					q.complete(nil)
					continue
				}

				var (
					childDirs []cd2DirJob
					batch     []source.Entry
				)
				for _, f := range files {
					if f.IsForbidden {
						listErrors.Add(1)
						if p.log != nil {
							p.log.Log("WARN", "CloudDrive2 条目被标记为禁止访问，已计入列举错误", map[string]any{
								"task": task.Name, "path": job.remotePath, "name": f.Name,
							})
						}
						continue
					}
					if vErr := source.ValidateRemoteName(f.Name); vErr != nil {
						listErrors.Add(1)
						continue
					}
					childRel := source.JoinRelPath(job.relDir, f.Name)
					childRemote := joinCD2Path(job.remotePath, f.Name)

					if f.isDir() {
						if !filter.MatchDirExcluded(childRel) {
							childDirs = append(childDirs, cd2DirJob{remotePath: childRemote, relDir: childRel})
						}
						continue
					}

					isVideo, isMeta := filter.ClassifyFile(f.Name, childRel, f.Size)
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
							p.log.Log("WARN", "CloudDrive2 检测到目标路径碰撞，已跳过冲突条目并阻断 GC", map[string]any{
								"task": task.Name, "first": prevRel, "conflict": childRel,
							})
						}
						continue
					}

					fileID := f.ID
					if isMeta {
						// 伴生文件使用远端绝对路径作为下载定位符传给 DownloadFile
						fileID = childRemote
					}
					batch = append(batch, source.Entry{
						Kind:       source.KindUpsert,
						SrcPath:    source.JoinVirtualSrc(srcRoot, childRel),
						RelPath:    childRel,
						Size:       f.Size,
						ModTime:    f.modTimeSec(),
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
	if ctx.Err() != nil {
		return summary, ctx.Err()
	}
	return summary, nil
}

// DownloadFile 通过 CloudDrive2 GetDownloadUrlPath RPC 获取直链或签名下载路径并流式写入 w。
func (p *Provider) DownloadFile(ctx context.Context, cd2Path string, w io.Writer) error {
	if w == nil {
		return errors.New("目标 writer 不能为空")
	}
	if err := config.ValidateSafeRemoteAbsPath(cd2Path, "CloudDrive2 文件路径"); err != nil {
		return err
	}
	cleanPath := config.CleanRemotePosixPath(cd2Path)
	if cleanPath == "" || cleanPath == "/" {
		return fmt.Errorf("非法的 CloudDrive2 下载路径: %q", cd2Path)
	}

	cfg, cl := p.snapshot()
	if cfg.Endpoint == "" {
		return errors.New("未配置 CloudDrive2 gRPC 服务地址")
	}

	var (
		info        downloadURLPathInfo
		authRetried bool
		needRefresh bool
		staleTok    string
		usedTok     string
	)
	for {
		tok, err := p.ensureToken(ctx, cfg, cl, needRefresh, staleTok)
		needRefresh = false
		staleTok = ""
		if err != nil {
			return err
		}
		usedTok = tok
		reqBytes := encodeGetDownloadURLPathRequest(cleanPath, false, false, true)
		respBytes, err := cl.unary(ctx, cfg.Endpoint, rpcGetDownloadURLPath, tok, reqBytes)
		if err != nil {
			if isUnauthenticatedErr(err) && cfg.AuthType == config.DirectAuthTypePassword && !authRetried {
				authRetried = true
				needRefresh = true
				staleTok = tok
				continue
			}
			return p.redactErr(fmt.Errorf("CloudDrive2 GetDownloadUrlPath 失败 (%s): %w", cleanPath, err), cfg, usedTok)
		}
		decoded, dErr := decodeDownloadURLPathInfo(respBytes)
		if dErr != nil {
			return fmt.Errorf("解析 CloudDrive2 下载信息失败: %w", dErr)
		}
		info = decoded
		break
	}

	dlURL, err := resolveCD2DownloadURL(cfg.Endpoint, info)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return fmt.Errorf("构造 CloudDrive2 下载请求失败: %s", source.SanitizeNetError(err, cfg.Password, cfg.Token, p.cachedJWT(), usedTok))
	}
	if ua := strings.TrimSpace(info.UserAgent); ua != "" && !strings.ContainsAny(ua, "\r\n") {
		req.Header.Set("User-Agent", ua)
	}
	// 严格仅透传安全下载头白名单（Referer/Accept/Accept-Language/Origin/User-Agent），杜绝向第三方直链转发 Authorization/Cookie 等敏感头
	for k, v := range info.AdditionalHeaders {
		lk := strings.ToLower(strings.TrimSpace(k))
		if !safeDirectDownloadHeaders[lk] {
			continue
		}
		if strings.ContainsAny(v, "\r\n") {
			continue
		}
		req.Header.Set(k, v)
	}

	resp, err := cl.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("下载 CloudDrive2 文件失败: %s", source.SanitizeNetError(err, cfg.Password, cfg.Token, p.cachedJWT(), usedTok))
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := p.redactText(strings.TrimSpace(string(body)), cfg, usedTok)
		return fmt.Errorf("下载 CloudDrive2 文件返回 HTTP %d: %s", resp.StatusCode, msg)
	}
	if _, err := source.CopyBounded(w, resp.Body, source.MaxRemoteDownloadBytes); err != nil {
		return fmt.Errorf("流式写入 CloudDrive2 文件失败: %s", source.SanitizeNetError(err, cfg.Password, cfg.Token, p.cachedJWT(), usedTok))
	}
	return nil
}

func resolveCD2DownloadURL(endpoint string, info downloadURLPathInfo) (string, error) {
	if raw := strings.TrimSpace(info.DirectURL); raw != "" {
		parsed, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("无效的 CloudDrive2 直链: %s", source.SanitizeNetError(err))
		}
		scheme := strings.ToLower(parsed.Scheme)
		if scheme != "http" && scheme != "https" {
			return "", fmt.Errorf("拒绝非 HTTP(S) CloudDrive2 直链协议: %s", parsed.Scheme)
		}
		return raw, nil
	}
	rawPath := strings.TrimSpace(info.DownloadURLPath)
	if rawPath == "" {
		return "", errors.New("CloudDrive2 未返回可用的下载地址")
	}
	epURL, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("无效的 CloudDrive2 Endpoint: %s", source.SanitizeNetError(err))
	}
	expanded := strings.NewReplacer(
		"{SCHEME}", epURL.Scheme,
		"{HOST}", epURL.Host,
		"{PREVIEW}", "false",
	).Replace(rawPath)
	if strings.HasPrefix(strings.ToLower(expanded), "http://") || strings.HasPrefix(strings.ToLower(expanded), "https://") {
		if _, pErr := url.Parse(expanded); pErr != nil {
			return "", fmt.Errorf("无效的 CloudDrive2 下载地址: %s", source.SanitizeNetError(pErr))
		}
		return expanded, nil
	}
	if !strings.HasPrefix(expanded, "/") {
		expanded = "/" + expanded
	}
	full := strings.TrimRight(endpoint, "/") + expanded
	if _, pErr := url.Parse(full); pErr != nil {
		return "", fmt.Errorf("无效的 CloudDrive2 下载地址: %s", source.SanitizeNetError(pErr))
	}
	return full, nil
}

func joinCD2Path(base, sub string) string {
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
