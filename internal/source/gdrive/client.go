package gdrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/store"
	"golang.org/x/net/proxy"
)

// 包级可覆盖端点（单元测试通过 httptest.Server 覆盖）。
var (
	apiBaseURL = "https://www.googleapis.com/drive/v3"
	tokenURL   = "https://oauth2.googleapis.com/token"
)

const folderMimeType = "application/vnd.google-apps.folder"

// Config 是 GDrive 数据源驱动运行配置（client_secret 与服务账号私钥仅在内存使用，不落入宿主配置）。
type Config struct {
	Enabled            bool
	AuthType           string // oauth | service_account
	ClientID           string
	ClientSecret       string
	ServiceAccountJSON []byte
	RedirectURL        string
	ProxyURL           string
	ParallelWorkers    int
	TimeoutSec         int
	MaxRetries         int
	RootMappings       []config.GDriveRootMapping
}

type folderCacheEntry struct {
	result  ResolveResult
	expires time.Time
}

// Provider 实现 Google Drive（个人盘 + 共享硬盘）数据源驱动。
type Provider struct {
	mu         sync.RWMutex
	cfg        Config
	httpClient *http.Client

	tokenMu     sync.RWMutex
	tokenPath   string
	token       *oauthToken
	tokenLoaded bool
	saToken     *oauthToken

	cacheMu       sync.Mutex
	drivesCache   []SharedDrive
	drivesCacheAt time.Time
	folderCache   map[string]folderCacheEntry

	store *store.Store
	log   *pluginsdk.Logger
}

// NewProvider 创建 Google Drive 数据源驱动。
func NewProvider(cfg Config, tokenPath string, st *store.Store, log *pluginsdk.Logger) *Provider {
	cfg = normalizeConfig(cfg)
	p := &Provider{
		cfg:         cfg,
		tokenPath:   tokenPath,
		folderCache: make(map[string]folderCacheEntry),
		store:       st,
		log:         log,
	}
	p.httpClient = p.buildHTTPClient(cfg)
	return p
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string {
	return config.SourceTypeGDrive
}

func normalizeConfig(cfg Config) Config {
	switch strings.ToLower(strings.TrimSpace(cfg.AuthType)) {
	case config.GDriveAuthTypeServiceAccount:
		cfg.AuthType = config.GDriveAuthTypeServiceAccount
	default:
		cfg.AuthType = config.GDriveAuthTypeOAuth
	}
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	cfg.ClientSecret = strings.TrimSpace(cfg.ClientSecret)
	if len(cfg.ServiceAccountJSON) > 0 {
		cfg.ServiceAccountJSON = append([]byte(nil), cfg.ServiceAccountJSON...)
	}
	cfg.RedirectURL = strings.TrimSpace(cfg.RedirectURL)
	cfg.ProxyURL = strings.TrimSpace(cfg.ProxyURL)
	if cfg.ParallelWorkers <= 0 {
		cfg.ParallelWorkers = config.DefaultGDriveWorkers
	}
	if cfg.ParallelWorkers > config.MaxGDriveWorkers {
		cfg.ParallelWorkers = config.MaxGDriveWorkers
	}
	if cfg.TimeoutSec <= 0 {
		cfg.TimeoutSec = config.DefaultGDriveTimeoutSec
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = config.DefaultGDriveMaxRetries
	}
	cfg.RootMappings = append([]config.GDriveRootMapping(nil), cfg.RootMappings...)
	return cfg
}

// UpdateConfig 线程安全热更新配置、重建 HTTP Client（支持 HTTP/HTTPS/SOCKS5 代理）并清空解析缓存。
func (p *Provider) UpdateConfig(cfg Config) {
	cfg = normalizeConfig(cfg)
	client := p.buildHTTPClient(cfg)

	p.mu.Lock()
	old := p.httpClient
	p.cfg = cfg
	p.httpClient = client
	p.mu.Unlock()
	p.tokenMu.Lock()
	p.saToken = nil
	p.tokenMu.Unlock()
	if old != nil {
		old.CloseIdleConnections()
	}
	p.clearResolverCache()
	if p.log != nil {
		p.log.Log("INFO", "Google Drive 数据源配置已更新", map[string]any{
			"enabled": cfg.Enabled,
			"proxy":   cfg.ProxyURL != "",
			"workers": cfg.ParallelWorkers,
		})
	}
}

func (p *Provider) configSnapshot() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	c := p.cfg
	c.RootMappings = append([]config.GDriveRootMapping(nil), p.cfg.RootMappings...)
	return c
}

func (p *Provider) httpClientSnapshot() *http.Client {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.httpClient
}

func (p *Provider) buildHTTPClient(cfg Config) *http.Client {
	timeout := time.Duration(cfg.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = config.DefaultGDriveTimeoutSec * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   max(16, cfg.ParallelWorkers*2),
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		ForceAttemptHTTP2:     true,
	}
	if cfg.ProxyURL != "" {
		parsed, err := url.Parse(cfg.ProxyURL)
		if err != nil {
			if p.log != nil {
				p.log.Log("WARN", "解析 GDrive 代理地址失败，已按不使用代理继续", map[string]any{"error": err.Error()})
			}
		} else {
			switch strings.ToLower(parsed.Scheme) {
			case "socks5":
				var auth *proxy.Auth
				if parsed.User != nil {
					pw, _ := parsed.User.Password()
					auth = &proxy.Auth{User: parsed.User.Username(), Password: pw}
				}
				dialer, dErr := proxy.SOCKS5("tcp", parsed.Host, auth, proxy.Direct)
				if dErr != nil {
					if p.log != nil {
						p.log.Log("WARN", "创建 SOCKS5 代理拨号器失败，已按不使用代理继续", map[string]any{"error": dErr.Error()})
					}
				} else {
					transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
						if cd, ok := dialer.(proxy.ContextDialer); ok {
							return cd.DialContext(ctx, network, addr)
						}
						return dialer.Dial(network, addr)
					}
				}
			case "http", "https":
				transport.Proxy = http.ProxyURL(parsed)
			default:
				if p.log != nil {
					p.log.Log("WARN", "不支持的 GDrive 代理协议，已按不使用代理继续", map[string]any{"scheme": parsed.Scheme})
				}
			}
		}
	}
	return &http.Client{Timeout: timeout, Transport: transport}
}

type apiError struct {
	StatusCode int
	Message    string
	Reason     string
}

func (e *apiError) Error() string {
	if e == nil {
		return "Google Drive API 请求失败"
	}
	if e.Message != "" {
		return fmt.Sprintf("Google Drive API 错误 [%d]: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("Google Drive API 请求失败，状态码: %d", e.StatusCode)
}

func parseAPIError(status int, body []byte) *apiError {
	ae := &apiError{StatusCode: status, Message: strings.TrimSpace(string(body))}
	var parsed struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Errors  []struct {
				Reason string `json:"reason"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &parsed) == nil {
		if strings.TrimSpace(parsed.Error.Message) != "" {
			ae.Message = strings.TrimSpace(parsed.Error.Message)
		}
		if len(parsed.Error.Errors) > 0 {
			ae.Reason = parsed.Error.Errors[0].Reason
		}
	}
	if len(ae.Message) > 400 {
		ae.Message = ae.Message[:400]
	}
	return ae
}

const (
	maxJSONResponseBytes = 16 << 20 // 单页 JSON 响应硬上限 16 MiB（守住 512MB RSS 看门狗）
	maxErrResponseBytes  = 64 << 10 // 错误体上限 64 KiB
)

func isRetryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= 500
}

// isRetryableAPIError 精确按状态码与 Google Drive 错误 reason 判定是否允许重试：
// 403 仅对明确限流/后端瞬时故障重试，绝不重试 permissionDenied / insufficientFilePermissions。
func isRetryableAPIError(ae *apiError) bool {
	if ae == nil {
		return false
	}
	if isRetryableStatus(ae.StatusCode) {
		return true
	}
	if ae.StatusCode == http.StatusForbidden {
		switch strings.ToLower(strings.TrimSpace(ae.Reason)) {
		case "ratelimitexceeded", "userratelimitexceeded", "sharingratelimitexceeded", "quotaexceeded", "backenderror":
			return true
		}
	}
	return false
}

func isInvalidChangeTokenErr(err error) bool {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae.StatusCode == http.StatusBadRequest || ae.StatusCode == http.StatusGone
	}
	return false
}

func parseRetryAfter(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		d := time.Duration(secs) * time.Second
		if d > 30*time.Second {
			d = 30 * time.Second
		}
		return d, true
	}
	if ts, err := http.ParseTime(raw); err == nil {
		d := time.Until(ts)
		if d > 0 {
			if d > 30*time.Second {
				d = 30 * time.Second
			}
			return d, true
		}
	}
	return 0, false
}

func sleepBackoff(ctx context.Context, attempt int, retryAfter ...string) error {
	if attempt < 0 {
		attempt = 0
	}
	delay := 100 * time.Millisecond << min(attempt, 4)
	if len(retryAfter) > 0 {
		if ra, ok := parseRetryAfter(retryAfter[0]); ok {
			delay = ra
		}
	}
	// 添加 0~25% 随机抖动防止多 worker 同步惊群
	if jitterRange := delay / 4; jitterRange > 0 {
		delay += time.Duration(rand.Int64N(int64(jitterRange)))
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func buildDriveRequestURL(endpoint string, params url.Values) string {
	reqURL := strings.TrimRight(apiBaseURL, "/") + endpoint
	q := make(url.Values, len(params)+1)
	for k, vals := range params {
		q[k] = append([]string(nil), vals...)
	}
	if q.Get("prettyPrint") == "" {
		q.Set("prettyPrint", "false")
	}
	if len(q) > 0 {
		reqURL += "?" + q.Encode()
	}
	return reqURL
}

func (p *Provider) apiGetBytes(ctx context.Context, endpoint string, params url.Values) ([]byte, error) {
	cfg := p.configSnapshot()
	client := p.httpClientSnapshot()
	authRetried := false
	var lastErr error

	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tok, err := p.validToken(ctx)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, buildDriveRequestURL(endpoint, params), nil)
		if err != nil {
			return nil, fmt.Errorf("创建 Google Drive 请求失败: %w", err)
		}
		tokenType := tok.TokenType
		if tokenType == "" {
			tokenType = "Bearer"
		}
		req.Header.Set("Authorization", tokenType+" "+tok.AccessToken)
		req.Header.Set("Accept", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			if attempt < cfg.MaxRetries {
				if bErr := sleepBackoff(ctx, attempt); bErr != nil {
					return nil, bErr
				}
				continue
			}
			return nil, fmt.Errorf("请求 Google Drive API 失败: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxJSONResponseBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if attempt < cfg.MaxRetries {
				if bErr := sleepBackoff(ctx, attempt); bErr != nil {
					return nil, bErr
				}
				continue
			}
			return nil, fmt.Errorf("读取 Google Drive 响应失败: %w", readErr)
		}
		if resp.StatusCode == http.StatusOK {
			return body, nil
		}
		ae := parseAPIError(resp.StatusCode, body)
		if resp.StatusCode == http.StatusUnauthorized && !authRetried {
			authRetried = true
			if _, rErr := p.refreshToken(ctx, true); rErr == nil {
				attempt--
				continue
			}
		}
		if isRetryableAPIError(ae) && attempt < cfg.MaxRetries {
			lastErr = ae
			if bErr := sleepBackoff(ctx, attempt, resp.Header.Get("Retry-After")); bErr != nil {
				return nil, bErr
			}
			continue
		}
		return nil, ae
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("Google Drive API 请求失败")
}

// apiGetJSON 以流式解码直接解析 Google Drive JSON 响应，避免每页全量 io.ReadAll 缓冲占用内存。
func (p *Provider) apiGetJSON(ctx context.Context, endpoint string, params url.Values, out any) error {
	cfg := p.configSnapshot()
	client := p.httpClientSnapshot()
	authRetried := false
	var lastErr error

	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tok, err := p.validToken(ctx)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, buildDriveRequestURL(endpoint, params), nil)
		if err != nil {
			return fmt.Errorf("创建 Google Drive 请求失败: %w", err)
		}
		tokenType := tok.TokenType
		if tokenType == "" {
			tokenType = "Bearer"
		}
		req.Header.Set("Authorization", tokenType+" "+tok.AccessToken)
		req.Header.Set("Accept", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastErr = err
			if attempt < cfg.MaxRetries {
				if bErr := sleepBackoff(ctx, attempt); bErr != nil {
					return bErr
				}
				continue
			}
			return fmt.Errorf("请求 Google Drive API 失败: %w", err)
		}
		if resp.StatusCode == http.StatusOK {
			if out == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrResponseBytes))
				_ = resp.Body.Close()
				return nil
			}
			lr := io.LimitReader(resp.Body, maxJSONResponseBytes+1)
			decErr := json.NewDecoder(lr).Decode(out)
			_ = resp.Body.Close()
			if decErr != nil {
				return fmt.Errorf("解析 Google Drive 响应失败: %w", decErr)
			}
			return nil
		}

		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrResponseBytes))
		retryAfter := resp.Header.Get("Retry-After")
		_ = resp.Body.Close()
		ae := parseAPIError(resp.StatusCode, errBody)
		if resp.StatusCode == http.StatusUnauthorized && !authRetried {
			authRetried = true
			if _, rErr := p.refreshToken(ctx, true); rErr == nil {
				attempt--
				continue
			}
		}
		if isRetryableAPIError(ae) && attempt < cfg.MaxRetries {
			lastErr = ae
			if bErr := sleepBackoff(ctx, attempt, retryAfter); bErr != nil {
				return bErr
			}
			continue
		}
		return ae
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("Google Drive API 请求失败")
}

// DownloadFile 流式下载 Drive 文件内容并直接写入 w（绝不将整个文件读入内存）。
func (p *Provider) DownloadFile(ctx context.Context, fileID string, w io.Writer) error {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return errors.New("fileID 不能为空")
	}
	if w == nil {
		return errors.New("下载目标 Writer 不能为空")
	}
	cfg := p.configSnapshot()
	client := p.httpClientSnapshot()
	params := url.Values{
		"alt":               {"media"},
		"supportsAllDrives": {"true"},
	}
	endpoint := "/files/" + url.PathEscape(fileID)
	authRetried := false

	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tok, err := p.validToken(ctx)
		if err != nil {
			return err
		}
		reqURL := strings.TrimRight(apiBaseURL, "/") + endpoint + "?" + params.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return fmt.Errorf("创建下载请求失败: %w", err)
		}
		tokenType := tok.TokenType
		if tokenType == "" {
			tokenType = "Bearer"
		}
		req.Header.Set("Authorization", tokenType+" "+tok.AccessToken)

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if attempt < cfg.MaxRetries {
				if bErr := sleepBackoff(ctx, attempt); bErr != nil {
					return bErr
				}
				continue
			}
			return fmt.Errorf("请求 Google Drive 下载失败: %w", err)
		}
		if resp.StatusCode == http.StatusUnauthorized && !authRetried {
			_ = resp.Body.Close()
			authRetried = true
			if _, rErr := p.refreshToken(ctx, true); rErr == nil {
				attempt--
				continue
			}
		}
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrResponseBytes))
			retryAfter := resp.Header.Get("Retry-After")
			_ = resp.Body.Close()
			ae := parseAPIError(resp.StatusCode, body)
			if isRetryableAPIError(ae) && attempt < cfg.MaxRetries {
				if bErr := sleepBackoff(ctx, attempt, retryAfter); bErr != nil {
					return bErr
				}
				continue
			}
			return ae
		}
		_, copyErr := io.Copy(w, resp.Body)
		closeErr := resp.Body.Close()
		if copyErr != nil {
			return fmt.Errorf("流式下载 Google Drive 文件失败 (%s): %w", fileID, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("关闭 Google Drive 下载流失败 (%s): %w", fileID, closeErr)
		}
		return nil
	}
	return fmt.Errorf("下载 Google Drive 文件失败 (%s)", fileID)
}

func (p *Provider) getStartPageToken(ctx context.Context, driveID string) (string, error) {
	params := url.Values{"supportsAllDrives": {"true"}}
	if driveID != "" {
		params.Set("driveId", driveID)
	}
	var resp struct {
		StartPageToken string `json:"startPageToken"`
	}
	if err := p.apiGetJSON(ctx, "/changes/startPageToken", params, &resp); err != nil {
		return "", err
	}
	token := strings.TrimSpace(resp.StartPageToken)
	if token == "" {
		return "", errors.New("Google Drive 未返回 startPageToken")
	}
	return token, nil
}
