package gdrive

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
)

const (
	driveScope = "https://www.googleapis.com/auth/drive.readonly"
	// defaultRedirectURI 使用桌面应用回环回调地址（Google 已废弃 urn:ietf:wg:oauth:2.0:oob；
	// 桌面应用 OAuth 客户端无需在 Google Cloud 控制台手动登记任何回调 URI，http://localhost 默认放行）。
	defaultRedirectURI = "http://localhost"
	jwtBearerGrantType = "urn:ietf:wg:oauth:grant-type:jwt-bearer"
	defaultGoogleToken = "https://oauth2.googleapis.com/token"
)

var authEndpointURL = "https://accounts.google.com/o/oauth2/v2/auth"

// ParsedCredentials 描述从 Google Cloud 下载的 JSON 凭据文件解析结果（支持桌面应用 / Web 应用 / Service Account）。
type ParsedCredentials struct {
	AuthType     string // oauth | service_account
	ClientID     string
	ClientSecret string
	RedirectURL  string
	ClientEmail  string
	RawSAJSON    []byte
}

type serviceAccountKey struct {
	Type        string `json:"type"`
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
}

// ParseGoogleCredentialsJSON 解析 Google Cloud 控制台下载的任意标准凭据 JSON：
// 1. 服务账号密钥（type == "service_account"）
// 2. 桌面应用 OAuth 凭据（{"installed": {...}}）
// 3. Web 应用 OAuth 凭据（{"web": {...}}）
func ParseGoogleCredentialsJSON(raw []byte) (*ParsedCredentials, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("凭据 JSON 内容不能为空")
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &root); err != nil {
		return nil, fmt.Errorf("凭据 JSON 格式无效: %w", err)
	}

	// 1. Service Account JSON
	var sa serviceAccountKey
	if err := json.Unmarshal([]byte(trimmed), &sa); err == nil && strings.EqualFold(strings.TrimSpace(sa.Type), "service_account") {
		if strings.TrimSpace(sa.ClientEmail) == "" {
			return nil, errors.New("服务账号 JSON 缺少 client_email")
		}
		if _, err := parseRSAPrivateKey(sa.PrivateKey); err != nil {
			return nil, fmt.Errorf("服务账号 JSON 的 private_key 无效: %w", err)
		}
		return &ParsedCredentials{
			AuthType:    config.GDriveAuthTypeServiceAccount,
			ClientEmail: strings.TrimSpace(sa.ClientEmail),
			RawSAJSON:   []byte(trimmed),
		}, nil
	}

	// 2. OAuth Client JSON（installed = 桌面应用 / web = Web 应用）
	type oauthBlock struct {
		ClientID     string   `json:"client_id"`
		ClientSecret string   `json:"client_secret"`
		RedirectURIs []string `json:"redirect_uris"`
	}
	var blk oauthBlock
	isWeb := false
	if instRaw, ok := root["installed"]; ok {
		if err := json.Unmarshal(instRaw, &blk); err != nil {
			return nil, fmt.Errorf("解析桌面应用 OAuth JSON 失败: %w", err)
		}
	} else if webRaw, ok := root["web"]; ok {
		isWeb = true
		if err := json.Unmarshal(webRaw, &blk); err != nil {
			return nil, fmt.Errorf("解析 Web 应用 OAuth JSON 失败: %w", err)
		}
	} else if _, hasCID := root["client_id"]; hasCID {
		if err := json.Unmarshal([]byte(trimmed), &blk); err != nil {
			return nil, fmt.Errorf("解析 OAuth JSON 失败: %w", err)
		}
	} else {
		return nil, errors.New("未识别的 Google 凭据格式，请上传 Google Cloud 下载的 OAuth 客户端 JSON 或 Service Account JSON")
	}

	blk.ClientID = strings.TrimSpace(blk.ClientID)
	blk.ClientSecret = strings.TrimSpace(blk.ClientSecret)
	if blk.ClientID == "" || blk.ClientSecret == "" {
		return nil, errors.New("OAuth 凭据 JSON 缺少 client_id 或 client_secret")
	}
	redirectURL := defaultRedirectURI
	if isWeb {
		for _, u := range blk.RedirectURIs {
			u = strings.TrimSpace(u)
			low := strings.ToLower(u)
			if strings.HasPrefix(low, "http://") || strings.HasPrefix(low, "https://") {
				redirectURL = u
				break
			}
		}
	}
	return &ParsedCredentials{
		AuthType:     config.GDriveAuthTypeOAuth,
		ClientID:     blk.ClientID,
		ClientSecret: blk.ClientSecret,
		RedirectURL:  redirectURL,
	}, nil
}

// ExtractServiceAccountEmail 从服务账号 JSON 中安全提取非敏感邮箱字段。
func ExtractServiceAccountEmail(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var sa serviceAccountKey
	if err := json.Unmarshal(raw, &sa); err != nil {
		return ""
	}
	if !strings.EqualFold(strings.TrimSpace(sa.Type), "service_account") {
		return ""
	}
	return strings.TrimSpace(sa.ClientEmail)
}

func parseRSAPrivateKey(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(strings.TrimSpace(pemStr)))
	if block == nil {
		return nil, errors.New("不是合法的 PEM 私钥")
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("私钥不是 RSA 类型")
		}
		return rsaKey, nil
	}
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	return nil, errors.New("无法解析 RSA 私钥（支持 PKCS#8 / PKCS#1）")
}

// oauthToken 与既有 go-strm 令牌文件 JSON 字段完全兼容（access_token/refresh_token/token_type/expiry）。
type oauthToken struct {
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token"`
	TokenType    string    `json:"token_type"`
	Expiry       time.Time `json:"expiry"`
}

func (t *oauthToken) expired() bool {
	if t == nil {
		return true
	}
	if t.Expiry.IsZero() {
		return true
	}
	// 提前 1 分钟视为过期，留出刷新余量
	return time.Now().Add(time.Minute).After(t.Expiry)
}

// AuthStatus 描述当前 Google Drive 授权与配置状态。
type AuthStatus struct {
	Enabled    bool   `json:"enabled"`
	AuthType   string `json:"auth_type"`
	Configured bool   `json:"configured"`
	Authorized bool   `json:"authorized"`
	Email      string `json:"email,omitempty"`
	ExpiresAt  int64  `json:"expires_at,omitempty"`
	Message    string `json:"message,omitempty"`
}

func effectiveRedirectURI(cfg Config) string {
	if r := strings.TrimSpace(cfg.RedirectURL); r != "" {
		return r
	}
	return defaultRedirectURI
}

// extractAuthCode 支持直接粘贴授权码，或粘贴 Google 重定向后的完整回调 URL（自动提取 code 参数）。
func extractAuthCode(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "http://") || strings.HasPrefix(strings.ToLower(s), "https://") {
		if u, err := url.Parse(s); err == nil {
			if c := strings.TrimSpace(u.Query().Get("code")); c != "" {
				return c
			}
		}
	}
	if strings.Contains(s, "code=") {
		qPart := s
		if idx := strings.IndexByte(s, '?'); idx >= 0 {
			qPart = s[idx+1:]
		}
		if q, err := url.ParseQuery(qPart); err == nil {
			if c := strings.TrimSpace(q.Get("code")); c != "" {
				return c
			}
		}
	}
	return s
}

// AuthURL 构造 OAuth 授权链接（默认 http://localhost 桌面回环回调，支持自定义 Web 回调 URI）。
func (p *Provider) AuthURL() (string, error) {
	cfg := p.configSnapshot()
	if cfg.AuthType == config.GDriveAuthTypeServiceAccount {
		return "", errors.New("当前为 Service Account 服务账号模式，无需浏览器 OAuth 授权")
	}
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		return "", errors.New("未配置 Google Drive Client ID")
	}
	params := url.Values{
		"client_id":     {clientID},
		"redirect_uri":  {effectiveRedirectURI(cfg)},
		"response_type": {"code"},
		"scope":         {driveScope},
		"access_type":   {"offline"},
		"prompt":        {"consent"},
	}
	return strings.TrimRight(authEndpointURL, "/") + "?" + params.Encode(), nil
}

type tokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	Error        string `json:"error"`
	ErrorDesc    string `json:"error_description"`
}

// ExchangeCode 使用 OAuth 授权码（或完整回调 URL）换取令牌，并原子写入 0600 权限令牌文件。
func (p *Provider) ExchangeCode(ctx context.Context, rawCode string) error {
	code := extractAuthCode(rawCode)
	if code == "" {
		return errors.New("授权码不能为空")
	}
	cfg := p.configSnapshot()
	if strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.ClientSecret) == "" {
		return errors.New("请先配置 Google Drive Client ID 与 Client Secret")
	}
	form := url.Values{
		"client_id":     {cfg.ClientID},
		"client_secret": {cfg.ClientSecret},
		"code":          {code},
		"grant_type":    {"authorization_code"},
		"redirect_uri":  {effectiveRedirectURI(cfg)},
	}
	tr, err := p.postTokenForm(ctx, tokenURL, form)
	if err != nil {
		return err
	}
	if strings.TrimSpace(tr.AccessToken) == "" {
		return errors.New("令牌响应缺少 access_token")
	}
	tok := &oauthToken{
		AccessToken:  tr.AccessToken,
		RefreshToken: tr.RefreshToken,
		TokenType:    tr.TokenType,
		Expiry:       time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second),
	}
	if tok.TokenType == "" {
		tok.TokenType = "Bearer"
	}

	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()
	if err := p.saveTokenLocked(tok); err != nil {
		return err
	}
	p.token = tok
	p.tokenLoaded = true
	p.cacheMu.Lock()
	p.clearResolverCacheLocked()
	p.cacheMu.Unlock()
	return nil
}

// RevokeAuth 清除内存令牌并删除 OAuth 令牌文件。
func (p *Provider) RevokeAuth() error {
	p.tokenMu.Lock()
	p.token = nil
	p.saToken = nil
	p.tokenLoaded = true
	tokenPath := p.tokenPath
	p.tokenMu.Unlock()

	var removeErr error
	if tokenPath != "" {
		if err := os.Remove(tokenPath); err != nil && !os.IsNotExist(err) {
			removeErr = fmt.Errorf("删除令牌文件失败: %w", err)
		}
	}
	p.clearResolverCache()
	return removeErr
}

// AuthStatus 返回当前授权状态（同时支持 OAuth 与 Service Account 两种模式）。
func (p *Provider) AuthStatus() AuthStatus {
	cfg := p.configSnapshot()

	if cfg.AuthType == config.GDriveAuthTypeServiceAccount {
		email := ExtractServiceAccountEmail(cfg.ServiceAccountJSON)
		validSA := false
		if len(cfg.ServiceAccountJSON) > 0 {
			if _, err := ParseGoogleCredentialsJSON(cfg.ServiceAccountJSON); err == nil {
				validSA = true
			}
		}
		st := AuthStatus{
			Enabled:    cfg.Enabled,
			AuthType:   config.GDriveAuthTypeServiceAccount,
			Configured: validSA,
			Authorized: validSA,
			Email:      email,
		}
		switch {
		case !st.Enabled:
			st.Message = "Google Drive 未启用"
		case !validSA:
			st.Message = "尚未导入 Service Account 密钥 JSON"
		default:
			st.Message = "服务账号就绪（免登录、自动签发令牌）"
		}
		return st
	}

	p.tokenMu.Lock()
	if !p.tokenLoaded {
		p.loadTokenLocked()
	}
	tok := p.token
	p.tokenMu.Unlock()

	st := AuthStatus{
		Enabled:    cfg.Enabled,
		AuthType:   config.GDriveAuthTypeOAuth,
		Configured: strings.TrimSpace(cfg.ClientID) != "" && strings.TrimSpace(cfg.ClientSecret) != "",
	}
	if tok != nil && (tok.AccessToken != "" || tok.RefreshToken != "") {
		st.Authorized = true
		if !tok.Expiry.IsZero() {
			st.ExpiresAt = tok.Expiry.Unix()
		}
	}
	switch {
	case !st.Enabled:
		st.Message = "Google Drive 未启用"
	case !st.Configured:
		st.Message = "未配置 OAuth 客户端凭据"
	case !st.Authorized:
		st.Message = "尚未完成 OAuth 授权"
	default:
		st.Message = "已授权"
	}
	return st
}

func (p *Provider) postTokenForm(ctx context.Context, endpoint string, form url.Values) (*tokenResponse, error) {
	if strings.TrimSpace(endpoint) == "" {
		endpoint = tokenURL
	}
	client := p.httpClientSnapshot()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("创建令牌请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("请求 Google OAuth 令牌端点失败: %w", err)
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return nil, fmt.Errorf("读取 Google OAuth 响应失败: %w", readErr)
	}
	var tr tokenResponse
	if err := json.Unmarshal(body, &tr); err != nil && resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Google OAuth 请求失败 (%d)", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(tr.ErrorDesc)
		if msg == "" {
			msg = strings.TrimSpace(tr.Error)
		}
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		return nil, fmt.Errorf("Google OAuth 请求失败 (%d): %s", resp.StatusCode, msg)
	}
	if err := json.Unmarshal(body, &tr); err != nil {
		return nil, fmt.Errorf("解析令牌响应失败: %w", err)
	}
	return &tr, nil
}

func (p *Provider) loadTokenLocked() {
	p.tokenLoaded = true
	if p.tokenPath == "" {
		return
	}
	raw, err := os.ReadFile(p.tokenPath)
	if err != nil {
		if !os.IsNotExist(err) && p.log != nil {
			p.log.Log("WARN", "读取 GDrive 令牌文件失败", map[string]any{"error": err.Error()})
		}
		return
	}
	var tok oauthToken
	if err := json.Unmarshal(raw, &tok); err != nil {
		if p.log != nil {
			p.log.Log("WARN", "GDrive 令牌文件格式无效", map[string]any{"error": err.Error()})
		}
		return
	}
	if strings.TrimSpace(tok.AccessToken) == "" && strings.TrimSpace(tok.RefreshToken) == "" {
		return
	}
	if tok.TokenType == "" {
		tok.TokenType = "Bearer"
	}
	p.token = &tok
}

// validToken 返回有效访问令牌；热路径使用 RLock 支持多协程并发零互斥读取，过期时再切写锁刷新。
func (p *Provider) validToken(ctx context.Context) (*oauthToken, error) {
	cfg := p.configSnapshot()
	if cfg.AuthType == config.GDriveAuthTypeServiceAccount {
		p.tokenMu.RLock()
		tok := p.saToken
		if tok != nil && tok.AccessToken != "" && !tok.expired() {
			cp := *tok
			p.tokenMu.RUnlock()
			return &cp, nil
		}
		p.tokenMu.RUnlock()
		return p.mintServiceAccountToken(ctx, false)
	}

	p.tokenMu.RLock()
	loaded := p.tokenLoaded
	var tokCopy oauthToken
	hasTok := false
	if loaded && p.token != nil {
		tokCopy = *p.token
		hasTok = true
	}
	p.tokenMu.RUnlock()

	if !loaded {
		p.tokenMu.Lock()
		if !p.tokenLoaded {
			p.loadTokenLocked()
		}
		if p.token != nil {
			tokCopy = *p.token
			hasTok = true
		}
		p.tokenMu.Unlock()
	}

	if !hasTok || (tokCopy.AccessToken == "" && tokCopy.RefreshToken == "") {
		return nil, errors.New("Google Drive 尚未授权，请先完成 OAuth 认证")
	}
	if tokCopy.AccessToken != "" && !tokCopy.expired() {
		return &tokCopy, nil
	}
	if tokCopy.RefreshToken == "" {
		return nil, errors.New("Google Drive 访问令牌已过期，请重新授权")
	}
	return p.refreshToken(ctx, false)
}

// refreshToken 刷新访问令牌；force=true 时忽略当前是否过期强制刷新。
func (p *Provider) refreshToken(ctx context.Context, force bool) (*oauthToken, error) {
	cfg := p.configSnapshot()
	if cfg.AuthType == config.GDriveAuthTypeServiceAccount {
		return p.mintServiceAccountToken(ctx, force)
	}

	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()
	if !p.tokenLoaded {
		p.loadTokenLocked()
	}
	tok := p.token
	if tok == nil || (tok.AccessToken == "" && tok.RefreshToken == "") {
		return nil, errors.New("Google Drive 尚未授权，请先完成 OAuth 认证")
	}
	if !force && tok.AccessToken != "" && !tok.expired() {
		return tok, nil
	}
	if strings.TrimSpace(tok.RefreshToken) == "" {
		return nil, errors.New("Google Drive 无可用刷新令牌，请重新授权")
	}

	if strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, errors.New("未配置 Google Drive OAuth 客户端凭据")
	}
	form := url.Values{
		"client_id":     {cfg.ClientID},
		"client_secret": {cfg.ClientSecret},
		"refresh_token": {tok.RefreshToken},
		"grant_type":    {"refresh_token"},
	}
	tr, err := p.postTokenForm(ctx, tokenURL, form)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(tr.AccessToken) == "" {
		return nil, errors.New("刷新令牌响应缺少 access_token")
	}
	newTok := &oauthToken{
		AccessToken:  tr.AccessToken,
		RefreshToken: tok.RefreshToken,
		TokenType:    tr.TokenType,
		Expiry:       time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second),
	}
	if strings.TrimSpace(tr.RefreshToken) != "" {
		newTok.RefreshToken = tr.RefreshToken
	}
	if newTok.TokenType == "" {
		newTok.TokenType = tok.TokenType
	}
	if newTok.TokenType == "" {
		newTok.TokenType = "Bearer"
	}
	if err := p.saveTokenLocked(newTok); err != nil {
		if p.log != nil {
			p.log.Log("WARN", "刷新后保存 GDrive 令牌失败", map[string]any{"error": err.Error()})
		}
	}
	p.token = newTok
	return newTok, nil
}

// mintServiceAccountToken 使用标准库 RS256 签发 JWT 断言并换取短期访问令牌（零额外依赖，永不掉授权）。
func (p *Provider) mintServiceAccountToken(ctx context.Context, force bool) (*oauthToken, error) {
	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()
	if !force && p.saToken != nil && p.saToken.AccessToken != "" && !p.saToken.expired() {
		return p.saToken, nil
	}
	cfg := p.configSnapshot()
	if len(cfg.ServiceAccountJSON) == 0 {
		return nil, errors.New("尚未导入 Service Account 密钥 JSON")
	}
	var sa serviceAccountKey
	if err := json.Unmarshal(cfg.ServiceAccountJSON, &sa); err != nil {
		return nil, fmt.Errorf("解析服务账号 JSON 失败: %w", err)
	}
	privKey, err := parseRSAPrivateKey(sa.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("解析服务账号私钥失败: %w", err)
	}
	endpoint := strings.TrimSpace(sa.TokenURI)
	// 单测覆写 tokenURL 时优先走单测服务端点
	if endpoint == "" || (tokenURL != defaultGoogleToken && endpoint == defaultGoogleToken) {
		endpoint = tokenURL
	}
	now := time.Now().Unix()
	headerJSON, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	claimJSON, _ := json.Marshal(map[string]any{
		"iss":   strings.TrimSpace(sa.ClientEmail),
		"scope": driveScope,
		"aud":   endpoint,
		"iat":   now,
		"exp":   now + 3600,
	})
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerJSON) + "." + enc.EncodeToString(claimJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, privKey, crypto.SHA256, sum[:])
	if err != nil {
		return nil, fmt.Errorf("服务账号 JWT 签名失败: %w", err)
	}
	assertion := signingInput + "." + enc.EncodeToString(sig)

	form := url.Values{
		"grant_type": {jwtBearerGrantType},
		"assertion":  {assertion},
	}
	tr, err := p.postTokenForm(ctx, endpoint, form)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(tr.AccessToken) == "" {
		return nil, errors.New("服务账号换取令牌缺少 access_token")
	}
	expSec := tr.ExpiresIn
	if expSec <= 0 {
		expSec = 3600
	}
	tokType := tr.TokenType
	if tokType == "" {
		tokType = "Bearer"
	}
	newTok := &oauthToken{
		AccessToken: tr.AccessToken,
		TokenType:   tokType,
		Expiry:      time.Now().Add(time.Duration(expSec) * time.Second),
	}
	p.saToken = newTok
	return newTok, nil
}

// saveTokenLocked 原子写入 0600 权限令牌文件（调用方需持有 tokenMu）。
func (p *Provider) saveTokenLocked(tok *oauthToken) error {
	if p.tokenPath == "" {
		return errors.New("未配置 GDrive 令牌存储路径")
	}
	dir := filepath.Dir(p.tokenPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建令牌目录失败: %w", err)
	}
	raw, err := json.MarshalIndent(tok, "", "  ")
	if err != nil {
		return fmt.Errorf("序列化令牌失败: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".gdrive-token-*.tmp")
	if err != nil {
		return fmt.Errorf("创建临时令牌文件失败: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("设置令牌文件权限失败: %w", err)
	}
	if _, err := tmp.Write(raw); err != nil {
		cleanup()
		return fmt.Errorf("写入令牌文件失败: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("同步令牌文件失败: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("关闭令牌文件失败: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("设置令牌文件权限失败: %w", err)
	}
	if err := os.Rename(tmpPath, p.tokenPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("原子替换令牌文件失败: %w", err)
	}
	return nil
}
