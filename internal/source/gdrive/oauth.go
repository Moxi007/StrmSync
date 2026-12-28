package gdrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	driveScope     = "https://www.googleapis.com/auth/drive.readonly"
	oobRedirectURI = "urn:ietf:wg:oauth:2.0:oob"
)

var authEndpointURL = "https://accounts.google.com/o/oauth2/v2/auth"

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
	Configured bool   `json:"configured"`
	Authorized bool   `json:"authorized"`
	ExpiresAt  int64  `json:"expires_at,omitempty"`
	Message    string `json:"message,omitempty"`
}

// AuthURL 构造 OAuth 授权链接（OOB 手动复制授权码模式）。
func (p *Provider) AuthURL() (string, error) {
	cfg := p.configSnapshot()
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		return "", errors.New("未配置 Google Drive Client ID")
	}
	params := url.Values{
		"client_id":     {clientID},
		"redirect_uri":  {oobRedirectURI},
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

// ExchangeCode 使用 OAuth 授权码换取令牌，并原子写入 0600 权限令牌文件。
func (p *Provider) ExchangeCode(ctx context.Context, code string) error {
	code = strings.TrimSpace(code)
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
		"redirect_uri":  {oobRedirectURI},
	}
	tr, err := p.postTokenForm(ctx, form)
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

// RevokeAuth 清除内存令牌并删除令牌文件。
func (p *Provider) RevokeAuth() error {
	p.tokenMu.Lock()
	p.token = nil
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

// AuthStatus 返回当前授权状态。
func (p *Provider) AuthStatus() AuthStatus {
	cfg := p.configSnapshot()

	p.tokenMu.Lock()
	if !p.tokenLoaded {
		p.loadTokenLocked()
	}
	tok := p.token
	p.tokenMu.Unlock()

	st := AuthStatus{
		Enabled:    cfg.Enabled,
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

func (p *Provider) postTokenForm(ctx context.Context, form url.Values) (*tokenResponse, error) {
	client := p.httpClientSnapshot()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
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

// validToken 返回有效访问令牌；过期时自动使用 refresh_token 刷新。
func (p *Provider) validToken(ctx context.Context) (*oauthToken, error) {
	p.tokenMu.Lock()
	if !p.tokenLoaded {
		p.loadTokenLocked()
	}
	tok := p.token
	p.tokenMu.Unlock()

	if tok == nil || (tok.AccessToken == "" && tok.RefreshToken == "") {
		return nil, errors.New("Google Drive 尚未授权，请先完成 OAuth 认证")
	}
	if tok.AccessToken != "" && !tok.expired() {
		return tok, nil
	}
	if tok.RefreshToken == "" {
		return nil, errors.New("Google Drive 访问令牌已过期，请重新授权")
	}
	return p.refreshToken(ctx, false)
}

// refreshToken 刷新访问令牌；force=true 时忽略当前是否过期强制刷新。
func (p *Provider) refreshToken(ctx context.Context, force bool) (*oauthToken, error) {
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

	cfg := p.configSnapshot()
	if strings.TrimSpace(cfg.ClientID) == "" || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, errors.New("未配置 Google Drive OAuth 客户端凭据")
	}
	form := url.Values{
		"client_id":     {cfg.ClientID},
		"client_secret": {cfg.ClientSecret},
		"refresh_token": {tok.RefreshToken},
		"grant_type":    {"refresh_token"},
	}
	tr, err := p.postTokenForm(ctx, form)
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
