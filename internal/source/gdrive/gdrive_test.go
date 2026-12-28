package gdrive

import (
	"bytes"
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
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

type recordedReq struct {
	Method string
	Path   string
	Query  url.Values
	Auth   string
	Form   url.Values
}

type testDriveBackend struct {
	mu            sync.Mutex
	served        bool
	drives        []SharedDrive
	drivePageSize int
	children      map[string][]driveFile
	nodes         map[string]driveFile
	filePages     map[string]int
	failParents   map[string]int
	changes       map[string]changesListResponse
	changeErrors  map[string]int
	startToken    string
	delay         time.Duration
	requests      []recordedReq
	inflight      int32
	maxInflight   int32
	oauthHandler  func(w http.ResponseWriter, r *http.Request) bool
}

func newDriveBackend() *testDriveBackend {
	return &testDriveBackend{
		children:     make(map[string][]driveFile),
		nodes:        make(map[string]driveFile),
		filePages:    make(map[string]int),
		failParents:  make(map[string]int),
		changes:      make(map[string]changesListResponse),
		changeErrors: make(map[string]int),
		startToken:   "start-token-1",
	}
}

func (b *testDriveBackend) record(r *http.Request) {
	_ = r.ParseForm()
	rec := recordedReq{
		Method: r.Method,
		Path:   r.URL.Path,
		Query:  cloneValues(r.URL.Query()),
		Auth:   r.Header.Get("Authorization"),
		Form:   cloneValues(r.PostForm),
	}
	b.mu.Lock()
	b.requests = append(b.requests, rec)
	b.mu.Unlock()
}

func cloneValues(v url.Values) url.Values {
	out := make(url.Values, len(v))
	for k, vals := range v {
		out[k] = append([]string(nil), vals...)
	}
	return out
}

func (b *testDriveBackend) snapshotRequests() []recordedReq {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]recordedReq(nil), b.requests...)
}

func writeJSONResp(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (b *testDriveBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.record(r)
	if r.URL.Path == "/oauth/token" && b.oauthHandler != nil {
		if b.oauthHandler(w, r) {
			return
		}
	}
	const prefix = "/drive/v3"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "unknown path"}})
		return
	}
	sub := strings.TrimPrefix(r.URL.Path, prefix)
	switch {
	case sub == "/drives":
		b.handleDrives(w, r)
	case sub == "/files":
		b.handleFilesList(w, r)
	case strings.HasPrefix(sub, "/files/"):
		b.handleFileGetOrMedia(w, r, strings.TrimPrefix(sub, "/files/"))
	case sub == "/changes/startPageToken":
		b.mu.Lock()
		tok := b.startToken
		b.mu.Unlock()
		writeJSONResp(w, http.StatusOK, map[string]any{"startPageToken": tok})
	case sub == "/changes":
		b.handleChanges(w, r)
	default:
		writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "unknown endpoint " + sub}})
	}
}

func (b *testDriveBackend) handleDrives(w http.ResponseWriter, r *http.Request) {
	if pageSize := r.URL.Query().Get("pageSize"); pageSize != "100" {
		writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"code": 400, "message": "pageSize 必须为 100"}})
		return
	}
	b.mu.Lock()
	drives := append([]SharedDrive(nil), b.drives...)
	pageSize := b.drivePageSize
	if pageSize <= 0 {
		pageSize = 100
	}
	b.mu.Unlock()
	offset := 0
	if pt := r.URL.Query().Get("pageToken"); pt != "" {
		offset, _ = strconv.Atoi(pt)
	}
	end := offset + pageSize
	if end > len(drives) {
		end = len(drives)
	}
	resp := map[string]any{}
	var page []map[string]any
	if offset < len(drives) {
		for _, d := range drives[offset:end] {
			page = append(page, map[string]any{"id": d.ID, "name": d.Name})
		}
		resp["drives"] = page
	}
	if end < len(drives) {
		resp["nextPageToken"] = strconv.Itoa(end)
	}
	writeJSONResp(w, http.StatusOK, resp)
}

var (
	resolverQueryRe = regexp.MustCompile(`^name = '((?:\\.|[^'])*)' and mimeType = '([^']*)' and trashed = false and '((?:\\.|[^'])*)' in parents$`)
	listQueryRe     = regexp.MustCompile(`^'((?:\\.|[^'])*)' in parents and trashed = false$`)
)

func unescapeDriveQuery(s string) string {
	var out strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			out.WriteByte(s[i])
			continue
		}
		out.WriteByte(s[i])
	}
	return out.String()
}

func (b *testDriveBackend) handleFilesList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	if m := resolverQueryRe.FindStringSubmatch(q); m != nil {
		name := unescapeDriveQuery(m[1])
		mime := m[2]
		parent := unescapeDriveQuery(m[3])
		b.mu.Lock()
		var matches []driveFile
		for _, n := range b.nodes {
			if n.MimeType != mime || n.Name != name || n.Trashed {
				continue
			}
			for _, p := range n.Parents {
				if p == parent {
					matches = append(matches, n)
					break
				}
			}
		}
		b.mu.Unlock()
		sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
		files := make([]map[string]any, 0, len(matches))
		for _, f := range matches {
			files = append(files, map[string]any{"id": f.ID, "name": f.Name})
		}
		writeJSONResp(w, http.StatusOK, map[string]any{"files": files})
		return
	}
	m := listQueryRe.FindStringSubmatch(q)
	if m == nil {
		writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"code": 400, "message": "unsupported q: " + q}})
		return
	}
	parent := unescapeDriveQuery(m[1])
	cur := atomic.AddInt32(&b.inflight, 1)
	for {
		prev := atomic.LoadInt32(&b.maxInflight)
		if cur <= prev || atomic.CompareAndSwapInt32(&b.maxInflight, prev, cur) {
			break
		}
	}
	defer atomic.AddInt32(&b.inflight, -1)
	b.mu.Lock()
	delay := b.delay
	b.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	b.mu.Lock()
	if status := b.failParents[parent]; status != 0 {
		b.mu.Unlock()
		writeJSONResp(w, status, map[string]any{"error": map[string]any{"code": status, "message": "folder list boom"}})
		return
	}
	items := append([]driveFile(nil), b.children[parent]...)
	pageSize := b.filePages[parent]
	b.mu.Unlock()
	if pageSize <= 0 {
		pageSize = 1000
	}
	offset := 0
	if pt := r.URL.Query().Get("pageToken"); pt != "" {
		offset, _ = strconv.Atoi(pt)
	}
	end := offset + pageSize
	if end > len(items) {
		end = len(items)
	}
	resp := filesListResponse{}
	if offset < len(items) {
		resp.Files = items[offset:end]
	}
	if end < len(items) {
		resp.NextPageToken = strconv.Itoa(end)
	}
	writeJSONResp(w, http.StatusOK, resp)
}

func (b *testDriveBackend) handleFileGetOrMedia(w http.ResponseWriter, r *http.Request, id string) {
	if r.URL.Query().Get("alt") == "media" {
		writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "no media configured"}})
		return
	}
	b.mu.Lock()
	node, ok := b.nodes[id]
	b.mu.Unlock()
	if !ok {
		writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "File not found: " + id}})
		return
	}
	writeJSONResp(w, http.StatusOK, node)
}

func (b *testDriveBackend) handleChanges(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("pageToken")
	b.mu.Lock()
	status := b.changeErrors[token]
	resp, ok := b.changes[token]
	b.mu.Unlock()
	if status != 0 {
		writeJSONResp(w, status, map[string]any{"error": map[string]any{"code": status, "message": "invalid page token"}})
		return
	}
	if !ok {
		writeJSONResp(w, http.StatusOK, changesListResponse{NewStartPageToken: "empty-final"})
		return
	}
	writeJSONResp(w, http.StatusOK, resp)
}

func overrideEndpoints(t *testing.T, srv *httptest.Server) {
	t.Helper()
	oldAPI, oldToken, oldAuth := apiBaseURL, tokenURL, authEndpointURL
	apiBaseURL = srv.URL + "/drive/v3"
	tokenURL = srv.URL + "/oauth/token"
	authEndpointURL = srv.URL + "/oauth/auth"
	t.Cleanup(func() {
		apiBaseURL, tokenURL, authEndpointURL = oldAPI, oldToken, oldAuth
	})
}

func startBackendServer(t *testing.T, b *testDriveBackend) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(b)
	t.Cleanup(srv.Close)
	overrideEndpoints(t, srv)
	return srv
}

func writeTokenFile(t *testing.T, path, access, refresh string, expiry time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(oauthToken{
		AccessToken:  access,
		RefreshToken: refresh,
		TokenType:    "Bearer",
		Expiry:       expiry,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newTestProvider(t *testing.T, cfg Config, st *store.Store) *Provider {
	t.Helper()
	tokenPath := filepath.Join(t.TempDir(), "secrets", "gdrive_token.json")
	writeTokenFile(t, tokenPath, "test-access", "test-refresh", time.Now().Add(2*time.Hour))
	return NewProvider(cfg, tokenPath, st, nil)
}

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("打开测试状态库失败: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestOAuthExchangeRefreshRevokeAndStatus(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var forms []url.Values
	refreshCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			_ = r.ParseForm()
			form := cloneValues(r.PostForm)
			mu.Lock()
			forms = append(forms, form)
			mu.Unlock()
			switch form.Get("grant_type") {
			case "authorization_code":
				if form.Get("code") != "abc123" || form.Get("client_id") != "client-1" ||
					form.Get("client_secret") != "secret-1" || form.Get("redirect_uri") != defaultRedirectURI {
					writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "invalid_grant", "error_description": "bad code"})
					return
				}
				writeJSONResp(w, http.StatusOK, map[string]any{
					"access_token": "access-1", "refresh_token": "refresh-1", "token_type": "Bearer", "expires_in": 3600,
				})
			case "refresh_token":
				mu.Lock()
				refreshCount++
				mu.Unlock()
				if form.Get("refresh_token") != "refresh-1" || form.Get("client_id") != "client-1" || form.Get("client_secret") != "secret-1" {
					writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "invalid_grant"})
					return
				}
				writeJSONResp(w, http.StatusOK, map[string]any{
					"access_token": "access-2", "token_type": "Bearer", "expires_in": 3600,
				})
			default:
				writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "unsupported_grant_type"})
			}
		case "/drive/v3/drives":
			if r.Header.Get("Authorization") != "Bearer access-2" {
				writeJSONResp(w, http.StatusUnauthorized, map[string]any{"error": map[string]any{"code": 401, "message": "unauthorized " + r.Header.Get("Authorization")}})
				return
			}
			writeJSONResp(w, http.StatusOK, map[string]any{"drives": []any{}})
		default:
			writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not found"})
		}
	}))
	defer srv.Close()
	overrideEndpoints(t, srv)

	tokenPath := filepath.Join(t.TempDir(), "secrets", "gdrive_token.json")
	cfg := Config{Enabled: true, ClientID: "client-1", ClientSecret: "secret-1", ParallelWorkers: 2, TimeoutSec: 5, MaxRetries: 0}
	p := NewProvider(cfg, tokenPath, nil, nil)

	st := p.AuthStatus()
	if !st.Enabled || !st.Configured || st.Authorized {
		t.Fatalf("初始授权状态错误: %+v", st)
	}

	authURL, err := p.AuthURL()
	if err != nil {
		t.Fatalf("AuthURL 失败: %v", err)
	}
	parsed, err := url.Parse(authURL)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Path != "/oauth/auth" {
		t.Fatalf("AuthURL 路径错误: %s", authURL)
	}
	q := parsed.Query()
	if q.Get("client_id") != "client-1" || q.Get("redirect_uri") != defaultRedirectURI ||
		q.Get("response_type") != "code" || q.Get("scope") != driveScope ||
		q.Get("access_type") != "offline" || q.Get("prompt") != "consent" {
		t.Fatalf("AuthURL 查询参数错误: %s", authURL)
	}

	if err := p.ExchangeCode(ctx, "abc123"); err != nil {
		t.Fatalf("ExchangeCode 失败: %v", err)
	}
	fi, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("令牌文件未生成: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("令牌文件权限应为 0600，实际 %o", fi.Mode().Perm())
	}
	var disk struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		TokenType    string `json:"token_type"`
		Expiry       string `json:"expiry"`
	}
	raw, _ := os.ReadFile(tokenPath)
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatalf("令牌 JSON 解析失败: %v", err)
	}
	if disk.AccessToken != "access-1" || disk.RefreshToken != "refresh-1" || disk.TokenType != "Bearer" || disk.Expiry == "" {
		t.Fatalf("令牌文件字段不兼容 go-strm 结构: %+v", disk)
	}
	st = p.AuthStatus()
	if !st.Authorized || st.ExpiresAt <= 0 {
		t.Fatalf("换码后授权状态错误: %+v", st)
	}

	mu.Lock()
	firstForm := forms[0]
	mu.Unlock()
	if firstForm.Get("grant_type") != "authorization_code" || firstForm.Get("redirect_uri") != defaultRedirectURI {
		t.Fatalf("换码请求表单错误: %v", firstForm)
	}

	// 过期访问令牌应自动用 refresh_token 刷新，再正常请求 Drive API
	p.tokenMu.Lock()
	p.token.Expiry = time.Now().Add(-time.Hour)
	p.tokenMu.Unlock()
	drives, err := p.ListSharedDrives(ctx)
	if err != nil {
		t.Fatalf("刷新后请求失败: %v", err)
	}
	if len(drives) != 1 || drives[0].ID != "" || drives[0].Name != "My Drive" {
		t.Fatalf("ListSharedDrives 未包含个人盘: %+v", drives)
	}
	mu.Lock()
	rc := refreshCount
	lastForm := forms[len(forms)-1]
	mu.Unlock()
	if rc != 1 || lastForm.Get("grant_type") != "refresh_token" || lastForm.Get("refresh_token") != "refresh-1" {
		t.Fatalf("刷新令牌请求错误: count=%d form=%v", rc, lastForm)
	}
	raw, _ = os.ReadFile(tokenPath)
	if !strings.Contains(string(raw), "access-2") || !strings.Contains(string(raw), "refresh-1") {
		t.Fatalf("刷新后令牌文件未更新且保留 refresh_token: %s", raw)
	}

	// 401 时强制刷新一次并重试请求
	p.clearResolverCache()
	p.tokenMu.Lock()
	p.token.AccessToken = "stale-token"
	p.token.Expiry = time.Now().Add(time.Hour)
	p.tokenMu.Unlock()
	if _, err := p.ListSharedDrives(ctx); err != nil {
		t.Fatalf("401 自动刷新重试失败: %v", err)
	}
	mu.Lock()
	rc = refreshCount
	mu.Unlock()
	if rc != 2 {
		t.Fatalf("401 应触发强制刷新，refreshCount=%d", rc)
	}

	if err := p.RevokeAuth(); err != nil {
		t.Fatalf("RevokeAuth 失败: %v", err)
	}
	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Fatalf("RevokeAuth 应删除令牌文件: %v", err)
	}
	if st := p.AuthStatus(); st.Authorized {
		t.Fatalf("RevokeAuth 后不应为已授权: %+v", st)
	}

	// 换码失败应返回错误且不生成令牌
	badP := NewProvider(cfg, filepath.Join(t.TempDir(), "bad-token.json"), nil, nil)
	if err := badP.ExchangeCode(ctx, "wrong-code"); err == nil {
		t.Fatal("非法授权码应返回错误")
	}
}

func TestListDrivesAndResolveFolder(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}, {ID: "d2", Name: "Team B"}}
	b.drivePageSize = 1
	b.nodes["f-media"] = driveFile{ID: "f-media", Name: "Media", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.nodes["f-anime"] = driveFile{ID: "f-anime", Name: "Anime's", MimeType: folderMimeType, Parents: []string{"f-media"}}
	b.nodes["b-media"] = driveFile{ID: "b-media", Name: "Media", MimeType: folderMimeType, Parents: []string{"d2"}}
	b.nodes["m-movies"] = driveFile{ID: "m-movies", Name: "Movies", MimeType: folderMimeType, Parents: []string{"root"}}
	startBackendServer(t, b)

	p := newTestProvider(t, Config{
		Enabled:         true,
		ClientID:        "cid",
		ClientSecret:    "sec",
		ParallelWorkers: 3,
		TimeoutSec:      5,
		MaxRetries:      0,
	}, nil)

	drives, err := p.ListSharedDrives(ctx)
	if err != nil {
		t.Fatalf("ListSharedDrives 失败: %v", err)
	}
	wantDrives := []SharedDrive{{ID: "", Name: "My Drive"}, {ID: "d1", Name: "Team A"}, {ID: "d2", Name: "Team B"}}
	if len(drives) != len(wantDrives) {
		t.Fatalf("drives=%+v, want %+v", drives, wantDrives)
	}
	for i := range wantDrives {
		if drives[i] != wantDrives[i] {
			t.Fatalf("drives[%d]=%+v, want %+v", i, drives[i], wantDrives[i])
		}
	}
	driveReqCount := countReq(b.snapshotRequests(), func(r recordedReq) bool { return r.Path == "/drive/v3/drives" })
	if driveReqCount != 2 {
		t.Fatalf("分页应发出 2 次 /drives 请求，实际 %d", driveReqCount)
	}
	// 第二次走 TTL 缓存
	if _, err := p.ListSharedDrives(ctx); err != nil {
		t.Fatal(err)
	}
	if got := countReq(b.snapshotRequests(), func(r recordedReq) bool { return r.Path == "/drive/v3/drives" }); got != driveReqCount {
		t.Fatalf("TTL 缓存未生效，/drives 请求数 %d -> %d", driveReqCount, got)
	}

	// 个人盘解析（不传 corpora/driveId）
	res, err := p.ResolveFolder(ctx, "", "/Movies")
	if err != nil {
		t.Fatalf("ResolveFolder My Drive 失败: %v", err)
	}
	if res.DriveID != "" || res.DriveName != "My Drive" || res.FolderID != "m-movies" || res.FolderPath != "/Movies" {
		t.Fatalf("My Drive 解析结果错误: %+v", res)
	}
	filesReqs := requestsByPath(b.snapshotRequests(), "/drive/v3/files")
	if len(filesReqs) != 1 {
		t.Fatalf("预期 1 次 My Drive folder query，实际 %d", len(filesReqs))
	}
	if filesReqs[0].Query.Get("supportsAllDrives") != "true" || filesReqs[0].Query.Get("includeItemsFromAllDrives") != "true" {
		t.Fatalf("folder query 缺少 allDrives 支持: %v", filesReqs[0].Query)
	}
	if filesReqs[0].Query.Get("driveId") != "" || filesReqs[0].Query.Get("corpora") != "" {
		t.Fatalf("个人盘不应携带 driveId/corpora: %v", filesReqs[0].Query)
	}

	// 共享盘：忽略大小写 + 单引号转义 + 逐级解析
	res, err = p.ResolveFolder(ctx, "team a", "/Media/Anime's")
	if err != nil {
		t.Fatalf("ResolveFolder 共享盘失败: %v", err)
	}
	if res.DriveID != "d1" || res.DriveName != "Team A" || res.FolderID != "f-anime" || res.FolderPath != "/Media/Anime's" {
		t.Fatalf("共享盘解析结果错误: %+v", res)
	}
	filesReqs = requestsByPath(b.snapshotRequests(), "/drive/v3/files")
	if len(filesReqs) != 3 {
		t.Fatalf("应新增 2 次共享盘 folder query，实际总 %d", len(filesReqs))
	}
	firstShared := filesReqs[1].Query
	if firstShared.Get("corpora") != "drive" || firstShared.Get("driveId") != "d1" || !strings.Contains(firstShared.Get("q"), "'d1' in parents") {
		t.Fatalf("共享盘首级 query 错误: %v", firstShared)
	}
	secondShared := filesReqs[2].Query
	if !strings.Contains(secondShared.Get("q"), `name = 'Anime\'s'`) || !strings.Contains(secondShared.Get("q"), "'f-media' in parents") {
		t.Fatalf("单引号未正确转义或父级错误: %s", secondShared.Get("q"))
	}
	if secondShared.Get("driveId") != "d1" {
		t.Fatalf("子级 query 应携带 driveId: %v", secondShared)
	}

	// 结果缓存
	if _, err := p.ResolveFolder(ctx, "Team A", "/Media/Anime's"); err != nil {
		t.Fatal(err)
	}
	// 中间路径缓存：/Media 直接命中
	if _, err := p.ResolveFolder(ctx, "Team A", "/Media"); err != nil {
		t.Fatal(err)
	}
	if got := len(requestsByPath(b.snapshotRequests(), "/drive/v3/files")); got != 3 {
		t.Fatalf("解析缓存未生效，/files 请求数变为 %d", got)
	}

	// 共享盘根目录 / 直接返回 driveId 作为 root folder
	res, err = p.ResolveFolder(ctx, "Team B", "/")
	if err != nil {
		t.Fatalf("共享盘根目录解析失败: %v", err)
	}
	if res.DriveID != "d2" || res.FolderID != "d2" || res.FolderPath != "/" {
		t.Fatalf("共享盘根目录结果错误: %+v", res)
	}

	// UpdateConfig 清空解析缓存
	p.UpdateConfig(Config{Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 3, TimeoutSec: 5, MaxRetries: 0})
	before := countReq(b.snapshotRequests(), func(r recordedReq) bool { return r.Path == "/drive/v3/drives" })
	if _, err := p.ListSharedDrives(ctx); err != nil {
		t.Fatal(err)
	}
	after := countReq(b.snapshotRequests(), func(r recordedReq) bool { return r.Path == "/drive/v3/drives" })
	if after != before+2 {
		t.Fatalf("UpdateConfig 应清空共享盘缓存: before=%d after=%d", before, after)
	}

	// 错误路径
	if _, err := p.ResolveFolder(ctx, "UnknownDrive", "/"); err == nil || !strings.Contains(err.Error(), "未找到共享硬盘") {
		t.Fatalf("未知共享盘应报错: %v", err)
	}
	if _, err := p.ResolveFolder(ctx, "Team A", "Media"); err == nil {
		t.Fatal("缺少前导 / 的 folder_path 应报错")
	}
	if _, err := p.ResolveFolder(ctx, "Team A", "/NotExist"); err == nil {
		t.Fatal("不存在的文件夹应报错")
	}
	if _, err := p.ResolveFolder(ctx, "My Drive", "/Movies"); err != nil {
		t.Fatalf("显式 My Drive 应解析成功: %v", err)
	}
}

func countReq(reqs []recordedReq, pred func(recordedReq) bool) int {
	n := 0
	for _, r := range reqs {
		if pred(r) {
			n++
		}
	}
	return n
}

func requestsByPath(reqs []recordedReq, path string) []recordedReq {
	var out []recordedReq
	for _, r := range reqs {
		if r.Path == path {
			out = append(out, r)
		}
	}
	return out
}

func TestFullScanConcurrentMappingAndFiltering(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-media"] = driveFile{ID: "f-media", Name: "Media", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.nodes["f-s1"] = driveFile{ID: "f-s1", Name: "Season1", MimeType: folderMimeType, Parents: []string{"f-media"}}
	b.children["f-s1"] = []driveFile{
		{ID: "f-ep1", Name: "Episode1", MimeType: folderMimeType},
		{ID: "file-top", Name: "top.mkv", MimeType: "video/x-matroska", Size: "500", ModifiedTime: "2024-01-02T03:04:05Z"},
		{ID: "f-extras", Name: "Extras", MimeType: folderMimeType},
		{ID: "f-empty", Name: "Empty", MimeType: folderMimeType},
		{ID: "file-txt", Name: "readme.txt", MimeType: "text/plain", Size: "10"},
	}
	b.children["f-ep1"] = []driveFile{
		{ID: "file-e01", Name: "e01.mkv", MimeType: "video/x-matroska", Size: "12345", ModifiedTime: "2024-02-03T04:05:06Z"},
		{ID: "file-e01-nfo", Name: "e01.nfo", MimeType: "application/xml", Size: "100"},
	}
	b.children["f-extras"] = []driveFile{
		{ID: "file-extra", Name: "extra.mkv", MimeType: "video/x-matroska", Size: "999"},
	}
	b.children["f-empty"] = nil
	b.filePages["f-s1"] = 2
	b.failParents["f-empty"] = http.StatusInternalServerError
	b.delay = 25 * time.Millisecond
	b.startToken = "start-token-1"
	startBackendServer(t, b)

	task := &config.TaskConfig{
		ID:                 "task-full",
		Name:               "GDrive全量",
		Enabled:            true,
		SourceType:         config.SourceTypeGDrive,
		Src:                "/mount/team/Media/Season1",
		Dst:                filepath.Join(t.TempDir(), "strm"),
		Mode:               config.ModeURL,
		URLPrefix:          "https://cdn.example.com/strm",
		Extensions:         []string{".mkv", ".mp4"},
		ExcludeKeywords:    []string{"extras"},
		MetadataExtensions: []string{".nfo", ".srt"},
		GDriveScanMode:     config.GDriveScanModeAuto,
	}
	cfg := Config{
		Enabled:         true,
		ClientID:        "cid",
		ClientSecret:    "sec",
		ParallelWorkers: 3,
		TimeoutSec:      5,
		MaxRetries:      0,
		RootMappings: []config.GDriveRootMapping{
			{ID: "r1", LocalPath: "/mount/team", DriveName: "Team A", FolderPath: "/"},
			{ID: "r2", LocalPath: "/mount/team/Media", DriveName: "Team A", FolderPath: "/Media"},
		},
	}
	p := newTestProvider(t, cfg, openTestStore(t))

	entries := map[string]source.Entry{}
	var summary source.ScanSummary
	var err error
	summary, err = p.Scan(ctx, task, func(e source.Entry) error {
		if _, dup := entries[e.RelPath]; dup {
			t.Errorf("重复产出条目: %s", e.RelPath)
		}
		entries[e.RelPath] = e
		return nil
	})
	if err != nil {
		t.Fatalf("Scan 失败: %v", err)
	}
	if !summary.FullScan || summary.ScanMode != "full" || summary.DriveID != "d1" || summary.FolderID != "f-s1" {
		t.Fatalf("summary 基础字段错误: %+v", summary)
	}
	if summary.NextChangeToken != "start-token-1" {
		t.Fatalf("NextChangeToken=%q, want start-token-1", summary.NextChangeToken)
	}
	if summary.ListErrors != 1 {
		t.Fatalf("目录列举失败应计入 ListErrors=1，实际 %+v", summary)
	}
	if summary.ScannedEntries != 3 {
		t.Fatalf("ScannedEntries=%d, want 3", summary.ScannedEntries)
	}
	if len(entries) != 3 {
		t.Fatalf("应产出 3 个条目，实际 %d: %+v", len(entries), entries)
	}
	top, ok := entries["top.mkv"]
	if !ok {
		t.Fatal("缺少 top.mkv")
	}
	if top.Kind != source.KindUpsert || top.IsMetadata || top.FileID != "file-top" ||
		top.SrcPath != "/mount/team/Media/Season1/top.mkv" || top.Size != 500 ||
		top.ModTime != time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC).Unix() {
		t.Fatalf("top.mkv 条目字段错误: %+v", top)
	}
	ep, ok := entries["Episode1/e01.mkv"]
	if !ok {
		t.Fatal("缺少 Episode1/e01.mkv")
	}
	if ep.SrcPath != "/mount/team/Media/Season1/Episode1/e01.mkv" || ep.Size != 12345 ||
		ep.ModTime != time.Date(2024, 2, 3, 4, 5, 6, 0, time.UTC).Unix() || ep.FileID != "file-e01" {
		t.Fatalf("e01.mkv 条目字段错误: %+v", ep)
	}
	meta, ok := entries["Episode1/e01.nfo"]
	if !ok {
		t.Fatal("缺少伴生元数据条目 Episode1/e01.nfo")
	}
	if !meta.IsMetadata || meta.FileID != "file-e01-nfo" || meta.Size != 100 ||
		meta.SrcPath != "/mount/team/Media/Season1/Episode1/e01.nfo" {
		t.Fatalf("e01.nfo 元数据条目字段错误: %+v", meta)
	}
	if _, exists := entries["Extras/extra.mkv"]; exists {
		t.Fatal("排除关键词目录子树不应被扫描")
	}
	if _, exists := entries["readme.txt"]; exists {
		t.Fatal("非视频/非元数据文件不应产出")
	}

	reqs := b.snapshotRequests()
	// 起始 token 请求
	var startReq *recordedReq
	for i := range reqs {
		if reqs[i].Path == "/drive/v3/changes/startPageToken" {
			startReq = &reqs[i]
			break
		}
	}
	if startReq == nil || startReq.Query.Get("supportsAllDrives") != "true" || startReq.Query.Get("driveId") != "d1" {
		t.Fatalf("startPageToken 请求错误: %+v", startReq)
	}
	// 并发 BFS：f-s1 分页 = 3 次请求，f-empty 失败 1 次；ep1 与 empty 应在途并发
	if got := countReq(reqs, func(r recordedReq) bool {
		return r.Path == "/drive/v3/files" && strings.Contains(r.Query.Get("q"), "'f-s1' in parents")
	}); got != 3 {
		t.Fatalf("f-s1 分页列举应有 3 次请求，实际 %d", got)
	}
	if got := countReq(reqs, func(r recordedReq) bool {
		return r.Path == "/drive/v3/files" && strings.Contains(r.Query.Get("q"), "'f-extras' in parents")
	}); got != 0 {
		t.Fatalf("排除目录不应被列举，实际请求 %d 次", got)
	}
	// 共享盘列举参数校验
	for _, r := range reqs {
		if r.Path == "/drive/v3/files" && strings.Contains(r.Query.Get("q"), "'f-ep1' in parents") {
			if r.Query.Get("supportsAllDrives") != "true" || r.Query.Get("includeItemsFromAllDrives") != "true" ||
				r.Query.Get("corpora") != "drive" || r.Query.Get("driveId") != "d1" || r.Query.Get("pageSize") != "1000" {
				t.Fatalf("文件夹列举参数错误: %v", r.Query)
			}
		}
	}
	if atomic.LoadInt32(&b.maxInflight) < 2 {
		t.Fatalf("全量 BFS 应并发列举多个文件夹，实际最大并发 %d", b.maxInflight)
	}
}

func TestIncrementalChangesAddModifyDeleteMove(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.nodes["f-outside"] = driveFile{ID: "f-outside", Name: "Outside", MimeType: folderMimeType}
	b.changes["tok-1"] = changesListResponse{
		NextPageToken: "tok-2",
		Changes: []changeItem{
			{FileID: "file-deleted", Removed: true},
			{FileID: "file-trashed", File: &driveFile{ID: "file-trashed", Name: "trash.mkv", Parents: []string{"f-root"}, Trashed: true}},
			{FileID: "f-sub", File: &driveFile{ID: "f-sub", Name: "Sub", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			{FileID: "f-nested", File: &driveFile{ID: "f-nested", Name: "Nested", MimeType: folderMimeType, Parents: []string{"f-sub"}}},
			{FileID: "file-new", File: &driveFile{ID: "file-new", Name: "new.mkv", Size: "5000", ModifiedTime: "2024-02-03T04:05:06Z", Parents: []string{"f-sub"}}},
			{FileID: "file-nfo", File: &driveFile{ID: "file-nfo", Name: "new.nfo", Size: "20", Parents: []string{"f-sub"}}},
			{FileID: "file-modified", File: &driveFile{ID: "file-modified", Name: "mod.mkv", Size: "999", ModifiedTime: "2024-03-04T05:06:07Z", Parents: []string{"f-root"}}},
			{FileID: "file-moved-out", File: &driveFile{ID: "file-moved-out", Name: "out.mkv", Parents: []string{"f-outside"}}},
			{FileID: "file-moved-in", File: &driveFile{ID: "file-moved-in", Name: "move.mkv", Size: "700", Parents: []string{"f-sub"}}},
			{FileID: "file-deep", File: &driveFile{ID: "file-deep", Name: "deep.mkv", Size: "800", Parents: []string{"f-nested"}}},
		},
	}
	b.changes["tok-2"] = changesListResponse{
		NewStartPageToken: "tok-final",
		Changes: []changeItem{
			{FileID: "file-page2", File: &driveFile{ID: "file-page2", Name: "second.mkv", Size: "400", Parents: []string{"f-root"}}},
		},
	}
	startBackendServer(t, b)

	st := openTestStore(t)
	const taskID = "task-inc"
	const srcRoot = "/mount/team/root"
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
		{TaskID: taskID, SrcPath: srcRoot + "/Old/deleted.mkv", StrmPath: "/dst/Old/deleted.strm", FileID: "file-deleted", LastSeen: time.Now().Unix()},
		{TaskID: taskID, SrcPath: srcRoot + "/Old/trash.mkv", StrmPath: "/dst/Old/trash.strm", FileID: "file-trashed", LastSeen: time.Now().Unix()},
		{TaskID: taskID, SrcPath: srcRoot + "/Old/out.mkv", StrmPath: "/dst/Old/out.strm", FileID: "file-moved-out", LastSeen: time.Now().Unix()},
		{TaskID: taskID, SrcPath: srcRoot + "/mod.mkv", StrmPath: "/dst/mod.strm", FileID: "file-modified", FileSize: 50, LastSeen: time.Now().Unix()},
		{TaskID: taskID, SrcPath: srcRoot + "/OldPath/move.mkv", StrmPath: "/dst/OldPath/move.strm", FileID: "file-moved-in", LastSeen: time.Now().Unix()},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1", LastFullScan: 100,
	}); err != nil {
		t.Fatal(err)
	}

	task := &config.TaskConfig{
		ID:                 taskID,
		Name:               "GDrive增量",
		Enabled:            true,
		SourceType:         config.SourceTypeGDrive,
		Src:                srcRoot,
		Dst:                filepath.Join(t.TempDir(), "strm"),
		Mode:               config.ModeURL,
		URLPrefix:          "https://cdn.example.com/strm",
		Extensions:         []string{".mkv"},
		MetadataExtensions: []string{".nfo", ".srt"},
		GDriveScanMode:     config.GDriveScanModeAuto,
	}
	cfg := Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5, MaxRetries: 0,
		RootMappings: []config.GDriveRootMapping{{
			ID: "r1", LocalPath: srcRoot, DriveName: "Team A", FolderPath: "/Root",
		}},
	}
	p := newTestProvider(t, cfg, st)

	var entries []source.Entry
	summary, err := p.Scan(ctx, task, func(e source.Entry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		t.Fatalf("增量 Scan 失败: %v", err)
	}
	if summary.FullScan || summary.ScanMode != "incremental" || summary.DriveID != "d1" || summary.FolderID != "f-root" {
		t.Fatalf("增量 summary 字段错误: %+v", summary)
	}
	if summary.NextChangeToken != "tok-final" {
		t.Fatalf("NextChangeToken=%q, want tok-final", summary.NextChangeToken)
	}
	if summary.ListErrors != 0 {
		t.Fatalf("增量扫描不应有列举错误: %+v", summary)
	}
	if summary.ScannedEntries != int64(len(entries)) || len(entries) != 10 {
		t.Fatalf("增量条目数错误: entries=%d scanned=%d detail=%+v", len(entries), summary.ScannedEntries, entries)
	}

	deletes := map[string]bool{}
	upserts := map[string]source.Entry{}
	for _, e := range entries {
		switch e.Kind {
		case source.KindDelete:
			deletes[e.SrcPath] = true
		case source.KindUpsert:
			if _, dup := upserts[e.RelPath]; dup {
				t.Fatalf("重复 Upsert 条目: %s", e.RelPath)
			}
			upserts[e.RelPath] = e
		default:
			t.Fatalf("未知 Entry Kind: %+v", e)
		}
	}
	wantDelete := []string{
		srcRoot + "/Old/deleted.mkv",
		srcRoot + "/Old/trash.mkv",
		srcRoot + "/Old/out.mkv",
		srcRoot + "/OldPath/move.mkv",
	}
	if len(deletes) != len(wantDelete) {
		t.Fatalf("删除条目=%v, want %v", deletes, wantDelete)
	}
	for _, p := range wantDelete {
		if !deletes[p] {
			t.Fatalf("缺少删除条目: %s (actual=%v)", p, deletes)
		}
	}
	wantUpserts := map[string]string{
		"Sub/new.mkv":         "file-new",
		"Sub/new.nfo":         "file-nfo",
		"mod.mkv":             "file-modified",
		"Sub/move.mkv":        "file-moved-in",
		"Sub/Nested/deep.mkv": "file-deep",
		"second.mkv":          "file-page2",
	}
	if len(upserts) != len(wantUpserts) {
		t.Fatalf("Upsert 条目数=%d, want %d: %+v", len(upserts), len(wantUpserts), upserts)
	}
	for rel, fid := range wantUpserts {
		e, ok := upserts[rel]
		if !ok {
			t.Fatalf("缺少 Upsert 条目 %s，实际: %+v", rel, upserts)
		}
		if e.FileID != fid {
			t.Fatalf("%s FileID=%q, want %q", rel, e.FileID, fid)
		}
		if e.SrcPath != config.CleanPosixPath(srcRoot+"/"+rel) {
			t.Fatalf("%s SrcPath=%q 错误", rel, e.SrcPath)
		}
		if strings.HasSuffix(rel, ".nfo") {
			if !e.IsMetadata {
				t.Fatalf("nfo 条目应标记 IsMetadata: %+v", e)
			}
		} else if e.IsMetadata {
			t.Fatalf("视频条目不应标记 IsMetadata: %+v", e)
		}
	}
	if upserts["Sub/new.mkv"].Size != 5000 || upserts["mod.mkv"].Size != 999 || upserts["mod.mkv"].FileID != "file-modified" {
		t.Fatalf("变更条目的 size/fileID 错误: %+v", upserts)
	}

	reqs := b.snapshotRequests()
	changeReqs := requestsByPath(reqs, "/drive/v3/changes")
	if len(changeReqs) != 2 {
		t.Fatalf("应分页请求 2 次 changes，实际 %d", len(changeReqs))
	}
	if changeReqs[0].Query.Get("pageToken") != "tok-1" || changeReqs[1].Query.Get("pageToken") != "tok-2" {
		t.Fatalf("changes pageToken 顺序错误: %+v / %+v", changeReqs[0].Query, changeReqs[1].Query)
	}
	for _, r := range changeReqs {
		q := r.Query
		if q.Get("includeRemoved") != "true" || q.Get("supportsAllDrives") != "true" ||
			q.Get("includeItemsFromAllDrives") != "true" || q.Get("driveId") != "d1" {
			t.Fatalf("changes 请求参数错误: %v", q)
		}
		if !strings.Contains(q.Get("fields"), "newStartPageToken") || !strings.Contains(q.Get("fields"), "trashed") {
			t.Fatalf("changes fields 不完整: %s", q.Get("fields"))
		}
	}
	// 父链缓存：f-sub/f-nested 已在 changes 中缓存，不应再调用 files.get；仅 f-outside 需要向上解析
	if got := countReq(reqs, func(r recordedReq) bool { return r.Path == "/drive/v3/files/f-outside" }); got != 1 {
		t.Fatalf("f-outside 父链应查询 1 次，实际 %d", got)
	}
	if got := countReq(reqs, func(r recordedReq) bool {
		return strings.HasPrefix(r.Path, "/drive/v3/files/") && r.Query.Get("alt") == "" &&
			r.Path != "/drive/v3/files/f-outside"
	}); got != 0 {
		t.Fatalf("已缓存文件夹不应重复调用 files.get，实际 %d 次", got)
	}
}

func TestIncrementalFallbackAndForcedFull(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{http.StatusGone, http.StatusBadRequest} {
		t.Run(fmt.Sprintf("token_invalid_%d", status), func(t *testing.T) {
			b := newDriveBackend()
			b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
			b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
			b.children["f-root"] = []driveFile{
				{ID: "file-v", Name: "v.mkv", Size: "100", Parents: []string{"f-root"}},
			}
			b.changeErrors["expired-token"] = status
			b.startToken = "fresh-token"
			startBackendServer(t, b)

			st := openTestStore(t)
			taskID := fmt.Sprintf("task-fb-%d", status)
			if err := st.SaveGDriveState(ctx, store.GDriveState{
				TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "expired-token",
			}); err != nil {
				t.Fatal(err)
			}
			var entries []source.Entry
			summary, err := pForTest(t, st).Scan(ctx, &config.TaskConfig{
				ID: taskID, Name: "fallback", Enabled: true, SourceType: config.SourceTypeGDrive,
				Src: "/mount/team/root", Dst: filepath.Join(t.TempDir(), "strm"),
				Mode: config.ModeLocal, Extensions: []string{".mkv"},
				MetadataExtensions: []string{".nfo"}, GDriveScanMode: config.GDriveScanModeAuto,
			}, func(e source.Entry) error {
				entries = append(entries, e)
				return nil
			})
			if err != nil {
				t.Fatalf("ChangeToken 失效应自动回退全量: %v", err)
			}
			if !summary.FullScan || summary.ScanMode != "full" || summary.NextChangeToken != "fresh-token" {
				t.Fatalf("回退全量 summary 错误: %+v", summary)
			}
			if len(entries) != 1 || entries[0].RelPath != "v.mkv" {
				t.Fatalf("回退全量应产出文件条目: %+v", entries)
			}
			reqs := b.snapshotRequests()
			if countReq(reqs, func(r recordedReq) bool { return r.Path == "/drive/v3/changes" }) != 1 {
				t.Fatal("应先尝试一次 changes 请求")
			}
			if countReq(reqs, func(r recordedReq) bool { return r.Path == "/drive/v3/changes/startPageToken" }) != 1 {
				t.Fatal("回退后应获取 startPageToken")
			}
		})
	}

	t.Run("forced_full_ignores_state", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.children["f-root"] = []driveFile{{ID: "file-v", Name: "v.mkv", Parents: []string{"f-root"}}}
		b.startToken = "forced-token"
		startBackendServer(t, b)

		st := openTestStore(t)
		if err := st.SaveGDriveState(ctx, store.GDriveState{
			TaskID: "task-forced", DriveID: "d1", FolderID: "f-root", ChangeToken: "valid-token",
		}); err != nil {
			t.Fatal(err)
		}
		summary, err := pForTest(t, st).Scan(ctx, &config.TaskConfig{
			ID: "task-forced", Name: "forced", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/team/root", Dst: filepath.Join(t.TempDir(), "strm"),
			Mode: config.ModeLocal, Extensions: []string{".mkv"},
			MetadataExtensions: []string{".nfo"}, GDriveScanMode: config.GDriveScanModeFull,
		}, func(source.Entry) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if !summary.FullScan || summary.NextChangeToken != "forced-token" {
			t.Fatalf("强制全量 summary 错误: %+v", summary)
		}
		if countReq(b.snapshotRequests(), func(r recordedReq) bool { return r.Path == "/drive/v3/changes" }) != 0 {
			t.Fatal("full 模式不应调用 changes 接口")
		}
	})
}

func pForTest(t *testing.T, st *store.Store) *Provider {
	return newTestProvider(t, Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5, MaxRetries: 0,
		RootMappings: []config.GDriveRootMapping{{
			ID: "r1", LocalPath: "/mount/team/root", DriveName: "Team A", FolderPath: "/Root",
		}},
	}, st)
}

type chunkWriter struct {
	total    int
	maxChunk int
	buf      bytes.Buffer
}

func (c *chunkWriter) Write(p []byte) (int, error) {
	if len(p) > c.maxChunk {
		c.maxChunk = len(p)
	}
	c.total += len(p)
	return c.buf.Write(p)
}

func TestDownloadFileStreamingAndErrors(t *testing.T) {
	ctx := context.Background()
	content := bytes.Repeat([]byte("0123456789abcdef"), 64*1024) // 1 MiB
	var mu sync.Mutex
	var gotQuery url.Values
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/drive/v3/files/missing" {
			writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "File not found"}})
			return
		}
		if r.URL.Path != "/drive/v3/files/file-123" {
			writeJSONResp(w, http.StatusNotFound, map[string]any{"error": map[string]any{"code": 404, "message": "unexpected path"}})
			return
		}
		mu.Lock()
		gotQuery = cloneValues(r.URL.Query())
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		// 分块写出，模拟真实大体量伴生文件流
		for off := 0; off < len(content); off += 4096 {
			end := off + 4096
			if end > len(content) {
				end = len(content)
			}
			if _, err := w.Write(content[off:end]); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	overrideEndpoints(t, srv)

	p := newTestProvider(t, Config{Enabled: true, ClientID: "cid", ClientSecret: "sec", TimeoutSec: 10, MaxRetries: 0}, nil)
	var w chunkWriter
	if err := p.DownloadFile(ctx, "file-123", &w); err != nil {
		t.Fatalf("DownloadFile 失败: %v", err)
	}
	if w.total != len(content) || !bytes.Equal(w.buf.Bytes(), content) {
		t.Fatalf("下载内容不完整: total=%d want=%d", w.total, len(content))
	}
	if w.maxChunk >= len(content)/4 {
		t.Fatalf("DownloadFile 应流式分块写入，单次写入最大 %d 字节（疑似全量读入内存）", w.maxChunk)
	}
	mu.Lock()
	q := gotQuery
	auth := gotAuth
	mu.Unlock()
	if q.Get("alt") != "media" || q.Get("supportsAllDrives") != "true" {
		t.Fatalf("下载请求参数错误: %v", q)
	}
	if auth != "Bearer test-access" {
		t.Fatalf("下载 Authorization 错误: %q", auth)
	}

	err := p.DownloadFile(ctx, "missing", &bytes.Buffer{})
	if err == nil {
		t.Fatal("404 文件应返回错误")
	}
	var ae *apiError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusNotFound || !strings.Contains(ae.Message, "File not found") {
		t.Fatalf("404 错误应包含状态码与消息: %v", err)
	}
	if err := p.DownloadFile(ctx, "", &bytes.Buffer{}); err == nil {
		t.Fatal("空 fileID 应返回错误")
	}
	if err := p.DownloadFile(ctx, "file-123", nil); err == nil {
		t.Fatal("nil writer 应返回错误")
	}

	// 处于取消状态的 ctx 应立即失败
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := p.DownloadFile(cancelCtx, "file-123", io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消上下文应返回 context.Canceled: %v", err)
	}
}

func TestIncrementalFolderRenameMoveOutMoveInAndCoalesce(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.nodes["f-outside"] = driveFile{ID: "f-outside", Name: "Outside", MimeType: folderMimeType}
	b.nodes["f-dir"] = driveFile{ID: "f-dir", Name: "OldDir", MimeType: folderMimeType, Parents: []string{"f-root"}}
	b.nodes["f-sub"] = driveFile{ID: "f-sub", Name: "Season1", MimeType: folderMimeType, Parents: []string{"f-dir"}}
	b.children["f-root"] = []driveFile{b.nodes["f-dir"]}
	b.children["f-dir"] = []driveFile{b.nodes["f-sub"]}
	b.children["f-sub"] = []driveFile{
		{ID: "file-ep1", Name: "ep01.mkv", Size: "1000", Parents: []string{"f-sub"}},
	}
	b.startToken = "tok-full"
	startBackendServer(t, b)

	st := openTestStore(t)
	const taskID = "task-folder-sync"
	const srcRoot = "/mount/team/root"
	task := &config.TaskConfig{
		ID: taskID, Name: "FolderSync", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		GDriveScanMode: config.GDriveScanModeAuto,
	}
	p := pForTest(t, st)

	// 1. 首次全量扫描：持久化 gdrive_folders 映射
	sum, err := p.Scan(ctx, task, func(e source.Entry) error {
		return st.BatchUpsertFiles(ctx, []store.FileRecord{{
			TaskID: taskID, SrcPath: e.SrcPath, StrmPath: "/dst/" + e.RelPath + ".strm", FileID: e.FileID, LastSeen: 100,
		}})
	})
	if err != nil || !sum.FullScan {
		t.Fatalf("全量扫描失败: sum=%+v err=%v", sum, err)
	}
	if rel, ok, err := st.GetGDriveFolder(ctx, taskID, "f-dir"); err != nil || !ok || rel != "OldDir" {
		t.Fatalf("全量后应记录 f-dir -> OldDir，实际 rel=%q ok=%v err=%v", rel, ok, err)
	}
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-full",
	}); err != nil {
		t.Fatal(err)
	}

	// 2. 文件夹改名 OldDir -> NewDir + 外部文件夹 Incoming 移入 + 同一文件连续变更合并
	b.mu.Lock()
	b.nodes["f-dir"] = driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}
	b.nodes["f-in"] = driveFile{ID: "f-in", Name: "Incoming", MimeType: folderMimeType, Parents: []string{"f-root"}}
	b.children["f-in"] = []driveFile{
		{ID: "file-in1", Name: "movie.mkv", Size: "2000", Parents: []string{"f-in"}},
	}
	b.changes["tok-full"] = changesListResponse{
		NextPageToken: "tok-p2",
		Changes: []changeItem{
			{FileID: "f-dir", File: &driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			{FileID: "f-in", File: &driveFile{ID: "f-in", Name: "Incoming", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			// 同一文件先改名为 tmp.mkv，下一页又改为 final.mkv
			{FileID: "file-multi", File: &driveFile{ID: "file-multi", Name: "tmp.mkv", Size: "10", Parents: []string{"f-root"}}},
		},
	}
	b.changes["tok-p2"] = changesListResponse{
		NewStartPageToken: "tok-after-rename",
		Changes: []changeItem{
			{FileID: "file-multi", File: &driveFile{ID: "file-multi", Name: "final.mkv", Size: "20", Parents: []string{"f-root"}}},
		},
	}
	b.mu.Unlock()

	var events []source.Entry
	sum, err = p.Scan(ctx, task, func(e source.Entry) error {
		events = append(events, e)
		if e.Kind == source.KindDelete {
			return st.BatchDeleteFiles(ctx, taskID, []string{e.SrcPath})
		}
		return st.BatchUpsertFiles(ctx, []store.FileRecord{{
			TaskID: taskID, SrcPath: e.SrcPath, StrmPath: "/dst/" + e.RelPath + ".strm", FileID: e.FileID, LastSeen: 200,
		}})
	})
	if err != nil || sum.FullScan || sum.ListErrors != 0 {
		t.Fatalf("改名/移入增量扫描失败: sum=%+v err=%v", sum, err)
	}
	// 验证：第一个事件必须是删除旧路径，随后是新路径与移入子树，且 file-multi 只保留最终态 final.mkv
	if len(events) != 4 {
		t.Fatalf("预期 4 个事件（1 删 + 3 增），实际 %d: %+v", len(events), events)
	}
	if events[0].Kind != source.KindDelete || events[0].SrcPath != srcRoot+"/OldDir/Season1/ep01.mkv" {
		t.Fatalf("首个事件应删除旧路径 OldDir/Season1/ep01.mkv，实际 %+v", events[0])
	}
	upserted := map[string]bool{}
	for _, ev := range events[1:] {
		if ev.Kind != source.KindUpsert {
			t.Fatalf("后续事件应全部为 Upsert，实际 %+v", ev)
		}
		upserted[ev.RelPath] = true
	}
	for _, want := range []string{"NewDir/Season1/ep01.mkv", "Incoming/movie.mkv", "final.mkv"} {
		if !upserted[want] {
			t.Fatalf("缺少 Upsert %q，实际 %v", want, upserted)
		}
	}
	if upserted["tmp.mkv"] {
		t.Fatal("同一 FileID 连续变更未合并，仍产出了中间态 tmp.mkv")
	}

	// 3. 文件夹移出监控根目录（NewDir -> f-outside）+ Incoming 永久删除（File == nil）
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-after-rename",
	}); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.changes["tok-after-rename"] = changesListResponse{
		NewStartPageToken: "tok-after-moveout",
		Changes: []changeItem{
			{FileID: "f-dir", File: &driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-outside"}}},
			{FileID: "f-in", Removed: true, File: nil},
		},
	}
	b.mu.Unlock()

	var delEvents []string
	sum, err = p.Scan(ctx, task, func(e source.Entry) error {
		if e.Kind != source.KindDelete {
			t.Fatalf("移出/删除文件夹应只产出 KindDelete，实际 %+v", e)
		}
		delEvents = append(delEvents, e.SrcPath)
		return nil
	})
	if err != nil || sum.ListErrors != 0 {
		t.Fatalf("移出增量扫描失败: sum=%+v err=%v", sum, err)
	}
	sort.Strings(delEvents)
	wantDels := []string{srcRoot + "/Incoming/movie.mkv", srcRoot + "/NewDir/Season1/ep01.mkv"}
	if len(delEvents) != 2 || delEvents[0] != wantDels[0] || delEvents[1] != wantDels[1] {
		t.Fatalf("移出/删除文件夹未完整清理子树: got=%v want=%v", delEvents, wantDels)
	}
	if _, ok, _ := st.GetGDriveFolder(ctx, taskID, "f-dir"); ok {
		t.Fatal("移出后应从 gdrive_folders 移除 f-dir")
	}
	if _, ok, _ := st.GetGDriveFolder(ctx, taskID, "f-in"); ok {
		t.Fatal("删除后应从 gdrive_folders 移除 f-in")
	}
}

func TestFullScanFolderPersistErrorReturnsError(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.children["f-root"] = []driveFile{
		{ID: "f-sub", Name: "Sub", MimeType: folderMimeType, Parents: []string{"f-root"}},
		{ID: "file-v", Name: "v.mkv", Size: "100", Parents: []string{"f-root"}},
	}
	b.startToken = "tok-should-not-advance"
	startBackendServer(t, b)

	st := openTestStore(t)
	task := &config.TaskConfig{
		ID: "task-ferr", Name: "FolderErr", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: "/mount/team/root", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		GDriveScanMode: config.GDriveScanModeFull,
	}
	p := pForTest(t, st)
	// 在 emit 收到文件后关闭 store，使 scanFull 收尾的 ReplaceGDriveFolders 失败
	sum, err := p.Scan(ctx, task, func(e source.Entry) error {
		_ = st.Close()
		return nil
	})
	if err == nil {
		t.Fatalf("文件夹映射持久化失败时 Scan 必须返回错误以阻断 ChangeToken 推进，sum=%+v", sum)
	}
	if sum.ListErrors == 0 {
		t.Fatalf("文件夹映射持久化失败应递增 ListErrors，实际 sum=%+v", sum)
	}
}

func TestOAuthCustomRedirectURLAndCallbackURLCodeExtraction(t *testing.T) {
	ctx := context.Background()
	const customRedirect = "https://strm.example.test/api/gdrive/auth/callback"
	var gotRedirect, gotCode string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" {
			writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not_found"})
			return
		}
		_ = r.ParseForm()
		gotRedirect = r.PostForm.Get("redirect_uri")
		gotCode = r.PostForm.Get("code")
		writeJSONResp(w, http.StatusOK, map[string]any{
			"access_token":  "web-access",
			"refresh_token": "web-refresh",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer srv.Close()
	overrideEndpoints(t, srv)

	tokenPath := filepath.Join(t.TempDir(), "secrets", "gdrive_token.json")
	p := NewProvider(Config{
		Enabled:      true,
		ClientID:     "web-client-id",
		ClientSecret: "web-client-secret",
		RedirectURL:  customRedirect,
		TimeoutSec:   5,
	}, tokenPath, nil, nil)

	u, err := p.AuthURL()
	if err != nil {
		t.Fatalf("AuthURL 失败: %v", err)
	}
	parsed, err := url.Parse(u)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Query().Get("redirect_uri") != customRedirect {
		t.Fatalf("AuthURL redirect_uri=%q, want %q", parsed.Query().Get("redirect_uri"), customRedirect)
	}

	// 直接粘贴完整回调 URL 应自动提取 code 并携带相同 redirect_uri 换取令牌
	fullCallback := customRedirect + "?code=4%2F0AfJohX-demo&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fdrive.readonly"
	if err := p.ExchangeCode(ctx, fullCallback); err != nil {
		t.Fatalf("使用完整回调 URL 换码失败: %v", err)
	}
	if gotRedirect != customRedirect || gotCode != "4/0AfJohX-demo" {
		t.Fatalf("换码参数异常: redirect_uri=%q code=%q", gotRedirect, gotCode)
	}
	if !p.AuthStatus().Authorized {
		t.Fatal("换码后应处于已授权状态")
	}
}

func TestServiceAccountJWTMintAndParseGoogleCredentialsJSON(t *testing.T) {
	ctx := context.Background()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	saRaw, err := json.Marshal(map[string]any{
		"type":         "service_account",
		"client_email": "strmsync-bot@demo-proj.iam.gserviceaccount.com",
		"private_key":  string(pemBytes),
		"token_uri":    defaultGoogleToken,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. 解析 Service Account JSON
	parsedSA, err := ParseGoogleCredentialsJSON(saRaw)
	if err != nil || parsedSA.AuthType != config.GDriveAuthTypeServiceAccount || parsedSA.ClientEmail != "strmsync-bot@demo-proj.iam.gserviceaccount.com" {
		t.Fatalf("解析 Service Account JSON 失败: parsed=%+v err=%v", parsedSA, err)
	}
	// 2. 解析桌面应用 JSON（默认走 http://localhost）
	parsedInst, err := ParseGoogleCredentialsJSON([]byte(`{"installed":{"client_id":"desk-cid","client_secret":"desk-sec","redirect_uris":["http://localhost"]}}`))
	if err != nil || parsedInst.AuthType != config.GDriveAuthTypeOAuth || parsedInst.ClientID != "desk-cid" || parsedInst.RedirectURL != defaultRedirectURI {
		t.Fatalf("解析桌面应用 JSON 失败: parsed=%+v err=%v", parsedInst, err)
	}
	// 3. 解析 Web 应用 JSON（保留已登记回调 URI）
	parsedWeb, err := ParseGoogleCredentialsJSON([]byte(`{"web":{"client_id":"web-cid","client_secret":"web-sec","redirect_uris":["https://example.test/cb"]}}`))
	if err != nil || parsedWeb.RedirectURL != "https://example.test/cb" {
		t.Fatalf("解析 Web 应用 JSON 失败: parsed=%+v err=%v", parsedWeb, err)
	}

	// 4. 真实 RS256 JWT 签发与验签 + 自动调 Drive API
	tokenHits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			tokenHits++
			_ = r.ParseForm()
			if r.PostForm.Get("grant_type") != jwtBearerGrantType {
				writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "bad_grant_type"})
				return
			}
			assertion := r.PostForm.Get("assertion")
			parts := strings.Split(assertion, ".")
			if len(parts) != 3 {
				writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "bad_jwt"})
				return
			}
			sig, decErr := base64.RawURLEncoding.DecodeString(parts[2])
			if decErr != nil {
				writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": "bad_sig_b64"})
				return
			}
			h := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
			if vErr := rsa.VerifyPKCS1v15(&priv.PublicKey, crypto.SHA256, h[:], sig); vErr != nil {
				writeJSONResp(w, http.StatusUnauthorized, map[string]any{"error": "sig_verify_failed"})
				return
			}
			writeJSONResp(w, http.StatusOK, map[string]any{
				"access_token": "sa-access-token",
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		case "/drive/v3/drives":
			if r.Header.Get("Authorization") != "Bearer sa-access-token" {
				writeJSONResp(w, http.StatusUnauthorized, map[string]any{"error": map[string]any{"code": 401, "message": "bad token"}})
				return
			}
			writeJSONResp(w, http.StatusOK, map[string]any{
				"drives": []map[string]any{{"id": "sd-1", "name": "SharedTeam"}},
			})
		default:
			writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not_found"})
		}
	}))
	defer srv.Close()
	overrideEndpoints(t, srv)

	p := NewProvider(Config{
		Enabled:            true,
		AuthType:           config.GDriveAuthTypeServiceAccount,
		ServiceAccountJSON: saRaw,
		TimeoutSec:         5,
	}, filepath.Join(t.TempDir(), "unused.json"), nil, nil)

	st := p.AuthStatus()
	if !st.Authorized || !st.Configured || st.AuthType != config.GDriveAuthTypeServiceAccount || st.Email != "strmsync-bot@demo-proj.iam.gserviceaccount.com" {
		t.Fatalf("SA 授权状态异常: %+v", st)
	}
	drives, err := p.ListSharedDrives(ctx)
	if err != nil {
		t.Fatalf("SA 拉取共享硬盘失败: %v", err)
	}
	if len(drives) != 2 || drives[1].Name != "SharedTeam" || tokenHits != 1 {
		t.Fatalf("SA 拉取共享硬盘结果异常: drives=%+v tokenHits=%d", drives, tokenHits)
	}
}
