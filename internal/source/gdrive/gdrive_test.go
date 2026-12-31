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

type injectedFileError struct {
	Status     int
	Reason     string
	RetryAfter string
	Remaining  int // >0：前 Remaining 次失败后成功；0：始终失败
}

type testDriveBackend struct {
	mu               sync.Mutex
	served           bool
	drives           []SharedDrive
	drivePageSize    int
	children         map[string][]driveFile
	nodes            map[string]driveFile
	filePages        map[string]int
	failParents      map[string]int
	fileErrors       map[string]*injectedFileError
	fileGetHits      map[string]int
	incompleteSearch bool
	changes          map[string]changesListResponse
	changeErrors     map[string]int
	startToken       string
	delay            time.Duration
	requests         []recordedReq
	inflight         int32
	maxInflight      int32
	oauthHandler     func(w http.ResponseWriter, r *http.Request) bool
}

func newDriveBackend() *testDriveBackend {
	return &testDriveBackend{
		children:     make(map[string][]driveFile),
		nodes:        make(map[string]driveFile),
		filePages:    make(map[string]int),
		failParents:  make(map[string]int),
		fileErrors:   make(map[string]*injectedFileError),
		fileGetHits:  make(map[string]int),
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
	listQueryRe     = regexp.MustCompile(`^'((?:\\.|[^'])*)' in parents(?: and mimeType != 'application/vnd\.google-apps\.folder')? and trashed = false$`)
	orListQueryRe   = regexp.MustCompile(`^\((.+)\)(?: and mimeType != 'application/vnd\.google-apps\.folder')? and trashed = false$`)
	parentClauseRe  = regexp.MustCompile(`'((?:\\.|[^'])*)' in parents`)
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

	// 支持 Shared Drive 扁平目录/文件查询
	flatFoldersQ := fmt.Sprintf("mimeType = '%s' and trashed = false", folderMimeType)
	flatFilesQ := fmt.Sprintf("mimeType != '%s' and trashed = false", folderMimeType)
	if q == flatFoldersQ || q == flatFilesQ {
		wantFolders := q == flatFoldersQ
		b.mu.Lock()
		delay := b.delay
		incomplete := b.incompleteSearch
		b.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		b.mu.Lock()
		var items []driveFile
		seen := make(map[string]bool)
		addItem := func(f driveFile) {
			if f.ID == "" || f.Trashed || seen[f.ID] {
				return
			}
			isFolder := f.MimeType == folderMimeType
			if isFolder != wantFolders {
				return
			}
			seen[f.ID] = true
			items = append(items, f)
		}
		for _, n := range b.nodes {
			addItem(n)
		}
		for parentID, chList := range b.children {
			for _, ch := range chList {
				if len(ch.Parents) == 0 {
					ch.Parents = []string{parentID}
				}
				addItem(ch)
			}
		}
		b.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
		const pageSize = 1000
		offset := 0
		if pt := r.URL.Query().Get("pageToken"); pt != "" {
			offset, _ = strconv.Atoi(pt)
		}
		end := offset + pageSize
		if end > len(items) {
			end = len(items)
		}
		resp := filesListResponse{IncompleteSearch: incomplete}
		if offset < len(items) {
			resp.Files = items[offset:end]
		}
		if end < len(items) {
			resp.NextPageToken = strconv.Itoa(end)
		}
		writeJSONResp(w, http.StatusOK, resp)
		return
	}

	var parents []string
	if m := listQueryRe.FindStringSubmatch(q); m != nil {
		parents = []string{unescapeDriveQuery(m[1])}
	} else if om := orListQueryRe.FindStringSubmatch(q); om != nil {
		matches := parentClauseRe.FindAllStringSubmatch(om[1], -1)
		for _, pm := range matches {
			parents = append(parents, unescapeDriveQuery(pm[1]))
		}
	}
	if len(parents) == 0 {
		writeJSONResp(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"code": 400, "message": "unsupported q: " + q}})
		return
	}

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
	var items []driveFile
	pageSize := 1000
	filesOnly := strings.Contains(q, fmt.Sprintf("mimeType != '%s'", folderMimeType))
	for _, parent := range parents {
		if status := b.failParents[parent]; status != 0 {
			b.mu.Unlock()
			writeJSONResp(w, status, map[string]any{"error": map[string]any{"code": status, "message": "folder list boom"}})
			return
		}
		for _, ch := range b.children[parent] {
			if filesOnly && ch.MimeType == folderMimeType {
				continue
			}
			if len(ch.Parents) == 0 {
				ch.Parents = []string{parent}
			}
			items = append(items, ch)
		}
		if ps := b.filePages[parent]; ps > 0 && ps < pageSize {
			pageSize = ps
		}
	}
	b.mu.Unlock()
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
	spec := b.fileErrors[id]
	fail := false
	status, reason, retryAfter := 0, "", ""
	if spec != nil {
		b.fileGetHits[id]++
		if spec.Remaining == 0 || b.fileGetHits[id] <= spec.Remaining {
			fail = true
			status, reason, retryAfter = spec.Status, spec.Reason, spec.RetryAfter
		}
	}
	b.mu.Unlock()
	if fail {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		writeJSONResp(w, status, map[string]any{"error": map[string]any{
			"code":    status,
			"message": "injected " + reason,
			"errors":  []map[string]any{{"reason": reason}},
		}})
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
		SyncMetadata:       true,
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
		SyncMetadata:       true,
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

func TestSharedDriveFlatScanQuarantineShortcutAndOverlay(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-movies"] = driveFile{ID: "f-movies", Name: "Movies", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.children["f-movies"] = []driveFile{
		{ID: "file-v", Name: "movie.mkv", MimeType: "video/x-matroska", Size: "500", ModifiedTime: "2024-01-02T03:04:05Z", Parents: []string{"f-movies"}},
		{ID: "file-short", Name: "short.mkv", MimeType: shortcutMimeType, Parents: []string{"f-movies"}, ShortcutDetails: &shortcutDetails{TargetID: "target-id"}},
	}
	// late.mkv 的父目录 f-newdir 初始不在扁平目录列表中，必须进入 quarantine 并由扫后 Changes overlay 补齐目录后产出
	b.children["f-newdir"] = []driveFile{
		{ID: "file-q", Name: "late.mkv", MimeType: "video/x-matroska", Size: "700", ModifiedTime: "2024-02-03T04:05:06Z", Parents: []string{"f-newdir"}},
	}
	b.startToken = "tok-flat-start"
	b.incompleteSearch = true
	b.changes["tok-flat-start"] = changesListResponse{
		NewStartPageToken: "tok-flat-end",
		Changes: []changeItem{{
			FileID: "f-newdir",
			File:   &driveFile{ID: "f-newdir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"d1"}},
		}},
	}
	startBackendServer(t, b)

	task := &config.TaskConfig{
		ID: "task-flat", Name: "FlatShared", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: "/mount/team", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeURL,
		URLPrefix:  "https://cdn.example.com/strm",
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		GDriveScanMode: config.GDriveScanModeAuto,
	}
	cfg := Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 3, TimeoutSec: 5, MaxRetries: 0,
		RootMappings: []config.GDriveRootMapping{{
			ID: "r1", LocalPath: "/mount/team", DriveName: "Team A", FolderPath: "/",
		}},
	}
	p := newTestProvider(t, cfg, openTestStore(t))

	entries := map[string]source.Entry{}
	summary, err := p.Scan(ctx, task, func(e source.Entry) error {
		if _, dup := entries[e.RelPath]; dup {
			t.Errorf("重复产出条目: %s", e.RelPath)
		}
		entries[e.RelPath] = e
		return nil
	})
	if err != nil {
		t.Fatalf("Shared Drive 扁平扫描失败: %v", err)
	}
	if !summary.FullScan || summary.ScanMode != "full" || summary.DriveID != "d1" || summary.FolderID != "d1" {
		t.Fatalf("扁平扫描 summary 基础字段错误: %+v", summary)
	}
	if summary.NextChangeToken != "tok-flat-end" {
		t.Fatalf("overlay 结束后游标应推进至 tok-flat-end，实际 %q", summary.NextChangeToken)
	}
	if summary.ListErrors < 1 {
		t.Fatalf("incompleteSearch=true 必须计入 ListErrors: %+v", summary)
	}
	if len(entries) != 2 {
		t.Fatalf("应产出 movie.mkv（扁平）与 NewDir/late.mkv（overlay 补齐 quarantine），实际 %+v", entries)
	}
	movie, ok := entries["Movies/movie.mkv"]
	if !ok || movie.FileID != "file-v" || movie.Size != 500 || movie.SrcPath != "/mount/team/Movies/movie.mkv" {
		t.Fatalf("Movies/movie.mkv 条目错误: ok=%v entry=%+v", ok, movie)
	}
	late, ok := entries["NewDir/late.mkv"]
	if !ok || late.FileID != "file-q" || late.Size != 700 || late.SrcPath != "/mount/team/NewDir/late.mkv" {
		t.Fatalf("overlay 补齐 quarantine 条目错误: ok=%v entry=%+v", ok, late)
	}
	if _, exists := entries["Movies/short.mkv"]; exists {
		t.Fatal("Shortcut 条目必须跳过")
	}
	if _, exists := entries["short.mkv"]; exists {
		t.Fatal("Shortcut 条目必须跳过")
	}

	reqs := b.snapshotRequests()
	filesReqs := requestsByPath(reqs, "/drive/v3/files")
	if len(filesReqs) != 2 {
		t.Fatalf("共享盘根目录应仅发 2 次 /files 扁平查询（目录+文件），实际 %d: %+v", len(filesReqs), filesReqs)
	}
	for _, r := range filesReqs {
		if strings.Contains(r.Query.Get("q"), "in parents") {
			t.Fatalf("Shared Drive 根目录不应走逐目录 BFS 查询: %s", r.Query.Get("q"))
		}
	}
	flatFolders := countReq(filesReqs, func(r recordedReq) bool {
		return r.Query.Get("q") == fmt.Sprintf("mimeType = '%s' and trashed = false", folderMimeType)
	})
	flatFiles := countReq(filesReqs, func(r recordedReq) bool {
		return r.Query.Get("q") == fmt.Sprintf("mimeType != '%s' and trashed = false", folderMimeType)
	})
	if flatFolders != 1 || flatFiles != 1 {
		t.Fatalf("应分别发出 1 次扁平目录与 1 次扁平文件查询: folders=%d files=%d", flatFolders, flatFiles)
	}
}

func TestMyDriveDynamicORBatchAndSplitFallbackAndMultiParentCanonical(t *testing.T) {
	ctx := context.Background()

	t.Run("dynamic OR batch and split fallback", func(t *testing.T) {
		b := newDriveBackend()
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"root"}}
		var rootChildren []driveFile
		for i := range 25 {
			id := fmt.Sprintf("dir-%02d", i)
			rootChildren = append(rootChildren, driveFile{
				ID: id, Name: fmt.Sprintf("Dir%02d", i), MimeType: folderMimeType, Parents: []string{"f-root"},
			})
		}
		b.children["f-root"] = rootChildren
		b.children["dir-00"] = []driveFile{
			{ID: "file-ok", Name: "ok.mkv", MimeType: "video/x-matroska", Size: "123", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"dir-00"}},
		}
		b.children["dir-07"] = []driveFile{
			{ID: "file-lost", Name: "lost.mkv", MimeType: "video/x-matroska", Size: "456", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"dir-07"}},
		}
		b.startToken = "tok-my-full"
		startBackendServer(t, b)

		task := &config.TaskConfig{
			ID: "task-or", Name: "MyDriveOR", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/my", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
			GDriveScanMode: config.GDriveScanModeFull,
		}
		cfg := Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 4, TimeoutSec: 5, MaxRetries: 0,
			RootMappings: []config.GDriveRootMapping{{
				ID: "r1", LocalPath: "/mount/my", DriveName: "My Drive", FolderPath: "/Root",
			}},
		}
		p := newTestProvider(t, cfg, openTestStore(t))

		isFolderList := func(r recordedReq) bool {
			if r.Path != "/drive/v3/files" {
				return false
			}
			q := r.Query.Get("q")
			return strings.Contains(q, "in parents") && !strings.HasPrefix(q, "name = ")
		}
		isORList := func(r recordedReq) bool {
			return isFolderList(r) && strings.Contains(r.Query.Get("q"), " or ")
		}
		isSingleDirList := func(r recordedReq) bool {
			return isFolderList(r) && strings.HasPrefix(r.Query.Get("q"), "'dir-")
		}

		// 阶段 1：无故障，25 个目录应由动态 OR 批量合并查询
		entries := map[string]bool{}
		summary, err := p.Scan(ctx, task, func(e source.Entry) error {
			entries[e.RelPath] = true
			return nil
		})
		if err != nil {
			t.Fatalf("My Drive 全量扫描失败: %v", err)
		}
		if summary.ListErrors != 0 || summary.ScannedEntries != 2 {
			t.Fatalf("无故障扫描结果异常: %+v entries=%v", summary, entries)
		}
		if !entries["Dir00/ok.mkv"] || !entries["Dir07/lost.mkv"] {
			t.Fatalf("25 个目录中的文件应全部产出: %v", entries)
		}
		reqs1 := b.snapshotRequests()
		phase1Folders := countReq(reqs1, isFolderList)
		phase1OR := countReq(reqs1, isORList)
		phase1Single := countReq(reqs1, isSingleDirList)
		if phase1OR != 1 {
			t.Fatalf("25 个目录应合并为 1 次动态 OR 批量查询，实际 %d（总目录查询 %d）", phase1OR, phase1Folders)
		}
		if phase1Folders != 2 || phase1Single != 0 {
			t.Fatalf("动态 OR 批量应显著降低 /files 请求次数: 总目录查询=%d（期望 root+OR=2），单目录查询=%d", phase1Folders, phase1Single)
		}

		// 阶段 2：注入 dir-07 返回 500，批量失败后应自动拆单重试并隔离坏目录
		b.mu.Lock()
		b.failParents["dir-07"] = http.StatusInternalServerError
		b.mu.Unlock()
		before := len(b.snapshotRequests())
		entries2 := map[string]bool{}
		summary, err = p.Scan(ctx, task, func(e source.Entry) error {
			entries2[e.RelPath] = true
			return nil
		})
		if err != nil {
			t.Fatalf("含单个坏目录的扫描不应整体失败: %v", err)
		}
		if summary.ListErrors != 1 {
			t.Fatalf("单个目录返回 500 应恰好计入 ListErrors=1，实际 %+v", summary)
		}
		if !entries2["Dir00/ok.mkv"] {
			t.Fatalf("批量失败拆单后健康兄弟目录应恢复产出: %v", entries2)
		}
		if entries2["Dir07/lost.mkv"] {
			t.Fatalf("失败目录的文件不应产出: %v", entries2)
		}
		reqs2 := b.snapshotRequests()[before:]
		if countReq(reqs2, isORList) != 1 {
			t.Fatalf("失败前应先尝试 1 次 OR 批量查询，实际 %d", countReq(reqs2, isORList))
		}
		if got := countReq(reqs2, isSingleDirList); got != 25 {
			t.Fatalf("批量失败后应拆分为 25 次单目录重试，实际 %d", got)
		}
	})

	t.Run("multi parent canonical NFC path", func(t *testing.T) {
		b := newDriveBackend()
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"root"}}
		rootChildren := []driveFile{
			{ID: "dir-nfd", Name: "e\u0301z", MimeType: folderMimeType, Parents: []string{"f-root"}},
			{ID: "dir-nfc", Name: "\u00e9a", MimeType: folderMimeType, Parents: []string{"f-root"}},
		}
		for i := range 14 {
			rootChildren = append(rootChildren, driveFile{
				ID: fmt.Sprintf("dir-fill-%02d", i), Name: fmt.Sprintf("Fill%02d", i),
				MimeType: folderMimeType, Parents: []string{"f-root"},
			})
		}
		b.children["f-root"] = rootChildren
		b.children["dir-nfd"] = []driveFile{{
			ID: "file-multi", Name: "movie.mkv", MimeType: "video/x-matroska", Size: "100",
			ModifiedTime: "2024-03-04T05:06:07Z", Parents: []string{"dir-nfd", "dir-nfc"},
		}}
		b.startToken = "tok-my-multi"
		startBackendServer(t, b)

		task := &config.TaskConfig{
			ID: "task-multi", Name: "MyDriveMulti", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/my", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
			GDriveScanMode: config.GDriveScanModeFull,
		}
		cfg := Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 4, TimeoutSec: 5, MaxRetries: 0,
			RootMappings: []config.GDriveRootMapping{{
				ID: "r1", LocalPath: "/mount/my", DriveName: "My Drive", FolderPath: "/Root",
			}},
		}
		p := newTestProvider(t, cfg, openTestStore(t))

		scanRelPaths := func() []string {
			t.Helper()
			var rels []string
			summary, err := p.Scan(ctx, task, func(e source.Entry) error {
				rels = append(rels, e.RelPath)
				return nil
			})
			if err != nil {
				t.Fatalf("多父文件扫描失败: %v", err)
			}
			if summary.ListErrors != 0 {
				t.Fatalf("多父文件扫描不应有列举错误: %+v", summary)
			}
			return rels
		}

		const wantRel = "\u00e9a/movie.mkv" // NFC 规范化后字典序最小（NFD 原串 "e\u0301z" 会错误地排在前面）
		for round := 1; round <= 2; round++ {
			rels := scanRelPaths()
			if len(rels) != 1 || rels[0] != wantRel {
				t.Fatalf("第 %d 轮多父文件应稳定选取 NFC 规范化后字典序最小路径 %q，实际 %v", round, wantRel, rels)
			}
			if strings.Contains(rels[0], "\u0301") {
				t.Fatalf("产出路径应已 NFC 规范化，不得含组合字符: %q", rels[0])
			}
		}
	})
}

func TestIncrementalPermission403DoesNotFalseDeleteAndRateLimit403Retries(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
	b.nodes["f-rate-parent"] = driveFile{ID: "f-rate-parent", Name: "RateFolder", MimeType: folderMimeType, Parents: []string{"f-root"}}
	b.fileErrors["f-forbidden"] = &injectedFileError{Status: http.StatusForbidden, Reason: "permissionDenied"}
	b.fileErrors["f-rate-parent"] = &injectedFileError{Status: http.StatusForbidden, Reason: "rateLimitExceeded", RetryAfter: "1", Remaining: 1}
	b.changes["tok-1"] = changesListResponse{
		NewStartPageToken: "tok-final",
		Changes: []changeItem{
			{FileID: "file-perm", File: &driveFile{ID: "file-perm", Name: "perm.mkv", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"f-forbidden"}}},
			{FileID: "file-rate", File: &driveFile{ID: "file-rate", Name: "rate.mkv", Size: "200", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"f-rate-parent"}}},
		},
	}
	startBackendServer(t, b)

	st := openTestStore(t)
	const taskID = "task-403"
	const srcRoot = "/mount/team/root"
	task := &config.TaskConfig{
		ID: taskID, Name: "Inc403", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		GDriveScanMode: config.GDriveScanModeAuto,
	}
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1",
	}); err != nil {
		t.Fatal(err)
	}
	// 预置 file-perm 的本地索引：若 getFolder 把 403 静默当作「移出子树」，会错误产出 KindDelete
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: taskID, SrcPath: srcRoot + "/Old/perm.mkv", StrmPath: "/dst/Old/perm.strm",
		FileID: "file-perm", LastSeen: time.Now().Unix(),
	}}); err != nil {
		t.Fatal(err)
	}

	p := newTestProvider(t, Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5, MaxRetries: 3,
		RootMappings: []config.GDriveRootMapping{{
			ID: "r1", LocalPath: srcRoot, DriveName: "Team A", FolderPath: "/Root",
		}},
	}, st)

	var entries []source.Entry
	summary, err := p.Scan(ctx, task, func(e source.Entry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		t.Fatalf("增量扫描不应因单条 403 失败整体报错: %v", err)
	}
	if summary.ListErrors != 1 {
		t.Fatalf("403 permissionDenied 必须计入 ListErrors=1，实际 %+v", summary)
	}
	for _, e := range entries {
		if e.Kind == source.KindDelete {
			t.Fatalf("403 permissionDenied 绝不可发出虚假 KindDelete: %+v", e)
		}
	}
	if len(entries) != 1 || entries[0].Kind != source.KindUpsert || entries[0].RelPath != "RateFolder/rate.mkv" || entries[0].FileID != "file-rate" {
		t.Fatalf("限流重试恢复后应仅产出 rate.mkv 的 Upsert，实际 %+v", entries)
	}
	if summary.NextChangeToken != "tok-final" {
		t.Fatalf("增量游标应推进至 tok-final: %+v", summary)
	}
	b.mu.Lock()
	forbiddenHits := b.fileGetHits["f-forbidden"]
	rateHits := b.fileGetHits["f-rate-parent"]
	b.mu.Unlock()
	if forbiddenHits != 1 {
		t.Fatalf("403 permissionDenied 应按 MaxRetries 也不重试，实际命中 %d 次", forbiddenHits)
	}
	if rateHits != 2 {
		t.Fatalf("403 rateLimitExceeded（带 Retry-After）应重试 1 次后成功，实际命中 %d 次", rateHits)
	}
}

func TestIncrementalPreloadsGDriveFoldersAndOverflowFallsBackToFull(t *testing.T) {
	ctx := context.Background()

	t.Run("preload avoids files get for known unchanged parent", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-final",
			Changes: []changeItem{{
				FileID: "file-k",
				File:   &driveFile{ID: "file-k", Name: "ep.mkv", Size: "10", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"f-parent"}},
			}},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const taskID = "task-preload"
		const srcRoot = "/mount/team/root"
		if err := st.SaveGDriveState(ctx, store.GDriveState{
			TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1",
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.ReplaceGDriveFolders(ctx, taskID, map[string]string{"f-parent": "Known/Sub"}); err != nil {
			t.Fatal(err)
		}
		task := &config.TaskConfig{
			ID: taskID, Name: "Preload", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
			GDriveScanMode: config.GDriveScanModeAuto,
		}
		p := pForTest(t, st)

		var entries []source.Entry
		summary, err := p.Scan(ctx, task, func(e source.Entry) error {
			entries = append(entries, e)
			return nil
		})
		if err != nil {
			t.Fatalf("预加载增量扫描失败: %v", err)
		}
		if summary.ListErrors != 0 || summary.FullScan {
			t.Fatalf("应走无错增量扫描: %+v", summary)
		}
		if len(entries) != 1 || entries[0].RelPath != "Known/Sub/ep.mkv" || entries[0].FileID != "file-k" {
			t.Fatalf("已知父目录映射应解析出 Known/Sub/ep.mkv，实际 %+v", entries)
		}
		reqs := b.snapshotRequests()
		if hits := countReq(reqs, func(r recordedReq) bool { return r.Path == "/drive/v3/files/f-parent" }); hits != 0 {
			t.Fatalf("已预加载且未变动的父目录不得触发 GET /files/{parent}，实际 %d 次", hits)
		}
		if hits := countReq(reqs, func(r recordedReq) bool {
			return strings.HasPrefix(r.Path, "/drive/v3/files/")
		}); hits != 0 {
			t.Fatalf("不应发出任何 files.get 请求，实际 %d 次", hits)
		}
	})

	t.Run("overflow pages falls back to full scan", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.children["f-root"] = []driveFile{
			{ID: "file-v", Name: "v.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"f-root"}},
		}
		b.startToken = "full-start-token"
		for i := range maxIncrementalPages {
			b.changes[fmt.Sprintf("tok-%d", i)] = changesListResponse{
				NextPageToken: fmt.Sprintf("tok-%d", i+1),
			}
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const taskID = "task-overflow"
		const srcRoot = "/mount/team/root"
		if err := st.SaveGDriveState(ctx, store.GDriveState{
			TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-0",
		}); err != nil {
			t.Fatal(err)
		}
		task := &config.TaskConfig{
			ID: taskID, Name: "Overflow", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
			GDriveScanMode: config.GDriveScanModeAuto,
		}
		p := pForTest(t, st)

		var entries []source.Entry
		summary, err := p.Scan(ctx, task, func(e source.Entry) error {
			entries = append(entries, e)
			return nil
		})
		if err != nil {
			t.Fatalf("超页增量应自动回退全量扫描，实际失败: %v", err)
		}
		if !summary.FullScan || summary.ScanMode != "full" {
			t.Fatalf("超过 maxIncrementalPages=%d 应回退快速全量: %+v", maxIncrementalPages, summary)
		}
		if summary.NextChangeToken != "full-start-token" {
			t.Fatalf("回退全量后游标应来自 full 起始 token，实际 %q", summary.NextChangeToken)
		}
		if summary.ListErrors != 0 || len(entries) != 1 || entries[0].RelPath != "v.mkv" {
			t.Fatalf("回退全量应产出完整扫描结果: summary=%+v entries=%+v", summary, entries)
		}
		reqs := b.snapshotRequests()
		if got := countReq(reqs, func(r recordedReq) bool { return r.Path == "/drive/v3/changes" }); got != maxIncrementalPages {
			t.Fatalf("溢出前应读取 maxIncrementalPages=%d 页 changes，实际 %d", maxIncrementalPages, got)
		}
	})
}

func TestSharedDriveOverlayTypeChangeDeletesOldStrmAndDetectsCollision(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
	b.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
	b.children["d1"] = []driveFile{
		{ID: "f-to-shortcut", Name: "a.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"d1"}},
		{ID: "f-to-txt", Name: "b.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"d1"}},
		{ID: "f-to-unsafe", Name: "c.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"d1"}},
		{ID: "f-keep", Name: "Keep.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"d1"}},
	}
	b.startToken = "tok-start"
	b.changes["tok-start"] = changesListResponse{
		NewStartPageToken: "tok-end",
		Changes: []changeItem{
			{FileID: "f-to-shortcut", File: &driveFile{
				ID: "f-to-shortcut", Name: "a.mkv", MimeType: shortcutMimeType, Parents: []string{"d1"},
				ShortcutDetails: &shortcutDetails{TargetID: "target-1", TargetMimeType: "video/x-matroska"},
			}},
			{FileID: "f-to-txt", File: &driveFile{
				ID: "f-to-txt", Name: "b.txt", MimeType: "text/plain", Size: "10", Parents: []string{"d1"},
			}},
			{FileID: "f-to-unsafe", File: &driveFile{
				ID: "f-to-unsafe", Name: "bad/name.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"d1"},
			}},
			// 新文件在 overlay 窗口中尝试碰撞已有 Keep.mkv（大小写不同）
			{FileID: "f-collide", File: &driveFile{
				ID: "f-collide", Name: "keep.mkv", MimeType: "video/x-matroska", Size: "200", ModifiedTime: "2024-01-02T00:00:00Z", Parents: []string{"d1"},
			}},
		},
	}
	startBackendServer(t, b)

	st := openTestStore(t)
	const srcRoot = "/mount/team"
	task := &config.TaskConfig{
		ID: "t-overlay-del", Name: "OverlayDel", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		GDriveScanMode: config.GDriveScanModeFull,
	}
	p := newTestProvider(t, Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
		RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: srcRoot, DriveName: "Team A", FolderPath: "/"}},
	}, st)

	var deletes []string
	var upserts []string
	summary, err := p.Scan(ctx, task, func(e source.Entry) error {
		if e.Kind == source.KindDelete {
			deletes = append(deletes, e.SrcPath)
		} else {
			upserts = append(upserts, e.RelPath)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Overlay 全量扫描失败: %v", err)
	}
	wantDel := map[string]bool{
		srcRoot + "/a.mkv": true,
		srcRoot + "/b.mkv": true,
		srcRoot + "/c.mkv": true,
	}
	gotDel := map[string]bool{}
	for _, d := range deletes {
		gotDel[d] = true
	}
	if len(gotDel) != len(wantDel) {
		t.Fatalf("类型/非法名/扩展名变化应发出旧路径 KindDelete: got=%v want=%v", deletes, wantDel)
	}
	for k := range wantDel {
		if !gotDel[k] {
			t.Fatalf("缺少 KindDelete %s (actual=%v)", k, deletes)
		}
	}
	if summary.ListErrors != 1 {
		t.Fatalf("overlay 大小写路径碰撞应计入 ListErrors=1，实际 %d", summary.ListErrors)
	}
	for _, u := range upserts {
		if u == "keep.mkv" {
			t.Fatalf("碰撞的 keep.mkv 不得覆盖已有 Keep.mkv: upserts=%v", upserts)
		}
	}
}

func TestIncrementalMultiParentIntermediateFolderFollowsAllParents(t *testing.T) {
	ctx := context.Background()
	b := newDriveBackend()
	b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"root"}}
	b.children["root"] = []driveFile{b.nodes["f-root"]}
	b.nodes["f-outside"] = driveFile{ID: "f-outside", Name: "Outside", MimeType: folderMimeType, Parents: []string{"other-root"}}
	b.nodes["f-excl"] = driveFile{ID: "f-excl", Name: "SampleDir", MimeType: folderMimeType, Parents: []string{"f-root"}}
	b.nodes["f-valid"] = driveFile{ID: "f-valid", Name: "Movies", MimeType: folderMimeType, Parents: []string{"f-root"}}
	// 中间文件夹 f-mid 拥有 3 个父目录：[根外, 命中排除词, 根内合法目录]（特意把根外放第 0 位、排除放第 1 位、合法放最后）
	b.nodes["f-mid"] = driveFile{ID: "f-mid", Name: "Show", MimeType: folderMimeType, Parents: []string{"f-outside", "f-excl", "f-valid"}}
	b.changes["tok-1"] = changesListResponse{
		NewStartPageToken: "tok-2",
		Changes: []changeItem{
			{FileID: "file-ep", File: &driveFile{
				ID: "file-ep", Name: "ep01.mkv", MimeType: "video/x-matroska",
				Size: "500", ModifiedTime: "2024-05-01T00:00:00Z", Parents: []string{"f-mid"},
			}},
		},
	}
	startBackendServer(t, b)

	st := openTestStore(t)
	const taskID = "t-mp-incr"
	const srcRoot = "/mount/mydrive/root"
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: taskID, DriveID: "", FolderID: "f-root", ChangeToken: "tok-1",
	}); err != nil {
		t.Fatal(err)
	}
	task := &config.TaskConfig{
		ID: taskID, Name: "MultiParentIncr", Enabled: true, SourceType: config.SourceTypeGDrive,
		Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
		Extensions: []string{".mkv"}, MetadataExtensions: []string{".nfo"},
		ExcludeKeywords: []string{"sample"}, GDriveScanMode: config.GDriveScanModeAuto,
	}
	p := newTestProvider(t, Config{
		Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
		RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: srcRoot, DriveName: "", FolderPath: "/Root"}},
	}, st)

	var entries []source.Entry
	summary, err := p.Scan(ctx, task, func(e source.Entry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		t.Fatalf("多父中间目录增量扫描失败: %v", err)
	}
	if summary.ListErrors != 0 || summary.FullScan {
		t.Fatalf("应无错完成增量扫描: %+v", summary)
	}
	if len(entries) != 1 || entries[0].Kind != source.KindUpsert || entries[0].RelPath != "Movies/Show/ep01.mkv" {
		t.Fatalf("应沿合法父链 Movies/Show/ep01.mkv 产出 Upsert 而非误判移出子树: %+v", entries)
	}
}

func TestRound2GDriveRegressionFixes(t *testing.T) {
	ctx := context.Background()

	t.Run("B3_folder_rename_subtree_error_emits_no_old_deletes", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.nodes["f-dir"] = driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}
		b.failParents["f-dir"] = http.StatusInternalServerError
		b.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-2",
			Changes: []changeItem{
				{FileID: "f-dir", File: &driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const taskID = "t-b3"
		const srcRoot = "/mount/team/root"
		if err := st.SaveGDriveState(ctx, store.GDriveState{TaskID: taskID, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		if err := st.ReplaceGDriveFolders(ctx, taskID, map[string]string{"f-dir": "OldDir"}); err != nil {
			t.Fatal(err)
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: taskID, SrcPath: srcRoot + "/OldDir/ep01.mkv", StrmPath: "/dst/OldDir/ep01.strm", FileID: "fid-1"},
		}); err != nil {
			t.Fatal(err)
		}
		task := &config.TaskConfig{
			ID: taskID, Name: "B3", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeAuto,
		}
		var deletes int
		sum, err := pForTest(t, st).Scan(ctx, task, func(e source.Entry) error {
			if e.Kind == source.KindDelete {
				deletes++
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors == 0 {
			t.Fatalf("子树 500 必须计入 ListErrors: %+v", sum)
		}
		if deletes != 0 {
			t.Fatalf("新子树枚举失败时绝不可发出旧子树删除，实际 deletes=%d", deletes)
		}
	})

	t.Run("H4_flat_overlay_folder_rename_recomputes_emitted_descendants", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
		b.nodes["f-dir"] = driveFile{ID: "f-dir", Name: "OldDir", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.children["d1"] = []driveFile{b.nodes["f-dir"]}
		b.children["f-dir"] = []driveFile{
			{ID: "fid-ep", Name: "ep01.mkv", MimeType: "video/x-matroska", Size: "100", ModifiedTime: "2024-01-01T00:00:00Z", Parents: []string{"f-dir"}},
		}
		b.startToken = "tok-start"
		// 窗口期仅发生文件夹改名事件（不含子文件事件）
		b.changes["tok-start"] = changesListResponse{
			NewStartPageToken: "tok-end",
			Changes: []changeItem{
				{FileID: "f-dir", File: &driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"d1"}}},
			},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const srcRoot = "/mount/team"
		task := &config.TaskConfig{
			ID: "t-h4", Name: "H4", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: srcRoot, DriveName: "Team A", FolderPath: "/"}},
		}, st)

		var deletes, upserts []string
		sum, err := p.Scan(ctx, task, func(e source.Entry) error {
			if e.Kind == source.KindDelete {
				deletes = append(deletes, e.SrcPath)
			} else {
				upserts = append(upserts, e.RelPath)
			}
			return nil
		})
		if err != nil || sum.ListErrors != 0 {
			t.Fatalf("H4 扫描失败: sum=%+v err=%v", sum, err)
		}
		if len(deletes) != 1 || deletes[0] != srcRoot+"/OldDir/ep01.mkv" {
			t.Fatalf("文件夹改名 overlay 应删除旧后代路径 OldDir/ep01.mkv，实际 deletes=%v", deletes)
		}
		foundNew := false
		for _, u := range upserts {
			if u == "NewDir/ep01.mkv" {
				foundNew = true
			}
		}
		if !foundNew {
			t.Fatalf("文件夹改名 overlay 应补发新后代路径 NewDir/ep01.mkv，实际 upserts=%v", upserts)
		}
	})

	t.Run("H6_cross_ext_target_strm_collision_sets_list_errors", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
		b.children["d1"] = []driveFile{
			{ID: "f-mkv", Name: "Movie.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"d1"}},
			{ID: "f-mp4", Name: "Movie.mp4", MimeType: "video/mp4", Size: "200", Parents: []string{"d1"}},
		}
		b.startToken = "tok-1"
		b.changes["tok-1"] = changesListResponse{NewStartPageToken: "tok-1"}
		startBackendServer(t, b)

		st := openTestStore(t)
		task := &config.TaskConfig{
			ID: "t-h6", Name: "H6", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/team", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/mount/team", DriveName: "Team A", FolderPath: "/"}},
		}, st)
		var emitted []string
		sum, err := p.Scan(ctx, task, func(e source.Entry) error { emitted = append(emitted, e.RelPath); return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum.DuplicateCollisions != 1 || sum.ListErrors != 0 || len(emitted) != 1 {
			t.Fatalf("Movie.mkv 与 Movie.mp4 共享 Movie.strm 应计入 DuplicateCollisions=1、仅产出一个且不阻断游标(ListErrors=0)，sum=%+v emitted=%v", sum, emitted)
		}
	})

	t.Run("M1_multi_parent_partial_403_fails_closed", func(t *testing.T) {
		b := newDriveBackend()
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"root"}}
		b.children["root"] = []driveFile{b.nodes["f-root"]}
		b.nodes["f-ok"] = driveFile{ID: "f-ok", Name: "Movies", MimeType: folderMimeType, Parents: []string{"f-root"}}
		b.fileErrors["f-403"] = &injectedFileError{Status: http.StatusForbidden, Reason: "permissionDenied"}
		b.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-2",
			Changes: []changeItem{
				{FileID: "fid-1", File: &driveFile{
					ID: "fid-1", Name: "ep.mkv", MimeType: "video/x-matroska", Size: "100",
					Parents: []string{"f-403", "f-ok"},
				}},
			},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		if err := st.SaveGDriveState(ctx, store.GDriveState{TaskID: "t-m1", FolderID: "f-root", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		task := &config.TaskConfig{
			ID: "t-m1", Name: "M1", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/my/root", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeAuto,
		}
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/mount/my/root", DriveName: "", FolderPath: "/Root"}},
		}, st)
		sum, err := p.Scan(ctx, task, func(source.Entry) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors != 1 {
			t.Fatalf("多父含 403 分支必须 fail-closed 计入 ListErrors=1，实际 %+v", sum)
		}
	})

	t.Run("M2_bfs_multi_parent_smaller_path_revokes_larger_path", func(t *testing.T) {
		b := newDriveBackend()
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"root"}}
		b.children["root"] = []driveFile{b.nodes["f-root"]}
		b.nodes["f-z"] = driveFile{ID: "f-z", Name: "Z", MimeType: folderMimeType, Parents: []string{"f-root"}}
		b.nodes["f-a"] = driveFile{ID: "f-a", Name: "A", MimeType: folderMimeType, Parents: []string{"f-root"}}
		b.nodes["f-a-sub"] = driveFile{ID: "f-a-sub", Name: "Sub", MimeType: folderMimeType, Parents: []string{"f-a"}}
		b.children["f-root"] = []driveFile{b.nodes["f-z"], b.nodes["f-a"]}
		// f-z 浅一层先被扫到 -> 先产出 Z/movie.mkv；f-a-sub 深一层后被扫到 -> 产出 A/Sub/movie.mkv 并撤销 Z/movie.mkv
		sharedFile := driveFile{ID: "fid-shared", Name: "movie.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-z", "f-a-sub"}}
		b.children["f-z"] = []driveFile{sharedFile}
		b.children["f-a"] = []driveFile{b.nodes["f-a-sub"]}
		b.children["f-a-sub"] = []driveFile{sharedFile}
		b.startToken = "tok-bfs"
		startBackendServer(t, b)

		st := openTestStore(t)
		const srcRoot = "/mount/my/root"
		task := &config.TaskConfig{
			ID: "t-m2", Name: "M2", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 1, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: srcRoot, DriveName: "", FolderPath: "/Root"}},
		}, st)
		active := map[string]bool{}
		sum, err := p.Scan(ctx, task, func(e source.Entry) error {
			if e.Kind == source.KindDelete {
				delete(active, e.SrcPath)
			} else {
				active[e.SrcPath] = true
			}
			return nil
		})
		if err != nil || sum.ListErrors != 0 {
			t.Fatalf("M2 BFS 失败: sum=%+v err=%v", sum, err)
		}
		if len(active) != 1 || !active[srcRoot+"/A/Sub/movie.mkv"] {
			t.Fatalf("BFS 多父文件应仅保留字典序最小规范路径 A/Sub/movie.mkv，实际 active=%v", active)
		}
	})

	t.Run("B2_duplicate_named_folders_blocked_in_flat_and_incremental", func(t *testing.T) {
		// 1) 全量扁平扫描中同级同名文件夹必须触发碰撞 ListErrors，禁止双目录静默共用路径
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
		b.nodes["f-a"] = driveFile{ID: "f-a", Name: "Show", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.nodes["f-b"] = driveFile{ID: "f-b", Name: "Show", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.children["d1"] = []driveFile{b.nodes["f-a"], b.nodes["f-b"]}
		b.children["f-a"] = []driveFile{{ID: "file-a", Name: "a.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-a"}}}
		b.children["f-b"] = []driveFile{{ID: "file-b", Name: "b.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-b"}}}
		b.startToken = "tok-dup"
		b.changes["tok-dup"] = changesListResponse{NewStartPageToken: "tok-dup"}
		startBackendServer(t, b)

		st := openTestStore(t)
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/mount/team", DriveName: "Team A", FolderPath: "/"}},
		}, st)
		task := &config.TaskConfig{
			ID: "t-b2-flat", Name: "B2Flat", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/team", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		sum, err := p.Scan(ctx, task, func(source.Entry) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors == 0 {
			t.Fatalf("同级同名文件夹 f-a/f-b 必须触发 ListErrors 阻断游标与 GC: %+v", sum)
		}

		// 2) 增量扫描遇到存量歧义同名文件夹时，删除 f-a 必须中止前缀删除，保护兄弟目录 f-b
		b2 := newDriveBackend()
		b2.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b2.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b2.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-2",
			Changes:           []changeItem{{FileID: "f-a", Removed: true}},
		}
		startBackendServer(t, b2)

		st2 := openTestStore(t)
		const tid = "t-b2-incr"
		const srcRoot = "/mount/team/root"
		if err := st2.SaveGDriveState(ctx, store.GDriveState{TaskID: tid, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		if err := st2.ReplaceGDriveFolders(ctx, tid, map[string]string{"f-a": "Show", "f-b": "Show"}); err != nil {
			t.Fatal(err)
		}
		if err := st2.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: tid, SrcPath: srcRoot + "/Show/a.mkv", StrmPath: "/dst/Show/a.strm", FileID: "file-a"},
			{TaskID: tid, SrcPath: srcRoot + "/Show/b.mkv", StrmPath: "/dst/Show/b.strm", FileID: "file-b"},
		}); err != nil {
			t.Fatal(err)
		}
		var deletes int
		sum2, err := pForTest(t, st2).Scan(ctx, &config.TaskConfig{
			ID: tid, Name: "B2Incr", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeAuto,
		}, func(e source.Entry) error {
			if e.Kind == source.KindDelete {
				deletes++
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum2.ListErrors == 0 || deletes != 0 {
			t.Fatalf("存量同名目录歧义必须中止前缀删除并计 ListErrors: sum=%+v deletes=%d", sum2, deletes)
		}

		// 3) 增量扫描仅收到普通文件变更（无目录删除/改名）时，若存量 gdrive_folders 已存在大小写或 Unicode 同名目录，
		// 也必须在加载目录归属表时立刻计入 ListErrors 执行 fail-closed（修复第四轮 B2）
		b3 := newDriveBackend()
		b3.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b3.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b3.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-2",
			Changes: []changeItem{
				{FileID: "fid-new", File: &driveFile{ID: "fid-new", Name: "ep.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-ok"}}},
			},
		}
		startBackendServer(t, b3)

		st3 := openTestStore(t)
		const tid3 = "t-b2-incr-fileonly"
		if err := st3.SaveGDriveState(ctx, store.GDriveState{TaskID: tid3, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		if err := st3.ReplaceGDriveFolders(ctx, tid3, map[string]string{
			"f-ok": "Clean",
			"f-u1": "Σhow",
			"f-u2": "ςhow",
		}); err != nil {
			t.Fatal(err)
		}
		sum3, err := pForTest(t, st3).Scan(ctx, &config.TaskConfig{
			ID: tid3, Name: "B2FileOnly", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeAuto,
		}, func(source.Entry) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum3.ListErrors == 0 {
			t.Fatalf("仅普通文件变更时遇到存量 Unicode Case Folding (Σ/ς) 同名目录歧义也必须计入 ListErrors 执行 fail-closed: sum=%+v", sum3)
		}

		// 4) 全量扁平扫描检测 Unicode Case Folding 文件碰撞 (ﬀ.mkv vs FF.mp4) 与目录碰撞 (Σ vs ς)
		b4 := newDriveBackend()
		b4.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b4.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
		b4.nodes["f-s1"] = driveFile{ID: "f-s1", Name: "Σ", MimeType: folderMimeType, Parents: []string{"d1"}}
		b4.nodes["f-s2"] = driveFile{ID: "f-s2", Name: "ς", MimeType: folderMimeType, Parents: []string{"d1"}}
		b4.children["d1"] = []driveFile{
			b4.nodes["f-s1"],
			b4.nodes["f-s2"],
			{ID: "fid-lig1", Name: "ﬀ.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"d1"}},
			{ID: "fid-lig2", Name: "FF.mp4", MimeType: "video/mp4", Size: "100", Parents: []string{"d1"}},
		}
		b4.startToken = "tok-fold"
		startBackendServer(t, b4)

		st4 := openTestStore(t)
		p4 := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/mount/team", DriveName: "Team A", FolderPath: "/"}},
		}, st4)
		sum4, err := p4.Scan(ctx, &config.TaskConfig{
			ID: "t-h3-fold-flat", Name: "H3FoldFlat", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/mount/team", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, GDriveScanMode: config.GDriveScanModeFull,
		}, func(source.Entry) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum4.ListErrors < 1 || sum4.DuplicateCollisions < 1 {
			t.Fatalf("扁平扫描应检测 Σ/ς 目录碰撞（ListErrors>=1 熔断）与 ﬀ.mkv/FF.mp4 文件重复碰撞（DuplicateCollisions>=1），实际 sum=%+v", sum4)
		}
	})

	t.Run("H2_flat_overlay_enumerates_folder_moved_in_from_outside", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["d1"] = driveFile{ID: "d1", Name: "Team A", MimeType: folderMimeType}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.nodes["f-outside-root"] = driveFile{ID: "f-outside-root", Name: "Outside", MimeType: folderMimeType, Parents: []string{"d1"}}
		// Step 1/2 时 f-moved 位于 Outside（监控根之外），扁平扫描会丢弃其下文件
		b.nodes["f-moved"] = driveFile{ID: "f-moved", Name: "MovedIn", MimeType: folderMimeType, Parents: []string{"f-outside-root"}}
		b.children["d1"] = []driveFile{b.nodes["f-root"], b.nodes["f-outside-root"]}
		b.children["f-outside-root"] = []driveFile{b.nodes["f-moved"]}
		b.children["f-moved"] = []driveFile{
			{ID: "fid-in", Name: "ep.mkv", MimeType: "video/x-matroska", Size: "123", Parents: []string{"f-moved"}},
		}
		// 构造 200 个子目录使非根 /Root 走路径 A 扁平扫描（同时验证 L2 200 阈值！）
		rootChildren := make([]driveFile, 0, flatSubtreeFolderThreshold)
		for i := range flatSubtreeFolderThreshold {
			id := fmt.Sprintf("f-sub-%03d", i)
			f := driveFile{ID: id, Name: fmt.Sprintf("D%03d", i), MimeType: folderMimeType, Parents: []string{"f-root"}}
			b.nodes[id] = f
			rootChildren = append(rootChildren, f)
		}
		b.children["f-root"] = rootChildren
		b.startToken = "tok-s"
		// Overlay 窗口期仅有文件夹 f-moved 移入 f-root 的事件（无子文件事件）
		b.changes["tok-s"] = changesListResponse{
			NewStartPageToken: "tok-e",
			Changes: []changeItem{
				{FileID: "f-moved", File: &driveFile{ID: "f-moved", Name: "MovedIn", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const srcRoot = "/mount/team/root"
		task := &config.TaskConfig{
			ID: "t-h2-movein", Name: "H2MoveIn", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		p := pForTest(t, st)
		var upserts []string
		sum, err := p.Scan(ctx, task, func(e source.Entry) error {
			if e.Kind == source.KindUpsert {
				upserts = append(upserts, e.RelPath)
			}
			return nil
		})
		if err != nil || sum.ListErrors != 0 {
			t.Fatalf("H2 移入子树扫描失败: sum=%+v err=%v", sum, err)
		}
		foundMoved := false
		for _, u := range upserts {
			if u == "MovedIn/ep.mkv" {
				foundMoved = true
			}
		}
		if !foundMoved {
			t.Fatalf("从范围外移入的子树后代 MovedIn/ep.mkv 必须在 overlay 中补齐，实际 upserts=%v", upserts)
		}
	})

	t.Run("H3_H4_incremental_rename_collision_precheck_aborts_old_deletes", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "d1", Name: "Team A"}}
		b.nodes["f-root"] = driveFile{ID: "f-root", Name: "Root", MimeType: folderMimeType, Parents: []string{"d1"}}
		b.nodes["f-dir"] = driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}
		b.children["f-dir"] = []driveFile{
			{ID: "fid-1", Name: "Movie.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-dir"}},
		}
		b.changes["tok-1"] = changesListResponse{
			NewStartPageToken: "tok-2",
			Changes: []changeItem{
				{FileID: "f-dir", File: &driveFile{ID: "f-dir", Name: "NewDir", MimeType: folderMimeType, Parents: []string{"f-root"}}},
			},
		}
		startBackendServer(t, b)

		st := openTestStore(t)
		const tid = "t-h4-rename"
		const srcRoot = "/mount/team/root"
		dstDir := filepath.Join(t.TempDir(), "strm")
		if err := st.SaveGDriveState(ctx, store.GDriveState{TaskID: tid, DriveID: "d1", FolderID: "f-root", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		if err := st.ReplaceGDriveFolders(ctx, tid, map[string]string{"f-dir": "OldDir"}); err != nil {
			t.Fatal(err)
		}
		// 存量库中已有大小写不同路径 newdir/movie.strm 归属于另一个存活视频 fid-other
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: tid, SrcPath: srcRoot + "/OldDir/Movie.mkv", StrmPath: filepath.Join(dstDir, "OldDir/Movie.strm"), FileID: "fid-1"},
			{TaskID: tid, SrcPath: srcRoot + "/newdir/movie.mp4", StrmPath: filepath.Join(dstDir, "newdir/movie.strm"), FileID: "fid-other"},
		}); err != nil {
			t.Fatal(err)
		}
		var deletes, upserts int
		sum, err := pForTest(t, st).Scan(ctx, &config.TaskConfig{
			ID: tid, Name: "H4Rename", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: srcRoot, Dst: dstDir, Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, GDriveScanMode: config.GDriveScanModeAuto,
		}, func(e source.Entry) error {
			if e.Kind == source.KindDelete {
				deletes++
			} else {
				upserts++
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors == 0 || deletes != 0 || upserts != 0 {
			t.Fatalf("改名新子树存在大小写目标碰撞时必须整组中止且零旧删除，sum=%+v deletes=%d upserts=%d", sum, deletes, upserts)
		}
	})
}

func TestSharedDriveSubtreeParallelORBatchAndHugeRootParallelFiles(t *testing.T) {
	ctx := context.Background()

	t.Run("high_concurrency_subtree_skips_serial_flat_and_picks_deterministic_dup_winner", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "sd-big", Name: "DaoBi"}}
		b.nodes["sd-big"] = driveFile{ID: "sd-big", Name: "DaoBi", MimeType: folderMimeType}
		b.nodes["f-media"] = driveFile{ID: "f-media", Name: "Media-A", MimeType: folderMimeType, Parents: []string{"sd-big"}}
		b.nodes["f-unrelated"] = driveFile{ID: "f-unrelated", Name: "Unrelated", MimeType: folderMimeType, Parents: []string{"sd-big"}}
		b.children["sd-big"] = []driveFile{b.nodes["f-media"], b.nodes["f-unrelated"]}
		b.nodes["f-show"] = driveFile{ID: "f-show", Name: "Show", MimeType: folderMimeType, Parents: []string{"f-media"}}
		b.children["f-media"] = []driveFile{b.nodes["f-show"]}
		// 故意乱序放入同基名 .mp4 / .mkv 及重复 .mkv，验证确定性胜出者且 ListErrors == 0
		b.children["f-show"] = []driveFile{
			{ID: "fid-z-mp4", Name: "ep01.mp4", MimeType: "video/mp4", Size: "200", Parents: []string{"f-show"}},
			{ID: "fid-b-mkv", Name: "ep01.mkv", MimeType: "video/x-matroska", Size: "300", Parents: []string{"f-show"}},
			{ID: "fid-a-mkv", Name: "ep01.mkv", MimeType: "video/x-matroska", Size: "300", Parents: []string{"f-show"}},
			{ID: "fid-ok", Name: "ep02.mkv", MimeType: "video/x-matroska", Size: "400", Parents: []string{"f-show"}},
		}
		b.children["f-unrelated"] = []driveFile{
			{ID: "fid-outside", Name: "outside.mkv", MimeType: "video/x-matroska", Size: "100", Parents: []string{"f-unrelated"}},
		}
		b.startToken = "tok-subtree-start"
		startBackendServer(t, b)

		st := openTestStore(t)
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 8, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/rclone/DaoBi/Media-A", DriveName: "DaoBi", FolderPath: "/Media-A"}},
		}, st)
		task := &config.TaskConfig{
			ID: "t-sub-par", Name: "SubPar", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/rclone/DaoBi/Media-A", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		got := map[string]string{}
		sum, err := p.Scan(ctx, task, func(e source.Entry) error {
			got[e.RelPath] = e.FileID
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors != 0 || sum.DuplicateCollisions != 2 || sum.NextChangeToken != "tok-subtree-start" {
			t.Fatalf("高并发非根子树应无阻塞错误、精确记录 2 处重名碰撞并保留起始游标: sum=%+v", sum)
		}
		if len(got) != 2 || got["Show/ep01.mkv"] != "fid-a-mkv" || got["Show/ep02.mkv"] != "fid-ok" {
			t.Fatalf("应按 (collKey, RelPath, FileID) 确定性选出 fid-a-mkv 且不包含外部目录文件: got=%v", got)
		}
		// 绝不可发起全盘扁平查询（mimeType != folder）
		for _, r := range requestsByPath(b.snapshotRequests(), "/drive/v3/files") {
			q := r.Query.Get("q")
			if q == fmt.Sprintf("mimeType != '%s' and trashed = false", folderMimeType) {
				t.Fatalf("高并发非根子树不应回退到单流串行全盘扁平文件拉取: q=%s", q)
			}
		}
	})

	t.Run("huge_shared_root_switches_step2_to_parallel_or_batch_files", func(t *testing.T) {
		origThreshold := flatMaxFoldersForSerialFiles
		flatMaxFoldersForSerialFiles = 4
		t.Cleanup(func() { flatMaxFoldersForSerialFiles = origThreshold })

		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "sd-huge", Name: "HugeRoot"}}
		b.nodes["sd-huge"] = driveFile{ID: "sd-huge", Name: "HugeRoot", MimeType: folderMimeType}
		for i := range 6 {
			fid := fmt.Sprintf("dir-%02d", i)
			f := driveFile{ID: fid, Name: fmt.Sprintf("D%02d", i), MimeType: folderMimeType, Parents: []string{"sd-huge"}}
			b.nodes[fid] = f
			b.children["sd-huge"] = append(b.children["sd-huge"], f)
			b.children[fid] = []driveFile{
				{ID: fmt.Sprintf("vid-%02d", i), Name: "movie.mkv", MimeType: "video/x-matroska", Size: "500", Parents: []string{fid}},
			}
		}
		b.startToken = "tok-huge-start"
		startBackendServer(t, b)

		st := openTestStore(t)
		p := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 4, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/rclone/HugeRoot", DriveName: "HugeRoot", FolderPath: "/"}},
		}, st)
		task := &config.TaskConfig{
			ID: "t-huge-root", Name: "HugeRoot", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/rclone/HugeRoot", Dst: filepath.Join(t.TempDir(), "strm"), Mode: config.ModeLocal,
			Extensions: []string{".mkv"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		var count int
		sum, err := p.Scan(ctx, task, func(source.Entry) error { count++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		if sum.ListErrors != 0 || count != 6 || sum.NextChangeToken != "tok-huge-start" {
			t.Fatalf("超大共享盘根目录并行文件拉取异常: sum=%+v count=%d", sum, count)
		}
		var sawParallelFilesOnly bool
		for _, r := range requestsByPath(b.snapshotRequests(), "/drive/v3/files") {
			q := r.Query.Get("q")
			if q == fmt.Sprintf("mimeType != '%s' and trashed = false", folderMimeType) {
				t.Fatalf("超过阈值的大根目录 Step 2 不应走单流串行全盘拉取: q=%s", q)
			}
			if strings.Contains(q, "in parents") && strings.Contains(q, fmt.Sprintf("mimeType != '%s'", folderMimeType)) {
				sawParallelFilesOnly = true
			}
		}
		if !sawParallelFilesOnly {
			t.Fatal("超大共享盘根目录 Step 2 应走带 mimeType != folder 的并行 OR 批量查询")
		}
	})

	t.Run("min_file_size_and_sync_metadata_filtered_before_collision_and_pagination_drift_deduped", func(t *testing.T) {
		b := newDriveBackend()
		b.drives = []SharedDrive{{ID: "sd-flt", Name: "FilterDrive"}}
		b.nodes["sd-flt"] = driveFile{ID: "sd-flt", Name: "FilterDrive", MimeType: folderMimeType}
		b.nodes["f-sub"] = driveFile{ID: "f-sub", Name: "Movies", MimeType: folderMimeType, Parents: []string{"sd-flt"}}
		b.children["sd-flt"] = []driveFile{b.nodes["f-sub"]}
		// 10KB 样本 Movie.mkv 排在 4GB Movie.mp4 前面；另有两份重名 .nfo（SyncMetadata=false 应直接忽略）
		// 以及跨页漂移重复返回的同一个 fileID（fid-drift）
		b.children["f-sub"] = []driveFile{
			{ID: "fid-tiny", Name: "Movie.mkv", MimeType: "video/x-matroska", Size: "10240", Parents: []string{"f-sub"}},
			{ID: "fid-valid", Name: "Movie.mp4", MimeType: "video/mp4", Size: "4294967296", Parents: []string{"f-sub"}},
			{ID: "fid-nfo-1", Name: "Movie.nfo", MimeType: "application/xml", Size: "100", Parents: []string{"f-sub"}},
			{ID: "fid-nfo-2", Name: "movie.nfo", MimeType: "application/xml", Size: "100", Parents: []string{"f-sub"}},
			{ID: "fid-drift", Name: "Unique.mkv", MimeType: "video/x-matroska", Size: "104857600", Parents: []string{"f-sub"}},
			{ID: "fid-drift", Name: "Unique.mkv", MimeType: "video/x-matroska", Size: "104857600", Parents: []string{"f-sub"}},
		}
		b.startToken = "tok-flt"
		startBackendServer(t, b)

		// 1) 高并发非根子树（并行 OR BFS 路径）
		st1 := openTestStore(t)
		p1 := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 8, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/rclone/FilterDrive/Movies", DriveName: "FilterDrive", FolderPath: "/Movies"}},
		}, st1)
		task1 := &config.TaskConfig{
			ID: "t-flt-bfs", Name: "FilterBFS", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/rclone/FilterDrive/Movies", Dst: filepath.Join(t.TempDir(), "strm1"), Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, MinFileSize: "50MB", SyncMetadata: false,
			MetadataExtensions: []string{".nfo"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		var got1 []string
		sum1, err := p1.Scan(ctx, task1, func(e source.Entry) error {
			got1 = append(got1, e.RelPath+":"+e.FileID)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum1.ListErrors != 0 || sum1.DuplicateCollisions != 0 || len(got1) != 2 {
			t.Fatalf("MinFileSize/SyncMetadata 过滤与跨页同 FileID 去重异常: sum=%+v got=%v", sum1, got1)
		}
		if got1[0] != "Movie.mp4:fid-valid" || got1[1] != "Unique.mkv:fid-drift" {
			t.Fatalf("有效 4GB Movie.mp4 必须胜出且 fid-drift 仅产出一次: got=%v", got1)
		}

		// 2) 中小共享盘根目录（scanFullSharedFlat Step 2 路径）同样必须按确定性规则选主，不因返回顺序漂移
		b.children["f-sub"] = []driveFile{
			{ID: "fid-z-mp4", Name: "Tie.mp4", MimeType: "video/mp4", Size: "104857600", Parents: []string{"f-sub"}},
			{ID: "fid-a-mkv", Name: "Tie.mkv", MimeType: "video/x-matroska", Size: "104857600", Parents: []string{"f-sub"}},
			{ID: "fid-tiny", Name: "Movie.mkv", MimeType: "video/x-matroska", Size: "10240", Parents: []string{"f-sub"}},
			{ID: "fid-valid", Name: "Movie.mp4", MimeType: "video/mp4", Size: "4294967296", Parents: []string{"f-sub"}},
		}
		st2 := openTestStore(t)
		p2 := newTestProvider(t, Config{
			Enabled: true, ClientID: "cid", ClientSecret: "sec", ParallelWorkers: 2, TimeoutSec: 5,
			RootMappings: []config.GDriveRootMapping{{ID: "r1", LocalPath: "/rclone/FilterDrive", DriveName: "FilterDrive", FolderPath: "/"}},
		}, st2)
		task2 := &config.TaskConfig{
			ID: "t-flt-flat", Name: "FilterFlat", Enabled: true, SourceType: config.SourceTypeGDrive,
			Src: "/rclone/FilterDrive", Dst: filepath.Join(t.TempDir(), "strm2"), Mode: config.ModeLocal,
			Extensions: []string{".mkv", ".mp4"}, MinFileSize: "50MB", SyncMetadata: false,
			MetadataExtensions: []string{".nfo"}, GDriveScanMode: config.GDriveScanModeFull,
		}
		var got2 []string
		sum2, err := p2.Scan(ctx, task2, func(e source.Entry) error {
			got2 = append(got2, e.RelPath+":"+e.FileID)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum2.ListErrors != 0 || sum2.DuplicateCollisions != 1 || len(got2) != 2 {
			t.Fatalf("扁平扫描 Step 2 过滤与确定性选主异常: sum=%+v got=%v", sum2, got2)
		}
		if got2[0] != "Movies/Movie.mp4:fid-valid" || got2[1] != "Movies/Tie.mkv:fid-a-mkv" {
			t.Fatalf("扁平扫描 Step 2 应确定性选出 Tie.mkv(fid-a-mkv) 与有效 Movie.mp4: got=%v", got2)
		}
	})
}

func TestGDriveMetadataBlacklistAppliedBeforeCollision(t *testing.T) {
	task := &config.TaskConfig{
		ID:                 "t-gd-bl",
		Name:               "GDriveBlacklist",
		Enabled:            true,
		SourceType:         config.SourceTypeGDrive,
		Src:                "/mnt/rclone/media",
		Dst:                filepath.Join(t.TempDir(), "dst"),
		Extensions:         []string{".mkv"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
		MetadataBlacklist:  []string{"ss"},
	}
	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.ActiveCompanionExtensions(), nil)

	// Movie.ss.nfo 命中黑名单 ss，必须在碰撞判定前被直接过滤；Movie.ß.nfo 未命中黑名单应正常产出
	if _, ok := buildDriveEntryNormalized(task, driveFile{ID: "fid-ss", Name: "Movie.ss.nfo", Size: "120"}, "Movies", videoExts, metaExts); ok {
		t.Fatal("命中 MetadataBlacklist 的伴生文件不应产出候选条目")
	}
	entry, ok := buildDriveEntryNormalized(task, driveFile{ID: "fid-sharp-s", Name: "Movie.ß.nfo", Size: "120"}, "Movies", videoExts, metaExts)
	if !ok || !entry.IsMetadata || entry.FileID != "fid-sharp-s" {
		t.Fatalf("未命中黑名单的 Movie.ß.nfo 应正常产出: ok=%v entry=%+v", ok, entry)
	}
}
