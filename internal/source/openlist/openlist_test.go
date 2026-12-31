package openlist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func listOK(w http.ResponseWriter, content []map[string]any, total int, provider string) {
	if content == nil {
		content = []map[string]any{}
	}
	writeJSON(w, map[string]any{
		"code":    200,
		"message": "success",
		"data": map[string]any{
			"content":  content,
			"total":    total,
			"provider": provider,
		},
	})
}

func fileItem(name string, size int64, mod string) map[string]any {
	return map[string]any{
		"name":     name,
		"size":     size,
		"is_dir":   false,
		"modified": mod,
	}
}

func dirItem(name string) map[string]any {
	return map[string]any{
		"name":   name,
		"size":   0,
		"is_dir": true,
	}
}

func TestTokenAuthRawHeader(t *testing.T) {
	var (
		mu    sync.Mutex
		auths []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.URL.Path != "/api/me" {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, map[string]any{
			"code":    200,
			"message": "success",
			"data":    map[string]any{"username": "admin"},
		})
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Endpoint: srv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    "raw-token-123",
	}, nil)
	username, err := p.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping 失败: %v", err)
	}
	if username != "admin" {
		t.Fatalf("username = %q, want admin", username)
	}
	mu.Lock()
	if len(auths) != 1 || auths[0] != "raw-token-123" {
		t.Fatalf("Authorization 头 = %v, want 原始令牌 raw-token-123（无 Bearer 前缀）", auths)
	}
	mu.Unlock()

	// 用户误填 Bearer 前缀时应剥离后仍发原始令牌。
	p.UpdateConfig(Config{
		Endpoint: srv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    "Bearer raw-token-456",
	})
	if _, err := p.Ping(context.Background()); err != nil {
		t.Fatalf("Ping 失败: %v", err)
	}
	mu.Lock()
	if len(auths) != 2 || auths[1] != "raw-token-456" {
		t.Fatalf("剥离 Bearer 后 Authorization = %v, want raw-token-456", auths)
	}
	mu.Unlock()
}

func TestPasswordLoginAndJWTRefreshSingleFlight(t *testing.T) {
	var (
		loginCount  atomic.Int32
		expiredHits atomic.Int32
		badBody     atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/login":
			var raw map[string]json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				badBody.Store(true)
			}
			if _, ok := raw["username"]; !ok {
				badBody.Store(true)
			}
			if _, ok := raw["password"]; !ok {
				badBody.Store(true)
			}
			for k := range raw {
				if k != "username" && k != "password" {
					badBody.Store(true)
				}
			}
			n := loginCount.Add(1)
			writeJSON(w, map[string]any{
				"code":    200,
				"message": "success",
				"data":    map[string]any{"token": "jwt-" + strconv.Itoa(int(n))},
			})
		case "/api/fs/list":
			auth := r.Header.Get("Authorization")
			if strings.HasPrefix(auth, "Bearer ") {
				t.Errorf("Authorization 不应带 Bearer 前缀: %q", auth)
			}
			var req fsListRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if auth == "jwt-1" && req.Path != "/root" {
				// 延迟响应，令多个工作协程同时携带过期令牌收到 401，验证单飞刷新。
				time.Sleep(20 * time.Millisecond)
				expiredHits.Add(1)
				writeJSON(w, map[string]any{"code": 401, "message": "token is expired"})
				return
			}
			if auth != "jwt-1" && auth != "jwt-2" {
				writeJSON(w, map[string]any{"code": 401, "message": "unauthorized"})
				return
			}
			if req.Path == "/root" {
				listOK(w, []map[string]any{
					dirItem("D1"), dirItem("D2"), dirItem("D3"), dirItem("D4"),
				}, 4, "115")
				return
			}
			listOK(w, []map[string]any{
				fileItem("video-"+strings.TrimPrefix(req.Path, "/root/")+".mkv", 100, "2024-01-02T03:04:05Z"),
			}, 1, "115")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypePassword,
		Username:        "admin",
		Password:        "super-secret-password",
		ParallelWorkers: 4,
		PerPage:         100,
		MaxRetries:      0,
		RootMappings: []config.OpenListRootMapping{
			{LocalPath: "/ol", RemotePath: "/root"},
		},
	}, nil)

	task := &config.TaskConfig{
		ID:         "t-pass",
		Name:       "t-pass",
		Enabled:    true,
		SourceType: config.SourceTypeOpenList,
		Src:        "/ol",
	}
	var count int64
	summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		count += int64(len(b.Entries))
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	if badBody.Load() {
		t.Fatal("登录请求 JSON 必须使用小写字段 username/password")
	}
	if got := loginCount.Load(); got != 2 {
		t.Fatalf("login 次数 = %d, want 2（首次登录 + 过期后单飞重登一次）", got)
	}
	if expiredHits.Load() < 1 {
		t.Fatalf("应至少有一次目录请求携带过期令牌收到 401，实际 %d", expiredHits.Load())
	}
	if count != 4 || summary.ScannedEntries != 4 || summary.ListErrors != 0 {
		t.Fatalf("扫描结果异常: count=%d summary=%+v", count, summary)
	}

	// 登录失败错误不得泄露密码明文。
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"code": 400, "message": "invalid credentials"})
	}))
	defer badSrv.Close()
	badP := NewProvider(Config{
		Endpoint: badSrv.URL,
		AuthType: config.DirectAuthTypePassword,
		Username: "admin",
		Password: "leak-check-password-xyz",
		MaxRetries: 0,
	}, nil)
	if _, err := badP.Ping(context.Background()); err == nil {
		t.Fatal("登录失败应返回错误")
	} else if strings.Contains(err.Error(), "leak-check-password-xyz") {
		t.Fatalf("错误信息泄露了密码: %v", err)
	}
}

func TestBoundedParallelBFSPaginationPruningAndTraversal(t *testing.T) {
	tree := map[string][]map[string]any{
		"/115": {
			dirItem("Movies"),
			dirItem("TV"),
			dirItem("@eaDir"),
			dirItem("Bad"),
			fileItem("../evil.mkv", 10, "2024-01-02T03:04:05Z"),
		},
		"/115/Movies": {
			fileItem("a.mkv", 100, "2024-01-02T03:04:05Z"),
			fileItem("a.nfo", 20, "2024-01-02T03:04:05Z"),
			dirItem("Season 1"),
			fileItem("b.mkv", 200, "2024-01-02T03:04:05Z"),
			fileItem("b.nfo", 21, "2024-01-02T03:04:05Z"),
		},
		"/115/Movies/Season 1": {
			fileItem("e01.mkv", 300, "2024-01-02T03:04:05Z"),
			fileItem("e01.srt", 30, "2024-01-02T03:04:05Z"),
		},
		"/115/TV": {
			fileItem("t.mkv", 400, "2024-01-02T03:04:05Z"),
		},
		"/115/Bad": {
			fileItem("bad/name.mkv", 50, "2024-01-02T03:04:05Z"),
			fileItem("fine.mkv", 60, "2024-01-02T03:04:05Z"),
		},
		"/115/@eaDir": {
			fileItem("hidden.mkv", 70, "2024-01-02T03:04:05Z"),
		},
	}
	// 模拟服务端忽略 per_page=0 强制分页。
	forcedPage := map[string]int{"/115/Movies": 2}

	var (
		mu             sync.Mutex
		requested      = map[string]int{}
		movieRequests  []fsListRequest
		inFlight       atomic.Int32
		maxConcurrency atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/fs/list" {
			http.NotFound(w, r)
			return
		}
		cur := inFlight.Add(1)
		for {
			old := maxConcurrency.Load()
			if cur <= old || maxConcurrency.CompareAndSwap(old, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		var req fsListRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		requested[req.Path]++
		if req.Path == "/115/Movies" {
			movieRequests = append(movieRequests, req)
		}
		mu.Unlock()
		time.Sleep(8 * time.Millisecond) // 制造并发窗口

		items := tree[req.Path]
		pageSize := req.PerPage
		if ps, ok := forcedPage[req.Path]; ok {
			pageSize = ps
		}
		if pageSize <= 0 {
			pageSize = len(items)
			if pageSize == 0 {
				pageSize = 1
			}
		}
		page := req.Page
		if page < 1 {
			page = 1
		}
		start := (page - 1) * pageSize
		content := []map[string]any{}
		if start < len(items) {
			end := min(start+pageSize, len(items))
			content = append(content, items[start:end]...)
		}
		listOK(w, content, len(items), "115")
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypeToken,
		Token:           "tok",
		PerPage:         0,
		ParallelWorkers: 3,
		MaxRetries:      2,
		RootMappings: []config.OpenListRootMapping{
			{LocalPath: "/openlist", RemotePath: "/115"},
		},
	}, nil)

	task := &config.TaskConfig{
		ID:                 "t-bfs",
		Name:               "t-bfs",
		Enabled:            true,
		SourceType:         config.SourceTypeOpenList,
		Src:                "/openlist",
		Extensions:         config.DefaultVideoExtensions,
		MetadataExtensions: config.DefaultMetadataExtensions,
		SyncMetadata:       true,
		SubtitleExtensions: config.DefaultSubtitleExtensions,
		SyncSubtitles:      true,
		ExcludeKeywords:    []string{"@eaDir"},
	}

	var batches []source.DirBatch
	summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		batches = append(batches, b)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	if summary.ListErrors != 2 {
		t.Fatalf("ListErrors = %d, want 2（两个非法名称条目）", summary.ListErrors)
	}

	entries := map[string]source.Entry{}
	for _, b := range batches {
		for _, e := range b.Entries {
			if _, dup := entries[e.RelPath]; dup {
				t.Fatalf("重复产出条目: %s", e.RelPath)
			}
			entries[e.RelPath] = e
		}
	}
	wantRel := []string{
		"Movies/a.mkv", "Movies/a.nfo",
		"Movies/b.mkv", "Movies/b.nfo",
		"Movies/Season 1/e01.mkv", "Movies/Season 1/e01.srt",
		"TV/t.mkv",
		"Bad/fine.mkv",
	}
	if len(entries) != len(wantRel) || summary.ScannedEntries != int64(len(wantRel)) {
		t.Fatalf("条目数 = %d (summary=%d), want %d; got=%v", len(entries), summary.ScannedEntries, len(wantRel), entries)
	}
	for _, rel := range wantRel {
		if _, ok := entries[rel]; !ok {
			t.Fatalf("缺少条目 %s；实际: %v", rel, entries)
		}
	}
	if _, leaked := entries["Movies/../evil.mkv"]; leaked {
		t.Fatal("路径穿越名称不应产出")
	}
	aMkv := entries["Movies/a.mkv"]
	if aMkv.FileID != "" || aMkv.IsMetadata {
		t.Fatalf("视频条目 FileID 应为空且非伴生: %+v", aMkv)
	}
	wantMod := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC).Unix()
	if aMkv.ModTime != wantMod || aMkv.SrcPath != "/openlist/Movies/a.mkv" || aMkv.Size != 100 {
		t.Fatalf("视频条目字段异常: %+v", aMkv)
	}
	aNfo := entries["Movies/a.nfo"]
	if !aNfo.IsMetadata || aNfo.FileID != "/115/Movies/a.nfo" {
		t.Fatalf("伴生条目 FileID 应为远端完整路径: %+v", aNfo)
	}

	mu.Lock()
	defer mu.Unlock()
	if requested["/115/@eaDir"] != 0 {
		t.Fatalf("排除目录不应被列举: requested=%v", requested)
	}
	if requested["/115/Movies"] != 3 {
		t.Fatalf("Movies 应翻页 3 次，实际 %d: reqs=%+v", requested["/115/Movies"], movieRequests)
	}
	if len(movieRequests) > 0 {
		if movieRequests[0].Page != 1 || movieRequests[0].PerPage != 0 {
			t.Fatalf("首次分页请求应为 page=1, per_page=0: %+v", movieRequests[0])
		}
		if movieRequests[2].Page != 3 {
			t.Fatalf("第三页请求 page 应为 3: %+v", movieRequests[2])
		}
	}
	if got := maxConcurrency.Load(); got > 3 {
		t.Fatalf("并发度 %d 超过 ParallelWorkers=3", got)
	} else if got < 2 {
		t.Fatalf("未观察到并行列举，maxConcurrency=%d", got)
	}
}

func TestListErrorIsolationAndEmitFailureNoDeadlock(t *testing.T) {
	t.Run("单目录code500不阻塞其余目录", func(t *testing.T) {
		var brokenReqs atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req fsListRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Path {
			case "/r":
				listOK(w, []map[string]any{dirItem("good"), dirItem("broken")}, 2, "p")
			case "/r/good":
				listOK(w, []map[string]any{fileItem("g.mkv", 10, "")}, 1, "p")
			case "/r/broken":
				brokenReqs.Add(1)
				writeJSON(w, map[string]any{"code": 500, "message": "upstream failure"})
			default:
				writeJSON(w, map[string]any{"code": 404, "message": "not found"})
			}
		}))
		defer srv.Close()

		p := NewProvider(Config{
			Enabled:         true,
			Endpoint:        srv.URL,
			AuthType:        config.DirectAuthTypeToken,
			Token:           "tok",
			ParallelWorkers: 4,
			MaxRetries:      2,
			RootMappings:    []config.OpenListRootMapping{{LocalPath: "/ol", RemotePath: "/r"}},
		}, nil)
		task := &config.TaskConfig{ID: "t", Name: "t", Enabled: true, SourceType: config.SourceTypeOpenList, Src: "/ol"}

		var count int64
		summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
			count += int64(len(b.Entries))
			return nil
		})
		if err != nil {
			t.Fatalf("单目录失败不应返回致命错误: %v", err)
		}
		if summary.ListErrors != 1 {
			t.Fatalf("ListErrors = %d, want 1", summary.ListErrors)
		}
		if count != 1 {
			t.Fatalf("其余目录条目数 = %d, want 1", count)
		}
		if got := brokenReqs.Load(); got != 1 {
			t.Fatalf("JSON code=500 属非瞬态错误不应重试，实际请求 %d 次", got)
		}
	})

	t.Run("emit报错立即退出无死锁", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req fsListRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Path {
			case "/r":
				listOK(w, []map[string]any{dirItem("d0"), dirItem("d1"), dirItem("d2"), dirItem("d3")}, 4, "p")
			default:
				name := strings.TrimPrefix(req.Path, "/r/")
				listOK(w, []map[string]any{fileItem(name+".mkv", 10, "")}, 1, "p")
			}
		}))
		defer srv.Close()

		p := NewProvider(Config{
			Enabled:         true,
			Endpoint:        srv.URL,
			AuthType:        config.DirectAuthTypeToken,
			Token:           "tok",
			ParallelWorkers: 4,
			MaxRetries:      0,
			RootMappings:    []config.OpenListRootMapping{{LocalPath: "/ol", RemotePath: "/r"}},
		}, nil)
		task := &config.TaskConfig{ID: "t", Name: "t", Enabled: true, SourceType: config.SourceTypeOpenList, Src: "/ol"}

		errSentinel := errors.New("emit boom")
		done := make(chan error, 1)
		go func() {
			_, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
				return errSentinel
			})
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, errSentinel) {
				t.Fatalf("应返回 emit 错误，实际: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("emit 报错后 ScanBatches 未退出（可能死锁）")
		}
	})

	t.Run("瞬态HTTP5xx重试后成功", func(t *testing.T) {
		var flakyReqs atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req fsListRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Path {
			case "/r":
				listOK(w, []map[string]any{dirItem("flaky")}, 1, "p")
			case "/r/flaky":
				if flakyReqs.Add(1) == 1 {
					http.Error(w, "service unavailable", http.StatusServiceUnavailable)
					return
				}
				listOK(w, []map[string]any{fileItem("ok.mkv", 10, "")}, 1, "p")
			default:
				writeJSON(w, map[string]any{"code": 404, "message": "not found"})
			}
		}))
		defer srv.Close()

		p := NewProvider(Config{
			Enabled:         true,
			Endpoint:        srv.URL,
			AuthType:        config.DirectAuthTypeToken,
			Token:           "tok",
			ParallelWorkers: 2,
			MaxRetries:      1,
			RootMappings:    []config.OpenListRootMapping{{LocalPath: "/ol", RemotePath: "/r"}},
		}, nil)
		task := &config.TaskConfig{ID: "t", Name: "t", Enabled: true, SourceType: config.SourceTypeOpenList, Src: "/ol"}
		var count int64
		summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
			count += int64(len(b.Entries))
			return nil
		})
		if err != nil {
			t.Fatalf("瞬态重试后应成功: %v", err)
		}
		if flakyReqs.Load() != 2 || count != 1 || summary.ListErrors != 0 {
			t.Fatalf("瞬态重试结果异常: reqs=%d count=%d summary=%+v", flakyReqs.Load(), count, summary)
		}
	})
}

func TestUnicodeCaseFoldingCollision(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req fsListRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Path {
		case "/u":
			listOK(w, []map[string]any{dirItem("A"), dirItem("B")}, 2, "p")
		case "/u/A":
			listOK(w, []map[string]any{
				fileItem("ﬀ.mkv", 10, ""),
				fileItem("FF.mp4", 10, ""),
			}, 2, "p")
		case "/u/B":
			listOK(w, []map[string]any{
				fileItem("Σ.mkv", 10, ""),
				fileItem("ς.mkv", 10, ""),
			}, 2, "p")
		default:
			writeJSON(w, map[string]any{"code": 404, "message": "not found"})
		}
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypeToken,
		Token:           "tok",
		ParallelWorkers: 2,
		MaxRetries:      0,
		RootMappings:    []config.OpenListRootMapping{{LocalPath: "/ol", RemotePath: "/u"}},
	}, nil)
	task := &config.TaskConfig{
		ID:                 "t-coll",
		Name:               "t-coll",
		Enabled:            true,
		SourceType:         config.SourceTypeOpenList,
		Src:                "/ol",
		Extensions:         config.DefaultVideoExtensions,
		MetadataExtensions: config.DefaultMetadataExtensions,
	}
	seen := map[string]bool{}
	summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		for _, e := range b.Entries {
			seen[e.RelPath] = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	if summary.ListErrors != 2 {
		t.Fatalf("ListErrors = %d, want 2（两组 Unicode 折叠碰撞）", summary.ListErrors)
	}
	if len(seen) != 2 || !seen["A/ﬀ.mkv"] || !seen["B/Σ.mkv"] {
		t.Fatalf("碰撞应保留首个条目并跳过冲突项，实际: %v", seen)
	}
}

func TestDownloadFile(t *testing.T) {
	t.Run("跨主机raw_url流式下载不泄露认证头", func(t *testing.T) {
		var (
			dlAuth  atomic.Value
			cookie  atomic.Value
			dlBody  = "companion-meta-stream-payload"
			gotPath atomic.Value
		)
		dlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			dlAuth.Store(r.Header.Get("Authorization"))
			cookie.Store(r.Header.Get("Cookie"))
			_, _ = io.WriteString(w, dlBody)
		}))
		defer dlSrv.Close()

		olSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/fs/get" {
				http.NotFound(w, r)
				return
			}
			if r.Header.Get("Authorization") != "dl-token" {
				writeJSON(w, map[string]any{"code": 401, "message": "unauthorized"})
				return
			}
			var req fsGetRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotPath.Store(req.Path)
			if req.Password != "" {
				t.Errorf("fs/get password 应为空: %q", req.Password)
			}
			writeJSON(w, map[string]any{
				"code": 200,
				"data": map[string]any{
					"raw_url": dlSrv.URL + "/file.nfo",
					"sign":    "unused-sign",
				},
			})
		}))
		defer olSrv.Close()

		p := NewProvider(Config{
			Endpoint: olSrv.URL,
			AuthType: config.DirectAuthTypeToken,
			Token:    "dl-token",
		}, nil)
		var buf bytes.Buffer
		if err := p.DownloadFile(context.Background(), "/115/Movies/film.nfo", &buf); err != nil {
			t.Fatalf("DownloadFile 失败: %v", err)
		}
		if buf.String() != dlBody {
			t.Fatalf("下载内容 = %q, want %q", buf.String(), dlBody)
		}
		if gotPath.Load() != "/115/Movies/film.nfo" {
			t.Fatalf("fs/get 请求 path = %v", gotPath.Load())
		}
		if got, _ := dlAuth.Load().(string); got != "" {
			t.Fatalf("跨主机下载泄露了 Authorization 头: %q", got)
		}
		if got, _ := cookie.Load().(string); got != "" {
			t.Fatalf("跨主机下载泄露了 Cookie 头: %q", got)
		}
	})

	t.Run("同主机重定向到跨主机时剥离认证头", func(t *testing.T) {
		var otherAuth atomic.Value
		otherSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			otherAuth.Store(r.Header.Get("Authorization"))
			_, _ = io.WriteString(w, "redirected-content")
		}))
		defer otherSrv.Close()

		var olSrv *httptest.Server
		olSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/fs/get":
				writeJSON(w, map[string]any{
					"code": 200,
					"data": map[string]any{"raw_url": olSrv.URL + "/raw-redirect"},
				})
			case "/raw-redirect":
				if r.Header.Get("Authorization") != "dl-token" {
					t.Errorf("同主机首跳应携带认证头: %q", r.Header.Get("Authorization"))
				}
				http.Redirect(w, r, otherSrv.URL+"/final", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		defer olSrv.Close()

		p := NewProvider(Config{
			Endpoint: olSrv.URL,
			AuthType: config.DirectAuthTypeToken,
			Token:    "dl-token",
		}, nil)
		var buf bytes.Buffer
		if err := p.DownloadFile(context.Background(), "/115/Movies/raw.nfo", &buf); err != nil {
			t.Fatalf("DownloadFile 失败: %v", err)
		}
		if buf.String() != "redirected-content" {
			t.Fatalf("下载内容 = %q", buf.String())
		}
		if got, _ := otherAuth.Load().(string); got != "" {
			t.Fatalf("跨主机重定向泄露了 Authorization 头: %q", got)
		}
	})

	t.Run("raw_url为空回退d路径与sign", func(t *testing.T) {
		const remotePath = "/115/Movies/My File&.nfo"
		var (
			gotDPath atomic.Value
			gotSign  atomic.Value
			gotAuth  atomic.Value
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/fs/get":
				var req fsGetRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				if req.Path != remotePath {
					t.Errorf("fs/get path = %q, want %q", req.Path, remotePath)
				}
				writeJSON(w, map[string]any{
					"code": 200,
					"data": map[string]any{"raw_url": "", "sign": "s ig+1"},
				})
			case strings.HasPrefix(r.URL.Path, "/d/"):
				gotDPath.Store(r.URL.Path)
				gotSign.Store(r.URL.Query().Get("sign"))
				gotAuth.Store(r.Header.Get("Authorization"))
				_, _ = io.WriteString(w, "fallback-content")
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		p := NewProvider(Config{
			Endpoint: srv.URL,
			AuthType: config.DirectAuthTypeToken,
			Token:    "dl-token",
		}, nil)
		var buf bytes.Buffer
		if err := p.DownloadFile(context.Background(), remotePath, &buf); err != nil {
			t.Fatalf("DownloadFile 失败: %v", err)
		}
		if buf.String() != "fallback-content" {
			t.Fatalf("下载内容 = %q", buf.String())
		}
		if gotDPath.Load() != "/d"+remotePath {
			t.Fatalf("回退下载路径 = %v, want /d%s", gotDPath.Load(), remotePath)
		}
		if gotSign.Load() != "s ig+1" {
			t.Fatalf("sign 查询参数 = %v, want s ig+1", gotSign.Load())
		}
		if gotAuth.Load() != "dl-token" {
			t.Fatalf("同主机回退下载应携带认证头，实际 %v", gotAuth.Load())
		}
	})

	t.Run("拒绝非HTTP下载地址", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, map[string]any{
				"code": 200,
				"data": map[string]any{"raw_url": "file:///etc/passwd"},
			})
		}))
		defer srv.Close()
		p := NewProvider(Config{Endpoint: srv.URL, AuthType: config.DirectAuthTypeToken, Token: "tok"}, nil)
		var buf bytes.Buffer
		err := p.DownloadFile(context.Background(), "/115/secret.nfo", &buf)
		if err == nil {
			t.Fatal("非 HTTP(S) raw_url 应被拒绝")
		}
		if buf.Len() != 0 {
			t.Fatalf("被拒绝时不应写入任何数据: %q", buf.String())
		}
	})
}

func TestPingAndTestMapping(t *testing.T) {
	var (
		mu       sync.Mutex
		lastReq  map[string]any
		authSeen string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/me":
			writeJSON(w, map[string]any{
				"code":    200,
				"message": "success",
				"data":    map[string]any{"username": "alice", "id": 1},
			})
		case "/api/fs/list":
			var raw map[string]any
			_ = json.NewDecoder(r.Body).Decode(&raw)
			mu.Lock()
			authSeen = r.Header.Get("Authorization")
			lastReq = raw
			mu.Unlock()
			listOK(w, []map[string]any{
				fileItem("a.mkv", 1, ""),
				fileItem("b.mkv", 2, ""),
			}, 2, "115 Cloud")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Endpoint:     srv.URL,
		AuthType:     config.DirectAuthTypeToken,
		Token:        "mapping-token",
		RefreshCache: true, // TestMapping 必须固定发 refresh=false
		PerPage:      100,
	}, nil)

	username, err := p.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping 失败: %v", err)
	}
	if username != "alice" {
		t.Fatalf("Ping username = %q, want alice", username)
	}

	count, provider, err := p.TestMapping(context.Background(), "/115/Movies/")
	if err != nil {
		t.Fatalf("TestMapping 失败: %v", err)
	}
	if count != 2 || provider != "115 Cloud" {
		t.Fatalf("TestMapping = (%d, %q), want (2, \"115 Cloud\")", count, provider)
	}
	mu.Lock()
	defer mu.Unlock()
	if authSeen != "mapping-token" {
		t.Fatalf("TestMapping Authorization = %q", authSeen)
	}
	if lastReq["path"] != "/115/Movies" {
		t.Fatalf("TestMapping path = %v", lastReq["path"])
	}
	if lastReq["page"] != float64(1) || lastReq["per_page"] != float64(20) || lastReq["refresh"] != false {
		t.Fatalf("TestMapping 请求参数异常: %v", lastReq)
	}
	if lastReq["password"] != "" {
		t.Fatalf("TestMapping password 应为空: %v", lastReq["password"])
	}

	// 空 Token 公开访问遇 401 必须报明确错误，且不得发送 Authorization 头。
	var unauthMu sync.Mutex
	unauthAuth := "unset"
	unauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unauthMu.Lock()
		unauthAuth = r.Header.Get("Authorization")
		unauthMu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		writeJSON(w, map[string]any{"code": 401, "message": "unauthorized"})
	}))
	defer unauthSrv.Close()
	pub := NewProvider(Config{
		Endpoint: unauthSrv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    "",
	}, nil)
	if _, err := pub.Ping(context.Background()); err == nil {
		t.Fatal("空 Token 遇到 401 应返回明确错误")
	} else if !strings.Contains(err.Error(), "Token") || !strings.Contains(err.Error(), "401") {
		t.Fatalf("401 错误信息应提示 Token 与 401: %v", err)
	}
	unauthMu.Lock()
	seenUnauthAuth := unauthAuth
	unauthMu.Unlock()
	if seenUnauthAuth != "" {
		t.Fatalf("空 Token 不应发送 Authorization 头: %q", seenUnauthAuth)
	}
}

func TestDownloadSameOrigin401RefreshAndErrorRedaction(t *testing.T) {
	ctx := context.Background()

	// 1) 密码模式：/api/fs/get 成功，随后同主机下载返回 401 -> 单飞刷新 JWT 重试 1 次成功
	var loginCount atomic.Int32
	var dlCount atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/login":
			n := loginCount.Add(1)
			writeJSON(w, map[string]any{"code": 200, "message": "success", "data": map[string]any{"token": fmt.Sprintf("jwt-%d", n)}})
		case "/api/fs/get":
			if r.Header.Get("Authorization") != "jwt-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			writeJSON(w, map[string]any{"code": 200, "message": "success", "data": map[string]any{"raw_url": srv.URL + "/d/115/a.nfo"}})
		case "/d/115/a.nfo":
			dlCount.Add(1)
			if r.Header.Get("Authorization") == "jwt-1" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, "expired jwt-1")
				return
			}
			if r.Header.Get("Authorization") != "jwt-2" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = io.WriteString(w, "<ok/>")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:  true,
		Endpoint: srv.URL,
		AuthType: config.DirectAuthTypePassword,
		Username: "admin",
		Password: "ol-secret-password",
	}, nil)
	var buf bytes.Buffer
	if err := p.DownloadFile(ctx, "/115/a.nfo", &buf); err != nil {
		t.Fatalf("同主机下载遇 401 刷新重试失败: %v", err)
	}
	if buf.String() != "<ok/>" || loginCount.Load() != 2 || dlCount.Load() != 2 {
		t.Fatalf("预期刷新重登 1 次并下载成功: body=%q logins=%d dls=%d", buf.String(), loginCount.Load(), dlCount.Load())
	}

	// 2) 上游错误消息回显密码或令牌时必须脱敏
	const (
		leakPass  = "super-secret-ol-pass"
		leakToken = "super-secret-ol-token"
	)
	leakSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/login":
			writeJSON(w, map[string]any{"code": 400, "message": "invalid password: " + leakPass})
		case "/api/me":
			writeJSON(w, map[string]any{"code": 403, "message": "rejected token: " + leakToken})
		default:
			http.NotFound(w, r)
		}
	}))
	defer leakSrv.Close()

	pPass := NewProvider(Config{
		Endpoint: leakSrv.URL,
		AuthType: config.DirectAuthTypePassword,
		Username: "admin",
		Password: leakPass,
	}, nil)
	if _, err := pPass.Ping(ctx); err == nil || strings.Contains(err.Error(), leakPass) {
		t.Fatalf("OpenList 登录错误泄露密码: %v", err)
	}

	pTok := NewProvider(Config{
		Endpoint: leakSrv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    leakToken,
	}, nil)
	if _, err := pTok.Ping(ctx); err == nil || strings.Contains(err.Error(), leakToken) {
		t.Fatalf("OpenList API 错误泄露令牌: %v", err)
	}

	// 3) 下载不可达签名直链时，url.Error 中的 sign/query/fragment/userinfo 必须被脱敏
	const signedSecret = "secret-sign-param-999"
	deadDL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadDL.URL
	deadDL.Close() // 立即关闭确保 Dial 必然失败触发 *url.Error

	signedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/get" {
			writeJSON(w, map[string]any{
				"code": 200,
				"data": map[string]any{"raw_url": deadURL + "/file.nfo?sign=" + signedSecret + "#frag-secret"},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer signedSrv.Close()

	pSigned := NewProvider(Config{Endpoint: signedSrv.URL, AuthType: config.DirectAuthTypeToken, Token: "t"}, nil)
	if err := pSigned.DownloadFile(ctx, "/115/file.nfo", io.Discard); err == nil {
		t.Fatal("不可达直链应返回错误")
	} else if strings.Contains(err.Error(), signedSecret) || strings.Contains(err.Error(), "frag-secret") {
		t.Fatalf("下载网络错误泄露了签名 URL 参数或 fragment: %v", err)
	}

	// 4) TestMapping 必须校验目录路径，拒绝相对路径、'..' 与控制字符且不发起远端请求，允许 '/'
	var hits atomic.Int32
	guardSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		writeJSON(w, map[string]any{"code": 200, "data": map[string]any{"content": []any{}, "total": 0}})
	}))
	defer guardSrv.Close()
	pGuard := NewProvider(Config{Endpoint: guardSrv.URL, AuthType: config.DirectAuthTypeToken, Token: "t"}, nil)
	for _, bad := range []string{"", "relative/path", "/115/../etc", "/115/bad\nline", "/115/nul\x00x"} {
		if _, _, err := pGuard.TestMapping(ctx, bad); err == nil {
			t.Fatalf("TestMapping(%q) 应被本地安全校验拒绝", bad)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("非法路径不应发起任何远端请求，实际 hits=%d", hits.Load())
	}
	if _, _, err := pGuard.TestMapping(ctx, "/"); err != nil || hits.Load() != 1 {
		t.Fatalf("TestMapping(\"/\") 应允许根目录探测: err=%v hits=%d", err, hits.Load())
	}

	// 5) 畸形签名 raw_url 触发 url.Parse 错误时绝不可泄露 query / fragment / userinfo
	malSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"code": 200,
			"data": map[string]any{"raw_url": "HTTPS://u:p@cdn.example.test/bad\x7f?sign=mal-ol-secret#olfrag"},
		})
	}))
	defer malSrv.Close()
	pMal := NewProvider(Config{Endpoint: malSrv.URL, AuthType: config.DirectAuthTypeToken, Token: "t"}, nil)
	if err := pMal.DownloadFile(ctx, "/115/mal.nfo", io.Discard); err == nil {
		t.Fatal("畸形 raw_url 应返回错误")
	} else if strings.Contains(err.Error(), "mal-ol-secret") || strings.Contains(err.Error(), "olfrag") || strings.Contains(err.Error(), "u:p") {
		t.Fatalf("畸形 raw_url 解析错误泄露了敏感片段: %v", err)
	}

	// 6) 畸形或无 host 的 OpenList Endpoint 校验错误必须脱敏 userinfo / query / fragment
	for _, badEP := range []string{
		"https://oluser:olpass@ol.example.test/bad%zz?token=ol-ep-tok#epfrag",
		"http:///no-host?token=ol-ep-tok#epfrag",
		"ftp://oluser:olpass@ol.example.test/x?token=ol-ep-tok#epfrag",
	} {
		pBadEP := NewProvider(Config{Endpoint: badEP, AuthType: config.DirectAuthTypeToken, Token: "t"}, nil)
		if _, err := pBadEP.Ping(ctx); err == nil {
			t.Fatalf("非法 Endpoint %q 应返回错误", badEP)
		} else {
			for _, leak := range []string{"oluser", "olpass", "ol-ep-tok", "epfrag"} {
				if strings.Contains(err.Error(), leak) {
					t.Fatalf("OpenList Endpoint 校验错误泄露了 %q: %v", leak, err)
				}
			}
		}
	}
}
