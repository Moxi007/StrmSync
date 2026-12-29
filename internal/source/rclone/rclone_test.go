package rclone

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

type testListOpt struct {
	Recurse     bool `json:"recurse"`
	NoMimeType  bool `json:"noMimeType"`
	ShowOrigIDs bool `json:"showOrigIDs"`
}

type testListReq struct {
	FS     string      `json:"fs"`
	Remote string      `json:"remote"`
	Opt    testListOpt `json:"opt"`
}

type testFSInfoReq struct {
	FS     string `json:"fs"`
	Remote string `json:"remote"`
}

type testItem struct {
	Path    string `json:"Path"`
	Name    string `json:"Name"`
	Size    int64  `json:"Size"`
	ModTime string `json:"ModTime,omitempty"`
	IsDir   bool   `json:"IsDir"`
	ID      string `json:"ID,omitempty"`
}

func writeJSONStatus(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func newTestProvider(endpoint string, fastList bool, tweak func(*Config)) *Provider {
	cfg := Config{
		Enabled:           true,
		Endpoint:          endpoint,
		FastList:          fastList,
		ParallelWorkers:   4,
		RequestTimeoutSec: 5,
		MaxRetries:        0,
		RootMappings: []config.RcloneRootMapping{
			{ID: "rm1", Name: "gd", LocalPath: "/rclone/gd", RemotePath: "/Media", RemoteName: "gd:"},
		},
	}
	if tweak != nil {
		tweak(&cfg)
	}
	return NewProvider(cfg, nil)
}

func newTestTask(src string) *config.TaskConfig {
	return &config.TaskConfig{
		ID:                 "t-rclone",
		Name:               "RcloneTest",
		Enabled:            true,
		SourceType:         config.SourceTypeRclone,
		Src:                src,
		Dst:                "/strm/out",
		Extensions:         []string{".mkv", ".mp4"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo", ".jpg"},
	}
}

func TestProviderIdentity(t *testing.T) {
	p := NewProvider(Config{}, nil)
	if p.Name() != config.SourceTypeRclone || p.Name() != "rclone" {
		t.Fatalf("Name() = %q", p.Name())
	}
	if !p.EmitsMetadata() {
		t.Fatal("EmitsMetadata() 应为 true")
	}
}

func TestDiagnosticsAndBasicAuth(t *testing.T) {
	const (
		wantUser = "admin"
		wantPass = "s3cret-pass"
	)
	var (
		mu         sync.Mutex
		fsinfoSeen testFSInfoReq
		listSeen   testListReq
		authSeen   atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("期望 POST，实际 %s", r.Method)
			writeJSONStatus(w, http.StatusMethodNotAllowed, map[string]any{"error": "method"})
			return
		}
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
			t.Errorf("Content-Type 非 JSON: %q", r.Header.Get("Content-Type"))
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantPass {
			w.Header().Set("WWW-Authenticate", `Basic realm="rclone"`)
			msg := "invalid credentials"
			if ok && p != "" {
				msg = "invalid credentials " + p
			}
			writeJSONStatus(w, http.StatusUnauthorized, map[string]any{"error": msg})
			return
		}
		authSeen.Store(true)
		switch r.URL.Path {
		case "/core/version":
			writeJSONStatus(w, http.StatusOK, map[string]any{"version": "v1.70.0"})
		case "/config/listremotes":
			writeJSONStatus(w, http.StatusOK, map[string]any{"remotes": []string{"gd:", "s3:", "onedrive:"}})
		case "/operations/fsinfo":
			var req testFSInfoReq
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			fsinfoSeen = req
			mu.Unlock()
			writeJSONStatus(w, http.StatusOK, map[string]any{"Name": "Movies", "Root": "Media/Movies"})
		case "/operations/list":
			var req testListReq
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			listSeen = req
			mu.Unlock()
			if req.Opt.Recurse {
				t.Errorf("TestMapping 应使用非递归 operations/list")
			}
			writeJSONStatus(w, http.StatusOK, map[string]any{"list": []testItem{
				{Path: "a.mkv", Name: "a.mkv", Size: 100},
				{Path: "sub", Name: "sub", IsDir: true},
			}})
		default:
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "not found"})
		}
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, true, func(c *Config) {
		c.Username = wantUser
		c.Password = wantPass
	})
	ctx := context.Background()

	ver, err := p.Ping(ctx)
	if err != nil || ver != "v1.70.0" {
		t.Fatalf("Ping 失败: version=%q err=%v", ver, err)
	}
	remotes, err := p.ListRemotes(ctx)
	if err != nil {
		t.Fatalf("ListRemotes 失败: %v", err)
	}
	if len(remotes) != 3 || remotes[0] != "gd" || remotes[1] != "s3" || remotes[2] != "onedrive" {
		t.Fatalf("ListRemotes 结果错误: %#v", remotes)
	}
	count, err := p.TestMapping(ctx, "gd:", "/Media/Movies")
	if err != nil || count != 2 {
		t.Fatalf("TestMapping 失败: count=%d err=%v", count, err)
	}
	mu.Lock()
	gotInfo, gotList := fsinfoSeen, listSeen
	mu.Unlock()
	if gotInfo.FS != "gd:" || gotInfo.Remote != "Media/Movies" {
		t.Fatalf("fsinfo 请求参数错误: %+v", gotInfo)
	}
	if gotList.FS != "gd:" || gotList.Remote != "Media/Movies" {
		t.Fatalf("operations/list 请求参数错误: %+v", gotList)
	}
	if gotList.Opt.Recurse || !gotList.Opt.NoMimeType || !gotList.Opt.ShowOrigIDs {
		t.Fatalf("operations/list opt 错误: %+v", gotList.Opt)
	}
	if !authSeen.Load() {
		t.Fatal("服务端未收到 Basic Auth")
	}

	// 错误密码：401 应立即失败且错误信息不得泄露密码明文
	bad := newTestProvider(srv.URL, true, func(c *Config) {
		c.Username = wantUser
		c.Password = "wrong-pass"
		c.MaxRetries = 3
	})
	if _, err := bad.Ping(ctx); err == nil {
		t.Fatal("错误凭据应返回错误")
	} else if strings.Contains(err.Error(), "wrong-pass") || !strings.Contains(err.Error(), "***") {
		t.Fatalf("错误信息未脱敏密码: %v", err)
	}
}

func TestFastListRecursiveScan(t *testing.T) {
	var (
		listHits atomic.Int64
		mu       sync.Mutex
		seenReq  testListReq
	)
	items := []testItem{
		{Path: "A", Name: "A", IsDir: true},
		{Path: "A/film.mkv", Name: "film.mkv", Size: 2048, ModTime: "2024-05-06T07:08:09Z", ID: "vid-1"},
		{Path: "A/film.nfo", Name: "film.nfo", Size: 100, ModTime: "2024-05-06T07:08:10Z", ID: "orig-nfo-1"},
		{Path: "A/film.jpg", Name: "film.jpg", Size: 300, ID: "orig-jpg-1"},
		{Path: "Bad/Excluded/bad.mkv", Name: "bad.mkv", Size: 4096, ID: "bad-1"},
		{Path: "B/tiny.mp4", Name: "tiny.mp4", Size: 10, ID: "tiny-1"},
		{Path: "B/../escape.mkv", Name: "escape.mkv", Size: 4096, ID: "esc-1"},
		{Path: "B/ok.mp4", Name: "ok.mp4", Size: 4096, ModTime: "2024-05-06T07:08:11Z", ID: "vid-2"},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/operations/list" {
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "unexpected path"})
			return
		}
		listHits.Add(1)
		var req testListReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		seenReq = req
		mu.Unlock()
		writeJSONStatus(w, http.StatusOK, map[string]any{"list": items})
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, true, nil)
	task := newTestTask("/rclone/gd/Movies")
	task.ExcludeKeywords = []string{"excluded"}
	task.MinFileSize = "1KB"

	var batches []source.DirBatch
	summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		batches = append(batches, b)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	if listHits.Load() != 1 {
		t.Fatalf("FastList 应只发起 1 次 operations/list，实际 %d", listHits.Load())
	}
	mu.Lock()
	req := seenReq
	mu.Unlock()
	if req.FS != "gd:" || req.Remote != "Media/Movies" {
		t.Fatalf("列表请求参数错误: %+v", req)
	}
	if !req.Opt.Recurse || !req.Opt.NoMimeType || !req.Opt.ShowOrigIDs {
		t.Fatalf("列表请求 opt 错误: %+v", req.Opt)
	}
	if summary.ListErrors != 1 {
		t.Fatalf("路径穿越条目应计入 ListErrors=1，实际 %d", summary.ListErrors)
	}
	if summary.ScannedEntries != 4 {
		t.Fatalf("ScannedEntries 应为 4，实际 %d", summary.ScannedEntries)
	}
	if !summary.FullScan || summary.ScanMode != "full" {
		t.Fatalf("summary 模式错误: %+v", summary)
	}

	if len(batches) != 2 || batches[0].RelDir != "A" || batches[1].RelDir != "B" {
		t.Fatalf("目录批次错误: %+v", batches)
	}
	entries := map[string]source.Entry{}
	for _, b := range batches {
		for _, e := range b.Entries {
			entries[e.RelPath] = e
		}
	}
	if len(entries) != 4 {
		t.Fatalf("应有 4 个条目，实际 %d: %+v", len(entries), entries)
	}
	wantMod := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC).Unix()
	vid, ok := entries["A/film.mkv"]
	if !ok {
		t.Fatalf("缺少 A/film.mkv: %+v", entries)
	}
	if vid.FileID != "vid-1" || vid.IsMetadata || vid.Size != 2048 || vid.ModTime != wantMod {
		t.Fatalf("视频条目字段错误: %+v", vid)
	}
	if vid.SrcPath != "/rclone/gd/Movies/A/film.mkv" || vid.RelPath != "A/film.mkv" || vid.Kind != source.KindUpsert {
		t.Fatalf("视频条目路径字段错误: %+v", vid)
	}
	nfo, ok := entries["A/film.nfo"]
	if !ok || !nfo.IsMetadata || nfo.FileID != "gd:Media/Movies/A/film.nfo" {
		t.Fatalf("nfo 伴生条目错误: %+v", nfo)
	}
	jpg, ok := entries["A/film.jpg"]
	if !ok || !jpg.IsMetadata || jpg.FileID != "gd:Media/Movies/A/film.jpg" {
		t.Fatalf("jpg 伴生条目错误: %+v", jpg)
	}
	okEntry, ok := entries["B/ok.mp4"]
	if !ok || okEntry.FileID != "vid-2" || okEntry.IsMetadata {
		t.Fatalf("B/ok.mp4 条目错误: %+v", okEntry)
	}
	for rel := range entries {
		if rel == "A/film.mkv" || rel == "A/film.nfo" || rel == "A/film.jpg" || rel == "B/ok.mp4" {
			continue
		}
		t.Fatalf("出现了不应产出的条目: %s", rel)
	}
}

func TestFastListIncrementalStreaming(t *testing.T) {
	emitFirstDir := make(chan struct{})
	var signalOnce sync.Once
	var streamedBeforeRest atomic.Bool

	itemA := testItem{Path: "A/one.mkv", Name: "one.mkv", Size: 1000, ID: "a1"}
	itemB := testItem{Path: "B/two.mkv", Name: "two.mkv", Size: 1000, ID: "b1"}
	itemC := testItem{Path: "B/three.mkv", Name: "three.mkv", Size: 1000, ID: "b2"}
	rawA, _ := json.Marshal(itemA)
	rawB, _ := json.Marshal(itemB)
	rawC, _ := json.Marshal(itemC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, `{"list":[`)
		_, _ = w.Write(rawA)
		_, _ = io.WriteString(w, ",")
		_, _ = w.Write(rawB)
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-emitFirstDir:
			streamedBeforeRest.Store(true)
		case <-time.After(1500 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, ",")
		_, _ = w.Write(rawC)
		_, _ = io.WriteString(w, "]}")
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, true, nil)
	task := newTestTask("/rclone/gd")
	task.SyncMetadata = false
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var got []source.Entry
	summary, err := p.ScanBatches(ctx, task, func(b source.DirBatch) error {
		if b.RelDir == "A" {
			signalOnce.Do(func() { close(emitFirstDir) })
		}
		got = append(got, b.Entries...)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	if len(got) != 3 || summary.ScannedEntries != 3 {
		t.Fatalf("流式解析条目数错误: entries=%d summary=%+v", len(got), summary)
	}
	if !streamedBeforeRest.Load() {
		t.Fatal("首个目录批次未在响应结束前产出，说明实现未真正流式解析")
	}
}

func TestBFSBoundedConcurrent(t *testing.T) {
	tree := map[string][]testItem{
		"Media": {
			{Name: "A", Path: "A", IsDir: true},
			{Name: "B", Path: "B", IsDir: true},
			{Name: "SkipMe", Path: "SkipMe", IsDir: true},
			{Name: "Fail", Path: "Fail", IsDir: true},
			{Name: "root.mkv", Path: "root.mkv", Size: 2048, ID: "root-1"},
		},
		"Media/A": {
			{Name: "a.mkv", Path: "a.mkv", Size: 2048, ID: "a-1"},
			{Name: "Sub", Path: "Sub", IsDir: true},
		},
		"Media/A/Sub": {
			{Name: "deep.mkv", Path: "deep.mkv", Size: 2048, ID: "deep-1"},
		},
		"Media/B": {
			{Name: "b.mkv", Path: "b.mkv", Size: 2048, ID: "b-1"},
		},
		"Media/SkipMe": {
			{Name: "skip.mkv", Path: "skip.mkv", Size: 2048, ID: "skip-1"},
		},
	}

	var (
		mu          sync.Mutex
		requested   = map[string]bool{}
		inFlight    atomic.Int64
		maxInFlight atomic.Int64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/operations/list" {
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "unexpected"})
			return
		}
		var req testListReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Opt.Recurse {
			t.Errorf("BFS 模式不应使用递归列举")
		}
		if req.FS != "gd:" {
			t.Errorf("fs 参数错误: %q", req.FS)
		}
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			maxSeen := maxInFlight.Load()
			if cur <= maxSeen || maxInFlight.CompareAndSwap(maxSeen, cur) {
				break
			}
		}
		mu.Lock()
		requested[req.Remote] = true
		mu.Unlock()

		if req.Remote == "Media/Fail" {
			writeJSONStatus(w, http.StatusInternalServerError, map[string]any{"error": "boom"})
			return
		}
		time.Sleep(20 * time.Millisecond)
		list, ok := tree[req.Remote]
		if !ok {
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "not found"})
			return
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"list": list})
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, false, func(c *Config) {
		c.ParallelWorkers = 3
		c.MaxRetries = 0
	})
	task := newTestTask("/rclone/gd")
	task.ExcludeKeywords = []string{"skip"}
	task.SyncMetadata = false

	entries := map[string]source.Entry{}
	summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		for _, e := range b.Entries {
			entries[e.RelPath] = e
		}
		return nil
	})
	if err != nil {
		t.Fatalf("BFS ScanBatches 失败: %v", err)
	}
	if summary.ListErrors != 1 {
		t.Fatalf("Media/Fail 列举失败应计入 ListErrors=1，实际 %d", summary.ListErrors)
	}
	if summary.ScannedEntries != 4 {
		t.Fatalf("ScannedEntries 应为 4，实际 %d", summary.ScannedEntries)
	}
	want := []string{"root.mkv", "A/a.mkv", "A/Sub/deep.mkv", "B/b.mkv"}
	for _, rel := range want {
		if _, ok := entries[rel]; !ok {
			t.Fatalf("缺少条目 %s: %+v", rel, entries)
		}
	}
	if len(entries) != len(want) {
		t.Fatalf("条目数量错误: %+v", entries)
	}
	if entries["A/a.mkv"].FileID != "a-1" || entries["A/Sub/deep.mkv"].FileID != "deep-1" {
		t.Fatalf("文件 ID 错误: %+v", entries)
	}
	mu.Lock()
	skipRequested := requested["Media/SkipMe"]
	requestedCopy := len(requested)
	mu.Unlock()
	if skipRequested {
		t.Fatal("命中排除关键词的目录不应入队请求")
	}
	if requestedCopy != 5 { // Media, Media/A, Media/A/Sub, Media/B, Media/Fail
		t.Fatalf("请求目录数量错误: %d", requestedCopy)
	}
	if max := maxInFlight.Load(); max > 3 {
		t.Fatalf("并发数超过 ParallelWorkers: max=%d", max)
	} else if max < 2 {
		t.Fatalf("BFS 未体现并发: max=%d", max)
	}
}

func TestBFSEmitErrorNoDeadlock(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req testListReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Remote == "Media" {
			list := make([]testItem, 0, 21)
			for i := range 20 {
				list = append(list, testItem{Name: "D" + string(rune('A'+i)), Path: "D" + string(rune('A'+i)), IsDir: true})
			}
			list = append(list, testItem{Name: "root.mkv", Path: "root.mkv", Size: 1000, ID: "r1"})
			writeJSONStatus(w, http.StatusOK, map[string]any{"list": list})
			return
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"list": []testItem{
			{Name: "x.mkv", Path: "x.mkv", Size: 1000, ID: "x1"},
		}})
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, false, func(c *Config) {
		c.ParallelWorkers = 4
		c.MaxRetries = 0
	})
	task := newTestTask("/rclone/gd")
	task.SyncMetadata = false
	emitErr := errors.New("emit boom")

	done := make(chan error, 1)
	go func() {
		_, err := p.ScanBatches(context.Background(), task, func(source.DirBatch) error {
			return emitErr
		})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "emit boom") {
			t.Fatalf("emit 错误未正确返回: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("emit 返回错误后 ScanBatches 未及时退出（疑似死锁）")
	}
}

func TestUnicodeCollisionDetection(t *testing.T) {
	items := []testItem{
		{Path: "ﬀ.mkv", Name: "ﬀ.mkv", Size: 1000, ID: "1"},
		{Path: "FF.mp4", Name: "FF.mp4", Size: 1000, ID: "2"},
		{Path: "Σ.mkv", Name: "Σ.mkv", Size: 1000, ID: "3"},
		{Path: "ς.mkv", Name: "ς.mkv", Size: 1000, ID: "4"},
		{Path: "Movie.mkv", Name: "Movie.mkv", Size: 1000, ID: "5"},
		{Path: "Movie.mp4", Name: "Movie.mp4", Size: 1000, ID: "6"},
		{Path: "Safe.mkv", Name: "Safe.mkv", Size: 1000, ID: "7"},
	}
	for _, fastList := range []bool{true, false} {
		name := "BFS"
		if fastList {
			name = "FastList"
		}
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/operations/list" {
					writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "unexpected"})
					return
				}
				writeJSONStatus(w, http.StatusOK, map[string]any{"list": items})
			}))
			defer srv.Close()

			p := newTestProvider(srv.URL, fastList, nil)
			task := newTestTask("/rclone/gd")
			task.SyncMetadata = false

			var got []string
			summary, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
				for _, e := range b.Entries {
					got = append(got, e.RelPath)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("ScanBatches 失败: %v", err)
			}
			if summary.ListErrors != 3 {
				t.Fatalf("3 组 Unicode 碰撞应计入 ListErrors=3，实际 %d", summary.ListErrors)
			}
			if len(got) != 4 {
				t.Fatalf("应保留 4 个非冲突条目，实际 %q", got)
			}
			accepted := map[string]bool{}
			for _, rel := range got {
				accepted[rel] = true
			}
			for _, want := range []string{"ﬀ.mkv", "Σ.mkv", "Movie.mkv", "Safe.mkv"} {
				if !accepted[want] {
					t.Fatalf("缺少应保留条目 %q: %q", want, got)
				}
			}
		})
	}
}

func TestDownloadFile(t *testing.T) {
	const (
		dlUser    = "dluser"
		dlPass    = "dlpass"
		wantPath  = "/[gd:]/Media/Movies/中文 电影/a b.nfo"
		wantEsc   = "/[gd:]/Media/Movies/%E4%B8%AD%E6%96%87%20%E7%94%B5%E5%BD%B1/a%20b.nfo"
		wantBody  = "<movie>流式内容</movie>"
	)
	var (
		hits     atomic.Int64
		mu       sync.Mutex
		gotPath  string
		gotEsc   string
		gotAuth  bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != http.MethodGet {
			writeJSONStatus(w, http.StatusMethodNotAllowed, map[string]any{"error": "method"})
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != dlUser || p != dlPass {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		gotPath = r.URL.Path
		gotEsc = r.URL.EscapedPath()
		gotAuth = true
		mu.Unlock()
		if r.URL.Path != wantPath {
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "not found"})
			return
		}
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "<movie>")
		if flusher != nil {
			flusher.Flush()
		}
		_, _ = io.WriteString(w, "流式内容</movie>")
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, true, func(c *Config) {
		c.ServeEnabled = true
		c.Username = dlUser
		c.Password = dlPass
	})
	var buf bytes.Buffer
	if err := p.DownloadFile(context.Background(), "gd:Media/Movies/中文 电影/a b.nfo", &buf); err != nil {
		t.Fatalf("DownloadFile 失败: %v", err)
	}
	if buf.String() != wantBody {
		t.Fatalf("下载内容错误: %q", buf.String())
	}
	mu.Lock()
	gp, ge, ga := gotPath, gotEsc, gotAuth
	mu.Unlock()
	if !ga {
		t.Fatal("下载请求缺少 Basic Auth")
	}
	if gp != wantPath {
		t.Fatalf("下载路径错误: %q", gp)
	}
	if ge != wantEsc {
		t.Fatalf("下载转义路径错误: %q", ge)
	}

	// ServeEnabled=false 应明确报错且不发起请求
	disabled := newTestProvider(srv.URL, true, func(c *Config) {
		c.ServeEnabled = false
		c.Username = dlUser
		c.Password = dlPass
	})
	before := hits.Load()
	err := disabled.DownloadFile(context.Background(), "gd:Media/Movies/中文 电影/a b.nfo", &buf)
	if err == nil {
		t.Fatal("ServeEnabled=false 应返回错误")
	}
	if !strings.Contains(err.Error(), "rc-serve") || !strings.Contains(err.Error(), "serve_enabled") {
		t.Fatalf("错误信息应提示开启 --rc-serve 与 serve_enabled: %v", err)
	}
	if hits.Load() != before {
		t.Fatal("ServeEnabled=false 不应发起 HTTP 请求")
	}

	// 非法定位符应直接拒绝且不发起请求
	invalidIDs := []string{
		"no-colon",
		"gd:",
		":Media/a.nfo",
		"gd:../secret.nfo",
		"gd:Media/../../secret.nfo",
		"gd:Media/a\x00b.nfo",
		"gd:Media/a\nb.nfo",
	}
	for _, id := range invalidIDs {
		before := hits.Load()
		if err := p.DownloadFile(context.Background(), id, &buf); err == nil {
			t.Fatalf("非法定位符 %q 应返回错误", id)
		}
		if hits.Load() != before {
			t.Fatalf("非法定位符 %q 不应发起 HTTP 请求", id)
		}
	}

	// 404 应立即失败
	if err := p.DownloadFile(context.Background(), "gd:Missing.nfo", &buf); err == nil {
		t.Fatal("404 应返回错误")
	} else if !strings.Contains(err.Error(), "404") {
		t.Fatalf("错误应包含 HTTP 404: %v", err)
	}
}

func TestRetryPolicy(t *testing.T) {
	t.Run("429与503重试成功", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := hits.Add(1)
			switch n {
			case 1:
				w.Header().Set("Retry-After", "0")
				writeJSONStatus(w, http.StatusTooManyRequests, map[string]any{"error": "rate limited"})
			case 2:
				w.Header().Set("Retry-After", "0")
				writeJSONStatus(w, http.StatusServiceUnavailable, map[string]any{"error": "unavailable"})
			default:
				writeJSONStatus(w, http.StatusOK, map[string]any{"version": "v9.9.9"})
			}
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, true, func(c *Config) { c.MaxRetries = 3 })
		ver, err := p.Ping(context.Background())
		if err != nil || ver != "v9.9.9" {
			t.Fatalf("重试后应成功: version=%q err=%v", ver, err)
		}
		if hits.Load() != 3 {
			t.Fatalf("应发起 3 次请求，实际 %d", hits.Load())
		}
	})

	t.Run("503重试耗尽", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "0")
			writeJSONStatus(w, http.StatusServiceUnavailable, map[string]any{"error": "still down"})
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, true, func(c *Config) { c.MaxRetries = 2 })
		if _, err := p.Ping(context.Background()); err == nil {
			t.Fatal("持续 503 应返回错误")
		}
		if hits.Load() != 3 {
			t.Fatalf("MaxRetries=2 应最多请求 3 次，实际 %d", hits.Load())
		}
	})

	t.Run("401不重试且不泄露密码", func(t *testing.T) {
		const password = "super-secret"
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			writeJSONStatus(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized " + password})
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, true, func(c *Config) {
			c.Username = "u"
			c.Password = password
			c.MaxRetries = 3
		})
		if _, err := p.Ping(context.Background()); err == nil {
			t.Fatal("401 应返回错误")
		} else if strings.Contains(err.Error(), password) {
			t.Fatalf("错误信息泄露密码: %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("401 不应重试，实际请求 %d 次", hits.Load())
		}
	})

	t.Run("404不重试", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "not found"})
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, true, func(c *Config) { c.MaxRetries = 3 })
		if _, err := p.Ping(context.Background()); err == nil {
			t.Fatal("404 应返回错误")
		}
		if hits.Load() != 1 {
			t.Fatalf("404 不应重试，实际请求 %d 次", hits.Load())
		}
	})
}

func TestUpdateConfigHotReload(t *testing.T) {
	var hits1, hits2 atomic.Int64
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1.Add(1)
		writeJSONStatus(w, http.StatusOK, map[string]any{"version": "v1"})
	}))
	defer srv1.Close()
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits2.Add(1)
		writeJSONStatus(w, http.StatusOK, map[string]any{"version": "v2"})
	}))
	defer srv2.Close()

	p := newTestProvider(srv1.URL, true, nil)
	if v, err := p.Ping(context.Background()); err != nil || v != "v1" {
		t.Fatalf("初始配置 Ping 失败: v=%q err=%v", v, err)
	}
	p.UpdateConfig(Config{
		Enabled:           true,
		Endpoint:          srv2.URL,
		FastList:          true,
		RequestTimeoutSec: 5,
	})
	if v, err := p.Ping(context.Background()); err != nil || v != "v2" {
		t.Fatalf("热更新后 Ping 失败: v=%q err=%v", v, err)
	}
	if hits1.Load() != 1 || hits2.Load() != 1 {
		t.Fatalf("热更新未切换端点: hits1=%d hits2=%d", hits1.Load(), hits2.Load())
	}
}

func TestBFSPreservesLeadingTrailingSpaceNamesAndAmbiguousMappingFailClosed(t *testing.T) {
	const (
		spacedDir  = " Spaced Dir "
		spacedFile = " Leading Space .mkv"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req testListReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Remote {
		case "Media":
			writeJSONStatus(w, http.StatusOK, map[string]any{"list": []testItem{
				{Name: spacedDir, Path: spacedDir, IsDir: true},
			}})
		case "Media/" + spacedDir:
			writeJSONStatus(w, http.StatusOK, map[string]any{"list": []testItem{
				{Name: spacedFile, Path: spacedFile, Size: 1000, ID: "sp-1"},
			}})
		default:
			writeJSONStatus(w, http.StatusNotFound, map[string]any{"error": "unexpected remote: " + req.Remote})
		}
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, false, func(c *Config) { c.MaxRetries = 0 })
	task := newTestTask("/rclone/gd")
	task.SyncMetadata = false
	var got []string
	sum, err := p.ScanBatches(context.Background(), task, func(b source.DirBatch) error {
		for _, e := range b.Entries {
			got = append(got, e.RelPath)
		}
		return nil
	})
	if err != nil || sum.ListErrors != 0 {
		t.Fatalf("含前后空格目录/文件扫描失败: sum=%+v err=%v", sum, err)
	}
	wantRel := spacedDir + "/" + spacedFile
	if len(got) != 1 || got[0] != wantRel {
		t.Fatalf("前后空格名称不应被 TrimSpace 改写: got=%q want=%q", got, wantRel)
	}

	// 等长歧义根映射必须 fail-closed 报错，不得静默选取第一条
	pDup := NewProvider(Config{
		Enabled:  true,
		Endpoint: srv.URL,
		RootMappings: []config.RcloneRootMapping{
			{ID: "r1", LocalPath: "/rclone/gd", RemoteName: "gd1", RemotePath: "/A"},
			{ID: "r2", LocalPath: "/rclone/gd/", RemoteName: "gd2", RemotePath: "/B"},
		},
	}, nil)
	if _, err := pDup.ScanBatches(context.Background(), task, func(source.DirBatch) error { return nil }); err == nil {
		t.Fatal("等长歧义根映射必须 fail-closed 返回错误")
	}
}

func TestFastListStreamCapsFailClosed(t *testing.T) {
	items := []testItem{
		{Path: "a.mkv", Name: "a.mkv", Size: 1000, ID: "1"},
		{Path: "b.mkv", Name: "b.mkv", Size: 1000, ID: "2"},
		{Path: "c.mkv", Name: "c.mkv", Size: 1000, ID: "3"},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONStatus(w, http.StatusOK, map[string]any{"list": items})
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, true, func(c *Config) { c.MaxRetries = 0 })
	task := newTestTask("/rclone/gd")
	task.SyncMetadata = false

	// 1) 条目总数上限
	origEntries := maxFastListEntries
	maxFastListEntries = 2
	_, errEntries := p.ScanBatches(context.Background(), task, func(source.DirBatch) error { return nil })
	maxFastListEntries = origEntries
	if errEntries == nil || !strings.Contains(errEntries.Error(), "条目总数超过安全上限") {
		t.Fatalf("超过 FastList 条目上限必须 fail-closed 返回错误: %v", errEntries)
	}

	// 2) 响应字节上限
	origBytes := maxFastListResponseBytes
	maxFastListResponseBytes = 64
	_, errBytes := p.ScanBatches(context.Background(), task, func(source.DirBatch) error { return nil })
	maxFastListResponseBytes = origBytes
	if errBytes == nil || !strings.Contains(errBytes.Error(), "体积上限") {
		t.Fatalf("超过 FastList 响应体积上限必须 fail-closed 返回错误: %v", errBytes)
	}

	// 3) 畸形 Endpoint（带 userinfo、query、fragment）触发 NewRequest 失败时必须脱敏
	pBadEP := NewProvider(Config{
		Enabled:  true,
		Endpoint: "https://rcuser:rcsecret@rc.example.test/bad%zz?token=rc-tok-999#rcfrag",
	}, nil)
	if _, err := pBadEP.Ping(context.Background()); err == nil {
		t.Fatal("畸形 Endpoint 调用 Ping 应返回错误")
	} else {
		for _, leak := range []string{"rcuser", "rcsecret", "rc-tok-999", "rcfrag"} {
			if strings.Contains(err.Error(), leak) {
				t.Fatalf("rclone RC 请求构造错误泄露了敏感 Endpoint 片段 %q: %v", leak, err)
			}
		}
	}
}
