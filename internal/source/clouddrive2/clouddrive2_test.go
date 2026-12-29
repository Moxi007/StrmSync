package clouddrive2

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// --- 辅助测试服务端编码器 ---

func encodeTimestampMsg(sec int64) []byte {
	return appendVarintField(nil, 1, uint64(sec))
}

func encodeSystemInfoMsg(info SystemInfo) []byte {
	var b []byte
	b = appendBoolField(b, 1, info.IsLogin)
	b = appendStringField(b, 2, info.UserName)
	b = appendBoolField(b, 3, info.SystemReady)
	b = appendStringField(b, 4, info.SystemMessage)
	b = appendBoolField(b, 5, info.HasError)
	return b
}

func encodeJWTTokenMsg(rep jwtTokenReply) []byte {
	var b []byte
	b = appendBoolField(b, 1, rep.Success)
	b = appendStringField(b, 2, rep.ErrorMessage)
	b = appendStringField(b, 3, rep.Token)
	if rep.ExpSeconds > 0 {
		b = appendBytesField(b, 4, encodeTimestampMsg(rep.ExpSeconds))
	}
	return b
}

func encodeCloudDriveFileMsg(f cdFile) []byte {
	var b []byte
	b = appendStringField(b, 1, f.ID)
	b = appendStringField(b, 2, f.Name)
	b = appendStringField(b, 3, f.FullPathName)
	b = appendVarintField(b, 4, uint64(f.Size))
	b = appendVarintField(b, 5, uint64(f.FileType))
	if f.CreateTimeSec > 0 {
		b = appendBytesField(b, 6, encodeTimestampMsg(f.CreateTimeSec))
	}
	if f.WriteTimeSec > 0 {
		b = appendBytesField(b, 7, encodeTimestampMsg(f.WriteTimeSec))
	}
	b = appendBoolField(b, 30, f.IsDirectory)
	b = appendBoolField(b, 36, f.IsForbidden)
	return b
}

func encodeSubFilesReplyMsg(files []cdFile) []byte {
	var b []byte
	for _, f := range files {
		b = appendBytesField(b, 1, encodeCloudDriveFileMsg(f))
	}
	return b
}

func encodeDownloadURLPathInfoMsg(info downloadURLPathInfo) []byte {
	var b []byte
	b = appendStringField(b, 1, info.DownloadURLPath)
	b = appendVarintField(b, 2, info.ExpiresIn)
	b = appendStringField(b, 3, info.DirectURL)
	b = appendStringField(b, 4, info.UserAgent)
	for k, v := range info.AdditionalHeaders {
		var kv []byte
		kv = appendStringField(kv, 1, k)
		kv = appendStringField(kv, 2, v)
		b = appendBytesField(b, 5, kv)
	}
	return b
}

func decodeListSubFileReq(b []byte) (path string, forceRefresh bool) {
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireBytes:
			s, m, _ := readBytes(b)
			path = string(s)
			b = b[m:]
		case fn == 2 && wt == wireVarint:
			v, m, _ := readVarint(b)
			forceRefresh = v != 0
			b = b[m:]
		default:
			m, _ := skipField(b, wt)
			b = b[m:]
		}
	}
	return
}

func decodeGetTokenReq(b []byte) (user, pass string) {
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireBytes:
			s, m, _ := readBytes(b)
			user = string(s)
			b = b[m:]
		case fn == 2 && wt == wireBytes:
			s, m, _ := readBytes(b)
			pass = string(s)
			b = b[m:]
		default:
			m, _ := skipField(b, wt)
			b = b[m:]
		}
	}
	return
}

func decodeDownloadURLReq(b []byte) string {
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return ""
		}
		b = b[n:]
		if fn == 1 && wt == wireBytes {
			s, _, _ := readBytes(b)
			return string(s)
		}
		m, _ := skipField(b, wt)
		b = b[m:]
	}
	return ""
}

func writeGRPCGzipFrame(w io.Writer, payload []byte) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, _ = gz.Write(payload)
	_ = gz.Close()
	comp := buf.Bytes()
	var hdr [5]byte
	hdr[0] = 1
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(comp)))
	_, _ = w.Write(hdr[:])
	_, _ = w.Write(comp)
}

type mockCD2Server struct {
	mu           sync.Mutex
	validTokens  map[string]bool
	user         string
	pass         string
	tokenSeq     int
	expireFirst  bool
	expiredOnce  bool
	dirs         map[string][][]cdFile // dirPath -> multiple streamed chunks
	dirErrors    map[string]int        // dirPath -> gRPC status code
	dirFailOnce  map[string]int        // dirPath -> remaining transient failures
	downloads    map[string]downloadURLPathInfo
	staticFiles  map[string][]byte
	useGzip      bool
	getSubHits   atomic.Int64
	getTokenHits atomic.Int64
	lastForceRef atomic.Bool
}

func newMockCD2Server(t *testing.T, m *mockCD2Server) *httptest.Server {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/static/") {
			m.mu.Lock()
			body, ok := m.staticFiles[r.URL.Path]
			m.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		}

		// gRPC 请求
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		if m.useGzip {
			w.Header().Set("Grpc-Encoding", "gzip")
		}

		rawReq, err := readGRPCFrame(r.Body, r.Header.Get("Grpc-Encoding"))
		if err != nil && !errors.Is(err, io.EOF) {
			w.Header().Set("Grpc-Status", "3")
			w.Header().Set("Grpc-Message", "bad frame")
			w.WriteHeader(http.StatusOK)
			return
		}

		sendFrame := func(payload []byte) {
			if m.useGzip {
				writeGRPCGzipFrame(w, payload)
			} else {
				_, _ = w.Write(encodeGRPCFrame(payload))
			}
		}

		switch r.URL.Path {
		case rpcGetSystemInfo:
			w.WriteHeader(http.StatusOK)
			sendFrame(encodeSystemInfoMsg(SystemInfo{IsLogin: true, UserName: "tester", SystemReady: true}))
			w.Header().Set("Grpc-Status", "0")
			return

		case rpcGetToken:
			m.getTokenHits.Add(1)
			u, p := decodeGetTokenReq(rawReq)
			m.mu.Lock()
			ok := u == m.user && p == m.pass
			var tok string
			if ok {
				m.tokenSeq++
				tok = fmt.Sprintf("jwt-token-%d", m.tokenSeq)
				if m.validTokens == nil {
					m.validTokens = map[string]bool{}
				}
				m.validTokens[tok] = true
			}
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			if !ok {
				sendFrame(encodeJWTTokenMsg(jwtTokenReply{Success: false, ErrorMessage: "invalid credentials"}))
			} else {
				sendFrame(encodeJWTTokenMsg(jwtTokenReply{
					Success:    true,
					Token:      tok,
					ExpSeconds: time.Now().Add(time.Hour).Unix(),
				}))
			}
			w.Header().Set("Grpc-Status", "0")
			return
		}

		// 校验 Bearer Token
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		m.mu.Lock()
		valid := m.validTokens[auth]
		if valid && m.expireFirst && !m.expiredOnce {
			m.expiredOnce = true
			valid = false
		}
		m.mu.Unlock()
		if !valid {
			w.Header().Set("Grpc-Status", "16")
			w.Header().Set("Grpc-Message", "token%20expired")
			w.WriteHeader(http.StatusOK)
			return
		}

		switch r.URL.Path {
		case rpcGetSubFiles:
			m.getSubHits.Add(1)
			dirPath, forceRef := decodeListSubFileReq(rawReq)
			m.lastForceRef.Store(forceRef)
			m.mu.Lock()
			if rem := m.dirFailOnce[dirPath]; rem > 0 {
				m.dirFailOnce[dirPath] = rem - 1
				m.mu.Unlock()
				w.Header().Set("Grpc-Status", "14")
				w.Header().Set("Grpc-Message", "transient%20unavailable")
				w.WriteHeader(http.StatusOK)
				return
			}
			if code, hasErr := m.dirErrors[dirPath]; hasErr {
				m.mu.Unlock()
				w.Header().Set("Grpc-Status", fmt.Sprintf("%d", code))
				w.Header().Set("Grpc-Message", "dir%20error")
				w.WriteHeader(http.StatusOK)
				return
			}
			chunks := m.dirs[dirPath]
			m.mu.Unlock()

			w.WriteHeader(http.StatusOK)
			for _, ch := range chunks {
				sendFrame(encodeSubFilesReplyMsg(ch))
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
			w.Header().Set("Grpc-Status", "0")

		case rpcGetDownloadURLPath:
			p := decodeDownloadURLReq(rawReq)
			m.mu.Lock()
			info, ok := m.downloads[p]
			m.mu.Unlock()
			if !ok {
				w.Header().Set("Grpc-Status", "5")
				w.Header().Set("Grpc-Message", "not%20found")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusOK)
			sendFrame(encodeDownloadURLPathInfoMsg(info))
			w.Header().Set("Grpc-Status", "0")

		default:
			w.Header().Set("Grpc-Status", "12")
			w.Header().Set("Grpc-Message", "unimplemented")
			w.WriteHeader(http.StatusOK)
		}
	})

	h2s := &http2.Server{}
	srv := httptest.NewUnstartedServer(h2c.NewHandler(handler, h2s))
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func TestCloudDrive2StreamingScanAuthRetryAndGzip(t *testing.T) {
	ctx := context.Background()
	mock := &mockCD2Server{
		user:        "alice",
		pass:        "secret",
		expireFirst: true,
		useGzip:     true,
		dirFailOnce: map[string]int{"/115open/Media/Movies": 1},
		dirs: map[string][][]cdFile{
			"/": {},
			"/115open/Media": {
				{
					{ID: "d-1", Name: "Movies", FileType: 0, IsDirectory: true},
					{ID: "d-ex", Name: "SampleSkip", FileType: 0, IsDirectory: true},
					{ID: "bad-1", Name: "../escape.mkv", FileType: 1, Size: 500},
				},
				{
					{ID: "forb-1", Name: "locked.mkv", FileType: 1, Size: 500, IsForbidden: true},
					{ID: "f-root", Name: "root.mkv", FileType: 1, Size: 2048, WriteTimeSec: 1700000100},
				},
			},
			"/115open/Media/Movies": {
				{
					{ID: "f-1", Name: "Hero.mkv", FileType: 1, Size: 4096, WriteTimeSec: 1700000200},
					{ID: "f-small", Name: "tiny.mkv", FileType: 1, Size: 10, WriteTimeSec: 1700000200},
					{ID: "m-1", Name: "Hero.nfo", FileType: 1, Size: 32, WriteTimeSec: 1700000200},
				},
			},
			"/115open/Media/SampleSkip": {
				{
					{ID: "f-ignored", Name: "ignored.mkv", FileType: 1, Size: 9999},
				},
			},
		},
	}
	srv := newMockCD2Server(t, mock)

	p := NewProvider(Config{
		Enabled:           true,
		Endpoint:          srv.URL,
		AuthType:          config.DirectAuthTypePassword,
		Username:          "alice",
		Password:          "secret",
		ForceRefresh:      true,
		ParallelWorkers:   4,
		RequestTimeoutSec: 10,
		MaxRetries:        2,
		RootMappings: []config.CloudDrive2RootMapping{
			{ID: "m1", LocalPath: "/cd2/media", RemotePath: "/115open/Media"},
		},
	}, nil)

	info, err := p.Ping(ctx)
	if err != nil || !info.IsLogin || info.UserName != "tester" {
		t.Fatalf("Ping 失败: info=%+v err=%v", info, err)
	}
	cnt, err := p.TestMapping(ctx, "/115open/Media")
	if err != nil || cnt != 5 {
		t.Fatalf("TestMapping 返回异常: cnt=%d err=%v", cnt, err)
	}

	task := &config.TaskConfig{
		ID:                 "t-cd2",
		Name:               "CD2Scan",
		Enabled:            true,
		SourceType:         config.SourceTypeCloudDrive2,
		Src:                "/cd2/media",
		Dst:                "/strm/cd2",
		Extensions:         []string{".mkv"},
		ExcludeKeywords:    []string{"sampleskip"},
		MinFileSize:        "100",
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
	}

	var videos, metas []source.Entry
	sum, err := p.ScanBatches(ctx, task, func(b source.DirBatch) error {
		for _, e := range b.Entries {
			if e.IsMetadata {
				metas = append(metas, e)
			} else {
				videos = append(videos, e)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBatches 失败: %v", err)
	}
	// ../escape.mkv + locked.mkv (isForbidden) -> 2 个 fail-closed ListErrors
	if sum.ListErrors != 2 {
		t.Fatalf("预期 ListErrors=2（路径穿越 + isForbidden），实际 %+v", sum)
	}
	if len(videos) != 2 || len(metas) != 1 {
		t.Fatalf("预期 2 视频 + 1 伴生，实际 videos=%+v metas=%+v", videos, metas)
	}
	if metas[0].FileID != "/115open/Media/Movies/Hero.nfo" {
		t.Fatalf("伴生下载定位符错误: %+v", metas[0])
	}
	if !mock.lastForceRef.Load() {
		t.Fatal("ForceRefresh 标志未透传到 ListSubFileRequest")
	}
	if mock.getTokenHits.Load() < 2 {
		t.Fatalf("预期过期 token 触发自动重新登录（>=2 次 GetToken），实际 %d", mock.getTokenHits.Load())
	}
}

func TestCloudDrive2CollisionsErrorsAndEmitCancel(t *testing.T) {
	ctx := context.Background()
	mock := &mockCD2Server{
		validTokens: map[string]bool{"api-tok-1": true},
		dirErrors:   map[string]int{"/root/Broken": grpcCodePermissionDenied},
		dirs: map[string][][]cdFile{
			"/root": {
				{
					{ID: "d-s1", Name: "Σ", FileType: 0, IsDirectory: true},
					{ID: "d-s2", Name: "ς", FileType: 0, IsDirectory: true},
					{ID: "d-err", Name: "Broken", FileType: 0, IsDirectory: true},
					{ID: "f-1", Name: "ﬀ.mkv", FileType: 1, Size: 100},
					{ID: "f-2", Name: "FF.mp4", FileType: 1, Size: 200},
				},
			},
			"/root/Σ": {
				{{ID: "f-ok", Name: "ep1.mkv", FileType: 1, Size: 100}},
			},
		},
	}
	srv := newMockCD2Server(t, mock)

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypeToken,
		Token:           "api-tok-1",
		ParallelWorkers: 3,
		MaxRetries:      0,
		RootMappings: []config.CloudDrive2RootMapping{
			{ID: "m1", LocalPath: "/cd2", RemotePath: "/root"},
		},
	}, nil)

	task := &config.TaskConfig{
		ID:         "t-cd2-coll",
		Name:       "CD2Coll",
		Enabled:    true,
		SourceType: config.SourceTypeCloudDrive2,
		Src:        "/cd2",
		Dst:        "/strm/cd2",
		Extensions: []string{".mkv", ".mp4"},
	}
	sum, err := p.Scan(ctx, task, func(source.Entry) error { return nil })
	if err != nil {
		t.Fatalf("扫描返回意外致命错误: %v", err)
	}
	// Σ/ς 目录碰撞 + Broken 403 + ﬀ.mkv/FF.mp4 文件碰撞 -> 3 个 ListErrors
	if sum.ListErrors != 3 {
		t.Fatalf("预期 ListErrors=3（目录碰撞 + 目录错误 + 文件折叠碰撞），实际 %+v", sum)
	}

	// emit 报错必须在限时内退出，不得死锁
	boom := errors.New("emit boom")
	done := make(chan error, 1)
	go func() {
		_, sErr := p.Scan(ctx, task, func(source.Entry) error { return boom })
		done <- sErr
	}()
	select {
	case got := <-done:
		if !errors.Is(got, boom) {
			t.Fatalf("emit 报错应原样透传: got=%v want=%v", got, boom)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("emit 报错导致 worker 池死锁")
	}
}

func TestCloudDrive2DownloadFileDirectAndPlaceholder(t *testing.T) {
	ctx := context.Background()

	// 第三方直链服务器：验证仅透传安全白名单头（Referer/User-Agent），绝不转发 Authorization/Cookie/自定义头/Host
	var gotUA, gotReferer, gotAuth, gotCookie, gotCustom string
	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotReferer = r.Header.Get("Referer")
		gotAuth = r.Header.Get("Authorization")
		gotCookie = r.Header.Get("Cookie")
		gotCustom = r.Header.Get("X-CD2-Sign")
		_, _ = io.WriteString(w, "<direct-nfo/>")
	}))
	defer directSrv.Close()

	mock := &mockCD2Server{
		validTokens: map[string]bool{"api-tok-dl": true},
		downloads: map[string]downloadURLPathInfo{
			"/115/Movies/direct.nfo": {
				DirectURL: directSrv.URL + "/file.nfo",
				UserAgent: "CD2-Agent/1.0",
				AdditionalHeaders: map[string]string{
					"Referer":       "https://115.com/",
					"Authorization": "Bearer leaked-secret",
					"Cookie":        "SID=leaked-cookie",
					"X-CD2-Sign":    "non-allowlisted",
					"Host":          "evil.override",
				},
			},
			"/115/Movies/static.nfo": {
				DownloadURLPath: "/static/{SCHEME}/{HOST}/{PREVIEW}/115/Movies/static.nfo?token=signed",
			},
		},
		staticFiles: map[string][]byte{},
	}
	srv := newMockCD2Server(t, mock)
	// 注册展开占位符后的静态路径
	epHost := strings.TrimPrefix(srv.URL, "http://")
	mock.staticFiles["/static/http/"+epHost+"/false/115/Movies/static.nfo"] = []byte("<static-nfo/>")

	p := NewProvider(Config{
		Enabled:  true,
		Endpoint: srv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    "api-tok-dl",
	}, nil)

	var buf1 bytes.Buffer
	if err := p.DownloadFile(ctx, "/115/Movies/direct.nfo", &buf1); err != nil {
		t.Fatalf("直链下载失败: %v", err)
	}
	if buf1.String() != "<direct-nfo/>" || gotUA != "CD2-Agent/1.0" || gotReferer != "https://115.com/" {
		t.Fatalf("直链下载内容或白名单请求头异常: body=%q ua=%q referer=%q", buf1.String(), gotUA, gotReferer)
	}
	if gotAuth != "" || gotCookie != "" || gotCustom != "" {
		t.Fatalf("直链下载绝不可转发敏感或非白名单头: auth=%q cookie=%q custom=%q", gotAuth, gotCookie, gotCustom)
	}

	var buf2 bytes.Buffer
	if err := p.DownloadFile(ctx, "/115/Movies/static.nfo", &buf2); err != nil {
		t.Fatalf("占位符路径下载失败: %v", err)
	}
	if buf2.String() != "<static-nfo/>" {
		t.Fatalf("占位符下载内容异常: %q", buf2.String())
	}

	// 拒绝路径穿越下载（校验发生在 Clean 之前）
	if err := p.DownloadFile(ctx, "/115/../etc/passwd", io.Discard); err == nil || !strings.Contains(err.Error(), "..") {
		t.Fatalf("包含 '..' 的路径必须被本地路径校验直接拒绝: %v", err)
	}
}

func TestCloudDrive2StreamCapsAndErrorSecretRedaction(t *testing.T) {
	ctx := context.Background()

	// 1) gRPC 流累计帧数上限 fail-closed 拦截
	origFrames := maxGRPCStreamFrames
	maxGRPCStreamFrames = 2
	t.Cleanup(func() { maxGRPCStreamFrames = origFrames })

	mock := &mockCD2Server{
		validTokens: map[string]bool{"tok-cap": true},
		dirs: map[string][][]cdFile{
			"/root": {
				{{ID: "1", Name: "a.mkv", FileType: 1, Size: 100}},
				{{ID: "2", Name: "b.mkv", FileType: 1, Size: 100}},
				{{ID: "3", Name: "c.mkv", FileType: 1, Size: 100}},
			},
		},
	}
	srv := newMockCD2Server(t, mock)
	p := NewProvider(Config{
		Enabled:  true,
		Endpoint: srv.URL,
		AuthType: config.DirectAuthTypeToken,
		Token:    "tok-cap",
		RootMappings: []config.CloudDrive2RootMapping{
			{ID: "m1", LocalPath: "/cd2", RemotePath: "/root"},
		},
	}, nil)
	sum, err := p.ScanBatches(ctx, &config.TaskConfig{
		ID: "t-cap", Name: "Cap", Enabled: true, SourceType: config.SourceTypeCloudDrive2,
		Src: "/cd2", Dst: "/strm", Extensions: []string{".mkv"},
	}, func(source.DirBatch) error { return nil })
	if err != nil {
		t.Fatalf("单目录超限应计入 ListErrors 而非致命崩溃: %v", err)
	}
	if sum.ListErrors == 0 {
		t.Fatalf("超过 gRPC 流帧数上限必须计入 ListErrors (fail-closed): %+v", sum)
	}

	// 2) 登录错误消息回显密码时必须脱敏
	const secretPass = "cd2-ultra-secret-pass"
	leakSrv := httptest.NewUnstartedServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(encodeGRPCFrame(encodeJWTTokenMsg(jwtTokenReply{
			Success:      false,
			ErrorMessage: "bad password: " + secretPass + " see HTTPS://u:p@auth.example.test/cb?token=leaked-url-tok#frag",
		})))
		w.Header().Set("Grpc-Status", "0")
	}), &http2.Server{}))
	leakSrv.Start()
	defer leakSrv.Close()

	pLeak := NewProvider(Config{
		Enabled:  true,
		Endpoint: leakSrv.URL,
		AuthType: config.DirectAuthTypePassword,
		Username: "bob",
		Password: secretPass,
	}, nil)
	_, err = pLeak.ensureToken(ctx, pLeak.cfg, pLeak.client, true, "")
	if err == nil {
		t.Fatal("错误密码登录应失败")
	}
	if strings.Contains(err.Error(), secretPass) || strings.Contains(err.Error(), "leaked-url-tok") || strings.Contains(err.Error(), "#frag") {
		t.Fatalf("CloudDrive2 登录错误消息泄露了明文密码或签名 URL: %v", err)
	}

	// 3) Ping 必须对已缓存的 JWT 执行脱敏（即使在 SystemMessage 中回显）
	const cachedTok = "jwt-cached-ping-secret"
	pingLeakSrv := httptest.NewUnstartedServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(encodeGRPCFrame(encodeSystemInfoMsg(SystemInfo{
			IsLogin:       true,
			SystemReady:   false,
			HasError:      true,
			SystemMessage: "session error with " + cachedTok,
		})))
		w.Header().Set("Grpc-Status", "0")
	}), &http2.Server{}))
	pingLeakSrv.Start()
	defer pingLeakSrv.Close()

	pPing := NewProvider(Config{
		Enabled:  true,
		Endpoint: pingLeakSrv.URL,
		AuthType: config.DirectAuthTypePassword,
		Username: "bob",
		Password: "pw",
	}, nil)
	pPing.authMu.Lock()
	pPing.jwt = cachedTok
	pPing.jwtExp = time.Now().Add(time.Hour)
	pPing.authMu.Unlock()
	info, pErr := pPing.Ping(ctx)
	if pErr == nil {
		t.Fatal("HasError=true 时 Ping 应返回错误")
	}
	if strings.Contains(pErr.Error(), cachedTok) || (info != nil && strings.Contains(info.SystemMessage, cachedTok)) {
		t.Fatalf("Ping 未脱敏已缓存 JWT: info=%+v err=%v", info, pErr)
	}

	// 4) unary RPC 在首帧之后仍有 >4096 字节多余数据且 trailer 非 OK 时必须捕获非 OK；若 trailer=0 但含多余帧也必须拒绝
	for _, trailerStatus := range []string{"13", "0"} {
		extraSrv := httptest.NewUnstartedServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(encodeGRPCFrame(encodeSystemInfoMsg(SystemInfo{IsLogin: true, SystemReady: true})))
			// 追加 >8KB 第二帧
			_, _ = w.Write(encodeGRPCFrame(appendStringField(nil, 2, strings.Repeat("x", 8192))))
			w.Header().Set("Grpc-Status", trailerStatus)
			if trailerStatus != "0" {
				w.Header().Set("Grpc-Message", "late%20trailer%20failure")
			}
		}), &http2.Server{}))
		extraSrv.Start()
		gc := newGRPCClient(5*time.Second, source.NewSafeHTTPClient(5*time.Second))
		_, uErr := gc.unary(ctx, extraSrv.URL, rpcGetSystemInfo, "", nil)
		extraSrv.Close()
		if uErr == nil {
			t.Fatalf("unary 含多余帧 (trailer=%s) 必须报错", trailerStatus)
		}
		if trailerStatus == "13" && !strings.Contains(uErr.Error(), "code=13") {
			t.Fatalf("unary 读至 EOF 后应捕获延迟 trailer code=13，实际: %v", uErr)
		}
	}

	// 5) 下载不可达签名直链时，url.Error 中的 token/query/fragment 必须被脱敏
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	const cd2Sig = "cd2-signed-query-888"
	mockSig := &mockCD2Server{
		validTokens: map[string]bool{"tok-sig": true},
		downloads: map[string]downloadURLPathInfo{
			"/115/signed.nfo": {DirectURL: deadURL + "/dl.nfo?token=" + cd2Sig + "#cd2frag"},
		},
	}
	sigSrv := newMockCD2Server(t, mockSig)
	pSig := NewProvider(Config{Enabled: true, Endpoint: sigSrv.URL, AuthType: config.DirectAuthTypeToken, Token: "tok-sig"}, nil)
	if err := pSig.DownloadFile(ctx, "/115/signed.nfo", io.Discard); err == nil {
		t.Fatal("不可达签名直链应返回错误")
	} else if strings.Contains(err.Error(), cd2Sig) || strings.Contains(err.Error(), "cd2frag") {
		t.Fatalf("CloudDrive2 下载错误泄露了签名 URL 参数或 fragment: %v", err)
	}

	// 6) TestMapping 必须拒绝相对路径、'..' 与控制字符且零 RPC 请求，允许根目录 '/'
	beforeHits := mockSig.getSubHits.Load()
	for _, bad := range []string{"", "115open/rel", "/115/../etc", "/115/bad\r\nx", "/115/nul\x00"} {
		if _, err := pSig.TestMapping(ctx, bad); err == nil {
			t.Fatalf("TestMapping(%q) 应被本地安全校验拒绝", bad)
		}
	}
	if mockSig.getSubHits.Load() != beforeHits {
		t.Fatalf("非法目录路径不应触发任何 gRPC 调用: delta=%d", mockSig.getSubHits.Load()-beforeHits)
	}
	if _, err := pSig.TestMapping(ctx, "/"); err != nil {
		t.Fatalf("TestMapping(\"/\") 应允许根目录探测: %v", err)
	}

	// 7) 畸形签名 directUrl 触发 url.Parse 错误时绝不可泄露 query / fragment / userinfo
	mockSig.mu.Lock()
	mockSig.downloads["/115/malformed.nfo"] = downloadURLPathInfo{
		DirectURL: "HTTPS://u:p@cdn.example.test/bad\x7f?token=mal-cd2-secret#malfrag",
	}
	mockSig.mu.Unlock()
	if err := pSig.DownloadFile(ctx, "/115/malformed.nfo", io.Discard); err == nil {
		t.Fatal("畸形 directUrl 应返回错误")
	} else if strings.Contains(err.Error(), "mal-cd2-secret") || strings.Contains(err.Error(), "malfrag") || strings.Contains(err.Error(), "u:p") {
		t.Fatalf("畸形 directUrl 解析错误泄露了敏感片段: %v", err)
	}

	// 8) UpdateConfig 夹取超大并发、超时与重试上限，负数重试回落默认值
	pClamp := NewProvider(Config{
		Enabled:           true,
		Endpoint:          sigSrv.URL,
		ParallelWorkers:   999,
		RequestTimeoutSec: 99999,
		MaxRetries:        99999,
	}, nil)
	gotClamp, _ := pClamp.snapshot()
	if gotClamp.ParallelWorkers != config.MaxDirectWorkers ||
		gotClamp.RequestTimeoutSec != config.MaxDirectTimeoutSec ||
		gotClamp.MaxRetries != config.MaxDirectMaxRetries {
		t.Fatalf("UpdateConfig 上限夹取异常: %+v", gotClamp)
	}
	pClamp.UpdateConfig(Config{Enabled: true, Endpoint: sigSrv.URL, MaxRetries: -5})
	gotNeg, _ := pClamp.snapshot()
	if gotNeg.MaxRetries != config.DefaultDirectMaxRetries {
		t.Fatalf("负数 MaxRetries 应回落默认值 %d，实际 %d", config.DefaultDirectMaxRetries, gotNeg.MaxRetries)
	}
}

func TestCloudDrive2AuthRefreshDecoupledFromMaxRetriesAndSingleFlight(t *testing.T) {
	ctx := context.Background()

	// 场景 A：MaxRetries == 0 时遇到过期 JWT，仍应独立刷新一次并成功返回
	mockZero := &mockCD2Server{
		user:        "alice",
		pass:        "secret-a",
		expireFirst: true,
		dirs: map[string][][]cdFile{
			"/root": {{{ID: "f1", Name: "ok.mkv", FileType: 1, Size: 100}}},
		},
	}
	srvZero := newMockCD2Server(t, mockZero)
	pZero := NewProvider(Config{
		Enabled:    true,
		Endpoint:   srvZero.URL,
		AuthType:   config.DirectAuthTypePassword,
		Username:   "alice",
		Password:   "secret-a",
		MaxRetries: 0,
	}, nil)
	n, err := pZero.TestMapping(ctx, "/root")
	if err != nil || n != 1 {
		t.Fatalf("MaxRetries=0 遇到过期 JWT 应刷新一次后成功: n=%d err=%v", n, err)
	}
	if got := mockZero.getTokenHits.Load(); got != 2 {
		t.Fatalf("首次登录 + 过期刷新应共调用 2 次 GetToken，实际 %d", got)
	}

	// 场景 B：刷新后再遇瞬态错误（Unavailable），后续瞬态重试不应重复强制调用 GetToken
	mockAfter := &mockCD2Server{
		user:        "alice",
		pass:        "secret-b",
		expireFirst: true,
		dirFailOnce: map[string]int{"/root": 2},
		dirs: map[string][][]cdFile{
			"/root": {{{ID: "f2", Name: "ok2.mkv", FileType: 1, Size: 100}}},
		},
	}
	srvAfter := newMockCD2Server(t, mockAfter)
	pAfter := NewProvider(Config{
		Enabled:    true,
		Endpoint:   srvAfter.URL,
		AuthType:   config.DirectAuthTypePassword,
		Username:   "alice",
		Password:   "secret-b",
		MaxRetries: 2,
	}, nil)
	n, err = pAfter.TestMapping(ctx, "/root")
	if err != nil || n != 1 {
		t.Fatalf("刷新后再遇 2 次瞬态失败应重试成功: n=%d err=%v", n, err)
	}
	if got := mockAfter.getTokenHits.Load(); got != 2 {
		t.Fatalf("刷新后瞬态重试绝不可重复调用 GetToken，期望 2 次实际 %d", got)
	}

	// 场景 C：多个并发 worker 持同一旧 JWT 同时收到 Unauthenticated，应单飞仅发起 1 次刷新 GetToken
	mockSF := &mockCD2Server{
		user: "alice",
		pass: "secret-c",
		dirs: map[string][][]cdFile{
			"/d1": {{{ID: "1", Name: "a.mkv", FileType: 1, Size: 10}}},
		},
	}
	srvSF := newMockCD2Server(t, mockSF)
	pSF := NewProvider(Config{
		Enabled:    true,
		Endpoint:   srvSF.URL,
		AuthType:   config.DirectAuthTypePassword,
		Username:   "alice",
		Password:   "secret-c",
		MaxRetries: 0,
	}, nil)
	// 先预置一个已失效的旧 JWT，并用屏障让 8 个并发 worker 同时以相同 staleToken 触发强制刷新
	pSF.authMu.Lock()
	pSF.jwt = "stale-jwt-0"
	pSF.jwtExp = time.Now().Add(time.Hour)
	pSF.authMu.Unlock()

	cfgSF, clSF := pSF.snapshot()
	startCh := make(chan struct{})
	var readyWG, doneWG sync.WaitGroup
	tokCh := make(chan string, 8)
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		readyWG.Add(1)
		doneWG.Add(1)
		go func() {
			defer doneWG.Done()
			readyWG.Done()
			<-startCh
			tok, rErr := pSF.ensureToken(ctx, cfgSF, clSF, true, "stale-jwt-0")
			if rErr != nil {
				errCh <- rErr
				return
			}
			tokCh <- tok
		}()
	}
	readyWG.Wait()
	close(startCh)
	doneWG.Wait()
	close(errCh)
	close(tokCh)
	for lErr := range errCh {
		t.Fatalf("并发单飞刷新不应失败: %v", lErr)
	}
	for tok := range tokCh {
		if tok != "jwt-token-1" {
			t.Fatalf("并发单飞刷新应统一返回新令牌 jwt-token-1，实际 %q", tok)
		}
	}
	if got := mockSF.getTokenHits.Load(); got != 1 {
		t.Fatalf("8 个并发 worker 共享同一过期令牌应单飞仅刷新 1 次 GetToken，实际 %d", got)
	}
	if n, err := pSF.TestMapping(ctx, "/d1"); err != nil || n != 1 {
		t.Fatalf("单飞刷新后复用新令牌列目录应成功: n=%d err=%v", n, err)
	}
	if got := mockSF.getTokenHits.Load(); got != 1 {
		t.Fatalf("复用有效新令牌不应再次触发 GetToken，实际 %d", got)
	}

	// 场景 D：末次瞬态重试恰好撞上 JWT 过期（MaxRetries=1，第 0 次 Unavailable 后第 1 次 Unauthenticated）
	var seqHits atomic.Int32
	var seqTokenHits atomic.Int32
	seqSrv := httptest.NewUnstartedServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		_, _ = readGRPCFrame(r.Body, r.Header.Get("Grpc-Encoding"))
		switch r.URL.Path {
		case rpcGetToken:
			c := seqTokenHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(encodeGRPCFrame(encodeJWTTokenMsg(jwtTokenReply{
				Success:    true,
				Token:      fmt.Sprintf("seq-jwt-%d", c),
				ExpSeconds: time.Now().Add(time.Hour).Unix(),
			})))
			w.Header().Set("Grpc-Status", "0")
		case rpcGetSubFiles:
			h := seqHits.Add(1)
			auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			switch {
			case h == 1:
				w.Header().Set("Grpc-Status", "14")
				w.Header().Set("Grpc-Message", "unavailable")
				w.WriteHeader(http.StatusOK)
			case h == 2 && auth == "seq-jwt-1":
				w.Header().Set("Grpc-Status", "16")
				w.Header().Set("Grpc-Message", "expired")
				w.WriteHeader(http.StatusOK)
			case auth == "seq-jwt-2":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(encodeGRPCFrame(encodeSubFilesReplyMsg([]cdFile{{ID: "x", Name: "final.mkv", FileType: 1, Size: 10}})))
				w.Header().Set("Grpc-Status", "0")
			default:
				w.Header().Set("Grpc-Status", "13")
				w.WriteHeader(http.StatusOK)
			}
		}
	}), &http2.Server{}))
	seqSrv.Start()
	defer seqSrv.Close()

	pSeq := NewProvider(Config{
		Enabled:    true,
		Endpoint:   seqSrv.URL,
		AuthType:   config.DirectAuthTypePassword,
		Username:   "alice",
		Password:   "secret-d",
		MaxRetries: 1,
	}, nil)
	if n, err := pSeq.TestMapping(ctx, "/root"); err != nil || n != 1 {
		t.Fatalf("末次瞬态重试撞上 JWT 过期应刷新成功: n=%d err=%v", n, err)
	}
	if seqTokenHits.Load() != 2 || seqHits.Load() != 3 {
		t.Fatalf("末次重试刷新调用计数异常: tokenHits=%d subHits=%d", seqTokenHits.Load(), seqHits.Load())
	}
}
