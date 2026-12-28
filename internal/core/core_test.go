package core

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

type fakeProvider struct {
	name      string
	entries   []source.Entry
	summary   source.ScanSummary
	scanErr   error
	scanCalls atomic.Int64
}

func (f *fakeProvider) Name() string {
	if f.name == "" {
		return config.SourceTypeLocal
	}
	return f.name
}

func (f *fakeProvider) Scan(_ context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	f.scanCalls.Add(1)
	for _, e := range f.entries {
		if err := emit(e); err != nil {
			return f.summary, err
		}
	}
	return f.summary, f.scanErr
}

func newTestManager(t *testing.T, cfg config.Config, prov source.Provider) (*Manager, *store.Store) {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("打开测试状态库失败: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	log := pluginsdk.NewLogger(io.Discard)
	mgr := NewManager(cfg, st, nil, log)
	if prov != nil {
		mgr.RegisterProvider(prov)
	}
	return mgr, st
}

func baseTask(id string, src, dst string) config.TaskConfig {
	return config.TaskConfig{
		ID:                 id,
		Name:               "任务-" + id,
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                src,
		Dst:                dst,
		Mode:               config.ModeLocal,
		Extensions:         []string{".mkv"},
		MetadataExtensions: []string{".nfo", ".srt", ".jpg"},
		GC: config.GCConfig{
			MissThreshold:  1,
			MaxDeleteRatio: 0.1,
		},
	}
}

func TestWriteAtomicPreserveMtimeAndRFC3986(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "a.strm")
	w := NewWriter()
	written, err := w.WriteAtomic(dst, "hello", false)
	if err != nil || !written {
		t.Fatalf("首次原子写入失败: written=%v err=%v", written, err)
	}
	oldTime := time.Unix(1700000000, 0)
	if err := os.Chtimes(dst, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	written, err = w.WriteAtomic(dst, "hello", false)
	if err != nil || written {
		t.Fatalf("内容未变应跳过写盘: written=%v err=%v", written, err)
	}
	fi, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if fi.ModTime().Unix() != oldTime.Unix() {
		t.Fatalf("内容未变时 mtime 应保留: got=%d want=%d", fi.ModTime().Unix(), oldTime.Unix())
	}
	written, err = w.WriteAtomic(dst, "new-content", false)
	if err != nil || !written {
		t.Fatalf("内容变化应重写: written=%v err=%v", written, err)
	}
	raw, _ := os.ReadFile(dst)
	if string(raw) != "new-content" {
		t.Fatalf("重写内容错误: %q", raw)
	}

	dryPath := filepath.Join(t.TempDir(), "dry.strm")
	written, err = w.WriteAtomic(dryPath, "dry", true)
	if err != nil || !written {
		t.Fatalf("dryRun 新文件应返回 written=true: written=%v err=%v", written, err)
	}
	if _, err := os.Stat(dryPath); !os.IsNotExist(err) {
		t.Fatalf("dryRun 不应创建文件: %v", err)
	}

	task := &config.TaskConfig{
		Dst:       "/dst",
		Mode:      config.ModeURL,
		URLPrefix: "https://cdn.example.com/strm",
	}
	content, err := RenderContent(task, "/src/Movies/Test Movie (2024)+&中文.mkv", "Movies/Test Movie (2024)+&中文.mkv")
	if err != nil {
		t.Fatal(err)
	}
	wantURL := "https://cdn.example.com/strm/Movies/Test%20Movie%20%282024%29%2B%26%E4%B8%AD%E6%96%87.mkv"
	if content != wantURL {
		t.Fatalf("RFC3986 编码错误:\n got=%s\nwant=%s", content, wantURL)
	}

	task.Mode = config.ModeLocal
	task.PathMappings = []config.PathMapping{
		{From: "/mnt/cloud", To: "/media/cloud"},
		{From: "/mnt/cloud/anime", To: "/anime"},
	}
	content, err = RenderContent(task, "/mnt/cloud/anime/EP01.mkv", "EP01.mkv")
	if err != nil {
		t.Fatal(err)
	}
	if content != "/anime/EP01.mkv" {
		t.Fatalf("最长前缀路径映射错误: %q", content)
	}
	content, err = RenderContent(task, "/mnt/cloud/anime2/EP02.mkv", "EP02.mkv")
	if err != nil {
		t.Fatal(err)
	}
	if content != "/media/cloud/anime2/EP02.mkv" {
		t.Fatalf("路径映射应遵循目录边界: %q", content)
	}
	if _, err := RenderContent(task, "/mnt/cloud/bad\nname.mkv", "bad.mkv"); err == nil {
		t.Fatal("含换行符的路径应被拒绝")
	}

	if _, err := ComputeStrmPath(task, "../evil.mkv"); err == nil {
		t.Fatal("穿越相对路径应被 ComputeStrmPath 拒绝")
	}
	gotPath, err := ComputeStrmPath(&config.TaskConfig{Dst: "/dst"}, "Movies/Foo.mkv")
	if err != nil || gotPath != filepath.FromSlash("/dst/Movies/Foo.strm") {
		t.Fatalf("ComputeStrmPath 错误: %q err=%v", gotPath, err)
	}
}

func TestManagerDryRunOverwriteRewriteAndGCSideEffects(t *testing.T) {
	ctx := context.Background()
	src := "/fake/src"
	dst := filepath.Join(t.TempDir(), "dst")
	taskCfg := baseTask("task-m", src, dst)
	taskCfg.OverwriteExisting = false
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{taskCfg}
	cfg.Normalize()

	prov := &fakeProvider{
		summary: source.ScanSummary{FullScan: true, ScanMode: "full"},
		entries: []source.Entry{{
			Kind: source.KindUpsert, SrcPath: src + "/a.mkv", RelPath: "a.mkv", Size: 100, ModTime: 1000,
		}},
	}
	mgr, st := newTestManager(t, cfg, prov)

	// Dry-Run：零磁盘与索引副作用
	hist, err := mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual", DryRun: true})
	if err != nil {
		t.Fatalf("DryRun 执行失败: %v", err)
	}
	if !hist.DryRun || hist.Processed != 1 {
		t.Fatalf("DryRun 历史记录异常: %+v", hist)
	}
	strmPath := filepath.Join(dst, "a.strm")
	if _, err := os.Stat(strmPath); !os.IsNotExist(err) {
		t.Fatalf("DryRun 不应写入 .strm: %v", err)
	}
	if rec, _ := st.GetFile(ctx, "task-m", src+"/a.mkv"); rec != nil {
		t.Fatalf("DryRun 不应写入索引: %+v", rec)
	}

	// 首次正式运行
	hist, err = mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("正式执行失败: %v", err)
	}
	if hist.Processed != 1 || hist.Skipped != 0 {
		t.Fatalf("首次运行历史异常: %+v", hist)
	}
	raw, err := os.ReadFile(strmPath)
	if err != nil || string(raw) != src+"/a.mkv" {
		t.Fatalf(".strm 内容错误: %q err=%v", raw, err)
	}
	rec, _ := st.GetFile(ctx, "task-m", src+"/a.mkv")
	if rec == nil || rec.FileSize != 100 || rec.ModTime != 1000 {
		t.Fatalf("索引记录错误: %+v", rec)
	}

	// 源文件未变且 overwrite_existing=false：跳过并保留 mtime
	oldTime := time.Unix(1700000100, 0)
	if err := os.Chtimes(strmPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	hist, err = mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatal(err)
	}
	if hist.Skipped != 1 || hist.Processed != 0 {
		t.Fatalf("未变化文件应被跳过: %+v", hist)
	}
	fi, _ := os.Stat(strmPath)
	if fi.ModTime().Unix() != oldTime.Unix() {
		t.Fatalf("未变化文件 mtime 应保留: %d", fi.ModTime().Unix())
	}

	// overwrite_existing=false 但源文件已变化：必须正确更新内容与索引
	if err := os.WriteFile(strmPath, []byte("stale-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	prov.entries[0].Size = 200
	prov.entries[0].ModTime = 2000
	hist, err = mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatal(err)
	}
	if hist.Processed != 1 {
		t.Fatalf("源文件变更应重新生成 STRM: %+v", hist)
	}
	raw, _ = os.ReadFile(strmPath)
	if string(raw) != src+"/a.mkv" {
		t.Fatalf("源文件变更后 .strm 内容未修复: %q", raw)
	}
	rec, _ = st.GetFile(ctx, "task-m", src+"/a.mkv")
	if rec.FileSize != 200 || rec.ModTime != 2000 {
		t.Fatalf("源文件变更后索引未更新: %+v", rec)
	}

	// 索引缺失但磁盘已存在 .strm 且 overwrite_existing=false：跳过写盘并回填索引
	prePath := filepath.Join(dst, "b.strm")
	if err := os.WriteFile(prePath, []byte("preexisting"), 0o644); err != nil {
		t.Fatal(err)
	}
	prov.entries = append(prov.entries, source.Entry{
		Kind: source.KindUpsert, SrcPath: src + "/b.mkv", RelPath: "b.mkv", Size: 50, ModTime: 500,
	})
	hist, err = mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = os.ReadFile(prePath)
	if string(raw) != "preexisting" {
		t.Fatalf("overwrite_existing=false 不应覆盖已有文件: %q", raw)
	}
	recB, _ := st.GetFile(ctx, "task-m", src+"/b.mkv")
	if recB == nil || recB.FileSize != 50 {
		t.Fatalf("应回填已有 .strm 的索引: %+v", recB)
	}

	// RewriteOnly：按最新模板重写存量 STRM，且不重新扫描数据源
	beforeCalls := prov.scanCalls.Load()
	newCfg := mgr.Config()
	newCfg.Tasks[0].Mode = config.ModeURL
	newCfg.Tasks[0].URLPrefix = "https://cdn.example.com/strm"
	mgr.UpdateConfig(newCfg)
	hist, err = mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual", RewriteOnly: true})
	if err != nil {
		t.Fatalf("RewriteOnly 失败: %v", err)
	}
	if prov.scanCalls.Load() != beforeCalls {
		t.Fatal("RewriteOnly 不应触发数据源扫描")
	}
	if hist.Processed < 2 {
		t.Fatalf("RewriteOnly 应重写存量 STRM: %+v", hist)
	}
	raw, _ = os.ReadFile(strmPath)
	if string(raw) != "https://cdn.example.com/strm/a.mkv" {
		t.Fatalf("RewriteOnly 内容错误: %q", raw)
	}

	// DryRun 下 GC 不得删除磁盘文件或索引
	gcDst := filepath.Join(t.TempDir(), "gcdst")
	os.MkdirAll(gcDst, 0o755)
	gcStale := filepath.Join(gcDst, "stale.strm")
	if err := os.WriteFile(gcStale, []byte("/x/stale.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: "task-m", SrcPath: src + "/stale.mkv", StrmPath: gcStale, LastSeen: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	dryCfg := mgr.Config()
	dryCfg.Tasks[0].Dst = gcDst
	dryCfg.Tasks[0].GC.DeleteInvalidStrm = true
	dryCfg.Tasks[0].GC.MissThreshold = 1
	dryCfg.Tasks[0].GC.MaxDeleteRatio = 0.5
	mgr.UpdateConfig(dryCfg)
	prov.entries = nil
	if _, err := mgr.RunTaskSync(ctx, "task-m", RunOptions{Trigger: "manual", DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(gcStale); err != nil {
		t.Fatalf("DryRun GC 不应删除文件: %v", err)
	}
	if rec, _ := st.GetFile(ctx, "task-m", src+"/stale.mkv"); rec == nil {
		t.Fatal("DryRun GC 不应删除索引")
	}
}

func TestSafeGCGuardrails(t *testing.T) {
	ctx := context.Background()

	t.Run("连续未见阈值与伴生清理", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		movieDir := filepath.Join(dst, "Movie")
		if err := os.MkdirAll(movieDir, 0o755); err != nil {
			t.Fatal(err)
		}
		strm := filepath.Join(movieDir, "a.strm")
		if err := os.WriteFile(strm, []byte("/src/Movie/a.mkv"), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"a.nfo", "a.srt", "a-poster.jpg"} {
			if err := os.WriteFile(filepath.Join(movieDir, name), []byte("meta"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		task := baseTask("gc-miss", "/src", dst)
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
			MissThreshold:         3,
			MaxDeleteRatio:        0.5,
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
			TaskID: task.ID, SrcPath: "/src/Movie/a.mkv", StrmPath: strm, LastSeen: 1, MissCount: 0,
		}}); err != nil {
			t.Fatal(err)
		}
		log := pluginsdk.NewLogger(io.Discard)
		for i := 1; i <= 2; i++ {
			res, err := RunSafeGC(ctx, st, &task, 1000, false, log, nil)
			if err != nil {
				t.Fatal(err)
			}
			if res.DeletedStrm != 0 || res.BumpedMiss != 1 {
				t.Fatalf("第 %d 轮未达阈值不应删除: %+v", i, res)
			}
			rec, _ := st.GetFile(ctx, task.ID, "/src/Movie/a.mkv")
			if rec == nil || rec.MissCount != i {
				t.Fatalf("第 %d 轮 miss_count 错误: %+v", i, rec)
			}
		}
		res, err := RunSafeGC(ctx, st, &task, 1000, false, log, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.DeletedStrm != 1 || res.DeletedMetadata != 3 || res.DeletedDirs != 1 {
			t.Fatalf("达阈值后应删除 STRM/伴生/空目录: %+v", res)
		}
		if _, err := os.Stat(strm); !os.IsNotExist(err) {
			t.Fatalf("STRM 应被删除: %v", err)
		}
		for _, name := range []string{"a.nfo", "a.srt", "a-poster.jpg"} {
			if _, err := os.Stat(filepath.Join(movieDir, name)); !os.IsNotExist(err) {
				t.Fatalf("伴生文件 %s 应被删除", name)
			}
		}
		if _, err := os.Stat(movieDir); !os.IsNotExist(err) {
			t.Fatal("空父目录应被清理")
		}
		if _, err := os.Stat(dst); err != nil {
			t.Fatal("任务输出根目录不应被删除")
		}
		if rec, _ := st.GetFile(ctx, task.ID, "/src/Movie/a.mkv"); rec != nil {
			t.Fatal("删除后索引应移除")
		}
	})

	t.Run("大面积误删保护", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		task := baseTask("gc-ratio", "/src", dst)
		task.GC = config.GCConfig{DeleteInvalidStrm: true, MissThreshold: 1, MaxDeleteRatio: 0.10}
		var records []store.FileRecord
		var paths []string
		for i := range 12 {
			p := filepath.Join(dst, "f"+string(rune('a'+i))+".strm")
			if err := os.WriteFile(p, []byte("/src/x.mkv"), 0o644); err != nil {
				t.Fatal(err)
			}
			paths = append(paths, p)
			rec := store.FileRecord{
				TaskID: task.ID, SrcPath: "/src/" + filepath.Base(p) + ".mkv", StrmPath: p, LastSeen: 1,
			}
			if i >= 7 {
				rec.LastSeen = 5000 // 本轮仍在
			}
			records = append(records, rec)
		}
		if err := st.BatchUpsertFiles(ctx, records); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 1000, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Bypassed || res.DeletedStrm != 0 || !strings.Contains(res.BypassReason, "大面积") {
			t.Fatalf("超比例应熔断跳过: %+v", res)
		}
		for i, p := range paths {
			if i < 7 {
				if _, err := os.Stat(p); err != nil {
					t.Fatalf("熔断后文件不应被删除: %s", p)
				}
			}
		}
		if cnt, _ := st.CountTaskFiles(ctx, task.ID); cnt != 12 {
			t.Fatalf("熔断后索引不应减少: %d", cnt)
		}
	})

	t.Run("小库允许正常清理", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		os.MkdirAll(dst, 0o755)
		task := baseTask("gc-small", "/src", dst)
		task.GC = config.GCConfig{DeleteInvalidStrm: true, MissThreshold: 1, MaxDeleteRatio: 0.10}
		var recs []store.FileRecord
		for i := range 2 {
			p := filepath.Join(dst, "s"+string(rune('a'+i))+".strm")
			os.WriteFile(p, []byte("/src/s.mkv"), 0o644)
			recs = append(recs, store.FileRecord{TaskID: task.ID, SrcPath: "/src/s" + string(rune('a'+i)) + ".mkv", StrmPath: p, LastSeen: 1})
		}
		if err := st.BatchUpsertFiles(ctx, recs); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 1000, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Bypassed || res.DeletedStrm != 2 {
			t.Fatalf("小库应允许正常清理: %+v", res)
		}
	})

	t.Run("MP原生redirect硬保护", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		nativeDir := filepath.Join(dst, "Native")
		ownDir := filepath.Join(dst, "Own")
		os.MkdirAll(nativeDir, 0o755)
		os.MkdirAll(ownDir, 0o755)
		nativePath := filepath.Join(nativeDir, "n1.strm")
		ownPath := filepath.Join(ownDir, "own.strm")
		if err := os.WriteFile(nativePath, []byte("https://mp.example.com/redirect/s/u115/abc"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ownPath, []byte("/src/Own/own.mkv"), 0o644); err != nil {
			t.Fatal(err)
		}
		task := baseTask("gc-native", "/src", dst)
		task.GC = config.GCConfig{DeleteInvalidStrm: true, MissThreshold: 1, MaxDeleteRatio: 0.5, CleanEmptyDirs: true}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/Native/n1.mkv", StrmPath: nativePath, LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/Own/own.mkv", StrmPath: ownPath, LastSeen: 1},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 1000, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.SkippedNativeMP != 1 || res.DeletedStrm != 1 {
			t.Fatalf("应保护原生 STRM 且仅删除自有 STRM: %+v", res)
		}
		if _, err := os.Stat(nativePath); err != nil {
			t.Fatalf("原生 redirect STRM 不应被删除: %v", err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, "/src/Native/n1.mkv"); rec == nil {
			t.Fatal("原生 STRM 索引不应被删除")
		}
		if _, err := os.Stat(ownPath); !os.IsNotExist(err) {
			t.Fatal("自有过期 STRM 应被删除")
		}
	})

	t.Run("strm与strm2边界与空目录保护", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		container := t.TempDir()
		dst := filepath.Join(container, "strm")
		sibling := filepath.Join(container, "strm2")
		os.MkdirAll(dst, 0o755)
		os.MkdirAll(sibling, 0o755)
		insideDir := filepath.Join(dst, "Sub")
		os.MkdirAll(insideDir, 0o755)
		insidePath := filepath.Join(insideDir, "inside.strm")
		os.WriteFile(insidePath, []byte("/src/Sub/inside.mkv"), 0o644)
		outsidePath := filepath.Join(sibling, "ghost.strm")
		os.WriteFile(outsidePath, []byte("ghost"), 0o644)

		task := baseTask("gc-edge", "/src", dst)
		task.GC = config.GCConfig{DeleteInvalidStrm: true, CleanEmptyDirs: true, MissThreshold: 1, MaxDeleteRatio: 0.5}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/Sub/inside.mkv", StrmPath: insidePath, LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/ghost.mkv", StrmPath: outsidePath, LastSeen: 1},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 1000, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.DeletedStrm != 1 || res.DeletedDirs != 1 || len(res.Errors) != 1 {
			t.Fatalf("边界保护结果异常: %+v", res)
		}
		if _, err := os.Stat(outsidePath); err != nil {
			t.Fatalf("/strm2 越界路径不应被删除: %v", err)
		}
		if _, err := os.Stat(sibling); err != nil {
			t.Fatal("/strm2 空目录不应被清理")
		}
		if _, err := os.Stat(insideDir); !os.IsNotExist(err) {
			t.Fatal("dst 内空子目录应被清理")
		}
		if _, err := os.Stat(dst); err != nil {
			t.Fatal("dst 根目录应保留")
		}
	})
}

func TestManagerGCCircuitBreakerOnListErrors(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm")
	os.MkdirAll(dst, 0o755)
	stalePath := filepath.Join(dst, "stale.strm")
	if err := os.WriteFile(stalePath, []byte("/src/stale.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}
	taskCfg := baseTask("task-cb", "/src", dst)
	taskCfg.GC.DeleteInvalidStrm = true
	taskCfg.GC.MissThreshold = 1
	taskCfg.GC.MaxDeleteRatio = 0.5
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{taskCfg}
	cfg.Normalize()

	prov := &fakeProvider{
		summary: source.ScanSummary{FullScan: true, ScanMode: "full", ListErrors: 1},
	}
	mgr, st := newTestManager(t, cfg, prov)
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: "task-cb", SrcPath: "/src/stale.mkv", StrmPath: stalePath, LastSeen: 1,
	}}); err != nil {
		t.Fatal(err)
	}

	hist, err := mgr.RunTaskSync(ctx, "task-cb", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("任务执行失败: %v", err)
	}
	if hist.Status != "warning" || !strings.Contains(hist.Summary, "熔断") {
		t.Fatalf("存在目录列举错误时应熔断跳过 GC: %+v", hist)
	}
	if _, err := os.Stat(stalePath); err != nil {
		t.Fatalf("熔断时不得删除过期 STRM: %v", err)
	}
	if rec, _ := st.GetFile(ctx, "task-cb", "/src/stale.mkv"); rec == nil {
		t.Fatal("熔断时不得删除索引")
	}
}

func TestDeleteSingleEntryRequiresIndexedAndGCRespectsEventRefresh(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	// 磁盘上存在人工维护的 foo.strm，但索引中无记录
	manualStrm := filepath.Join(dst, "foo.strm")
	if err := os.WriteFile(manualStrm, []byte("/manual/foo.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}
	task := baseTask("task-idx", src, dst)
	task.GC.DeleteInvalidStrm = true
	task.GC.MissThreshold = 1
	task.GC.MaxDeleteRatio = 0.5
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	mgr, st := newTestManager(t, cfg, nil)

	// 删除未索引的非视频文件 foo.jpg，严禁推导删除 foo.strm
	deleted, err := mgr.HandleFileDeleted(ctx, &task, filepath.Join(src, "foo.jpg"))
	if err != nil || deleted {
		t.Fatalf("未索引路径不应触发删除: deleted=%v err=%v", deleted, err)
	}
	if _, err := os.Stat(manualStrm); err != nil {
		t.Fatalf("人工维护的 foo.strm 不应被误删: %v", err)
	}

	// GC 与实时事件并发保护：事件刚刷新的记录（last_seen >= scanStart）不得被 GC 删除
	liveVideo := filepath.Join(src, "live.mkv")
	if err := os.WriteFile(liveVideo, []byte("video"), 0o644); err != nil {
		t.Fatal(err)
	}
	liveStrm := filepath.Join(dst, "live.strm")
	if err := os.WriteFile(liveStrm, []byte(liveVideo), 0o644); err != nil {
		t.Fatal(err)
	}
	// 初始旧记录 last_seen=100
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: task.ID, SrcPath: liveVideo, StrmPath: liveStrm, LastSeen: 100,
	}}); err != nil {
		t.Fatal(err)
	}
	// 事件刷新后 last_seen=now >= scanStart
	scanStart := time.Now().Unix() - 5
	if _, err := mgr.HandleSingleLocalFile(ctx, &task, liveVideo); err != nil {
		t.Fatalf("HandleSingleLocalFile 失败: %v", err)
	}
	gcRes, err := RunSafeGCWithLock(ctx, st, &task, scanStart, false, mgr.taskLock(task.ID), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if gcRes.DeletedStrm != 0 {
		t.Fatalf("已被事件刷新的记录不应被 GC 删除: %+v", gcRes)
	}
	if _, err := os.Stat(liveStrm); err != nil {
		t.Fatalf("live.strm 不应被删除: %v", err)
	}
}

func TestDBBatcherFailureRetainsAndBlocksGCAndChangeToken(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "batch.db"))
	if err != nil {
		t.Fatal(err)
	}
	// 写入 1 条历史索引后再关闭底层 DB 制造持久落库失败
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
		TaskID: "t1", SrcPath: "/src/old.mkv", StrmPath: "/dst/old.strm", LastSeen: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	b := newDBBatcher(st, "t1", 2)
	if err := b.AddUpsert(ctx, store.FileRecord{TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm", LastSeen: 10}); err != nil {
		t.Fatalf("未满批不应提前报错: %v", err)
	}
	if err := b.AddUpsert(ctx, store.FileRecord{TaskID: "t1", SrcPath: "/src/b.mkv", StrmPath: "/dst/b.strm", LastSeen: 10}); err == nil {
		t.Fatal("已关闭 DB 满批提交应返回错误")
	}
	// 失败批次应被回填进缓冲区等待 Flush 重试，不静默丢失
	if len(b.upserts) != 2 {
		t.Fatalf("失败批次应保留在缓冲区，len=%d want 2", len(b.upserts))
	}
	if err := b.Flush(ctx); err == nil {
		t.Fatal("Flush 在关闭 DB 时应返回错误")
	}
	if !b.HasUncommittedFailure() || b.Err() == nil {
		t.Fatalf("Flush 失败后 HasUncommittedFailure 应为 true: failed=%v err=%v", b.HasUncommittedFailure(), b.Err())
	}
}

func TestIncrementalDeleteBeforeUpsertDeterministicOrdering(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm")
	task := baseTask("task-ord", "/src", dst)
	task.GC.DeleteInvalidStrm = true
	task.OverwriteExisting = true
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeProvider{
		summary: source.ScanSummary{FullScan: false, ScanMode: "incremental"},
		entries: []source.Entry{
			{Kind: source.KindUpsert, SrcPath: "/src/swap.mkv", RelPath: "swap.mkv", Size: 10, ModTime: 10, FileID: "f1"},
			{Kind: source.KindDelete, SrcPath: "/src/swap.mkv", FileID: "f1"},
			{Kind: source.KindUpsert, SrcPath: "/src/swap.mkv", RelPath: "swap.mkv", Size: 99, ModTime: 99, FileID: "f2"},
		},
	}
	mgr, st := newTestManager(t, cfg, prov)
	hist, err := mgr.RunTaskSync(ctx, "task-ord", RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("执行失败: %v", err)
	}
	if hist.Errors != 0 {
		t.Fatalf("不应存在错误: %+v", hist)
	}
	rec, err := st.GetFile(ctx, "task-ord", "/src/swap.mkv")
	if err != nil || rec == nil || rec.FileID != "f2" || rec.FileSize != 99 {
		t.Fatalf("最终索引状态应确定为 f2/99，实际 %+v err=%v", rec, err)
	}
	if _, err := os.Stat(filepath.Join(dst, "swap.strm")); err != nil {
		t.Fatalf("最终 STRM 应存在: %v", err)
	}
}

type hookProvider struct {
	name   string
	scanFn func(ctx context.Context, emit func(source.Entry) error) (source.ScanSummary, error)
}

func (h *hookProvider) Name() string { return h.name }
func (h *hookProvider) Scan(ctx context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	return h.scanFn(ctx, emit)
}

func TestScanFlushDoesNotResurrectDeletedEventEntry(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	videoPath := filepath.Join(src, "race.mkv")
	if err := os.WriteFile(videoPath, []byte("vid"), 0o644); err != nil {
		t.Fatal(err)
	}

	task := baseTask("task-flush-race", src, dst)
	task.GC.DeleteInvalidStrm = true
	cfg := config.Default()
	cfg.Workers = 1
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	var mgr *Manager
	var st *store.Store
	prov := &hookProvider{
		name: config.SourceTypeLocal,
		scanFn: func(ctx context.Context, emit func(source.Entry) error) (source.ScanSummary, error) {
			if err := emit(source.Entry{
				Kind: source.KindUpsert, SrcPath: videoPath, RelPath: "race.mkv", Size: 3, ModTime: 100,
			}); err != nil {
				return source.ScanSummary{}, err
			}
			// 等待单条 worker 写入磁盘并进入 batcher 内存缓冲（尚未 Flush）
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(filepath.Join(dst, "race.strm")); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			// 在最终 batcher.Flush 之前先插入旧索引并触发实时删除事件，模拟收尾前并发删文件
			if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
				TaskID: task.ID, SrcPath: videoPath, StrmPath: filepath.Join(dst, "race.strm"), LastSeen: 50,
			}}); err != nil {
				return source.ScanSummary{}, err
			}
			if _, err := mgr.HandleFileDeleted(ctx, &task, videoPath); err != nil {
				return source.ScanSummary{}, err
			}
			return source.ScanSummary{FullScan: false, ScanMode: "full"}, nil
		},
	}
	mgr, st = newTestManager(t, cfg, prov)

	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
		t.Fatalf("扫描失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "race.strm")); !os.IsNotExist(err) {
		t.Fatalf("已删除的 STRM 不应存在: %v", err)
	}
	if rec, _ := st.GetFile(ctx, task.ID, videoPath); rec != nil {
		t.Fatalf("扫描收尾 batcher.Flush 不得把已被删除事件清理的索引重新写回 SQLite: %+v", rec)
	}
}
