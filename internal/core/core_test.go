package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/source/localfs"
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
	if err := b.AddUpsert(ctx, store.FileRecord{TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm", LastSeen: 10}, true); err != nil {
		t.Fatalf("未满批不应提前报错: %v", err)
	}
	if err := b.AddUpsert(ctx, store.FileRecord{TaskID: "t1", SrcPath: "/src/b.mkv", StrmPath: "/dst/b.strm", LastSeen: 10}, true); err == nil {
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

func TestGDriveScanBackfillsFileIDAfterTransferEventWithoutRewritingStrm(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "strm")
	videoPath := filepath.Join(src, "ep01.mkv")
	if err := os.WriteFile(videoPath, []byte("video-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(videoPath)
	if err != nil {
		t.Fatal(err)
	}

	task := baseTask("task-gd-ev", src, dst)
	task.SourceType = config.SourceTypeGDrive
	task.OverwriteExisting = false
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeProvider{
		name:    config.SourceTypeGDrive,
		summary: source.ScanSummary{FullScan: false, ScanMode: "incremental", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-2"},
		entries: []source.Entry{{
			Kind: source.KindUpsert, SrcPath: videoPath, RelPath: "ep01.mkv",
			Size: fi.Size(), ModTime: fi.ModTime().Unix(), FileID: "gd-file-999",
		}},
	}
	mgr, st := newTestManager(t, cfg, prov)

	// 1. 先由 transfer.complete 秒级生成 .strm（索引中 file_id 为空）
	written, err := mgr.HandleSingleLocalFile(ctx, &task, videoPath)
	if err != nil || !written {
		t.Fatalf("HandleSingleLocalFile 失败: written=%v err=%v", written, err)
	}
	strmPath := filepath.Join(dst, "ep01.strm")
	oldTime := time.Unix(1700000200, 0)
	if err := os.Chtimes(strmPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	recBefore, _ := st.GetFile(ctx, task.ID, videoPath)
	if recBefore == nil || recBefore.FileID != "" {
		t.Fatalf("事件创建后 file_id 应为空: %+v", recBefore)
	}

	// 2. 随后 GDrive 增量扫描扫到同一文件（带 FileID）：必须保留 .strm mtime 不重写，但回填 FileID
	hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "cron"})
	if err != nil {
		t.Fatalf("GDrive 增量扫描失败: %v", err)
	}
	if hist.Skipped != 1 || hist.Processed != 0 {
		t.Fatalf("已有相同文件应跳过写盘: %+v", hist)
	}
	stAfter, err := os.Stat(strmPath)
	if err != nil || stAfter.ModTime().Unix() != oldTime.Unix() {
		t.Fatalf("回填 file_id 不得重写 .strm 改变 mtime: got=%v want=%d", stAfter.ModTime().Unix(), oldTime.Unix())
	}
	recAfter, err := st.GetFileByID(ctx, task.ID, "gd-file-999")
	if err != nil || recAfter == nil || recAfter.SrcPath != videoPath {
		t.Fatalf("GDrive FileID 应被无损回填以支持后续云端删除联动: rec=%+v err=%v", recAfter, err)
	}
}

func TestCleanupOrphanDirectoryMetadata(t *testing.T) {
	ctx := context.Background()
	writeFile := func(t *testing.T, p, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("整部电影删除清理公共元数据与空目录且不影响兄弟目录", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "movie.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		movieDir := filepath.Join(dst, "Movies", "Inception (2010)")
		siblingDir := filepath.Join(dst, "Movies", "Avatar (2009)")
		strm := filepath.Join(movieDir, "Inception (2010).strm")

		writeFile(t, strm, "/Media/Inception (2010).mkv")
		for _, f := range []string{"Inception (2010).nfo", "Inception (2010).zh-cn.ass", "poster.jpg", "fanart.jpg", "clearlogo.png", "movie.nfo"} {
			writeFile(t, filepath.Join(movieDir, f), "meta")
		}
		writeFile(t, filepath.Join(siblingDir, "Avatar (2009).strm"), "/Media/Avatar (2009).mkv")
		writeFile(t, filepath.Join(siblingDir, "poster.jpg"), "meta")

		task := baseTask("t-movie", "/src", dst)
		task.MetadataExtensions = config.DefaultMetadataExtensions
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
			MissThreshold:         1,
			MaxDeleteRatio:        0.5,
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
			TaskID: task.ID, SrcPath: "/src/Movies/Inception (2010)/Inception (2010).mkv", StrmPath: strm, LastSeen: 1,
		}}); err != nil {
			t.Fatal(err)
		}

		res, err := RunSafeGC(ctx, st, &task, 100, false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.DeletedStrm != 1 || res.DeletedMetadata != 6 || res.DeletedDirs != 1 {
			t.Fatalf("整部电影 GC 统计不符: %+v", res)
		}
		if _, err := os.Stat(movieDir); !os.IsNotExist(err) {
			t.Fatalf("电影目录应连同公共元数据彻底删空: %v", err)
		}
		if _, err := os.Stat(filepath.Join(siblingDir, "poster.jpg")); err != nil {
			t.Fatalf("兄弟电影目录不应受影响: %v", err)
		}
	})

	t.Run("多季剧集逐季删除先保留剧级元数据全部删完后彻底清干净", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "tv.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		showDir := filepath.Join(dst, "TV", "ShowA (2024)")
		s1Dir := filepath.Join(showDir, "Season 1")
		s2Dir := filepath.Join(showDir, "Season 2")
		otherShow := filepath.Join(dst, "TV", "ShowB (2024)")

		s1Strm := filepath.Join(s1Dir, "S01E01.strm")
		s2Strm := filepath.Join(s2Dir, "S02E01.strm")
		writeFile(t, s1Strm, "/Media/S01E01.mkv")
		writeFile(t, filepath.Join(s1Dir, "S01E01.nfo"), "nfo")
		writeFile(t, filepath.Join(s1Dir, "folder.jpg"), "img")
		writeFile(t, s2Strm, "/Media/S02E01.mkv")
		writeFile(t, filepath.Join(s2Dir, "season02-poster.jpg"), "img")
		for _, f := range []string{"tvshow.nfo", "poster.jpg", "fanart.jpg", "season01-poster.jpg"} {
			writeFile(t, filepath.Join(showDir, f), "show-meta")
		}
		writeFile(t, filepath.Join(otherShow, "S01E01.strm"), "/Media/Other.mkv")

		task := baseTask("t-tv", "/src", dst)
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/TV/ShowA (2024)/Season 1/S01E01.mkv", StrmPath: s1Strm, LastSeen: 10},
			{TaskID: task.ID, SrcPath: "/src/TV/ShowA (2024)/Season 2/S02E01.mkv", StrmPath: s2Strm, LastSeen: 10},
		}); err != nil {
			t.Fatal(err)
		}

		// 仅删第 1 季：Season 1 目录连同 folder.jpg 被清空，但 ShowA 的 tvshow.nfo / poster.jpg 必须保留
		deleted, err := DeleteSingleEntry(ctx, st, &task, "/src/TV/ShowA (2024)/Season 1/S01E01.mkv", false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil || !deleted {
			t.Fatalf("删除第 1 季失败: deleted=%v err=%v", deleted, err)
		}
		if _, err := os.Stat(s1Dir); !os.IsNotExist(err) {
			t.Fatalf("Season 1 目录应已删空: %v", err)
		}
		for _, keep := range []string{"tvshow.nfo", "poster.jpg", "fanart.jpg"} {
			if _, err := os.Stat(filepath.Join(showDir, keep)); err != nil {
				t.Fatalf("仍有 Season 2 时不得删除剧级元数据 %s: %v", keep, err)
			}
		}

		// 再删最后一季 Season 2：连同剧级公共元数据与 ShowA 目录一起清理干净，TV/ 与 ShowB 完好
		deleted, err = DeleteSingleEntry(ctx, st, &task, "/src/TV/ShowA (2024)/Season 2/S02E01.mkv", false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil || !deleted {
			t.Fatalf("删除第 2 季失败: deleted=%v err=%v", deleted, err)
		}
		if _, err := os.Stat(showDir); !os.IsNotExist(err) {
			t.Fatalf("整部剧删完后 ShowA 目录及公共元数据应彻底清除: %v", err)
		}
		if _, err := os.Stat(filepath.Join(otherShow, "S01E01.strm")); err != nil {
			t.Fatalf("兄弟剧集 ShowB 不应受影响: %v", err)
		}
	})

	t.Run("存在其他STRM或非元数据文件或符号链接时严格阻断不误删", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "guard.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		task := baseTask("t-guard", "/src", dst)
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
		}

		// 1) 同目录还有另一条 .strm（含 MP 原生 STRM）
		dirA := filepath.Join(dst, "CaseA")
		strmA := filepath.Join(dirA, "ep1.strm")
		writeFile(t, strmA, "/Media/ep1.mkv")
		writeFile(t, filepath.Join(dirA, "ep2.strm"), "http://127.0.0.1:3001/api/v1/storage/redirect/u115?file_id=1")
		writeFile(t, filepath.Join(dirA, "poster.jpg"), "meta")

		// 2) 同目录有非元数据文件 notes.txt
		dirB := filepath.Join(dst, "CaseB")
		strmB := filepath.Join(dirB, "m.strm")
		writeFile(t, strmB, "/Media/m.mkv")
		writeFile(t, filepath.Join(dirB, "notes.txt"), "keep")
		writeFile(t, filepath.Join(dirB, "poster.jpg"), "meta")

		// 3) 同目录有符号链接 link.jpg
		dirC := filepath.Join(dst, "CaseC")
		strmC := filepath.Join(dirC, "c.strm")
		outsideTarget := filepath.Join(t.TempDir(), "outside.jpg")
		writeFile(t, outsideTarget, "outside")
		writeFile(t, strmC, "/Media/c.mkv")
		writeFile(t, filepath.Join(dirC, "poster.jpg"), "meta")
		if err := os.Symlink(outsideTarget, filepath.Join(dirC, "link.jpg")); err != nil {
			t.Fatal(err)
		}

		// 4) DeleteInvalidMetadata=false 时不得删除目录级元数据
		dirD := filepath.Join(dst, "CaseD")
		strmD := filepath.Join(dirD, "d.strm")
		writeFile(t, strmD, "/Media/d.mkv")
		writeFile(t, filepath.Join(dirD, "poster.jpg"), "meta")

		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/CaseA/ep1.mkv", StrmPath: strmA, LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/CaseB/m.mkv", StrmPath: strmB, LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/CaseC/c.mkv", StrmPath: strmC, LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/CaseD/d.mkv", StrmPath: strmD, LastSeen: 1},
		}); err != nil {
			t.Fatal(err)
		}

		for _, srcP := range []string{"/src/CaseA/ep1.mkv", "/src/CaseB/m.mkv", "/src/CaseC/c.mkv"} {
			if _, err := DeleteSingleEntry(ctx, st, &task, srcP, false, pluginsdk.NewLogger(io.Discard), nil); err != nil {
				t.Fatal(err)
			}
		}
		for _, keep := range []string{
			filepath.Join(dirA, "poster.jpg"),
			filepath.Join(dirB, "poster.jpg"),
			filepath.Join(dirC, "poster.jpg"),
			filepath.Join(dirC, "link.jpg"),
			outsideTarget,
		} {
			if _, err := os.Lstat(keep); err != nil {
				t.Fatalf("存在阻断项时不得删除 %s: %v", keep, err)
			}
		}

		taskNoMeta := task
		taskNoMeta.GC.DeleteInvalidMetadata = false
		if _, err := DeleteSingleEntry(ctx, st, &taskNoMeta, "/src/CaseD/d.mkv", false, pluginsdk.NewLogger(io.Discard), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(dirD, "poster.jpg")); err != nil {
			t.Fatalf("关闭 DeleteInvalidMetadata 时不得删除 poster.jpg: %v", err)
		}
	})

	t.Run("CleanEmptyDirs关闭时仍清理多层孤儿元数据但保留空目录外壳", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "keepdir.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "strm")
		showDir := filepath.Join(dst, "TV", "MiniShow")
		s1Dir := filepath.Join(showDir, "Season 1")
		strm := filepath.Join(s1Dir, "E01.strm")

		writeFile(t, strm, "/Media/E01.mkv")
		writeFile(t, filepath.Join(s1Dir, "folder.jpg"), "s1")
		writeFile(t, filepath.Join(showDir, "tvshow.nfo"), "show")
		writeFile(t, filepath.Join(showDir, "poster.jpg"), "show")

		task := baseTask("t-keepdir", "/src", dst)
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        false,
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/TV/MiniShow/Season 1/E01.mkv", StrmPath: strm, LastSeen: 1},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := DeleteSingleEntry(ctx, st, &task, "/src/TV/MiniShow/Season 1/E01.mkv", false, pluginsdk.NewLogger(io.Discard), nil); err != nil {
			t.Fatal(err)
		}
		for _, gone := range []string{
			filepath.Join(s1Dir, "folder.jpg"),
			filepath.Join(showDir, "tvshow.nfo"),
			filepath.Join(showDir, "poster.jpg"),
		} {
			if _, err := os.Stat(gone); !os.IsNotExist(err) {
				t.Fatalf("孤儿元数据 %s 应被清理", gone)
			}
		}
		for _, dirKept := range []string{s1Dir, showDir} {
			if stDir, err := os.Stat(dirKept); err != nil || !stDir.IsDir() {
				t.Fatalf("CleanEmptyDirs=false 时应保留空目录外壳 %s: %v", dirKept, err)
			}
		}
	})
}

func TestNoopCronIncrementalSkipsHistoryAndManualStillRecords(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm")
	task := baseTask("task-noop", "/src", dst)
	task.SourceType = config.SourceTypeGDrive
	cfg := config.Default()
	cfg.Notify.Mode = config.NotifyModeAll
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeProvider{
		name:    config.SourceTypeGDrive,
		summary: source.ScanSummary{FullScan: false, ScanMode: "incremental", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-next"},
	}
	mgr, st := newTestManager(t, cfg, prov)
	notifyCount := 0
	mgr.SetNotifyFunc(func(_ context.Context, _, _ string, _ bool) { notifyCount++ })

	// 1. cron 触发的无变更增量扫描：不写 scan_history、不刷屏通知，但仍正常推进 ChangeToken 与上次增量时间
	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "cron"}); err != nil {
		t.Fatalf("定时无变更增量执行失败: %v", err)
	}
	if _, total, err := st.ListHistory(ctx, task.ID, 1, 10); err != nil || total != 0 {
		t.Fatalf("定时无变更增量不应写入 scan_history: total=%d err=%v", total, err)
	}
	if notifyCount != 0 {
		t.Fatalf("定时无变更增量不应发送通知: notifyCount=%d", notifyCount)
	}
	gdSt, err := st.GetGDriveState(ctx, task.ID)
	if err != nil || gdSt == nil || gdSt.ChangeToken != "tok-next" || gdSt.LastIncrScan == 0 {
		t.Fatalf("定时无变更增量仍应正常更新 gdrive_state: %+v err=%v", gdSt, err)
	}

	// 2. 手动触发的无变更增量扫描：必须照常写入历史并触发通知
	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
		t.Fatalf("手动增量执行失败: %v", err)
	}
	if _, total, err := st.ListHistory(ctx, task.ID, 1, 10); err != nil || total != 1 {
		t.Fatalf("手动触发应正常记录历史: total=%d err=%v", total, err)
	}
	if notifyCount != 1 {
		t.Fatalf("手动触发应正常发送通知: notifyCount=%d", notifyCount)
	}

	// 3. cron 触发但有实际变更（如新建 STRM）的增量扫描：必须照常写入历史
	prov.entries = []source.Entry{{
		Kind: source.KindUpsert, SrcPath: "/src/new.mkv", RelPath: "new.mkv", Size: 100, ModTime: 10, FileID: "f-new",
	}}
	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "cron"}); err != nil {
		t.Fatalf("有变更的定时增量执行失败: %v", err)
	}
	if _, total, err := st.ListHistory(ctx, task.ID, 1, 10); err != nil || total != 2 {
		t.Fatalf("有变更的定时增量应记录历史: total=%d err=%v", total, err)
	}
}

func TestCrashRecoveryDeletingStateMachine(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "crash.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	task := baseTask("task-crash", "/src", dst)
	task.GC.DeleteInvalidStrm = true
	task.GC.MissThreshold = 1
	task.GC.MaxDeleteRatio = 0.5

	stillOnDisk := filepath.Join(dst, "still.strm")
	alreadyGone := filepath.Join(dst, "gone.strm")
	revived := filepath.Join(dst, "revived.strm")
	if err := os.WriteFile(stillOnDisk, []byte("/src/still.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(revived, []byte("/src/revived.mkv"), 0o644); err != nil {
		t.Fatal(err)
	}

	const scanRev int64 = 10
	const scanStart int64 = 1000
	if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
		{TaskID: task.ID, SrcPath: "/src/still.mkv", StrmPath: stillOnDisk, LastSeen: 100},
		{TaskID: task.ID, SrcPath: "/src/gone.mkv", StrmPath: alreadyGone, LastSeen: 100},
		{TaskID: task.ID, SrcPath: "/src/revived.mkv", StrmPath: revived, LastSeen: 100, SeenRev: scanRev},
	}); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, p := range []string{"/src/still.mkv", "/src/gone.mkv", "/src/revived.mkv"} {
		rec, err := st.GetFile(ctx, task.ID, p)
		if err != nil || rec == nil {
			t.Fatalf("缺少测试记录 %s: rec=%v err=%v", p, rec, err)
		}
		ids = append(ids, rec.RecordID)
	}
	// 模拟上一轮在「置为 deleting」与「物理删除+删库」之间进程崩溃
	marked, err := st.MarkFilesDeleting(ctx, task.ID, ids, 0, 0)
	if err != nil || len(marked) != 3 {
		t.Fatalf("构造 deleting 残留失败: marked=%d err=%v", len(marked), err)
	}

	res, err := RunSafeGCWithSeen(ctx, st, &task, scanRev, scanStart, nil, false, nil, nil, nil)
	if err != nil {
		t.Fatalf("崩溃恢复 GC 失败: %v", err)
	}
	if res.DeletedStrm != 2 {
		t.Fatalf("应恢复清理 2 条 deleting 记录，实际 %+v", res)
	}
	if _, err := os.Stat(stillOnDisk); !os.IsNotExist(err) {
		t.Fatalf("磁盘仍在的 .strm 应被物理清理: %v", err)
	}
	if _, err := os.Stat(alreadyGone); !os.IsNotExist(err) {
		t.Fatalf("磁盘已消失的 .strm 应保持不存在: %v", err)
	}
	if rec, _ := st.GetFile(ctx, task.ID, "/src/still.mkv"); rec != nil {
		t.Fatalf("记录 1 应删除索引: %+v", rec)
	}
	if rec, _ := st.GetFile(ctx, task.ID, "/src/gone.mkv"); rec != nil {
		t.Fatalf("记录 2 应删除索引: %+v", rec)
	}
	rec3, err := st.GetFile(ctx, task.ID, "/src/revived.mkv")
	if err != nil || rec3 == nil {
		t.Fatalf("seen_rev>=scanRev 的记录应受版本守卫保护不被删除: rec=%+v err=%v", rec3, err)
	}
	if rec3.GCStatus != store.GCStatusDeleting {
		t.Fatalf("受保护记录应保持原 deleting 状态等待下轮核验: %+v", rec3)
	}
	if _, err := os.Stat(revived); err != nil {
		t.Fatalf("受保护记录的 .strm 不应被物理删除: %v", err)
	}
}

func TestTombstoneBlocksStaleLocalCacheAndAllowsGDriveUntrashRestore(t *testing.T) {
	ctx := context.Background()

	t.Run("local stale cache blocked then new fingerprint allowed", func(t *testing.T) {
		src := "/fake/local/src"
		dst := filepath.Join(t.TempDir(), "strm")
		task := baseTask("task-tomb-local", src, dst)
		task.GC.DeleteInvalidStrm = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 0.5
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		prov := &fakeProvider{
			summary: source.ScanSummary{FullScan: true, ScanMode: "full"},
			entries: []source.Entry{{
				Kind: source.KindUpsert, SrcPath: src + "/movie.mkv", RelPath: "movie.mkv", Size: 100, ModTime: 500,
			}},
		}
		mgr, st := newTestManager(t, cfg, prov)
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatalf("首次扫描失败: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dst, "movie.strm")); err != nil {
			t.Fatalf("首次扫描应生成 .strm: %v", err)
		}
		// 显式删除事件：删索引并写墓碑
		deleted, err := mgr.HandleFileDeleted(ctx, &cfg.Tasks[0], src+"/movie.mkv")
		if err != nil || !deleted {
			t.Fatalf("HandleFileDeleted 失败: deleted=%v err=%v", deleted, err)
		}
		if _, err := os.Stat(filepath.Join(dst, "movie.strm")); !os.IsNotExist(err) {
			t.Fatalf("删除事件后 .strm 应被删除: %v", err)
		}
		if tombs, _ := st.ListTaskTombstones(ctx, task.ID); len(tombs) != 1 {
			t.Fatalf("删除事件后应写入 1 条墓碑: %+v", tombs)
		}

		// 全量扫描仍产出完全相同 (size, mod_time)：必须被墓碑拦截，不复活
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatalf("第二次扫描失败: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dst, "movie.strm")); !os.IsNotExist(err) {
			t.Fatalf("指纹完全一致的过期缓存条目不应复活 .strm: %v", err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, src+"/movie.mkv"); rec != nil {
			t.Fatalf("被墓碑拦截的条目不应写入索引: %+v", rec)
		}
		if tombs, _ := st.ListTaskTombstones(ctx, task.ID); len(tombs) != 1 {
			t.Fatalf("拦截时墓碑必须保留: %+v", tombs)
		}

		// 产出新指纹 (size 变化且 mod_time >= deleted_at)：合法放行并清除墓碑
		prov.entries[0].Size = 200
		prov.entries[0].ModTime = time.Now().Unix() + 10
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatalf("第三次扫描失败: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dst, "movie.strm")); err != nil {
			t.Fatalf("新指纹条目应合法重建 .strm: %v", err)
		}
		rec, _ := st.GetFile(ctx, task.ID, src+"/movie.mkv")
		if rec == nil || rec.FileSize != 200 {
			t.Fatalf("新指纹条目应写入索引: %+v", rec)
		}
		if tombs, _ := st.ListTaskTombstones(ctx, task.ID); len(tombs) != 0 {
			t.Fatalf("合法重建后应清除墓碑: %+v", tombs)
		}
	})

	t.Run("gdrive same file_id untrash restore allowed", func(t *testing.T) {
		src := "/fake/gd/src"
		dst := filepath.Join(t.TempDir(), "strm")
		task := baseTask("task-tomb-gd", src, dst)
		task.SourceType = config.SourceTypeGDrive
		task.GDriveScanMode = config.GDriveScanModeFull
		task.GC.DeleteInvalidStrm = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 0.5
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		prov := &fakeProvider{
			name: config.SourceTypeGDrive,
			summary: source.ScanSummary{
				FullScan: true, ScanMode: "full", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-1",
			},
			entries: []source.Entry{{
				Kind: source.KindUpsert, SrcPath: src + "/movie.mkv", RelPath: "movie.mkv",
				Size: 100, ModTime: 500, FileID: "gd-1",
			}},
		}
		mgr, st := newTestManager(t, cfg, prov)
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatalf("首次扫描失败: %v", err)
		}
		rec, _ := st.GetFile(ctx, task.ID, src+"/movie.mkv")
		if rec == nil || rec.FileID != "gd-1" {
			t.Fatalf("首次扫描应索引 file_id=gd-1: %+v", rec)
		}
		deleted, err := mgr.HandleFileDeleted(ctx, &cfg.Tasks[0], src+"/movie.mkv")
		if err != nil || !deleted {
			t.Fatalf("HandleFileDeleted 失败: deleted=%v err=%v", deleted, err)
		}
		tombs, _ := st.ListTaskTombstones(ctx, task.ID)
		if len(tombs) != 1 || tombs[0].FileID != "gd-1" {
			t.Fatalf("GDrive 删除应记录含 file_id 的墓碑: %+v", tombs)
		}

		// 权威扫描再次返回相同 file_id（回收站还原）：必须合法恢复并清除墓碑
		prov.summary.NextChangeToken = "tok-2"
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatalf("回收站还原扫描失败: %v", err)
		}
		rec, _ = st.GetFileByID(ctx, task.ID, "gd-1")
		if rec == nil || rec.SrcPath != src+"/movie.mkv" || rec.FileSize != 100 {
			t.Fatalf("同 file_id 回收站还原应合法恢复索引: %+v", rec)
		}
		if _, err := os.Stat(filepath.Join(dst, "movie.strm")); err != nil {
			t.Fatalf("回收站还原后应重建 .strm: %v", err)
		}
		if tombs, _ := st.ListTaskTombstones(ctx, task.ID); len(tombs) != 0 {
			t.Fatalf("GDrive 权威恢复后应清除墓碑: %+v", tombs)
		}
	})
}

type dualPoolProvider struct {
	mu        sync.Mutex
	summary   source.ScanSummary
	entries   []source.Entry
	attempts  int
	failFirst bool
}

func (p *dualPoolProvider) Name() string { return config.SourceTypeGDrive }

func (p *dualPoolProvider) Scan(_ context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	for _, e := range p.entries {
		if err := emit(e); err != nil {
			return p.summary, err
		}
	}
	return p.summary, nil
}

func (p *dualPoolProvider) EmitsMetadata() bool { return true }

func (p *dualPoolProvider) DownloadFile(_ context.Context, fileID string, w io.Writer) error {
	p.mu.Lock()
	p.attempts++
	attempt := p.attempts
	failFirst := p.failFirst
	p.mu.Unlock()
	if failFirst && attempt == 1 {
		return errors.New("companion download boom")
	}
	_, err := io.WriteString(w, "nfo-body:"+fileID)
	return err
}

func (p *dualPoolProvider) attemptCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.attempts
}

func TestDualPoolCompanionFailureBlocksChangeTokenAndRecoveryClearsStatus(t *testing.T) {
	ctx := context.Background()
	src := "/fake/gd/source"
	dst := filepath.Join(t.TempDir(), "strm")
	task := baseTask("task-dual-pool", src, dst)
	task.SourceType = config.SourceTypeGDrive
	task.SyncMetadata = true
	task.MetadataExtensions = []string{".nfo"}
	task.MetadataMode = config.MetadataModeCopy
	task.GC.DeleteInvalidStrm = false
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &dualPoolProvider{
		failFirst: true,
		summary: source.ScanSummary{
			FullScan: false, ScanMode: "incremental", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-1",
		},
		entries: []source.Entry{
			{Kind: source.KindUpsert, SrcPath: src + "/ep01.mkv", RelPath: "ep01.mkv", Size: 100, ModTime: 1000, FileID: "vid-1"},
			{Kind: source.KindUpsert, SrcPath: src + "/ep01.nfo", RelPath: "ep01.nfo", Size: 20, ModTime: 1000, FileID: "nfo-1", IsMetadata: true},
		},
	}
	mgr, st := newTestManager(t, cfg, prov)
	if err := st.SaveGDriveState(ctx, store.GDriveState{
		TaskID: task.ID, DriveID: "d1", FolderID: "f1", ChangeToken: "tok-0",
	}); err != nil {
		t.Fatal(err)
	}

	// 第一次：视频成功、伴生下载失败 -> 双池屏障后 metadata_index=failed 且阻止推进 ChangeToken
	hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("首次执行失败: %v", err)
	}
	if prov.attemptCount() != 1 {
		t.Fatalf("RunTaskSync 应等待伴生池全部完成，attempts=%d want 1", prov.attemptCount())
	}
	if hist.Errors == 0 {
		t.Fatalf("伴生下载失败应计入错误: %+v", hist)
	}
	if _, err := os.Stat(filepath.Join(dst, "ep01.strm")); err != nil {
		t.Fatalf("视频池应已成功写出 STRM: %v", err)
	}
	metas, err := st.GetMetadataByRelPaths(ctx, task.ID, []string{"ep01.nfo"})
	if err != nil {
		t.Fatalf("读取 metadata_index 失败: %v", err)
	}
	meta, ok := metas["ep01.nfo"]
	if !ok || meta.Status != store.MetaStatusFailed || meta.Attempt != 1 || !strings.Contains(meta.LastError, "companion download boom") {
		t.Fatalf("首次伴生下载失败应记录 failed 状态: ok=%v meta=%+v", ok, meta)
	}
	gs, err := st.GetGDriveState(ctx, task.ID)
	if err != nil || gs == nil || gs.ChangeToken != "tok-0" {
		t.Fatalf("伴生失败必须阻止推进 ChangeToken: gs=%+v err=%v", gs, err)
	}

	// 第二次：伴生下载成功 -> metadata_index 恢复 synced/attempt=0/last_error='' 且推进 ChangeToken
	prov.summary.NextChangeToken = "tok-2"
	hist, err = mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("第二次执行失败: %v", err)
	}
	if prov.attemptCount() != 2 {
		t.Fatalf("第二次应重新下载伴生文件，attempts=%d want 2", prov.attemptCount())
	}
	if hist.Errors != 0 {
		t.Fatalf("恢复后不应有错误: %+v", hist)
	}
	metas, _ = st.GetMetadataByRelPaths(ctx, task.ID, []string{"ep01.nfo"})
	meta = metas["ep01.nfo"]
	if meta.Status != store.MetaStatusSynced || meta.Attempt != 0 || meta.LastError != "" {
		t.Fatalf("恢复成功后 metadata_index 应清零失败状态: %+v", meta)
	}
	if _, err := os.Stat(filepath.Join(dst, "ep01.nfo")); err != nil {
		t.Fatalf("恢复后伴生文件应已落盘: %v", err)
	}
	gs, err = st.GetGDriveState(ctx, task.ID)
	if err != nil || gs == nil || gs.ChangeToken != "tok-2" {
		t.Fatalf("双池无错后应推进 ChangeToken 至 tok-2: gs=%+v err=%v", gs, err)
	}
}

func TestWriteAtomicCheckedTrustedFastPathAndUntrustedFallback(t *testing.T) {
	w := NewWriter()
	dst := filepath.Join(t.TempDir(), "movie.strm")
	content := "/src/Movies/Movie (2024).mkv"
	contentHash := HashContent(content)

	written, size, mtimeNS, err := w.WriteAtomicChecked(dst, content, contentHash, nil, true, false)
	if err != nil || !written {
		t.Fatalf("首次写入失败: written=%v size=%d mtime=%d err=%v", written, size, mtimeNS, err)
	}
	if size != int64(len(content)) || mtimeNS <= 0 {
		t.Fatalf("首次写入 stat 返回值异常: size=%d mtimeNS=%d", size, mtimeNS)
	}
	cached := &store.FileRecord{ContentHash: contentHash, StrmSize: size, StrmMtimeNS: mtimeNS}

	// 外部篡改：同长度、同 mtime，但内容不同（模拟外部改写/过期缓存）
	tampered := strings.Repeat("X", len(content))
	if err := os.WriteFile(dst, []byte(tampered), 0o644); err != nil {
		t.Fatal(err)
	}
	restoredTime := time.Unix(0, mtimeNS)
	if err := os.Chtimes(dst, restoredTime, restoredTime); err != nil {
		t.Fatal(err)
	}

	// trustedFS=true 命中三元快路径：跳过读盘，返回 written=false 且 mtime 保持
	written, gotSize, gotMtimeNS, err := w.WriteAtomicChecked(dst, content, contentHash, cached, true, false)
	if err != nil || written {
		t.Fatalf("可信快路径应跳过写盘: written=%v size=%d mtime=%d err=%v", written, gotSize, gotMtimeNS, err)
	}
	if gotSize != size || gotMtimeNS != mtimeNS {
		t.Fatalf("可信快路径应直接返回缓存 stat 值: size=%d/%d mtime=%d/%d", gotSize, size, gotMtimeNS, mtimeNS)
	}
	fi, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if fi.ModTime().UnixNano() != mtimeNS {
		t.Fatalf("可信快路径不得改写 mtime: got=%d want=%d", fi.ModTime().UnixNano(), mtimeNS)
	}
	raw, _ := os.ReadFile(dst)
	if string(raw) != tampered {
		t.Fatalf("可信快路径应跳过写盘保持磁盘原内容: %q", raw)
	}

	// trustedFS=false：即使 size 与 mtime 完全一致也必须回退 os.ReadFile 检测并原子重写
	written, gotSize, gotMtimeNS, err = w.WriteAtomicChecked(dst, content, contentHash, cached, false, false)
	if err != nil || !written {
		t.Fatalf("不可信文件系统必须逐字节检测并修复篡改内容: written=%v size=%d mtime=%d err=%v", written, gotSize, gotMtimeNS, err)
	}
	if gotSize != int64(len(content)) {
		t.Fatalf("重写后 size=%d want %d", gotSize, len(content))
	}
	raw, _ = os.ReadFile(dst)
	if string(raw) != content {
		t.Fatalf("不可信回退路径应原子重写为最新内容: %q", raw)
	}
}

func TestStaleDeleteRevisionAndSymlinkAtomicReplace(t *testing.T) {
	ctx := context.Background()
	src := filepath.Join(t.TempDir(), "src")
	dst := filepath.Join(t.TempDir(), "dst")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	videoPath := filepath.Join(src, "movie.mkv")
	if err := os.WriteFile(videoPath, []byte("video"), 0o644); err != nil {
		t.Fatal(err)
	}

	task := baseTask("t-rev", src, dst)
	task.SyncMetadata = true
	task.MetadataMode = config.MetadataModeSymlink
	task.MetadataOverwrite = true
	task.GC.DeleteInvalidStrm = true
	task.GC.DeleteInvalidMetadata = true
	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	mgr, st := newTestManager(t, cfg, &fakeProvider{name: config.SourceTypeLocal})

	// 1. 先分配一个正的旧 revision=1，再由 HandleSingleLocalFile 写入（分配新 revision=2）
	staleRev, err := st.NextTaskRevision(ctx, task.ID)
	if err != nil || staleRev <= 0 {
		t.Fatalf("预分配正旧 revision 失败: rev=%d err=%v", staleRev, err)
	}
	written, err := mgr.HandleSingleLocalFile(ctx, &task, videoPath)
	if err != nil || !written {
		t.Fatalf("HandleSingleLocalFile 失败: written=%v err=%v", written, err)
	}
	rec, err := st.GetFile(ctx, task.ID, videoPath)
	if err != nil || rec == nil || rec.SeenRev <= staleRev {
		t.Fatalf("事件后应有更高正 revision 记录: rec=%+v staleRev=%d err=%v", rec, staleRev, err)
	}

	// 2. 用正的过期 staleRev 调用 DeleteSingleEntryWithRev：必须同时保全物理 .strm、file_index 且不写墓碑
	deleted, err := DeleteSingleEntryWithRev(ctx, st, &task, videoPath, staleRev, "", false, pluginsdk.NewLogger(io.Discard), nil)
	if err != nil || deleted {
		t.Fatalf("过期正 revision 删除应被忽略: deleted=%v err=%v", deleted, err)
	}
	if _, err := os.Stat(rec.StrmPath); err != nil {
		t.Fatalf("过期 revision 删除不得移除物理 STRM: %v", err)
	}
	if afterRec, _ := st.GetFile(ctx, task.ID, videoPath); afterRec == nil || afterRec.SeenRev != rec.SeenRev {
		t.Fatalf("过期 revision 删除不得移除或篡改 file_index: %+v", afterRec)
	}
	if tombs, _ := st.GetTombstonesBySrcPaths(ctx, task.ID, []string{videoPath}); len(tombs) != 0 {
		t.Fatalf("被拒绝的过期删除不得写入墓碑: %+v", tombs)
	}

	// 3. 元数据 symlink 模式原子替换 + M5 copy<->symlink 模式切换覆盖校验
	nfoSrc1 := filepath.Join(src, "movie.nfo")
	if err := os.WriteFile(nfoSrc1, []byte("<movie>v1</movie>"), 0o644); err != nil {
		t.Fatal(err)
	}
	nfoDst := filepath.Join(dst, "movie.nfo")
	if err := os.MkdirAll(filepath.Dir(nfoDst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nfoDst, []byte("old-regular-file"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := NewWriter()
	fiOld, _ := os.Lstat(nfoDst)
	// M5: 即使已有 metadata_index 记录与磁盘普通文件 size/mtime 完全匹配，切到 symlink 模式也不得被快路径跳过
	cachedCopy := &store.MetadataRecord{
		Status: store.MetaStatusSynced, SrcSize: 17, SrcModTime: 100,
		DstSize: fiOld.Size(), DstMtimeNS: fiOld.ModTime().UnixNano(),
	}
	synced, gotDst, dstSz, dstMtime, err := w.SyncLocalCompanionFileTracked(&task, nfoSrc1, "movie.nfo", 17, 100, cachedCopy, false)
	if err != nil || !synced || gotDst != nfoDst {
		t.Fatalf("copy->symlink 原子替换失败: synced=%v dst=%q err=%v", synced, gotDst, err)
	}
	fi, err := os.Lstat(nfoDst)
	if err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink 模式下目标应被原子替换为软链: fi=%v err=%v", fi, err)
	}
	target, err := os.Readlink(nfoDst)
	if err != nil || target != nfoSrc1 {
		t.Fatalf("软链目标=%q want %q err=%v", target, nfoSrc1, err)
	}
	// M5: 再切回 copy 模式，即使 metadata_index 匹配软链 size/mtime 也必须替换为普通文件
	copyTask := task
	copyTask.MetadataMode = config.MetadataModeCopy
	cachedLink := &store.MetadataRecord{
		Status: store.MetaStatusSynced, SrcSize: 17, SrcModTime: 100,
		DstSize: dstSz, DstMtimeNS: dstMtime,
	}
	synced, _, _, _, err = w.SyncLocalCompanionFileTracked(&copyTask, nfoSrc1, "movie.nfo", 17, 100, cachedLink, false)
	if err != nil || !synced {
		t.Fatalf("symlink->copy 切换不应被快路径跳过: synced=%v err=%v", synced, err)
	}
	fiAfterCopy, err := os.Lstat(nfoDst)
	if err != nil || fiAfterCopy.Mode()&os.ModeSymlink != 0 || !fiAfterCopy.Mode().IsRegular() {
		t.Fatalf("切回 copy 模式后目标应为普通文件: fi=%v err=%v", fiAfterCopy, err)
	}
	// 同目录不得残留临时 .strmsync-*.tmp 文件
	des, _ := os.ReadDir(filepath.Dir(nfoDst))
	for _, d := range des {
		if strings.HasPrefix(d.Name(), ".strmsync-") && strings.HasSuffix(d.Name(), ".tmp") {
			t.Fatalf("symlink 原子替换后残留临时文件: %s", d.Name())
		}
	}
}

func TestRound2RegressionFixes(t *testing.T) {
	ctx := context.Background()

	t.Run("B1_unindexed_delete_barrier_and_dropped_batcher_cleanup", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "src")
		dst := filepath.Join(t.TempDir(), "dst")
		if err := os.MkdirAll(src, 0o755); err != nil {
			t.Fatal(err)
		}
		// 1) 未入库文件被外部放置了无关物理文件，HandleFileDeleted 必须不误删该物理文件，但写入删除屏障阻止在途扫描入库
		unmanagedStrm := filepath.Join(dst, "untracked.strm")
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(unmanagedStrm, []byte("unrelated"), 0o644); err != nil {
			t.Fatal(err)
		}
		task := baseTask("t-b1", src, dst)
		task.GC.DeleteInvalidStrm = true
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		var mgr *Manager
		prov := &callbackProvider{
			name: config.SourceTypeLocal,
			scanFn: func(scanCtx context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
				// 模拟扫描进行中，HandleFileDeleted 对尚未入库的 a.mkv 与 untracked.mkv 触发删除
				if _, err := mgr.HandleFileDeleted(scanCtx, &task, filepath.Join(src, "untracked.mkv")); err != nil {
					return source.ScanSummary{}, err
				}
				if _, err := mgr.HandleFileDeleted(scanCtx, &task, filepath.Join(src, "a.mkv")); err != nil {
					return source.ScanSummary{}, err
				}
				// 随后扫描产出 a.mkv：必须被刚写入的删除屏障墓碑拦截，既不写盘也不入库
				_ = emit(source.Entry{
					Kind: source.KindUpsert, SrcPath: filepath.Join(src, "a.mkv"), RelPath: "a.mkv", Size: 100, ModTime: 500,
				})
				return source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: 1}, nil
			},
		}
		var st *store.Store
		mgr, st = newTestManager(t, cfg, prov)
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(unmanagedStrm); err != nil {
			t.Fatalf("未确认托管的物理文件绝不可被删除: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dst, "a.strm")); !os.IsNotExist(err) {
			t.Fatalf("被删除屏障拦截的新文件不得生成 STRM: %v", err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, filepath.Join(src, "a.mkv")); rec != nil {
			t.Fatalf("被删除屏障拦截的新文件不得入库: %+v", rec)
		}

		// 2) 确定性测试：将 videoFetchBatchMax 设为 1，确保 b.mkv 真实写盘并驻留在未刷库 batcher 后再触发删除（修复 L1）
		origBatchMax := videoFetchBatchMax
		videoFetchBatchMax = 1
		t.Cleanup(func() { videoFetchBatchMax = origBatchMax })

		// 同时放置一个未入库的既有磁盘 STRM（preexisting.strm），验证 H7 回填记录绝不授权物理删除
		preSrc := filepath.Join(src, "preexisting.mkv")
		preStrm := filepath.Join(dst, "preexisting.strm")
		if err := os.WriteFile(preStrm, []byte("preexisting-content"), 0o644); err != nil {
			t.Fatal(err)
		}

		hasInBatcher := func(srcPath string) (bool, bool) {
			mgr.activeBatchersMu.Lock()
			b := mgr.activeBatchers[task.ID]
			mgr.activeBatchersMu.Unlock()
			if b == nil {
				return false, false
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			for _, it := range b.upserts {
				if it.rec.SrcPath == srcPath {
					return true, it.writtenByPlugin
				}
			}
			return false, false
		}

		prov2 := &callbackProvider{
			name: config.SourceTypeLocal,
			scanFn: func(scanCtx context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
				bSrc := filepath.Join(src, "b.mkv")
				_ = emit(source.Entry{Kind: source.KindUpsert, SrcPath: bSrc, RelPath: "b.mkv", Size: 200, ModTime: 600})
				_ = emit(source.Entry{Kind: source.KindUpsert, SrcPath: preSrc, RelPath: "preexisting.mkv", Size: 300, ModTime: 600})
				// 确定性等待两条记录分别进入未刷库 batcher（b.mkv written=true，preexisting.mkv written=false）
				deadline := time.Now().Add(3 * time.Second)
				ready := false
				for time.Now().Before(deadline) {
					okB, wB := hasInBatcher(bSrc)
					okP, wP := hasInBatcher(preSrc)
					_, statErr := os.Stat(filepath.Join(dst, "b.strm"))
					if okB && wB && statErr == nil && okP && !wP {
						ready = true
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				if !ready {
					return source.ScanSummary{}, errors.New("未进入预期的未刷库 batcher 前置状态")
				}
				if rec, _ := st.GetFile(scanCtx, task.ID, bSrc); rec != nil {
					return source.ScanSummary{}, errors.New("前置断言失败：b.mkv 不应提前落库")
				}
				if _, err := mgr.HandleFileDeleted(scanCtx, &task, bSrc); err != nil {
					return source.ScanSummary{}, err
				}
				if _, err := mgr.HandleFileDeleted(scanCtx, &task, preSrc); err != nil {
					return source.ScanSummary{}, err
				}
				return source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: 2}, nil
			},
		}
		mgr.RegisterProvider(prov2)
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(dst, "b.strm")); !os.IsNotExist(err) {
			t.Fatalf("刚入 batcher 未刷库的 STRM 收到删除事件后不得残留孤儿文件: %v", err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, filepath.Join(src, "b.mkv")); rec != nil {
			t.Fatalf("batcher 被删文件扫描结束后不得复活: %+v", rec)
		}
		// H7: 回填记录（writtenByPlugin=false）绝不得删除磁盘既有文件 preexisting.strm，且不得复活入库
		if raw, err := os.ReadFile(preStrm); err != nil || string(raw) != "preexisting-content" {
			t.Fatalf("回填记录删除事件不得删除既有未托管 STRM: raw=%q err=%v", raw, err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, preSrc); rec != nil {
			t.Fatalf("被删除的回填记录不得复活入库: %+v", rec)
		}
	})

	t.Run("B2_video_error_and_H8_native_strm_protect_fuses_GC", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "src")
		dst := filepath.Join(t.TempDir(), "dst")
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		// 预先放置一个 MoviePilot 原生重定向 STRM（H8：WriteAtomicChecked 必须硬拦截拒绝覆盖）
		nativeStrm := filepath.Join(dst, "native.strm")
		nativeBody := "http://127.0.0.1:3001/api/v1/redirect/s/u115/abc?pick_code=xyz&sig=123"
		if err := os.WriteFile(nativeStrm, []byte(nativeBody), 0o644); err != nil {
			t.Fatal(err)
		}
		// 预先存在一条原本有效、但本轮未扫描到的文件（若 GC 未熔断则会被删除）
		keepStrm := filepath.Join(dst, "keep.strm")
		if err := os.WriteFile(keepStrm, []byte(filepath.Join(src, "keep.mkv")), 0o644); err != nil {
			t.Fatal(err)
		}

		task := baseTask("t-b2", src, dst)
		task.OverwriteExisting = true
		task.GC.DeleteInvalidStrm = true
		task.GC.MissThreshold = 1
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		prov := &fakeProvider{
			name:    config.SourceTypeLocal,
			summary: source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: 1},
			entries: []source.Entry{{
				Kind: source.KindUpsert, SrcPath: filepath.Join(src, "native.mkv"), RelPath: "native.mkv", Size: 100, ModTime: 10,
			}},
		}
		mgr, st := newTestManager(t, cfg, prov)
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{{
			TaskID: task.ID, SrcPath: filepath.Join(src, "keep.mkv"), StrmPath: keepStrm, LastSeen: 1,
		}}); err != nil {
			t.Fatal(err)
		}

		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil {
			t.Fatal(err)
		}
		if hist.Errors == 0 {
			t.Fatalf("覆盖 MP 原生 STRM 必须报错并计入 Errors: %+v", hist)
		}
		if raw, _ := os.ReadFile(nativeStrm); string(raw) != nativeBody {
			t.Fatalf("MP 原生 STRM 内容被覆盖篡改: %q", raw)
		}
		if _, err := os.Stat(keepStrm); err != nil {
			t.Fatalf("存在视频写盘错误时 GC 必须熔断跳过，不得删除 keep.strm: %v", err)
		}
	})

	t.Run("H2_in_scan_delete_does_not_inflate_rev_across_paths", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "src")
		dst := filepath.Join(t.TempDir(), "dst")
		task := baseTask("t-h2", src, dst)
		task.GC.DeleteInvalidStrm = true
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		var mgr *Manager
		pathA := filepath.Join(src, "A.mkv")
		pathB := filepath.Join(src, "B.mkv")
		prov := &callbackProvider{
			name: config.SourceTypeLocal,
			scanFn: func(scanCtx context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
				// 扫描开始后，外部实时删除 A（写入更高 revision 墓碑）
				if _, err := mgr.HandleFileDeleted(scanCtx, &task, pathA); err != nil {
					return source.ScanSummary{}, err
				}
				// 随后扫描自身先删 B 再重建 B，接着扫描产出过期的 A：B 允许重建，A 必须继续被外部墓碑拦截
				_ = emit(source.Entry{Kind: source.KindDelete, SrcPath: pathB})
				_ = emit(source.Entry{Kind: source.KindUpsert, SrcPath: pathB, RelPath: "B.mkv", Size: 200, ModTime: 200})
				_ = emit(source.Entry{Kind: source.KindUpsert, SrcPath: pathA, RelPath: "A.mkv", Size: 100, ModTime: 100})
				return source.ScanSummary{FullScan: false, ScanMode: "incremental", ScannedEntries: 3}, nil
			},
		}
		var st *store.Store
		mgr, st = newTestManager(t, cfg, prov)
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, "A.strm"), []byte(pathA), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, "B.strm"), []byte(pathB), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: pathA, StrmPath: filepath.Join(dst, "A.strm"), FileSize: 100, ModTime: 100},
			{TaskID: task.ID, SrcPath: pathB, StrmPath: filepath.Join(dst, "B.strm"), FileSize: 100, ModTime: 100},
		}); err != nil {
			t.Fatal(err)
		}

		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if recA, _ := st.GetFile(ctx, task.ID, pathA); recA != nil {
			t.Fatalf("无关路径 B 的扫描内删除不得抬高全局 revision 令 A 越过外部墓碑复活: %+v", recA)
		}
		if recB, _ := st.GetFile(ctx, task.ID, pathB); recB == nil || recB.FileSize != 200 {
			t.Fatalf("同路径扫描内先删后增 B 应正常重建: %+v", recB)
		}
	})

	t.Run("H5_deferred_folder_commit_blocked_on_companion_failure", func(t *testing.T) {
		src := "/mount/gd"
		dst := filepath.Join(t.TempDir(), "dst")
		task := baseTask("t-h5", src, dst)
		task.SourceType = config.SourceTypeGDrive
		task.SyncMetadata = true
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		var committed atomic.Int32
		prov := &flakyMetaGDriveProvider{
			failFirst: true,
			entries: []source.Entry{
				{Kind: source.KindUpsert, SrcPath: src + "/NewDir/ep.mkv", RelPath: "NewDir/ep.mkv", Size: 100, ModTime: 10, FileID: "fid-v"},
				{Kind: source.KindUpsert, SrcPath: src + "/NewDir/ep.nfo", RelPath: "NewDir/ep.nfo", Size: 20, ModTime: 10, FileID: "fid-nfo", IsMetadata: true},
			},
			summary: source.ScanSummary{
				FullScan: false, ScanMode: "incremental", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-2",
				CommitFolders: func(context.Context) error {
					committed.Add(1)
					return nil
				},
			},
		}
		mgr, st := newTestManager(t, cfg, prov)
		if err := st.SaveGDriveState(ctx, store.GDriveState{TaskID: task.ID, DriveID: "d1", FolderID: "f1", ChangeToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
		// 首次伴生下载失败：既不得提交目录映射也不得推进 ChangeToken
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if committed.Load() != 0 {
			t.Fatalf("伴生失败时绝不可提前提交 gdrive_folders，committed=%d", committed.Load())
		}
		if gs, _ := st.GetGDriveState(ctx, task.ID); gs == nil || gs.ChangeToken != "tok-1" {
			t.Fatalf("伴生失败时不得推进 ChangeToken: %+v", gs)
		}
		// 第二次伴生恢复成功：提交目录映射并推进 ChangeToken
		if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if committed.Load() != 1 {
			t.Fatalf("全闭环成功后应提交目录映射 1 次，committed=%d", committed.Load())
		}
		if gs, _ := st.GetGDriveState(ctx, task.ID); gs == nil || gs.ChangeToken != "tok-2" {
			t.Fatalf("全闭环成功后应推进 ChangeToken 至 tok-2: %+v", gs)
		}
	})

	t.Run("H6_shared_strm_and_H7_sibling_companion_specificity", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gc-h7.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "dst")
		dir := filepath.Join(dst, "Show")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		// 同目录有 Show.strm + Show.nfo 与 Show.S01E01.strm + Show.S01E01.nfo + tvshow.nfo
		for _, name := range []string{"Show.strm", "Show.nfo", "Show.S01E01.strm", "Show.S01E01.nfo", "tvshow.nfo", "Movie.strm"} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		task := baseTask("t-h7", "/src", dst)
		task.GC.DeleteInvalidStrm = true
		task.GC.DeleteInvalidMetadata = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 1.0
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/Show/Show.mkv", StrmPath: filepath.Join(dir, "Show.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/Show/Show.S01E01.mkv", StrmPath: filepath.Join(dir, "Show.S01E01.strm"), LastSeen: 100},
			// H6: Movie.mkv 与 Movie.mp4 共享同一物理 Movie.strm
			{TaskID: task.ID, SrcPath: "/src/Show/Movie.mkv", StrmPath: filepath.Join(dir, "Movie.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/Show/Movie.mp4", StrmPath: filepath.Join(dir, "Movie.strm"), LastSeen: 100},
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.BatchUpsertMetadata(ctx, []store.MetadataRecord{
			{TaskID: task.ID, RelPath: "Show/Show.nfo", DstPath: filepath.Join(dir, "Show.nfo"), Scope: store.MetaScopeFile, OwnerRelPath: "Show/Show", Status: store.MetaStatusSynced, SeenRev: 1},
			{TaskID: task.ID, RelPath: "Show/Show.S01E01.nfo", DstPath: filepath.Join(dir, "Show.S01E01.nfo"), Scope: store.MetaScopeFile, OwnerRelPath: "Show/Show.S01E01", Status: store.MetaStatusSynced, SeenRev: 1},
			{TaskID: task.ID, RelPath: "Show/tvshow.nfo", DstPath: filepath.Join(dir, "tvshow.nfo"), Scope: store.MetaScopeDir, OwnerRelPath: "Show", Status: store.MetaStatusSynced, SeenRev: 1},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 50, false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Errors) > 0 {
			t.Fatalf("GC 不应出错: %+v", res.Errors)
		}
		if _, err := os.Stat(filepath.Join(dir, "Show.strm")); !os.IsNotExist(err) {
			t.Fatal("缺席的 Show.strm 应被删除")
		}
		if _, err := os.Stat(filepath.Join(dir, "Show.nfo")); !os.IsNotExist(err) {
			t.Fatal("归属 Show.strm 的 Show.nfo 应被删除")
		}
		if _, err := os.Stat(filepath.Join(dir, "Show.S01E01.nfo")); err != nil {
			t.Fatalf("删除 Show.strm 绝不可误删 Show.S01E01.nfo: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "tvshow.nfo")); err != nil {
			t.Fatalf("存在兄弟视频时绝不可误删目录级 tvshow.nfo: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "Movie.strm")); err != nil {
			t.Fatalf("Movie.mp4 仍存活时删除 Movie.mkv 绝不可删除共享物理 Movie.strm: %v", err)
		}
	})

	t.Run("M3_eventWriter_recreates_removed_dir_and_M4_dryrun_populates_seen", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "src")
		dst := filepath.Join(t.TempDir(), "dst")
		subSrc := filepath.Join(src, "Sub")
		if err := os.MkdirAll(subSrc, 0o755); err != nil {
			t.Fatal(err)
		}
		v1 := filepath.Join(subSrc, "ep1.mkv")
		v2 := filepath.Join(subSrc, "ep2.mkv")
		if err := os.WriteFile(v1, []byte("v1"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(v2, []byte("v2"), 0o644); err != nil {
			t.Fatal(err)
		}
		task := baseTask("t-m3m4", src, dst)
		task.GC.DeleteInvalidStrm = true
		task.GC.CleanEmptyDirs = true
		task.GC.MissThreshold = 1
		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		fi2, _ := os.Stat(v2)
		prov := &fakeProvider{
			name:    config.SourceTypeLocal,
			summary: source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: 1},
			entries: []source.Entry{{
				Kind: source.KindUpsert, SrcPath: v2, RelPath: "Sub/ep2.mkv", Size: fi2.Size(), ModTime: fi2.ModTime().Unix(),
			}},
		}
		mgr, st := newTestManager(t, cfg, prov)

		// M3: 首次实时写入 Sub/ep1.strm -> 删除并清空 Sub 目录 -> 再次实时写入 Sub/ep2.strm 不得报 ENOENT
		if ok, err := mgr.HandleSingleLocalFile(ctx, &task, v1); err != nil || !ok {
			t.Fatalf("首次实时写入失败: ok=%v err=%v", ok, err)
		}
		if ok, err := mgr.HandleFileDeleted(ctx, &task, v1); err != nil || !ok {
			t.Fatalf("删除并清目录失败: ok=%v err=%v", ok, err)
		}
		if _, err := os.Stat(filepath.Join(dst, "Sub")); !os.IsNotExist(err) {
			t.Fatalf("空目录 Sub 应已被清理: %v", err)
		}
		if ok, err := mgr.HandleSingleLocalFile(ctx, &task, v2); err != nil || !ok {
			t.Fatalf("空目录被清理后再次实时写入同目录必须自动重建目录而非 ENOENT: ok=%v err=%v", ok, err)
		}

		// L1/M4: 显式将 v2 的 LastSeen 回拨至 1 小时前（确保不会被同秒 LastSeen>=scanStart 掩盖），再测 DryRun SeenTracker
		oldRec, _ := st.GetFile(ctx, task.ID, v2)
		if oldRec == nil {
			t.Fatal("前置断言失败：v2 应在索引中")
		}
		oldRec.LastSeen = time.Now().Unix() - 3600
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{*oldRec}); err != nil {
			t.Fatal(err)
		}
		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual", DryRun: true})
		if err != nil {
			t.Fatal(err)
		}
		if hist.GCDeleted != 0 {
			t.Fatalf("DryRun 全量扫到全部有效文件时不得误计 GCDeleted=%d", hist.GCDeleted)
		}
		// 若源端确实缺席 v2，DryRun 应准确预测 GCDeleted=1（证明非守卫放行）
		prov.entries = nil
		histAbsent, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual", DryRun: true})
		if err != nil {
			t.Fatal(err)
		}
		if histAbsent.GCDeleted != 1 {
			t.Fatalf("DryRun 缺席文件应准确预测 GCDeleted=1，实际 %d", histAbsent.GCDeleted)
		}
	})

	t.Run("B3_db_owned_lang_companion_protected_by_sibling_strm_and_H6_unknown_strm_and_gc_bypass_blocks_token", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "b3.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		dst := filepath.Join(t.TempDir(), "dst")
		dir := filepath.Join(dst, "Drama")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range []string{"Show.strm", "Show.nfo", "Show.en.strm", "Show.en.nfo"} {
			if err := os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		// H6: 构造无法读取的伪 STRM 目录（即使 root 下 Read 也返回 EISDIR -> NativeStrmUnknown）
		unreadableStrm := filepath.Join(dir, "BadRead.strm")
		if err := os.MkdirAll(unreadableStrm, 0o755); err != nil {
			t.Fatal(err)
		}
		if state, _ := InspectNativeMPStrmFile(unreadableStrm); state != NativeStrmUnknown {
			t.Fatalf("不可读目标应返回 NativeStrmUnknown，实际 %v", state)
		}
		w := NewWriter()
		if _, _, _, wErr := w.WriteAtomicChecked(unreadableStrm, "content", HashContent("content"), nil, false, false); wErr == nil {
			t.Fatal("不可读目标 STRM 必须按 fail-closed 拒绝覆盖")
		}

		// B3: ClassifyCompanionScope("Drama/Show.en.nfo") 会将 owner 归为 "Drama/Show"，
		// 删除 Show.strm 时必须通过共享兄弟 STRM 精确匹配过滤，保留 Show.en.nfo 及其索引！
		scope, owner := ClassifyCompanionScope("Drama/Show.en.nfo")
		if scope != store.MetaScopeFile || owner != "Drama/Show" {
			t.Fatalf("前置验证：Show.en.nfo 归类=%s/%s", scope, owner)
		}
		task := baseTask("t-b3", "/src", dst)
		task.GC.DeleteInvalidStrm = true
		task.GC.DeleteInvalidMetadata = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 1.0
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/Drama/Show.mkv", StrmPath: filepath.Join(dir, "Show.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/Drama/Show.en.mkv", StrmPath: filepath.Join(dir, "Show.en.strm"), LastSeen: 100},
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.BatchUpsertMetadata(ctx, []store.MetadataRecord{
			{TaskID: task.ID, RelPath: "Drama/Show.nfo", DstPath: filepath.Join(dir, "Show.nfo"), Scope: store.MetaScopeFile, OwnerRelPath: "Drama/Show", Status: store.MetaStatusSynced, SeenRev: 1},
			{TaskID: task.ID, RelPath: "Drama/Show.en.nfo", DstPath: filepath.Join(dir, "Show.en.nfo"), Scope: store.MetaScopeFile, OwnerRelPath: "Drama/Show", Status: store.MetaStatusSynced, SeenRev: 1},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := RunSafeGC(ctx, st, &task, 50, false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil || len(res.Errors) > 0 {
			t.Fatalf("B3 GC 失败: res=%+v err=%v", res, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "Show.nfo")); !os.IsNotExist(err) {
			t.Fatal("归属 Show.strm 的 Show.nfo 应被删除")
		}
		if _, err := os.Stat(filepath.Join(dir, "Show.en.nfo")); err != nil {
			t.Fatalf("删除 Show.strm 绝不可经由数据库 owner 误删 Show.en.nfo: %v", err)
		}
		if metas, _ := st.GetMetadataByRelPaths(ctx, task.ID, []string{"Drama/Show.en.nfo"}); len(metas) != 1 {
			t.Fatalf("Show.en.nfo 的 metadata_index 记录应完好保留: %+v", metas)
		}

		// GC Bypassed + M3 DryRun 模拟 revision 校验
		gdDst := filepath.Join(t.TempDir(), "gd-dst")
		gdTask := baseTask("t-gd-bypass", "/mount/gd", gdDst)
		gdTask.SourceType = config.SourceTypeGDrive
		gdTask.GC.DeleteInvalidStrm = true
		gdTask.GC.MissThreshold = 1
		gdTask.GC.MaxDeleteRatio = 0.2
		gdCfg := config.Default()
		gdCfg.Tasks = []config.TaskConfig{gdTask}
		gdCfg.Normalize()

		var commitCalls atomic.Int32
		gdProv := &fakeProvider{
			name: config.SourceTypeGDrive,
			summary: source.ScanSummary{
				FullScan: true, ScanMode: "full", DriveID: "d1", FolderID: "f1", NextChangeToken: "tok-new",
				CommitFolders: func(context.Context) error { commitCalls.Add(1); return nil },
			},
			entries: []source.Entry{{
				Kind: source.KindUpsert, SrcPath: "/mount/gd/keep.mkv", RelPath: "keep.mkv", Size: 100, ModTime: 10, FileID: "fid-keep",
			}},
		}
		gdMgr, gdSt := newTestManager(t, gdCfg, gdProv)
		if err := gdSt.SaveGDriveState(ctx, store.GDriveState{TaskID: gdTask.ID, DriveID: "d1", FolderID: "f1", ChangeToken: "tok-old"}); err != nil {
			t.Fatal(err)
		}
		var seed []store.FileRecord
		for i := range 12 {
			seed = append(seed, store.FileRecord{
				TaskID: gdTask.ID, SrcPath: fmt.Sprintf("/mount/gd/m%d.mkv", i),
				StrmPath: filepath.Join(gdDst, fmt.Sprintf("m%d.strm", i)), LastSeen: 1,
			})
		}
		if err := gdSt.BatchUpsertFiles(ctx, seed); err != nil {
			t.Fatal(err)
		}
		if _, err := gdMgr.RunTaskSync(ctx, gdTask.ID, RunOptions{Trigger: "manual"}); err != nil {
			t.Fatal(err)
		}
		if commitCalls.Load() != 0 {
			t.Fatalf("GC 触发大面积删除保护 Bypassed 时不得提交目录映射: calls=%d", commitCalls.Load())
		}
		if gs, _ := gdSt.GetGDriveState(ctx, gdTask.ID); gs == nil || gs.ChangeToken != "tok-old" {
			t.Fatalf("GC 触发 Bypassed 时不得推进 ChangeToken: %+v", gs)
		}

		// M3: DryRun 应对正版本墓碑使用 current_rev+1，正确模拟 GDrive 回收站还原
		delRev, _ := gdSt.NextTaskRevision(ctx, gdTask.ID)
		if err := gdSt.UpsertTombstone(ctx, store.Tombstone{
			TaskID: gdTask.ID, SrcPath: "/mount/gd/restored.mkv", SourceType: config.SourceTypeGDrive,
			DeletedRev: delRev, FileID: "fid-restored",
		}); err != nil {
			t.Fatal(err)
		}
		gdProv.entries = []source.Entry{{
			Kind: source.KindUpsert, SrcPath: "/mount/gd/restored.mkv", RelPath: "restored.mkv", Size: 500, ModTime: 100, FileID: "fid-restored",
		}}
		dryHist, err := gdMgr.RunTaskSync(ctx, gdTask.ID, RunOptions{Trigger: "manual", DryRun: true})
		if err != nil {
			t.Fatal(err)
		}
		if dryHist.Processed != 1 {
			t.Fatalf("DryRun 应模拟 GDrive 合法还原（Processed=1），实际 %+v", dryHist)
		}
	})

	t.Run("H1_rewrite_only_fail_closed_on_tombstone_and_write_error", func(t *testing.T) {
		// 1) RewriteOnly 在初始墓碑读取失败时必须 fail-closed 报错并记录 failed
		dst1 := filepath.Join(t.TempDir(), "rw-dst-1")
		task1 := baseTask("t-rw-tomb", "/src", dst1)
		cfg1 := config.Default()
		cfg1.Tasks = []config.TaskConfig{task1}
		cfg1.Normalize()
		mgr1, st1 := newTestManager(t, cfg1, &fakeProvider{name: config.SourceTypeLocal})
		_ = st1.Close()
		hist1, err1 := mgr1.RunTaskSync(ctx, task1.ID, RunOptions{Trigger: "manual", RewriteOnly: true})
		if err1 == nil || hist1.Status != "failed" || !strings.Contains(hist1.Summary, "墓碑") {
			t.Fatalf("RewriteOnly 初始墓碑读取失败必须 fail-closed 返回错误并标记 failed: hist=%+v err=%v", hist1, err1)
		}

		// 2) RewriteOnly 遇到写盘错误（不可读/原生目标）必须立即中止并返回错误，记录 failed（绝不可记为 success）
		dst2 := filepath.Join(t.TempDir(), "rw-dst-2")
		if err := os.MkdirAll(dst2, 0o755); err != nil {
			t.Fatal(err)
		}
		badTarget := filepath.Join(dst2, "bad.strm")
		if err := os.MkdirAll(badTarget, 0o755); err != nil {
			t.Fatal(err)
		}
		task2 := baseTask("t-rw-write", "/src", dst2)
		cfg2 := config.Default()
		cfg2.Workers = 2
		cfg2.Tasks = []config.TaskConfig{task2}
		cfg2.Normalize()
		mgr2, st2 := newTestManager(t, cfg2, &fakeProvider{name: config.SourceTypeLocal})
		if err := st2.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task2.ID, SrcPath: "/src/bad.mkv", StrmPath: badTarget, SeenRev: 1},
			{TaskID: task2.ID, SrcPath: "/src/deleted.mkv", StrmPath: filepath.Join(dst2, "deleted.strm"), SeenRev: 1},
		}); err != nil {
			t.Fatal(err)
		}
		// 写入初始墓碑覆盖 deleted.mkv，验证 RewriteOnly 也会跳过已删墓碑条目
		if err := st2.UpsertTombstone(ctx, store.Tombstone{
			TaskID: task2.ID, SrcPath: "/src/deleted.mkv", SourceType: config.SourceTypeLocal, DeletedRev: 5,
		}); err != nil {
			t.Fatal(err)
		}
		hist2, err2 := mgr2.RunTaskSync(ctx, task2.ID, RunOptions{Trigger: "manual", RewriteOnly: true})
		if err2 == nil || hist2.Status != "failed" {
			t.Fatalf("RewriteOnly 写盘失败必须中止并返回错误、历史记为 failed: hist=%+v err=%v", hist2, err2)
		}
		if _, statErr := os.Stat(filepath.Join(dst2, "deleted.strm")); !os.IsNotExist(statErr) {
			t.Fatalf("RewriteOnly 不得重写命中初始墓碑的 deleted.strm: %v", statErr)
		}
	})

	t.Run("H3_gc_and_single_delete_protect_shared_strm_by_strm_key", func(t *testing.T) {
		dst := filepath.Join(t.TempDir(), "gc-shared-ci")
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		// 构造物理存在的目标 STRM（分别测试 ASCII 大小写、NFD/NFC 与 Unicode Case Folding Σ/ς、ﬀ/FF）
		sharedFiles := []string{
			filepath.Join(dst, "Movie.strm"),
			filepath.Join(dst, "Ä.strm"),
			filepath.Join(dst, "Σ.strm"),
			filepath.Join(dst, "ﬀ.strm"),
		}
		for _, p := range sharedFiles {
			if err := os.WriteFile(p, []byte("/src/video\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "h3-gc.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()
		task := baseTask("t-h3-gc", "/src", dst)
		task.GC.DeleteInvalidStrm = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 1.0

		// 每对记录中前者过期缺席（LastSeen=1），后者活跃存活（LastSeen=100），但 strm_path 仅大小写或 Unicode 折叠等价
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{
			{TaskID: task.ID, SrcPath: "/src/Movie.mkv", StrmPath: filepath.Join(dst, "Movie.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/movie.mp4", StrmPath: filepath.Join(dst, "movie.strm"), LastSeen: 100},
			{TaskID: task.ID, SrcPath: "/src/Ä.mkv", StrmPath: filepath.Join(dst, "Ä.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/a_nfd.mp4", StrmPath: filepath.Join(dst, "a\u0308.strm"), LastSeen: 100},
			{TaskID: task.ID, SrcPath: "/src/Σ.mkv", StrmPath: filepath.Join(dst, "Σ.strm"), LastSeen: 1},
			{TaskID: task.ID, SrcPath: "/src/ς.mp4", StrmPath: filepath.Join(dst, "ς.strm"), LastSeen: 100},
			// 第 4 对留给单条删除 DeleteSingleEntryWithRev 测试（两条均为活跃态）
			{TaskID: task.ID, SrcPath: "/src/ﬀ.mkv", StrmPath: filepath.Join(dst, "ﬀ.strm"), LastSeen: 100},
			{TaskID: task.ID, SrcPath: "/src/FF.mp4", StrmPath: filepath.Join(dst, "FF.strm"), LastSeen: 100},
		}); err != nil {
			t.Fatal(err)
		}

		// 1) 全量 GC：过期记录索引应被清理，但共享 strm_key 的物理文件绝不得被误删
		res, err := RunSafeGC(ctx, st, &task, 50, false, pluginsdk.NewLogger(io.Discard), nil)
		if err != nil || len(res.Errors) > 0 {
			t.Fatalf("H3 共享 STRM GC 失败: res=%+v err=%v", res, err)
		}
		for _, staleSrc := range []string{"/src/Movie.mkv", "/src/Ä.mkv", "/src/Σ.mkv"} {
			if rec, _ := st.GetFile(ctx, task.ID, staleSrc); rec != nil {
				t.Fatalf("过期源索引 %s 应被移除: %+v", staleSrc, rec)
			}
		}
		for _, keepFile := range sharedFiles[:3] {
			if _, statErr := os.Stat(keepFile); statErr != nil {
				t.Fatalf("GC 绝不可误删存在活跃等价 strm_key 索引的共享物理文件 %s: %v", keepFile, statErr)
			}
		}

		// 2) 单条联动删除：删除 /src/ﬀ.mkv 时仍有活跃 /src/FF.mp4 共享同一 strm_key，物理 ﬀ.strm 必须保留
		delRev, _ := st.NextTaskRevision(ctx, task.ID)
		if _, err := DeleteSingleEntryWithRev(ctx, st, &task, "/src/ﬀ.mkv", delRev, "", false, pluginsdk.NewLogger(io.Discard), nil); err != nil {
			t.Fatalf("DeleteSingleEntryWithRev 失败: %v", err)
		}
		if rec, _ := st.GetFile(ctx, task.ID, "/src/ﬀ.mkv"); rec != nil {
			t.Fatalf("单条删除应清理 /src/ﬀ.mkv 索引: %+v", rec)
		}
		if _, statErr := os.Stat(filepath.Join(dst, "ﬀ.strm")); statErr != nil {
			t.Fatalf("存在活跃等价 strm_key (/src/FF.mp4) 时单条删除绝不可删除共享物理文件 ﬀ.strm: %v", statErr)
		}
	})
}

type callbackProvider struct {
	name   string
	scanFn func(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error)
}

func (p *callbackProvider) Name() string { return p.name }
func (p *callbackProvider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	return p.scanFn(ctx, task, emit)
}

type flakyMetaGDriveProvider struct {
	failFirst bool
	attempts  atomic.Int32
	entries   []source.Entry
	summary   source.ScanSummary
}

func (p *flakyMetaGDriveProvider) Name() string        { return config.SourceTypeGDrive }
func (p *flakyMetaGDriveProvider) EmitsMetadata() bool { return true }
func (p *flakyMetaGDriveProvider) Scan(_ context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	for _, e := range p.entries {
		if err := emit(e); err != nil {
			return p.summary, err
		}
	}
	return p.summary, nil
}
func (p *flakyMetaGDriveProvider) DownloadFile(_ context.Context, _ string, w io.Writer) error {
	if p.attempts.Add(1) == 1 && p.failFirst {
		return errors.New("injected companion failure")
	}
	_, err := io.WriteString(w, "<episodedetails/>")
	return err
}

type fakeBatchRemoteProvider struct {
	name            string
	batches         []source.DirBatch
	scanBatchesUsed atomic.Bool
	scanFallback    atomic.Bool
	metaPayloads    map[string]string
}

func (p *fakeBatchRemoteProvider) Name() string        { return p.name }
func (p *fakeBatchRemoteProvider) EmitsMetadata() bool { return true }
func (p *fakeBatchRemoteProvider) Scan(_ context.Context, _ *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	p.scanFallback.Store(true)
	for _, b := range p.batches {
		for _, e := range b.Entries {
			if err := emit(e); err != nil {
				return source.ScanSummary{FullScan: true, ScanMode: "full"}, err
			}
		}
	}
	return source.ScanSummary{FullScan: true, ScanMode: "full"}, nil
}
func (p *fakeBatchRemoteProvider) ScanBatches(_ context.Context, _ *config.TaskConfig, emit func(source.DirBatch) error) (source.ScanSummary, error) {
	p.scanBatchesUsed.Store(true)
	var cnt int64
	for _, b := range p.batches {
		cnt += int64(len(b.Entries))
		if err := emit(b); err != nil {
			return source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: cnt}, err
		}
	}
	return source.ScanSummary{FullScan: true, ScanMode: "full", ScannedEntries: cnt}, nil
}
func (p *fakeBatchRemoteProvider) DownloadFile(_ context.Context, fileID string, w io.Writer) error {
	body, ok := p.metaPayloads[fileID]
	if !ok {
		return fmt.Errorf("missing remote file: %s", fileID)
	}
	_, err := io.WriteString(w, body)
	return err
}

func TestBatchProviderAndRemoteMetadataSync(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm-rc")
	task := baseTask("t-rc-batch", "/rclone/media", dst)
	task.SourceType = config.SourceTypeRclone
	task.SyncMetadata = true
	task.MetadataOverwrite = true

	cfg := config.Default()
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeBatchRemoteProvider{
		name: config.SourceTypeRclone,
		batches: []source.DirBatch{
			{
				RelDir: "Movies/Demo",
				Entries: []source.Entry{
					{Kind: source.KindUpsert, SrcPath: "/rclone/media/Movies/Demo/film.mkv", RelPath: "Movies/Demo/film.mkv", Size: 2048, ModTime: 1700000000, FileID: "orig-id-1"},
					{Kind: source.KindUpsert, SrcPath: "/rclone/media/Movies/Demo/film.nfo", RelPath: "Movies/Demo/film.nfo", Size: 17, ModTime: 1700000000, FileID: "gd:Media/Movies/Demo/film.nfo", IsMetadata: true},
				},
			},
		},
		metaPayloads: map[string]string{
			"gd:Media/Movies/Demo/film.nfo": "<movie>ok</movie>",
		},
	}

	mgr, st := newTestManager(t, cfg, prov)
	hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
	if err != nil || hist.Status != "success" || hist.Processed != 1 || hist.MetadataSynced != 1 {
		t.Fatalf("BatchProvider 同步失败: hist=%+v err=%v", hist, err)
	}
	if !prov.scanBatchesUsed.Load() || prov.scanFallback.Load() {
		t.Fatalf("引擎应优先调用 BatchProvider.ScanBatches: batch=%v fallback=%v", prov.scanBatchesUsed.Load(), prov.scanFallback.Load())
	}
	strmData, err := os.ReadFile(filepath.Join(dst, "Movies/Demo/film.strm"))
	if err != nil || strings.TrimSpace(string(strmData)) != "/rclone/media/Movies/Demo/film.mkv" {
		t.Fatalf("生成的 STRM 内容错误: data=%q err=%v", string(strmData), err)
	}
	nfoData, err := os.ReadFile(filepath.Join(dst, "Movies/Demo/film.nfo"))
	if err != nil || string(nfoData) != "<movie>ok</movie>" {
		t.Fatalf("远端伴生元数据未通过 MetadataDownloader 流式落盘: data=%q err=%v", string(nfoData), err)
	}
	metas, err := st.GetMetadataByRelPaths(ctx, task.ID, []string{"Movies/Demo/film.nfo"})
	if err != nil || len(metas) != 1 || metas["Movies/Demo/film.nfo"].Status != store.MetaStatusSynced {
		t.Fatalf("metadata_index 未正确登记同步态: metas=%+v err=%v", metas, err)
	}

	// 验证远程伴生下载超出声明大小或全局硬上限时立即中止并清理临时文件
	dstLimit := filepath.Join(t.TempDir(), "strm-limit")
	limitTask := baseTask("t-meta-limit", "/rclone/media", dstLimit)
	limitTask.SourceType = config.SourceTypeRclone
	limitTask.SyncMetadata = true
	limitTask.MetadataOverwrite = true
	w := NewWriter()
	oversizeDL := &fakeBatchRemoteProvider{
		name: config.SourceTypeRclone,
		metaPayloads: map[string]string{
			"big.nfo": strings.Repeat("A", 1024),
		},
	}
	if _, _, _, _, err := w.SyncRemoteCompanionFileTracked(ctx, oversizeDL, &limitTask, "big.nfo", "Movies/big.nfo", 128, 100, nil, false); err == nil {
		t.Fatal("远端响应超出声明大小时必须中止下载并返回错误")
	}
	entries, _ := os.ReadDir(filepath.Join(dstLimit, "Movies"))
	if len(entries) != 0 {
		t.Fatalf("超限中止后不得遗留目标文件或临时文件: %+v", entries)
	}

	origMax := MaxRemoteCompanionBytes
	MaxRemoteCompanionBytes = 512
	t.Cleanup(func() { MaxRemoteCompanionBytes = origMax })
	if _, _, _, _, err := w.SyncRemoteCompanionFileTracked(ctx, oversizeDL, &limitTask, "big.nfo", "Movies/big2.nfo", 0, 100, nil, false); err == nil {
		t.Fatal("未声明大小但超出全局硬上限时必须中止下载并返回错误")
	}
}

func TestDstDirCacheUpdatedWithinSameBatchRespectsNoOverwrite(t *testing.T) {
	ctx := context.Background()
	dst := filepath.Join(t.TempDir(), "strm")

	task := baseTask("t-dst-cache", "/rclone/media", dst)
	task.SourceType = config.SourceTypeRclone
	task.OverwriteExisting = false
	task.Extensions = []string{".mkv", ".mp4"}

	cfg := config.Default()
	cfg.Workers = 1
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()
	prov := &fakeBatchRemoteProvider{
		name: config.SourceTypeRclone,
		batches: []source.DirBatch{
			{
				RelDir: "Show",
				Entries: []source.Entry{
					{Kind: source.KindUpsert, SrcPath: "/rclone/media/Show/Ep01.mkv", RelPath: "Show/Ep01.mkv", Size: 100, ModTime: 10},
					{Kind: source.KindUpsert, SrcPath: "/rclone/media/Other/Ep02.mkv", RelPath: "Other/Ep02.mkv", Size: 100, ModTime: 10},
					{Kind: source.KindUpsert, SrcPath: "/rclone/media/Show/Ep01.mp4", RelPath: "Show/Ep01.mp4", Size: 200, ModTime: 20},
				},
			},
		},
	}
	mgr, _ := newTestManager(t, cfg, prov)

	hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
	if err != nil {
		t.Fatalf("RunTaskSync 失败: %v", err)
	}
	if hist.Processed != 2 || hist.Skipped != 1 {
		t.Fatalf("同批第二条映射到同一 Ep01.strm 的文件应命中更新后的 dstDirCache 被跳过: hist=%+v", hist)
	}
	raw, err := os.ReadFile(filepath.Join(dst, "Show", "Ep01.strm"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw)) != "/rclone/media/Show/Ep01.mkv" {
		t.Fatalf("OverwriteExisting=false 时同批后续冲突条目不得覆盖首条写入的 Ep01.strm，实际内容=%q", string(raw))
	}
}

func TestMetadataAndSubtitlesIndependentModesLocalAndRemoteAndGC(t *testing.T) {
	ctx := context.Background()
	writeFile := func(t *testing.T, p, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1. 本地源：元数据复制 + 字幕软链接 + 共享黑名单 + 共享覆盖 + GC 安全清理已登记伴生软链并回收空目录
	t.Run("local_split_modes_and_tracked_symlink_gc", func(t *testing.T) {
		src := filepath.Join(t.TempDir(), "src")
		dst := filepath.Join(t.TempDir(), "dst")
		movieDir := filepath.Join(src, "Movies", "Alpha")
		writeFile(t, filepath.Join(movieDir, "Alpha.mkv"), "video-data")
		writeFile(t, filepath.Join(movieDir, "Alpha.nfo"), "<movie>Alpha</movie>")
		writeFile(t, filepath.Join(movieDir, "poster.jpg"), "poster-bytes")
		writeFile(t, filepath.Join(movieDir, "Alpha.zh.srt"), "1\n00:00:01,000 --> 00:00:02,000\nhi\n")
		writeFile(t, filepath.Join(movieDir, "Alpha.sample.srt"), "blacklisted")

		task := baseTask("t-local-split", src, dst)
		task.SourceType = config.SourceTypeLocal
		task.SyncMetadata = true
		task.MetadataExtensions = []string{".nfo", ".jpg"}
		task.MetadataMode = config.MetadataModeCopy
		task.SyncSubtitles = true
		task.SubtitleExtensions = []string{".srt", ".ass"}
		task.SubtitleMode = config.MetadataModeSymlink
		task.MetadataOverwrite = true
		task.MetadataBlacklist = []string{"sample"}
		task.GC.DeleteInvalidStrm = true
		task.GC.DeleteInvalidMetadata = true
		task.GC.CleanEmptyDirs = true
		task.GC.MissThreshold = 1
		task.GC.MaxDeleteRatio = 1.0

		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()
		prov := localfs.NewProvider(nil)
		mgr, st := newTestManager(t, cfg, prov)

		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil {
			t.Fatalf("首次本地扫描失败: %v", err)
		}
		if hist.Processed != 1 || hist.MetadataSynced != 3 {
			t.Fatalf("应生成 1 个 STRM 并同步 3 个伴生文件（nfo+jpg+zh.srt，排除 sample.srt），实际: %+v", hist)
		}

		dstDir := filepath.Join(dst, "Movies", "Alpha")
		nfoFI, err := os.Lstat(filepath.Join(dstDir, "Alpha.nfo"))
		if err != nil || !nfoFI.Mode().IsRegular() {
			t.Fatalf("Alpha.nfo 应为普通复制文件: fi=%v err=%v", nfoFI, err)
		}
		jpgFI, err := os.Lstat(filepath.Join(dstDir, "poster.jpg"))
		if err != nil || !jpgFI.Mode().IsRegular() {
			t.Fatalf("poster.jpg 应为普通复制文件: fi=%v err=%v", jpgFI, err)
		}
		srtPath := filepath.Join(dstDir, "Alpha.zh.srt")
		srtFI, err := os.Lstat(srtPath)
		if err != nil || srtFI.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("Alpha.zh.srt 应为软链接: fi=%v err=%v", srtFI, err)
		}
		gotTarget, err := os.Readlink(srtPath)
		wantTarget := config.CleanPosixPath(filepath.Join(movieDir, "Alpha.zh.srt"))
		if err != nil || gotTarget != wantTarget {
			t.Fatalf("Alpha.zh.srt 软链目标=%q, want %q (err=%v)", gotTarget, wantTarget, err)
		}
		if _, err := os.Lstat(filepath.Join(dstDir, "Alpha.sample.srt")); !os.IsNotExist(err) {
			t.Fatalf("命中共享黑名单的 Alpha.sample.srt 不应同步")
		}

		// 二次扫描应全部增量跳过（零重写）
		hist2, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil || hist2.MetadataSynced != 0 {
			t.Fatalf("二次扫描应跳过未变更的复制元数据与软链字幕: hist=%+v err=%v", hist2, err)
		}

		// 回拨 LastSeen 避开同秒 scanStart 防护，然后删除源视频执行 GC：
		// 应清理 STRM、复制元数据、已登记软链字幕并回收空目录，且源文件绝不被删除
		videoSrc := config.CleanPosixPath(filepath.Join(movieDir, "Alpha.mkv"))
		oldRec, gErr := st.GetFile(ctx, task.ID, videoSrc)
		if gErr != nil || oldRec == nil {
			t.Fatalf("读取视频索引失败: rec=%+v err=%v", oldRec, gErr)
		}
		oldRec.LastSeen = time.Now().Unix() - 3600
		if err := st.BatchUpsertFiles(ctx, []store.FileRecord{*oldRec}); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(movieDir, "Alpha.mkv")); err != nil {
			t.Fatal(err)
		}
		hist3, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil {
			t.Fatalf("GC 扫描失败: %v", err)
		}
		if hist3.GCDeleted != 1 {
			t.Fatalf("应回收 1 条失效 STRM: hist=%+v", hist3)
		}
		if _, err := os.Lstat(dstDir); !os.IsNotExist(err) {
			t.Fatalf("已登记的字幕软链与目录元数据清理后，空目录应被回收: err=%v", err)
		}
		if _, err := os.Stat(filepath.Join(movieDir, "Alpha.zh.srt")); err != nil {
			t.Fatalf("GC 删除软链接时绝不可删除源字幕文件: %v", err)
		}
	})

	// 2. 直连远程源：元数据 copy（走 DownloadFile）+ 字幕 symlink（不走 DownloadFile，指向应用 PathMappings 后的源路径）
	t.Run("remote_direct_metadata_copy_and_subtitle_symlink", func(t *testing.T) {
		dst := filepath.Join(t.TempDir(), "strm-remote")
		task := baseTask("t-remote-split", "/rclone/media", dst)
		task.SourceType = config.SourceTypeRclone
		task.Mode = config.ModeURL
		task.URLPrefix = "https://cdn.example.com/raw"
		task.PathMappings = []config.PathMapping{
			{From: "/rclone/media", To: "/emby/cloud"},
		}
		task.SyncMetadata = true
		task.MetadataExtensions = []string{".nfo"}
		task.MetadataMode = config.MetadataModeCopy
		task.SyncSubtitles = true
		task.SubtitleExtensions = []string{".srt"}
		task.SubtitleMode = config.MetadataModeSymlink
		task.MetadataOverwrite = true

		cfg := config.Default()
		cfg.Tasks = []config.TaskConfig{task}
		cfg.Normalize()

		prov := &fakeBatchRemoteProvider{
			name: config.SourceTypeRclone,
			batches: []source.DirBatch{
				{
					RelDir: "Movies/Beta",
					Entries: []source.Entry{
						{
							Kind:    source.KindUpsert,
							SrcPath: "/rclone/media/Movies/Beta/Beta.mkv",
							RelPath: "Movies/Beta/Beta.mkv",
							Size:    4096,
							ModTime: 1700000100,
							FileID:  "gd:Beta/Beta.mkv",
						},
						{
							Kind:       source.KindUpsert,
							SrcPath:    "/rclone/media/Movies/Beta/Beta.nfo",
							RelPath:    "Movies/Beta/Beta.nfo",
							Size:       int64(len("<movie>Beta</movie>")),
							ModTime:    1700000100,
							FileID:     "gd:Beta/Beta.nfo",
							IsMetadata: true,
						},
						{
							Kind:       source.KindUpsert,
							SrcPath:    "/rclone/media/Movies/Beta/Beta.zh.srt",
							RelPath:    "Movies/Beta/Beta.zh.srt",
							Size:       32,
							ModTime:    1700000100,
							FileID:     "gd:Beta/Beta.zh.srt",
							IsMetadata: true,
						},
					},
				},
			},
			// 仅放 nfo 下载内容：若字幕误触发 DownloadFile 会直接报错，反证字幕确实走纯软链未走网络下载
			metaPayloads: map[string]string{
				"gd:Beta/Beta.nfo": "<movie>Beta</movie>",
			},
		}
		mgr, _ := newTestManager(t, cfg, prov)

		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil {
			t.Fatalf("直连混合模式扫描失败: %v", err)
		}
		if hist.Processed != 1 || hist.MetadataSynced != 2 || hist.Errors != 0 {
			t.Fatalf("直连混合模式统计异常: %+v", hist)
		}

		nfoPath := filepath.Join(dst, "Movies", "Beta", "Beta.nfo")
		nfoBytes, err := os.ReadFile(nfoPath)
		if err != nil || string(nfoBytes) != "<movie>Beta</movie>" {
			t.Fatalf("直连元数据应通过下载复制落盘: data=%q err=%v", string(nfoBytes), err)
		}

		srtPath := filepath.Join(dst, "Movies", "Beta", "Beta.zh.srt")
		srtFI, err := os.Lstat(srtPath)
		if err != nil || srtFI.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("直连字幕应创建为软链接: fi=%v err=%v", srtFI, err)
		}
		target, err := os.Readlink(srtPath)
		if err != nil || target != "/emby/cloud/Movies/Beta/Beta.zh.srt" {
			t.Fatalf("直连字幕软链目标应应用 PathMappings: got=%q err=%v", target, err)
		}

		// 二次扫描应增量跳过，不重新创建软链也不重新下载
		hist2, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil || hist2.MetadataSynced != 0 || hist2.Errors != 0 {
			t.Fatalf("直连二次扫描应全部增量跳过: hist=%+v err=%v", hist2, err)
		}

		// 将字幕模式切回 copy 并提供下载负载：应将原软链原子替换为普通文件
		prov.metaPayloads["gd:Beta/Beta.zh.srt"] = "subtitle-body"
		cfgCopy := cfg.Clone()
		cfgCopy.Tasks[0].SubtitleMode = config.MetadataModeCopy
		mgr.UpdateConfig(cfgCopy)
		hist3, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil || hist3.MetadataSynced != 1 {
			t.Fatalf("字幕从 symlink 切回 copy 后应重建 1 个文件: hist=%+v err=%v", hist3, err)
		}
		srtFIAfter, err := os.Lstat(srtPath)
		if err != nil || srtFIAfter.Mode()&os.ModeSymlink != 0 || !srtFIAfter.Mode().IsRegular() {
			t.Fatalf("切回 copy 后字幕应变为普通文件: fi=%v err=%v", srtFIAfter, err)
		}
		srtBody, err := os.ReadFile(srtPath)
		if err != nil || string(srtBody) != "subtitle-body" {
			t.Fatalf("切回 copy 后字幕内容异常: body=%q err=%v", string(srtBody), err)
		}
	})
}
