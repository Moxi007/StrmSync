package core

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

func BenchmarkEscapeRFC3986Path(b *testing.B) {
	samples := []string{
		"Movies/Avatar (2009)/Avatar.2009.2160p.Remux.mkv",
		"剧集/三体 (2023)/Season 01/S01E01 + 4K&HDR [中文].mkv",
		"Anime/Simple_Path_No_Escape/EP01.mkv",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = EscapeRFC3986Path(samples[i%len(samples)])
	}
}

func BenchmarkMatchesVideoFilter(b *testing.B) {
	task := &config.TaskConfig{
		Extensions:      config.DefaultVideoExtensions,
		ExcludeKeywords: []string{"@eaDir", "sample", "trailer", "extras", "featurettes"},
		MinFileSize:     "50MB",
	}
	entry := source.Entry{
		RelPath: "Movies/Inception (2010)/Inception.2010.2160p.BluRay.mkv",
		Size:    10 * 1024 * 1024 * 1024,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !MatchesVideoFilter(task, entry) {
			b.Fatal("expected match")
		}
	}
}

func BenchmarkCompiledPlanMatchesVideo(b *testing.B) {
	task := &config.TaskConfig{
		Src:             "/src",
		Dst:             "/dst",
		Extensions:      config.DefaultVideoExtensions,
		ExcludeKeywords: []string{"@eaDir", "sample", "trailer", "extras", "featurettes"},
		MinFileSize:     "50MB",
	}
	plan := CompileTaskPlan(task)
	entry := source.Entry{
		RelPath: "Movies/Inception (2010)/Inception.2010.2160p.BluRay.mkv",
		Size:    10 * 1024 * 1024 * 1024,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !plan.MatchesVideo(entry) {
			b.Fatal("expected match")
		}
	}
}

func BenchmarkManagerSteadyStateRescan2k(b *testing.B) {
	ctx := context.Background()
	src := "/fake/src"
	dst := filepath.Join(b.TempDir(), "dst")
	const n = 2000

	entries := make([]source.Entry, n)
	for i := range n {
		rel := fmt.Sprintf("Show_%03d/Season 01/Ep_%02d.mkv", i/10, i%10)
		entries[i] = source.Entry{
			Kind:    source.KindUpsert,
			SrcPath: src + "/" + rel,
			RelPath: rel,
			Size:    1024 * 1024 * 100,
			ModTime: 1700000000 + int64(i),
		}
	}

	task := baseTask("bench-steady", src, dst)
	task.Extensions = config.DefaultVideoExtensions
	task.ExcludeKeywords = []string{"@eaDir", "sample"}
	task.MinFileSize = "1MB"
	task.GC.DeleteInvalidStrm = true
	task.GC.MissThreshold = 3
	task.GC.MaxDeleteRatio = 0.2

	cfg := config.Default()
	cfg.Workers = 8
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeProvider{
		summary: source.ScanSummary{FullScan: true, ScanMode: "full"},
		entries: entries,
	}
	st, err := store.Open(ctx, filepath.Join(b.TempDir(), "steady.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	mgr := NewManager(cfg, st, nil, pluginsdk.NewLogger(io.Discard))
	mgr.RegisterProvider(prov)

	// 首次初始化写入磁盘和索引
	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"})
		if err != nil {
			b.Fatal(err)
		}
		if hist.Skipped != n {
			b.Fatalf("want skipped=%d, got %+v", n, hist)
		}
	}
}

func BenchmarkManagerRewriteOnly2k(b *testing.B) {
	ctx := context.Background()
	src := "/fake/src"
	dst := filepath.Join(b.TempDir(), "dst")
	const n = 2000

	entries := make([]source.Entry, n)
	for i := range n {
		rel := fmt.Sprintf("Show_%03d/Season 01/Ep_%02d.mkv", i/10, i%10)
		entries[i] = source.Entry{
			Kind:    source.KindUpsert,
			SrcPath: src + "/" + rel,
			RelPath: rel,
			Size:    1024 * 1024 * 100,
			ModTime: 1700000000 + int64(i),
		}
	}
	task := baseTask("bench-rewrite", src, dst)
	task.Mode = config.ModeURL
	task.URLPrefix = "https://cdn.example.com/strm"
	cfg := config.Default()
	cfg.Workers = 8
	cfg.Tasks = []config.TaskConfig{task}
	cfg.Normalize()

	prov := &fakeProvider{
		summary: source.ScanSummary{FullScan: true, ScanMode: "full"},
		entries: entries,
	}
	st, err := store.Open(ctx, filepath.Join(b.TempDir(), "rw.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	mgr := NewManager(cfg, st, nil, pluginsdk.NewLogger(io.Discard))
	mgr.RegisterProvider(prov)
	if _, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual"}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		hist, err := mgr.RunTaskSync(ctx, task.ID, RunOptions{Trigger: "manual", RewriteOnly: true})
		if err != nil {
			b.Fatal(err)
		}
		if hist.Skipped != n {
			b.Fatalf("want skipped=%d, got %+v", n, hist)
		}
	}
}

func BenchmarkSafeGC1kFiles(b *testing.B) {
	ctx := context.Background()
	const dirs = 50
	const filesPerDir = 20 // 1000 videos + 2000 companions

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		tmp := b.TempDir()
		dst := filepath.Join(tmp, "strm")
		st, err := store.Open(ctx, filepath.Join(tmp, "gc.db"))
		if err != nil {
			b.Fatal(err)
		}
		var recs []store.FileRecord
		for d := range dirs {
			dir := filepath.Join(dst, fmt.Sprintf("Show_%03d", d))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				b.Fatal(err)
			}
			for f := range filesPerDir {
				base := fmt.Sprintf("Ep_%02d", f)
				strm := filepath.Join(dir, base+".strm")
				if err := os.WriteFile(strm, []byte("/src/"+base+".mkv"), 0o644); err != nil {
					b.Fatal(err)
				}
				_ = os.WriteFile(filepath.Join(dir, base+".nfo"), []byte("<nfo/>"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, base+".srt"), []byte("1\n"), 0o644)
				recs = append(recs, store.FileRecord{
					TaskID:   "gc-bench",
					SrcPath:  fmt.Sprintf("/src/Show_%03d/%s.mkv", d, base),
					StrmPath: strm,
					LastSeen: 1,
				})
			}
		}
		if err := st.BatchUpsertFiles(ctx, recs); err != nil {
			b.Fatal(err)
		}
		task := baseTask("gc-bench", "/src", dst)
		task.GC = config.GCConfig{
			DeleteInvalidStrm:     true,
			DeleteInvalidMetadata: true,
			CleanEmptyDirs:        true,
			MissThreshold:         1,
			MaxDeleteRatio:        1.0,
		}
		b.StartTimer()
		res, err := RunSafeGC(ctx, st, &task, 1000, false, pluginsdk.NewLogger(io.Discard), nil)
		b.StopTimer()
		_ = st.Close()
		if err != nil || res.DeletedStrm != dirs*filesPerDir {
			b.Fatalf("GC bench failed: res=%+v err=%v", res, err)
		}
	}
}
