package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func writeFile(t *testing.T, path string, size int, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if content == "" {
		content = ""
	}
	data := []byte(content)
	if len(data) < size {
		pad := make([]byte, size-len(data))
		data = append(data, pad...)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestScanDirectoryAndFilters(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "Movies", "Film.mkv"), 2048, "film")
	writeFile(t, filepath.Join(root, "Movies", "Film.srt"), 100, "sub")
	writeFile(t, filepath.Join(root, "Movies", "poster.jpg"), 100, "jpg")
	writeFile(t, filepath.Join(root, "Movies", "tiny.mkv"), 10, "tiny")
	writeFile(t, filepath.Join(root, "Show", "Ep1.mp4"), 4096, "ep")
	writeFile(t, filepath.Join(root, "Show", "readme.txt"), 100, "txt")
	writeFile(t, filepath.Join(root, "@EADir", "hidden.mkv"), 4096, "hidden")
	writeFile(t, filepath.Join(root, "New", "Deep", "clip.mov"), 4096, "clip")

	task := &config.TaskConfig{
		ID:              "t1",
		Name:            "local",
		Enabled:         true,
		SourceType:      config.SourceTypeLocal,
		Src:             root,
		Dst:             filepath.Join(t.TempDir(), "dst"),
		Mode:            config.ModeLocal,
		Extensions:      []string{".mkv", ".mp4", ".mov"},
		ExcludeKeywords: []string{"@eaDir"},
		MinFileSize:     "1KB",
	}
	p := NewProvider(nil)
	if p.Name() != config.SourceTypeLocal {
		t.Fatalf("Name()=%q, want %q", p.Name(), config.SourceTypeLocal)
	}

	entries := make(map[string]source.Entry)
	var summary source.ScanSummary
	var err error
	summary, err = p.Scan(context.Background(), task, func(e source.Entry) error {
		if _, dup := entries[e.RelPath]; dup {
			t.Fatalf("重复产出条目: %s", e.RelPath)
		}
		entries[e.RelPath] = e
		return nil
	})
	if err != nil {
		t.Fatalf("Scan 失败: %v", err)
	}
	if !summary.FullScan || summary.ScanMode != "full" {
		t.Fatalf("ScanSummary 模式错误: %+v", summary)
	}
	if summary.ListErrors != 0 {
		t.Fatalf("不应出现列举错误: %+v", summary)
	}
	want := []string{"Movies/Film.mkv", "New/Deep/clip.mov", "Show/Ep1.mp4"}
	if len(entries) != len(want) {
		t.Fatalf("条目数=%d, want %d: %v", len(entries), len(want), keysOf(entries))
	}
	for _, rel := range want {
		e, ok := entries[rel]
		if !ok {
			t.Fatalf("缺少条目 %s，实际: %v", rel, keysOf(entries))
		}
		if e.Kind != source.KindUpsert || e.IsMetadata || e.FileID != "" {
			t.Fatalf("条目字段错误 %s: %+v", rel, e)
		}
		if e.ModTime <= 0 || e.Size <= 0 {
			t.Fatalf("ModTime/Size 未填充 %s: %+v", rel, e)
		}
		if e.RelPath != rel {
			t.Fatalf("RelPath=%q, want %q", e.RelPath, rel)
		}
		wantSrc := config.CleanPosixPath(filepath.Join(root, filepath.FromSlash(rel)))
		if e.SrcPath != wantSrc {
			t.Fatalf("SrcPath=%q, want %q", e.SrcPath, wantSrc)
		}
	}
	if summary.ScannedEntries != int64(len(want)) {
		t.Fatalf("ScannedEntries=%d, want %d", summary.ScannedEntries, len(want))
	}
}

func keysOf(m map[string]source.Entry) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestScanSymlinkLoopPrevention(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "a", "file.mkv"), 2048, "video")
	if err := os.Symlink(root, filepath.Join(root, "a", "loop")); err != nil {
		t.Skipf("当前平台不支持符号链接: %v", err)
	}
	if err := os.Symlink(root, filepath.Join(root, "back")); err != nil {
		t.Fatal(err)
	}

	baseTask := func(follow bool) *config.TaskConfig {
		return &config.TaskConfig{
			ID:             "t-sym",
			Name:           "sym",
			Enabled:        true,
			Src:            root,
			Dst:            filepath.Join(t.TempDir(), "dst"),
			Mode:           config.ModeLocal,
			Extensions:     []string{".mkv"},
			FollowSymlinks: follow,
		}
	}

	p := NewProvider(nil)
	// FollowSymlinks=false：忽略符号链接目录，仅遍历真实目录一次
	entriesFalse := map[string]source.Entry{}
	if _, err := p.Scan(context.Background(), baseTask(false), func(e source.Entry) error {
		entriesFalse[e.RelPath] = e
		return nil
	}); err != nil {
		t.Fatalf("FollowSymlinks=false Scan 失败: %v", err)
	}
	if len(entriesFalse) != 1 {
		t.Fatalf("FollowSymlinks=false 应仅产出 1 个文件，实际: %v", entriesFalse)
	}
	if _, ok := entriesFalse["a/file.mkv"]; !ok {
		t.Fatalf("缺少 a/file.mkv: %v", entriesFalse)
	}

	// FollowSymlinks=true：realpath visited 去重，防止符号链接环导致死循环
	entriesTrue := map[string]source.Entry{}
	summary, err := p.Scan(context.Background(), baseTask(true), func(e source.Entry) error {
		if _, dup := entriesTrue[e.RelPath]; dup {
			t.Fatalf("出现重复条目（防环失败）: %s", e.RelPath)
		}
		entriesTrue[e.RelPath] = e
		return nil
	})
	if err != nil {
		t.Fatalf("FollowSymlinks=true Scan 失败: %v", err)
	}
	if len(entriesTrue) != 1 {
		t.Fatalf("FollowSymlinks=true 应去重为 1 个文件，实际: %v", keysOf(entriesTrue))
	}
	if summary.ListErrors != 0 {
		t.Fatalf("符号链接环不应产生列举错误: %+v", summary)
	}
}

func TestScanRootErrorsAndEmitError(t *testing.T) {
	p := NewProvider(nil)
	task := &config.TaskConfig{
		ID: "t-err", Name: "err", Src: filepath.Join(t.TempDir(), "missing"), Dst: filepath.Join(t.TempDir(), "dst"),
	}
	if _, err := p.Scan(context.Background(), task, func(source.Entry) error { return nil }); err == nil {
		t.Fatal("源目录不存在应返回错误")
	}

	filePath := filepath.Join(t.TempDir(), "not-a-dir.txt")
	if err := os.WriteFile(filePath, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	task.Src = filePath
	if _, err := p.Scan(context.Background(), task, func(source.Entry) error { return nil }); err == nil {
		t.Fatal("源路径为文件应返回错误")
	}

	root := t.TempDir()
	writeFile(t, filepath.Join(root, "a.mkv"), 2048, "x")
	task.Src = root
	task.MinFileSize = ""
	sentinel := errors.New("emit stopped")
	if _, err := p.Scan(context.Background(), task, func(source.Entry) error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("emit 错误应向上透传，实际: %v", err)
	}

	if _, err := p.Scan(context.Background(), nil, func(source.Entry) error { return nil }); err == nil {
		t.Fatal("nil task 应返回错误")
	}
	if _, err := p.Scan(context.Background(), task, nil); err == nil {
		t.Fatal("nil emit 应返回错误")
	}
}

func TestScanMetadataSinglePass(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "Movies", "Film.mkv"), 2048, "film")
	writeFile(t, filepath.Join(root, "Movies", "Film.srt"), 100, "sub")
	writeFile(t, filepath.Join(root, "Movies", "poster.jpg"), 120, "jpg")
	writeFile(t, filepath.Join(root, "Movies", "sample.nfo"), 90, "nfo")
	writeFile(t, filepath.Join(root, "Movies", "Film.sample.srt"), 80, "sub")
	writeFile(t, filepath.Join(root, "Movies", "readme.txt"), 100, "txt")
	writeFile(t, filepath.Join(root, "Show", "Ep1.mp4"), 4096, "ep")
	writeFile(t, filepath.Join(root, "Show", "Ep1.en.srt"), 88, "sub")

	task := &config.TaskConfig{
		ID:                 "t-meta",
		Name:               "meta",
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                root,
		Dst:                filepath.Join(t.TempDir(), "dst"),
		Mode:               config.ModeLocal,
		Extensions:         []string{".mkv", ".mp4"},
		MinFileSize:        "1KB",
		SyncMetadata:       true,
		MetadataExtensions: []string{".srt", ".jpg", ".nfo"},
		MetadataBlacklist:  []string{"Sample"},
	}
	p := NewProvider(nil)
	var _ source.MetadataEmitProvider = p
	if !p.EmitsMetadata() {
		t.Fatal("EmitsMetadata() 应为 true")
	}

	entries := make(map[string]source.Entry)
	summary, err := p.Scan(context.Background(), task, func(e source.Entry) error {
		if _, dup := entries[e.RelPath]; dup {
			t.Fatalf("重复产出条目: %s", e.RelPath)
		}
		entries[e.RelPath] = e
		return nil
	})
	if err != nil {
		t.Fatalf("Scan 失败: %v", err)
	}
	wantMeta := map[string]bool{
		"Movies/Film.srt":   true,
		"Movies/poster.jpg": true,
		"Show/Ep1.en.srt":   true,
	}
	wantVideo := map[string]bool{
		"Movies/Film.mkv": true,
		"Show/Ep1.mp4":    true,
	}
	if len(entries) != len(wantMeta)+len(wantVideo) {
		t.Fatalf("条目数=%d, want %d: %v", len(entries), len(wantMeta)+len(wantVideo), keysOf(entries))
	}
	for rel := range wantMeta {
		e, ok := entries[rel]
		if !ok {
			t.Fatalf("缺少伴生条目 %s: %v", rel, keysOf(entries))
		}
		if !e.IsMetadata || e.Kind != source.KindUpsert || e.Size <= 0 || e.ModTime <= 0 {
			t.Fatalf("伴生条目字段错误 %s: %+v", rel, e)
		}
	}
	for rel := range wantVideo {
		e, ok := entries[rel]
		if !ok {
			t.Fatalf("缺少视频条目 %s: %v", rel, keysOf(entries))
		}
		if e.IsMetadata || e.Kind != source.KindUpsert {
			t.Fatalf("视频条目字段错误 %s: %+v", rel, e)
		}
	}
	if _, ok := entries["Movies/sample.nfo"]; ok {
		t.Fatal("黑名单伴生文件 sample.nfo 不应产出")
	}
	if _, ok := entries["Movies/Film.sample.srt"]; ok {
		t.Fatal("黑名单伴生文件 Film.sample.srt 不应产出")
	}
	if summary.ScannedEntries != int64(len(entries)) {
		t.Fatalf("ScannedEntries=%d, want %d", summary.ScannedEntries, len(entries))
	}
}

func TestScanConcurrentDirectoryBatches(t *testing.T) {
	root := t.TempDir()
	const dirCount = 24
	for i := range dirCount {
		dir := filepath.Join(root, fmt.Sprintf("Movies_%02d", i/6), fmt.Sprintf("Movie_%02d", i))
		writeFile(t, filepath.Join(dir, "a.mkv"), 2048, "a")
		writeFile(t, filepath.Join(dir, "b.mp4"), 2048, "b")
		writeFile(t, filepath.Join(dir, "a.srt"), 80, "sub")
	}
	task := &config.TaskConfig{
		ID:                 "t-conc",
		Name:               "conc",
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                root,
		Dst:                filepath.Join(t.TempDir(), "dst"),
		Mode:               config.ModeLocal,
		Extensions:         []string{".mkv", ".mp4"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".srt"},
	}
	p := NewProvider(nil)

	for round := range 3 {
		var mu sync.Mutex
		seen := make(map[string]source.Entry)
		closedDirs := make(map[string]bool)
		lastDir := ""
		summary, err := p.Scan(context.Background(), task, func(e source.Entry) error {
			mu.Lock()
			defer mu.Unlock()
			dir := filepath.ToSlash(filepath.Dir(e.RelPath))
			if dir != lastDir {
				if closedDirs[dir] {
					t.Errorf("第 %d 轮目录未整批产出（重复切换）: %s", round, dir)
				}
				if lastDir != "" {
					closedDirs[lastDir] = true
				}
				lastDir = dir
			}
			if _, dup := seen[e.RelPath]; dup {
				t.Errorf("第 %d 轮重复产出条目: %s", round, e.RelPath)
			}
			seen[e.RelPath] = e
			return nil
		})
		if err != nil {
			t.Fatalf("第 %d 轮 Scan 失败: %v", round, err)
		}
		if summary.ListErrors != 0 {
			t.Fatalf("第 %d 轮不应出现列举错误: %+v", round, summary)
		}
		wantCount := dirCount * 3
		if len(seen) != wantCount {
			t.Fatalf("第 %d 轮条目数=%d, want %d", round, len(seen), wantCount)
		}
		if summary.ScannedEntries != int64(wantCount) {
			t.Fatalf("第 %d 轮 ScannedEntries=%d, want %d", round, summary.ScannedEntries, wantCount)
		}
	}
}

func TestScanEmitErrorCancelsWithoutDeadlock(t *testing.T) {
	root := t.TempDir()
	for i := range 30 {
		dir := filepath.Join(root, fmt.Sprintf("Dir_%02d", i))
		for j := range 3 {
			writeFile(t, filepath.Join(dir, fmt.Sprintf("f%d.mkv", j)), 2048, "v")
		}
	}
	task := &config.TaskConfig{
		ID:         "t-emit-err",
		Name:       "emit-err",
		Enabled:    true,
		SourceType: config.SourceTypeLocal,
		Src:        root,
		Dst:        filepath.Join(t.TempDir(), "dst"),
		Mode:       config.ModeLocal,
		Extensions: []string{".mkv"},
	}
	p := NewProvider(nil)
	sentinel := errors.New("emit stopped")
	done := make(chan error, 1)
	go func() {
		count := 0
		_, err := p.Scan(context.Background(), task, func(source.Entry) error {
			count++
			if count >= 5 {
				return sentinel
			}
			return nil
		})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, sentinel) {
			t.Fatalf("emit 错误应原样透传，实际: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("emit 报错后扫描未在限时内退出（疑似 goroutine 死锁）")
	}
}

func TestScanSubtitlesOnlyWithoutMetadata(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "Movies", "Film.mkv"), 2048, "video")
	writeFile(t, filepath.Join(root, "Movies", "Film.nfo"), 100, "nfo")
	writeFile(t, filepath.Join(root, "Movies", "poster.jpg"), 100, "jpg")
	writeFile(t, filepath.Join(root, "Movies", "Film.zh.srt"), 100, "srt")
	writeFile(t, filepath.Join(root, "Movies", "Film.sample.srt"), 100, "bad")

	task := &config.TaskConfig{
		ID:                 "t-sub-only",
		Name:               "sub-only",
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                root,
		Dst:                filepath.Join(t.TempDir(), "dst"),
		Mode:               config.ModeLocal,
		Extensions:         []string{".mkv"},
		SyncMetadata:       false,
		MetadataExtensions: []string{".nfo", ".jpg"},
		SyncSubtitles:      true,
		SubtitleExtensions: []string{".srt"},
		MetadataBlacklist:  []string{"sample"},
	}
	p := NewProvider(nil)
	entries := make(map[string]source.Entry)
	if _, err := p.Scan(context.Background(), task, func(e source.Entry) error {
		entries[e.RelPath] = e
		return nil
	}); err != nil {
		t.Fatalf("Scan 失败: %v", err)
	}
	if _, ok := entries["Movies/Film.mkv"]; !ok {
		t.Fatal("缺少视频条目 Movies/Film.mkv")
	}
	sub, ok := entries["Movies/Film.zh.srt"]
	if !ok || !sub.IsMetadata {
		t.Fatalf("仅开启字幕同步时应产出 Movies/Film.zh.srt: %+v", entries)
	}
	for _, unexpected := range []string{"Movies/Film.nfo", "Movies/poster.jpg", "Movies/Film.sample.srt"} {
		if _, exists := entries[unexpected]; exists {
			t.Fatalf("不应产出条目 %s", unexpected)
		}
	}
}
