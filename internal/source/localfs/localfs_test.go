package localfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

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
