package localfs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func BenchmarkLocalFSScan5kFiles(b *testing.B) {
	root := b.TempDir()
	// 500 个影视目录，每目录 1 个视频 + 9 个非视频伴生/杂文件 = 5000 文件（模拟真实刮削媒体库）
	nonVideo := []string{"movie.nfo", "poster.jpg", "fanart.jpg", "clearlogo.png", "thumb.jpg", "movie.zh.srt", "movie.en.srt", "movie.ass", "extra.txt"}
	for d := range 500 {
		dir := filepath.Join(root, fmt.Sprintf("Movies_%02d", d/50), fmt.Sprintf("Movie_%04d (2024)", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("Movie_%04d.mkv", d)), []byte("video-payload-123456"), 0o644); err != nil {
			b.Fatal(err)
		}
		for _, nf := range nonVideo {
			if err := os.WriteFile(filepath.Join(dir, nf), []byte("meta"), 0o644); err != nil {
				b.Fatal(err)
			}
		}
	}

	task := &config.TaskConfig{
		ID:                 "bench-local",
		Name:               "bench-local",
		Enabled:            true,
		SourceType:         config.SourceTypeLocal,
		Src:                root,
		Dst:                filepath.Join(b.TempDir(), "dst"),
		Mode:               config.ModeLocal,
		Extensions:         config.DefaultVideoExtensions,
		MetadataExtensions: config.DefaultMetadataExtensions,
		ExcludeKeywords:    []string{"@eaDir", "sample", "trailer"},
		MinFileSize:        "1B",
	}
	p := NewProvider(nil)
	ctx := context.Background()

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		var count int64
		if _, err := p.Scan(ctx, task, func(e source.Entry) error {
			count++
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if count < 500 {
			b.Fatalf("expected >=500 entries, got %d", count)
		}
	}
}
