package gdrive

import (
	"context"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

func BenchmarkGDriveSharedDriveFullScan500Folders(b *testing.B) {
	ctx := context.Background()
	backend := newDriveBackend()
	backend.drives = []SharedDrive{{ID: "sd-bench", Name: "BenchTeam"}}
	backend.startToken = "bench-tok-1"
	backend.delay = 2 * time.Millisecond // 模拟 2ms API 往返（真实公网通常 80-200ms，此数值按比例放大）

	// 构建 500 个叶目录（10 分类 × 50 电影目录），每目录 5 个文件 = 2500 文件
	const categories = 10
	const moviesPerCat = 50
	const filesPerMovie = 5
	for c := range categories {
		catID := fmt.Sprintf("cat-%02d", c)
		catNode := driveFile{ID: catID, Name: fmt.Sprintf("Cat_%02d", c), MimeType: folderMimeType, Parents: []string{"sd-bench"}}
		backend.nodes[catID] = catNode
		backend.children["sd-bench"] = append(backend.children["sd-bench"], catNode)
		for m := range moviesPerCat {
			mID := fmt.Sprintf("mov-%02d-%03d", c, m)
			mNode := driveFile{ID: mID, Name: fmt.Sprintf("Movie_%02d_%03d (2024)", c, m), MimeType: folderMimeType, Parents: []string{catID}}
			backend.nodes[mID] = mNode
			backend.children[catID] = append(backend.children[catID], mNode)
			for f := range filesPerMovie {
				fID := fmt.Sprintf("file-%02d-%03d-%d", c, m, f)
				name := fmt.Sprintf("part_%d.mkv", f)
				mime := "video/x-matroska"
				if f > 0 {
					name = fmt.Sprintf("part_%d.nfo", f)
					mime = "application/xml"
				}
				fn := driveFile{
					ID:           fID,
					Name:         name,
					MimeType:     mime,
					Parents:      []string{mID},
					Size:         "104857600",
					ModifiedTime: "2024-06-01T12:00:00Z",
				}
				backend.nodes[fID] = fn
				backend.children[mID] = append(backend.children[mID], fn)
			}
		}
	}

	srv := httptest.NewServer(backend)
	defer srv.Close()
	oldAPI, oldToken, oldAuth := apiBaseURL, tokenURL, authEndpointURL
	apiBaseURL = srv.URL + "/drive/v3"
	tokenURL = srv.URL + "/oauth/token"
	authEndpointURL = srv.URL + "/oauth/auth"
	defer func() {
		apiBaseURL, tokenURL, authEndpointURL = oldAPI, oldToken, oldAuth
	}()

	st, err := store.Open(ctx, filepath.Join(b.TempDir(), "gd-bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	tokenPath := filepath.Join(b.TempDir(), "token.json")
	writeTokenFileBench(b, tokenPath)
	p := NewProvider(Config{
		Enabled:         true,
		ClientID:        "cid",
		ClientSecret:    "sec",
		ParallelWorkers: 8,
		TimeoutSec:      15,
		MaxRetries:      0,
		RootMappings: []config.GDriveRootMapping{{
			ID: "r1", LocalPath: "/mount/bench", DriveName: "BenchTeam", FolderPath: "/",
		}},
	}, tokenPath, st, nil)

	task := &config.TaskConfig{
		ID:                 "gd-bench",
		Name:               "GDriveBench",
		Enabled:            true,
		SourceType:         config.SourceTypeGDrive,
		Src:                "/mount/bench",
		Dst:                filepath.Join(b.TempDir(), "strm"),
		Mode:               config.ModeURL,
		URLPrefix:          "https://cdn.example.com/strm",
		Extensions:         []string{".mkv"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
		GDriveScanMode:     config.GDriveScanModeFull,
	}

	// 预热 ResolveFolder 缓存
	if _, err := p.ResolveFolder(ctx, "BenchTeam", "/"); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	var totalReqs int64
	for iter := 0; iter < b.N; iter++ {
		beforeReqs := len(backend.snapshotRequests())
		var count int64
		sum, err := p.Scan(ctx, task, func(e source.Entry) error {
			count++
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		if count != categories*moviesPerCat*filesPerMovie || sum.ListErrors != 0 {
			b.Fatalf("unexpected scan result: count=%d sum=%+v", count, sum)
		}
		totalReqs += int64(len(backend.snapshotRequests()) - beforeReqs)
	}
	b.ReportMetric(float64(totalReqs)/float64(b.N), "api_reqs/op")
}

func writeTokenFileBench(b *testing.B, path string) {
	b.Helper()
	writeTokenFile(&testing.T{}, path, "test-access", "test-refresh", time.Now().Add(2*time.Hour))
}
