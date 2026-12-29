package rclone

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func BenchmarkRcloneFastListScan2kFiles(b *testing.B) {
	const (
		numDirs = 200
		perDir  = 10 // 5 视频 + 5 伴生 = 10
	)
	items := make([]testItem, 0, numDirs*perDir)
	for d := range numDirs {
		dir := fmt.Sprintf("Show_%03d", d)
		for f := range perDir / 2 {
			ep := fmt.Sprintf("S01E%02d", f+1)
			items = append(items,
				testItem{
					Path:    dir + "/" + ep + ".mkv",
					Name:    ep + ".mkv",
					Size:    1 << 30,
					ModTime: "2024-01-02T03:04:05Z",
					ID:      fmt.Sprintf("vid-%d-%d", d, f),
				},
				testItem{
					Path:    dir + "/" + ep + ".nfo",
					Name:    ep + ".nfo",
					Size:    1024,
					ModTime: "2024-01-02T03:04:05Z",
					ID:      fmt.Sprintf("meta-%d-%d", d, f),
				},
			)
		}
	}
	body, err := json.Marshal(map[string]any{"list": items})
	if err != nil {
		b.Fatalf("marshal benchmark payload: %v", err)
	}

	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/operations/list" {
			http.NotFound(w, r)
			return
		}
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:           true,
		Endpoint:          srv.URL,
		FastList:          true,
		ParallelWorkers:   8,
		RequestTimeoutSec: 5,
		MaxRetries:        0,
		RootMappings: []config.RcloneRootMapping{
			{ID: "b1", Name: "bench", LocalPath: "/rclone/bench", RemotePath: "/Media", RemoteName: "gd"},
		},
	}, nil)
	task := &config.TaskConfig{
		ID:                 "t-rclone-bench",
		Name:               "RcloneBench",
		Enabled:            true,
		SourceType:         config.SourceTypeRclone,
		Src:                "/rclone/bench",
		Dst:                "/strm/rclone-bench",
		Extensions:         []string{".mkv"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	var totalReqs int64
	for range b.N {
		before := hits.Load()
		sum, err := p.ScanBatches(ctx, task, func(source.DirBatch) error { return nil })
		if err != nil || sum.ListErrors != 0 || sum.ScannedEntries != int64(len(items)) {
			b.Fatalf("bench scan failed: sum=%+v err=%v", sum, err)
		}
		totalReqs += hits.Load() - before
	}
	if b.N > 0 {
		b.ReportMetric(float64(totalReqs)/float64(b.N), "api_reqs/op")
	}
}
