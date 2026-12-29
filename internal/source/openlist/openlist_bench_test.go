package openlist

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func marshalBenchList(content []map[string]any, total int) []byte {
	payload := map[string]any{
		"code":    200,
		"message": "success",
		"data": map[string]any{
			"content":  content,
			"total":    total,
			"provider": "bench",
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	return raw
}

func BenchmarkOpenListParallelBFSScan200Dirs(b *testing.B) {
	const (
		dirCount  = 200
		filesPer  = 10
		wantCount = dirCount * filesPer
	)

	rootItems := make([]map[string]any, 0, dirCount)
	for i := range dirCount {
		rootItems = append(rootItems, dirItem(fmt.Sprintf("Dir_%03d", i)))
	}
	childItems := []map[string]any{
		fileItem("video.mkv", 2048, "2024-01-02T03:04:05Z"),
		fileItem("video.nfo", 16, "2024-01-02T03:04:05Z"),
		fileItem("poster.jpg", 32, "2024-01-02T03:04:05Z"),
		fileItem("fanart.jpg", 32, "2024-01-02T03:04:05Z"),
		fileItem("thumb.jpg", 32, "2024-01-02T03:04:05Z"),
		fileItem("clearlogo.png", 32, "2024-01-02T03:04:05Z"),
		fileItem("video.zh.srt", 64, "2024-01-02T03:04:05Z"),
		fileItem("video.en.srt", 64, "2024-01-02T03:04:05Z"),
		fileItem("video.ass", 64, "2024-01-02T03:04:05Z"),
		fileItem("video.vtt", 64, "2024-01-02T03:04:05Z"),
	}
	rootBody := marshalBenchList(rootItems, len(rootItems))
	childBody := marshalBenchList(childItems, len(childItems))

	var apiReqs atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/fs/list" {
			http.NotFound(w, r)
			return
		}
		var req fsListRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		apiReqs.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Path == "/bench":
			_, _ = w.Write(rootBody)
		case strings.HasPrefix(req.Path, "/bench/Dir_"):
			_, _ = w.Write(childBody)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypeToken,
		Token:           "bench-token",
		PerPage:         1000,
		ParallelWorkers: 8,
		MaxRetries:      0,
		RootMappings: []config.OpenListRootMapping{
			{LocalPath: "/openlist", RemotePath: "/bench"},
		},
	}, nil)
	task := &config.TaskConfig{
		ID:                 "bench-openlist",
		Name:               "bench-openlist",
		Enabled:            true,
		SourceType:         config.SourceTypeOpenList,
		Src:                "/openlist",
		Extensions:         config.DefaultVideoExtensions,
		MetadataExtensions: config.DefaultMetadataExtensions,
		SyncMetadata:       true,
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var count int64
		summary, err := p.ScanBatches(ctx, task, func(batch source.DirBatch) error {
			count += int64(len(batch.Entries))
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		if count != wantCount || summary.ScannedEntries != wantCount || summary.ListErrors != 0 {
			b.Fatalf("扫描结果异常: count=%d summary=%+v", count, summary)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(apiReqs.Load())/float64(b.N), "api_reqs/op")
}
