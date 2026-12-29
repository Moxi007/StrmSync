package clouddrive2

import (
	"context"
	"fmt"
	"testing"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

func BenchmarkCloudDrive2GRPCStreamingScan200Dirs(b *testing.B) {
	const (
		numDirs      = 200
		filesPerDir  = 10
		rootRemote   = "/115open/Bench"
	)
	dirs := make(map[string][][]cdFile, numDirs+1)
	rootEntries := make([]cdFile, 0, numDirs)
	for d := range numDirs {
		name := fmt.Sprintf("Show_%03d", d)
		rootEntries = append(rootEntries, cdFile{
			ID:          fmt.Sprintf("dir-%d", d),
			Name:        name,
			FileType:    0,
			IsDirectory: true,
		})
		children := make([]cdFile, 0, filesPerDir)
		for f := range filesPerDir {
			children = append(children, cdFile{
				ID:           fmt.Sprintf("f-%d-%d", d, f),
				Name:         fmt.Sprintf("S01E%02d.mkv", f+1),
				FileType:     1,
				Size:         1 << 30,
				WriteTimeSec: 1700000000,
			})
		}
		dirs[rootRemote+"/"+name] = [][]cdFile{children}
	}
	dirs[rootRemote] = [][]cdFile{rootEntries}

	mock := &mockCD2Server{
		validTokens: map[string]bool{"bench-tok": true},
		dirs:        dirs,
	}
	srv := newMockCD2Server(&testing.T{}, mock)
	defer srv.Close()

	p := NewProvider(Config{
		Enabled:         true,
		Endpoint:        srv.URL,
		AuthType:        config.DirectAuthTypeToken,
		Token:           "bench-tok",
		ParallelWorkers: 8,
		RootMappings: []config.CloudDrive2RootMapping{
			{ID: "b1", LocalPath: "/cd2/bench", RemotePath: rootRemote},
		},
	}, nil)
	task := &config.TaskConfig{
		ID:         "t-cd2-bench",
		Name:       "CD2Bench",
		Enabled:    true,
		SourceType: config.SourceTypeCloudDrive2,
		Src:        "/cd2/bench",
		Dst:        "/strm/cd2",
		Extensions: []string{".mkv"},
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	var totalReqs int64
	for range b.N {
		before := mock.getSubHits.Load()
		sum, err := p.ScanBatches(ctx, task, func(source.DirBatch) error { return nil })
		if err != nil || sum.ListErrors != 0 || sum.ScannedEntries != numDirs*filesPerDir {
			b.Fatalf("bench scan failed: sum=%+v err=%v", sum, err)
		}
		totalReqs += mock.getSubHits.Load() - before
	}
	b.ReportMetric(float64(totalReqs)/float64(b.N), "api_reqs/op")
}
