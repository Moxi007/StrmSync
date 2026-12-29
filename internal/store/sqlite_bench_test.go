package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func BenchmarkStoreSteadyStateLookupAndTouch5k(b *testing.B) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(b.TempDir(), "bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	const n = 5000
	recs := make([]FileRecord, n)
	paths := make([]string, n)
	for i := range n {
		p := fmt.Sprintf("/mount/media/Show-%03d/Season 01/Episode-%02d.mkv", i/20, i%20)
		paths[i] = p
		recs[i] = FileRecord{
			TaskID:   "bench-task",
			SrcPath:  p,
			StrmPath: fmt.Sprintf("/strm/Show-%03d/Season 01/Episode-%02d.strm", i/20, i%20),
			FileID:   fmt.Sprintf("fid-%06d", i),
			FileSize: 1024 * 1024 * 500,
			ModTime:  1700000000 + int64(i),
			LastSeen: 1000,
		}
	}
	if err := st.BatchUpsertFiles(ctx, recs); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		ts := int64(2000 + iter)
		for _, p := range paths {
			if _, err := st.GetFile(ctx, "bench-task", p); err != nil {
				b.Fatal(err)
			}
		}
		for off := 0; off < len(paths); off += 500 {
			end := min(off+500, len(paths))
			if err := st.BatchTouchLastSeen(ctx, "bench-task", paths[off:end], ts); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkStoreV2SteadyStateBatchLookupAndBitmap5k(b *testing.B) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(b.TempDir(), "bench-v2.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	const n = 5000
	recs := make([]FileRecord, n)
	paths := make([]string, n)
	for i := range n {
		p := fmt.Sprintf("/mount/media/Show-%03d/Season 01/Episode-%02d.mkv", i/20, i%20)
		paths[i] = p
		recs[i] = FileRecord{
			TaskID:   "bench-task",
			SrcPath:  p,
			StrmPath: fmt.Sprintf("/strm/Show-%03d/Season 01/Episode-%02d.strm", i/20, i%20),
			FileID:   fmt.Sprintf("fid-%06d", i),
			FileSize: 1024 * 1024 * 500,
			ModTime:  1700000000 + int64(i),
			LastSeen: 1000,
		}
	}
	if err := st.BatchUpsertFiles(ctx, recs); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		seen := NewSeenTracker(b.TempDir(), 0)
		for off := 0; off < len(paths); off += 500 {
			end := min(off+500, len(paths))
			m, err := st.GetFilesBySrcPaths(ctx, "bench-task", paths[off:end])
			if err != nil {
				b.Fatal(err)
			}
			for _, rec := range m {
				if err := seen.Mark(rec.RecordID); err != nil {
					b.Fatal(err)
				}
			}
		}
		_ = seen.Close()
	}
}

func BenchmarkStoreBatchUpsert5k(b *testing.B) {
	ctx := context.Background()
	const n = 5000
	recs := make([]FileRecord, n)
	for i := range n {
		recs[i] = FileRecord{
			TaskID:   "bench-task",
			SrcPath:  fmt.Sprintf("/mount/media/Show-%03d/Season 01/Episode-%02d.mkv", i/20, i%20),
			StrmPath: fmt.Sprintf("/strm/Show-%03d/Season 01/Episode-%02d.strm", i/20, i%20),
			FileID:   fmt.Sprintf("fid-%06d", i),
			FileSize: 1024 * 1024 * 500,
			ModTime:  1700000000 + int64(i),
			LastSeen: 1000,
		}
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		st, err := Open(ctx, filepath.Join(b.TempDir(), fmt.Sprintf("up-%d.db", iter)))
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		for off := 0; off < n; off += 500 {
			end := min(off+500, n)
			if err := st.BatchUpsertFiles(ctx, recs[off:end]); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		_ = st.Close()
	}
}
