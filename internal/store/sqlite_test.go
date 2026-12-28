package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(context.Background(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("打开测试状态库失败: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestOpenWALAndFileIndexLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	var journal string
	if err := st.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil {
		t.Fatalf("读取 journal_mode 失败: %v", err)
	}
	if journal != "wal" {
		t.Fatalf("应启用 WAL 模式，实际 %q", journal)
	}

	records := []FileRecord{
		{TaskID: "taskA", SrcPath: "/src/b.mkv", StrmPath: "/dst/b.strm", FileID: "fid-b", FileSize: 200, ModTime: 20, LastSeen: 100},
		{TaskID: "taskA", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm", FileID: "fid-a", FileSize: 100, ModTime: 10, LastSeen: 100},
		{TaskID: "taskB", SrcPath: "/src/a.mkv", StrmPath: "/dst2/a.strm", FileSize: 50, ModTime: 5, LastSeen: 100},
	}
	if err := st.BatchUpsertFiles(ctx, records); err != nil {
		t.Fatalf("BatchUpsertFiles 失败: %v", err)
	}

	rec, err := st.GetFile(ctx, "taskA", "/src/a.mkv")
	if err != nil || rec == nil {
		t.Fatalf("GetFile 失败: rec=%v err=%v", rec, err)
	}
	if rec.StrmPath != "/dst/a.strm" || rec.FileSize != 100 || rec.ModTime != 10 || rec.MissCount != 0 {
		t.Fatalf("GetFile 字段不匹配: %+v", rec)
	}
	if missing, err := st.GetFile(ctx, "taskA", "/src/none.mkv"); err != nil || missing != nil {
		t.Fatalf("不存在的记录应返回 (nil,nil): rec=%v err=%v", missing, err)
	}

	// 更新已有记录：保留非空 FileID、覆盖 size/mod_time 并清零 miss_count
	if err := st.BatchIncrementMiss(ctx, "taskA", []string{"/src/a.mkv"}); err != nil {
		t.Fatal(err)
	}
	if err := st.BatchUpsertFiles(ctx, []FileRecord{{
		TaskID: "taskA", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm", FileID: "", FileSize: 150, ModTime: 15, LastSeen: 200,
	}}); err != nil {
		t.Fatal(err)
	}
	rec, _ = st.GetFile(ctx, "taskA", "/src/a.mkv")
	if rec.FileID != "fid-a" || rec.FileSize != 150 || rec.ModTime != 15 || rec.LastSeen != 200 || rec.MissCount != 0 {
		t.Fatalf("Upsert 更新语义错误: %+v", rec)
	}

	byID, err := st.GetFileByID(ctx, "taskA", "fid-b")
	if err != nil || byID == nil || byID.SrcPath != "/src/b.mkv" {
		t.Fatalf("GetFileByID 失败: %+v err=%v", byID, err)
	}
	if none, err := st.GetFileByID(ctx, "taskA", ""); err != nil || none != nil {
		t.Fatalf("空 fileID 应返回 nil: %v %v", none, err)
	}
	if none, err := st.GetFileByID(ctx, "taskB", "fid-b"); err != nil || none != nil {
		t.Fatalf("跨任务 fileID 不应命中: %v %v", none, err)
	}

	// TouchLastSeen 续期并重置 miss_count
	if err := st.BatchIncrementMiss(ctx, "taskA", []string{"/src/a.mkv", "/src/b.mkv"}); err != nil {
		t.Fatal(err)
	}
	if err := st.BatchIncrementMiss(ctx, "taskA", []string{"/src/a.mkv"}); err != nil {
		t.Fatal(err)
	}
	if err := st.BatchTouchLastSeen(ctx, "taskA", []string{"/src/a.mkv"}, 999); err != nil {
		t.Fatal(err)
	}
	recA, _ := st.GetFile(ctx, "taskA", "/src/a.mkv")
	recB, _ := st.GetFile(ctx, "taskA", "/src/b.mkv")
	if recA.LastSeen != 999 || recA.MissCount != 0 {
		t.Fatalf("Touch 后状态错误: %+v", recA)
	}
	if recB.MissCount != 1 {
		t.Fatalf("未 Touch 的记录 miss_count 应为 1: %+v", recB)
	}

	cnt, err := st.CountTaskFiles(ctx, "taskA")
	if err != nil || cnt != 2 {
		t.Fatalf("CountTaskFiles(taskA)=%d err=%v, want 2", cnt, err)
	}

	if err := st.BatchDeleteFiles(ctx, "taskA", []string{"/src/b.mkv"}); err != nil {
		t.Fatal(err)
	}
	if rec, _ := st.GetFile(ctx, "taskA", "/src/b.mkv"); rec != nil {
		t.Fatal("BatchDeleteFiles 未删除记录")
	}
	if rec, _ := st.GetFile(ctx, "taskB", "/src/a.mkv"); rec == nil {
		t.Fatal("误删其他任务记录")
	}
}

func TestPaginationStaleAndPrefixQueries(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	var records []FileRecord
	for i := range 25 {
		rec := FileRecord{
			TaskID:   "taskP",
			SrcPath:  fmt.Sprintf("/src/dir/file-%02d.mkv", i),
			StrmPath: fmt.Sprintf("/dst/dir/file-%02d.strm", i),
			FileSize: int64(100 + i),
			ModTime:  int64(1000 + i),
			LastSeen: 500,
		}
		if i%5 == 0 {
			rec.LastSeen = 10
		}
		records = append(records, rec)
	}
	records = append(records,
		FileRecord{TaskID: "taskP", SrcPath: "/src/dir2/x.mkv", StrmPath: "/dst/dir2/x.strm", LastSeen: 500},
		FileRecord{TaskID: "taskP", SrcPath: "/src/dir.mkv", StrmPath: "/dst/dir.strm", LastSeen: 500},
	)
	if err := st.BatchUpsertFiles(ctx, records); err != nil {
		t.Fatal(err)
	}

	var pages int
	var gotOrder []string
	if err := st.IterateTaskFiles(ctx, "taskP", 4, func(rec FileRecord) error {
		pages++
		gotOrder = append(gotOrder, rec.SrcPath)
		return ctx.Err()
	}); err != nil {
		t.Fatalf("IterateTaskFiles 失败: %v", err)
	}
	if len(gotOrder) != len(records) {
		t.Fatalf("游标遍历条数=%d, want %d", len(gotOrder), len(records))
	}
	for i := 1; i < len(gotOrder); i++ {
		if gotOrder[i-1] >= gotOrder[i] {
			t.Fatalf("游标遍历未按 src_path 升序: %q >= %q", gotOrder[i-1], gotOrder[i])
		}
	}
	if pages < 2 {
		t.Fatalf("小页游标应分多页遍历，实际回调次数=%d", pages)
	}

	var stale []string
	if err := st.IterateStaleFiles(ctx, "taskP", 100, 3, func(rec FileRecord) error {
		stale = append(stale, rec.SrcPath)
		return nil
	}); err != nil {
		t.Fatalf("IterateStaleFiles 失败: %v", err)
	}
	if len(stale) != 5 {
		t.Fatalf("stale 条数=%d, want 5 (%v)", len(stale), stale)
	}
	for _, p := range stale {
		if p != "/src/dir/file-00.mkv" && p != "/src/dir/file-05.mkv" &&
			p != "/src/dir/file-10.mkv" && p != "/src/dir/file-15.mkv" &&
			p != "/src/dir/file-20.mkv" {
			t.Fatalf("stale 记录不符合预期: %s", p)
		}
	}

	prefixed, err := st.ListFilesByPrefix(ctx, "taskP", "/src/dir/")
	if err != nil {
		t.Fatalf("ListFilesByPrefix 失败: %v", err)
	}
	if len(prefixed) != 25 {
		t.Fatalf("前缀 /src/dir 应命中 25 条，实际 %d", len(prefixed))
	}
	for _, rec := range prefixed {
		if rec.SrcPath == "/src/dir2/x.mkv" || rec.SrcPath == "/src/dir.mkv" {
			t.Fatalf("前缀边界误命中: %s", rec.SrcPath)
		}
	}
	// 前缀条数恰好到边界：dir 与 dir2 区分
	dirBoundary, err := st.ListFilesByPrefix(ctx, "taskP", "/src/dir.mkv")
	if err != nil {
		t.Fatal(err)
	}
	if len(dirBoundary) != 1 || dirBoundary[0].SrcPath != "/src/dir.mkv" {
		t.Fatalf("精确前缀查询错误: %+v", dirBoundary)
	}
}

func TestHistoryTrimAndGDriveStateAndPurge(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	for i := range 8 {
		id, err := st.SaveHistory(ctx, ScanHistory{
			TaskID:      fmt.Sprintf("t%d", i%2),
			TaskName:    fmt.Sprintf("任务%d", i%2),
			TriggerType: "manual",
			ScanMode:    "full",
			Status:      "success",
			StartedAt:   int64(i + 1),
			FinishedAt:  int64(i + 2),
			DurationMS:  10,
			Processed:   int64(i),
			DryRun:      i%2 == 0,
			Summary:     fmt.Sprintf("run-%d", i),
		}, 3)
		if err != nil {
			t.Fatalf("SaveHistory 失败: %v", err)
		}
		if i == 7 && id <= 0 {
			t.Fatal("SaveHistory 应返回正数 ID")
		}
	}

	items, total, err := st.ListHistory(ctx, "", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 || len(items) != 3 {
		t.Fatalf("历史裁剪后应保留 3 条: total=%d len=%d", total, len(items))
	}
	if items[0].Summary != "run-7" || items[2].Summary != "run-5" {
		t.Fatalf("历史排序/裁剪错误: %+v", items)
	}
	if items[0].DryRun || !items[1].DryRun {
		t.Fatalf("DryRun 字段回读错误: %+v", items)
	}

	byTask, total, err := st.ListHistory(ctx, "t1", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(byTask) != 2 || byTask[0].Summary != "run-7" || byTask[1].Summary != "run-5" {
		t.Fatalf("按任务查询历史错误: %+v total=%d", byTask, total)
	}

	latest, err := st.LatestHistoryByTask(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if latest["t0"].Summary != "run-6" || latest["t1"].Summary != "run-7" {
		t.Fatalf("LatestHistoryByTask 错误: %+v", latest)
	}

	// 按任务清空与全部清空
	deleted, err := st.ClearHistory(ctx, "t1")
	if err != nil || deleted != 2 {
		t.Fatalf("ClearHistory(t1) 失败: deleted=%d err=%v", deleted, err)
	}
	rem, remTotal, err := st.ListHistory(ctx, "", 1, 10)
	if err != nil || remTotal != 1 || len(rem) != 1 || rem[0].TaskID != "t0" {
		t.Fatalf("按任务清空后应仅剩 t0: total=%d items=%+v err=%v", remTotal, rem, err)
	}
	deletedAll, err := st.ClearHistory(ctx, "")
	if err != nil || deletedAll != 1 {
		t.Fatalf("ClearHistory(all) 失败: deleted=%d err=%v", deletedAll, err)
	}
	if _, finalTotal, err := st.ListHistory(ctx, "", 1, 10); err != nil || finalTotal != 0 {
		t.Fatalf("全部清空后历史总数应为 0: total=%d err=%v", finalTotal, err)
	}

	// GDriveState 读写与游标更新
	none, err := st.GetGDriveState(ctx, "taskG")
	if err != nil || none != nil {
		t.Fatalf("初始 GDrive 状态应为 nil: %+v err=%v", none, err)
	}
	if err := st.SaveGDriveState(ctx, GDriveState{
		TaskID: "taskG", DriveID: "drive1", FolderID: "folder1", ChangeToken: "tok1", LastFullScan: 100,
	}); err != nil {
		t.Fatal(err)
	}
	gs, err := st.GetGDriveState(ctx, "taskG")
	if err != nil || gs == nil {
		t.Fatalf("GetGDriveState 失败: %+v err=%v", gs, err)
	}
	if gs.DriveID != "drive1" || gs.FolderID != "folder1" || gs.ChangeToken != "tok1" || gs.LastFullScan != 100 || gs.LastIncrScan != 0 {
		t.Fatalf("GDriveState 字段错误: %+v", gs)
	}
	if err := st.SaveGDriveState(ctx, GDriveState{
		TaskID: "taskG", DriveID: "drive1", FolderID: "folder1", ChangeToken: "tok2", LastIncrScan: 200,
	}); err != nil {
		t.Fatal(err)
	}
	gs, _ = st.GetGDriveState(ctx, "taskG")
	if gs.ChangeToken != "tok2" || gs.LastFullScan != 100 || gs.LastIncrScan != 200 {
		t.Fatalf("GDriveState 合并更新错误: %+v", gs)
	}
	if err := st.ClearGDriveState(ctx, "taskG"); err != nil {
		t.Fatal(err)
	}
	if gs, _ := st.GetGDriveState(ctx, "taskG"); gs != nil {
		t.Fatalf("ClearGDriveState 后应为 nil: %+v", gs)
	}

	// DeleteTaskData 只清指定任务，PurgeAll 清空全部
	if err := st.BatchUpsertFiles(ctx, []FileRecord{
		{TaskID: "taskA", SrcPath: "/a.mkv", StrmPath: "/a.strm"},
		{TaskID: "taskB", SrcPath: "/b.mkv", StrmPath: "/b.strm"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGDriveState(ctx, GDriveState{TaskID: "taskA", ChangeToken: "tok"}); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteTaskData(ctx, "taskA"); err != nil {
		t.Fatal(err)
	}
	if rec, _ := st.GetFile(ctx, "taskA", "/a.mkv"); rec != nil {
		t.Fatal("DeleteTaskData 未删除 taskA 文件")
	}
	if rec, _ := st.GetFile(ctx, "taskB", "/b.mkv"); rec == nil {
		t.Fatal("DeleteTaskData 误删 taskB 文件")
	}
	if gs, _ := st.GetGDriveState(ctx, "taskA"); gs != nil {
		t.Fatal("DeleteTaskData 未删除 taskA 状态")
	}

	if err := st.PurgeAll(ctx); err != nil {
		t.Fatal(err)
	}
	if cnt, _ := st.CountTaskFiles(ctx, "taskB"); cnt != 0 {
		t.Fatalf("PurgeAll 后仍残留文件: %d", cnt)
	}
	if items, total, _ := st.ListHistory(ctx, "", 1, 10); total != 0 || len(items) != 0 {
		t.Fatalf("PurgeAll 后仍残留历史: total=%d len=%d", total, len(items))
	}

	// GetStats 基本可用
	if err := st.BatchUpsertFiles(ctx, []FileRecord{{TaskID: "taskS", SrcPath: "/s.mkv", StrmPath: "/s.strm"}}); err != nil {
		t.Fatal(err)
	}
	stats, err := st.GetStats(ctx)
	if err != nil || stats.TotalFiles != 1 || stats.TaskCounts["taskS"] != 1 {
		t.Fatalf("GetStats 错误: %+v err=%v", stats, err)
	}
}
