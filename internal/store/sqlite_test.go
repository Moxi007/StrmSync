package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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

func TestMigrateV1ToV2WALBackupAndDataPreservation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	legacy, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatalf("打开旧版数据库失败: %v", err)
	}
	var journal string
	if err := legacy.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journal); err != nil {
		_ = legacy.Close()
		t.Fatalf("读取旧版 journal_mode 失败: %v", err)
	}
	if !strings.EqualFold(journal, "wal") {
		_ = legacy.Close()
		t.Fatalf("旧版库应处于 WAL 模式，实际 %q", journal)
	}
	const legacyDDL = `
CREATE TABLE file_index (
	task_id    TEXT NOT NULL,
	src_path   TEXT NOT NULL,
	strm_path  TEXT NOT NULL,
	file_id    TEXT NOT NULL DEFAULT '',
	file_size  INTEGER NOT NULL DEFAULT 0,
	mod_time   INTEGER NOT NULL DEFAULT 0,
	last_seen  INTEGER NOT NULL DEFAULT 0,
	miss_count INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (task_id, src_path)
)`
	if _, err := legacy.ExecContext(ctx, legacyDDL); err != nil {
		_ = legacy.Close()
		t.Fatalf("创建旧版 file_index 失败: %v", err)
	}
	type legacyRow struct {
		taskID, srcPath, strmPath, fileID    string
		fileSize, modTime, lastSeen, updated int64
		missCount                            int
	}
	rows := []legacyRow{
		{taskID: "taskA", srcPath: "/src/a.mkv", strmPath: "/dst/a.strm", fileID: "fid-a", fileSize: 100, modTime: 1000, lastSeen: 2000, missCount: 1, updated: 3000},
		{taskID: "taskA", srcPath: "/src/b.mkv", strmPath: "/dst/b.strm", fileID: "", fileSize: 0, modTime: 0, lastSeen: 0, missCount: 0, updated: 0},
		{taskID: "taskB", srcPath: "/src/c.mkv", strmPath: "/dst2/c.strm", fileID: "fid-c", fileSize: 300, modTime: 3000, lastSeen: 4000, missCount: 2, updated: 5000},
	}
	for _, r := range rows {
		if _, err := legacy.ExecContext(ctx, `
INSERT INTO file_index (task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r.taskID, r.srcPath, r.strmPath, r.fileID, r.fileSize, r.modTime, r.lastSeen, r.missCount, r.updated,
		); err != nil {
			_ = legacy.Close()
			t.Fatalf("写入旧版记录失败: %v", err)
		}
	}
	if _, err := legacy.ExecContext(ctx, `PRAGMA user_version = 0`); err != nil {
		_ = legacy.Close()
		t.Fatalf("设置旧版 user_version 失败: %v", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatalf("关闭旧版数据库失败: %v", err)
	}

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("自动迁移 v1→v2 失败: %v", err)
	}
	defer func() { _ = st.Close() }()

	bakPath := dbPath + ".v1.bak"
	if fi, err := os.Stat(bakPath); err != nil || fi.Size() == 0 {
		t.Fatalf("迁移前备份 %s 应存在且非空: fi=%v err=%v", bakPath, fi, err)
	}
	bakDB, err := sql.Open("sqlite", bakPath+"?_pragma=query_only(ON)")
	if err != nil {
		t.Fatalf("打开迁移前备份失败: %v", err)
	}
	var quick string
	if err := bakDB.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&quick); err != nil {
		_ = bakDB.Close()
		t.Fatalf("备份 quick_check 执行失败: %v", err)
	}
	_ = bakDB.Close()
	if !strings.EqualFold(strings.TrimSpace(quick), "ok") {
		t.Fatalf("备份 quick_check=%q, want ok", quick)
	}

	var userVer int
	if err := st.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVer); err != nil {
		t.Fatalf("读取迁移后 user_version 失败: %v", err)
	}
	if CurrentSchemaVersion != 3 {
		t.Fatalf("CurrentSchemaVersion=%d, want 3", CurrentSchemaVersion)
	}
	if userVer != CurrentSchemaVersion {
		t.Fatalf("迁移后 user_version=%d, want %d", userVer, CurrentSchemaVersion)
	}

	mustExist := func(kind, name string) {
		t.Helper()
		var n int
		if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = ? AND name = ?`, kind, name).Scan(&n); err != nil {
			t.Fatalf("查询 sqlite_master(%s,%s) 失败: %v", kind, name, err)
		}
		if n != 1 {
			t.Fatalf("迁移后缺少 %s %s", kind, name)
		}
	}
	for _, tbl := range []string{"task_revisions", "file_tombstones", "metadata_index"} {
		mustExist("table", tbl)
	}
	for _, idx := range []string{"idx_file_index_task_deleting", "idx_metadata_index_task_deleting"} {
		mustExist("index", idx)
	}

	var prevID int64
	seenIDs := make(map[int64]struct{}, len(rows))
	for _, want := range rows {
		rec, err := st.GetFile(ctx, want.taskID, want.srcPath)
		if err != nil || rec == nil {
			t.Fatalf("迁移后缺少记录 %s/%s: rec=%v err=%v", want.taskID, want.srcPath, rec, err)
		}
		if rec.RecordID <= 0 || rec.RecordID <= prevID {
			t.Fatalf("迁移后 record_id 应为按 (task_id, src_path) 稳定递增的正数: prev=%d cur=%d (%+v)", prevID, rec.RecordID, rec)
		}
		prevID = rec.RecordID
		if _, dup := seenIDs[rec.RecordID]; dup {
			t.Fatalf("record_id 重复: %d", rec.RecordID)
		}
		seenIDs[rec.RecordID] = struct{}{}
		if rec.StrmPath != want.strmPath || rec.FileID != want.fileID || rec.FileSize != want.fileSize ||
			rec.ModTime != want.modTime || rec.LastSeen != want.lastSeen || rec.MissCount != want.missCount ||
			rec.UpdatedAt != want.updated || rec.GCStatus != GCStatusActive || rec.GCError != "" ||
			rec.SeenRev != 0 || rec.StrmSize != 0 || rec.StrmMtimeNS != 0 || rec.ContentHash != 0 {
			t.Fatalf("旧记录 9 列字段未 1:1 保留或新列初值异常: got=%+v want=%+v", rec, want)
		}
		if ciRows, ciErr := st.ListFilesByStrmPathCI(ctx, want.taskID, strings.ToUpper(want.strmPath)); ciErr != nil || len(ciRows) != 1 || ciRows[0].SrcPath != want.srcPath {
			t.Fatalf("v1->v2 迁移应自动回填 strm_key 并命中大小写查询: rows=%+v err=%v", ciRows, ciErr)
		}
	}
	var revCount int
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM task_revisions WHERE current_rev = 0`).Scan(&revCount); err != nil {
		t.Fatalf("查询 task_revisions 失败: %v", err)
	}
	if revCount != 2 {
		t.Fatalf("迁移应为 2 个存量任务初始化 revision=0，实际 %d", revCount)
	}

	// 重复打开应幂等且 record_id 稳定不变
	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("迁移后重复打开失败: %v", err)
	}
	defer func() { _ = st2.Close() }()
	for _, want := range rows {
		rec, err := st.GetFile(ctx, want.taskID, want.srcPath)
		if err != nil || rec == nil {
			t.Fatalf("首次打开缺少记录: %v", err)
		}
		rec2, err := st2.GetFile(ctx, want.taskID, want.srcPath)
		if err != nil || rec2 == nil || rec2.RecordID != rec.RecordID {
			t.Fatalf("重复打开后 record_id 不稳定: first=%+v second=%+v err=%v", rec, rec2, err)
		}
	}
}

func TestOpenRejectsFutureSchemaVersion(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "future.db")
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("打开测试库失败: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `PRAGMA user_version = 99`); err != nil {
		_ = raw.Close()
		t.Fatalf("设置未来版本失败: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("关闭测试库失败: %v", err)
	}

	st, err := Open(ctx, dbPath)
	if err == nil {
		_ = st.Close()
		t.Fatal("数据库版本高于插件支持版本时必须 fail-closed 拒绝启动")
	}
	if !strings.Contains(err.Error(), "高于") {
		t.Fatalf("拒绝降级启动错误信息不明确: %v", err)
	}

	raw2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("重新打开测试库失败: %v", err)
	}
	defer raw2.Close()
	var ver int
	if err := raw2.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil {
		t.Fatalf("读取 user_version 失败: %v", err)
	}
	if ver != 99 {
		t.Fatalf("拒绝启动不得篡改 user_version: got=%d want=99", ver)
	}
}

func TestSeenTrackerBitmapAndScratchSpillover(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	listScratchFiles := func() []string {
		t.Helper()
		entries, err := os.ReadDir(tempDir)
		if err != nil {
			t.Fatalf("读取临时目录失败: %v", err)
		}
		var out []string
		for _, e := range entries {
			if !e.IsDir() && strings.HasPrefix(e.Name(), seenScratchFilePrefix) && strings.HasSuffix(e.Name(), ".db") {
				out = append(out, e.Name())
			}
		}
		return out
	}

	// 正常位图模式
	mem := NewSeenTracker(tempDir, 0)
	marked := []int64{1, 4095, 4096, 4097, 1 << 20}
	if err := mem.MarkBatch(marked); err != nil {
		t.Fatalf("MarkBatch 失败: %v", err)
	}
	if mem.Spilled() {
		t.Fatal("默认 4 MiB 上限下少量 ID 不应触发转储")
	}
	for _, id := range marked {
		has, err := mem.Has(id)
		if err != nil || !has {
			t.Fatalf("Has(%d)=%v err=%v, want true", id, has, err)
		}
	}
	for _, id := range []int64{0, -1, 2, 5000} {
		has, err := mem.Has(id)
		if err != nil || has {
			t.Fatalf("Has(%d)=%v err=%v, want false", id, has, err)
		}
	}
	absent, err := mem.FilterAbsent(ctx, []int64{1, 2, 4096, 5000, 1 << 20, 77})
	if err != nil {
		t.Fatalf("FilterAbsent 失败: %v", err)
	}
	wantAbsent := []int64{2, 5000, 77}
	if fmt.Sprint(absent) != fmt.Sprint(wantAbsent) {
		t.Fatalf("位图 FilterAbsent=%v, want %v", absent, wantAbsent)
	}
	if files := listScratchFiles(); len(files) != 0 {
		t.Fatalf("未转储时不应产生临时辅助库: %v", files)
	}
	if err := mem.Close(); err != nil {
		t.Fatalf("关闭内存模式 SeenTracker 失败: %v", err)
	}

	// 极小内存上限强制转储至 tempDir/strmsync-seen-*.db
	spill := NewSeenTracker(tempDir, 1024)
	ids := make([]int64, 0, 3000)
	for i := range 3000 {
		ids = append(ids, int64(1+i*10000))
	}
	if err := spill.MarkBatch(ids); err != nil {
		t.Fatalf("转储模式 MarkBatch 失败: %v", err)
	}
	if !spill.Spilled() {
		t.Fatal("maxMemBytes=1024 下应触发 Spilled()==true")
	}
	if files := listScratchFiles(); len(files) == 0 {
		t.Fatal("触发转储后应在 tempDir 生成 strmsync-seen-*.db 临时辅助库")
	}
	for _, id := range []int64{ids[0], ids[1], ids[1500], ids[2999]} {
		has, err := spill.Has(id)
		if err != nil || !has {
			t.Fatalf("转储后 Has(%d)=%v err=%v, want true", id, has, err)
		}
	}
	for _, id := range []int64{2, 5000, ids[2999] + 1} {
		has, err := spill.Has(id)
		if err != nil || has {
			t.Fatalf("转储后 Has(%d)=%v err=%v, want false", id, has, err)
		}
	}

	// 转储后继续登记超过批量刷盘阈值（2000），验证 pending 自动落临时库
	extra := make([]int64, 0, 2500)
	for i := range 2500 {
		extra = append(extra, int64(1_000_000+i*3))
	}
	if err := spill.MarkBatch(extra); err != nil {
		t.Fatalf("转储后 MarkBatch 失败: %v", err)
	}
	for _, id := range []int64{extra[0], extra[1999], extra[2499]} {
		has, err := spill.Has(id)
		if err != nil || !has {
			t.Fatalf("转储后新增 Has(%d)=%v err=%v, want true", id, has, err)
		}
	}
	has, err := spill.Has(extra[0] + 2)
	if err != nil || has {
		t.Fatalf("转储后未登记 ID 应返回 false: has=%v err=%v", has, err)
	}
	candidates := []int64{ids[0], 2, ids[100], 5000, extra[0], extra[2499], 999_999_999}
	absent, err = spill.FilterAbsent(ctx, candidates)
	if err != nil {
		t.Fatalf("转储后 FilterAbsent 失败: %v", err)
	}
	wantSpillAbsent := []int64{2, 5000, 999_999_999}
	if fmt.Sprint(absent) != fmt.Sprint(wantSpillAbsent) {
		t.Fatalf("转储后 FilterAbsent=%v, want %v", absent, wantSpillAbsent)
	}
	if err := spill.Close(); err != nil {
		t.Fatalf("关闭转储模式 SeenTracker 失败: %v", err)
	}
	if files := listScratchFiles(); len(files) != 0 {
		t.Fatalf("Close() 应自动删除临时辅助库，仍残留: %v", files)
	}

	// CleanupStaleSeenFiles 须保护活跃实例与带锁辅助库，仅清理确认退出的残留库与超期无锁遗留文件
	staleDir := t.TempDir()

	// 1) 同进程活跃 SeenTracker 不可被 CleanupStaleSeenFiles 误删
	live := NewSeenTracker(staleDir, 1024)
	if err := live.MarkBatch(ids); err != nil || !live.Spilled() {
		t.Fatalf("活跃 SeenTracker 应转储: spilled=%v err=%v", live.Spilled(), err)
	}
	liveDBPath := live.scratchPath
	liveLockPath := live.lockPath

	// 2) 模拟外部进程持有排他 flock 的辅助库（不得删除）
	lockedDB := filepath.Join(staleDir, "strmsync-seen-external-live.db")
	lockedLock := lockedDB + seenScratchLockSuffix
	if err := os.WriteFile(lockedDB, []byte("live"), 0o600); err != nil {
		t.Fatal(err)
	}
	extLF, err := os.OpenFile(lockedLock, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if !tryFlockExclusive(extLF) {
		t.Fatal("无法获取外部模拟锁")
	}

	// 3) 模拟已崩溃进程释放锁的辅助库（应立即清理）
	deadDB := filepath.Join(staleDir, "strmsync-seen-dead.db")
	deadLock := deadDB + seenScratchLockSuffix
	if err := os.WriteFile(deadDB, []byte("dead"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(deadLock, []byte("99999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 4) 无锁旧文件：新鲜文件受保护，超宽限期文件被清理
	freshLockless := filepath.Join(staleDir, "strmsync-seen-fresh.db")
	agedLockless := filepath.Join(staleDir, "strmsync-seen-aged.db")
	for _, p := range []string{freshLockless, agedLockless, filepath.Join(staleDir, "keep.db")} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	oldTime := time.Now().Add(-time.Hour)
	if err := os.Chtimes(agedLockless, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(staleDir, "strmsync-seen-dir.db")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}

	CleanupStaleSeenFiles(staleDir)

	// 活跃实例与外部持锁文件、新鲜无锁文件、无关文件与目录必须全部存活
	for _, keep := range []string{liveDBPath, liveLockPath, lockedDB, lockedLock, freshLockless, filepath.Join(staleDir, "keep.db")} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("活跃/受保护文件 %s 不得被清理: %v", keep, err)
		}
	}
	if ok, err := live.Has(ids[0]); err != nil || !ok {
		t.Fatalf("清理后活跃 SeenTracker 必须仍可正常查询: ok=%v err=%v", ok, err)
	}
	// 已释放锁的残留库及超期无锁遗留库必须被清理
	for _, gone := range []string{deadDB, deadLock, agedLockless} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("已退出/超期遗留文件 %s 应被清理: %v", gone, err)
		}
	}
	if fi, err := os.Stat(subDir); err != nil || !fi.IsDir() {
		t.Fatalf("同名目录不应被清理: fi=%v err=%v", fi, err)
	}

	// 释放外部锁并关闭活跃实例后再次清理，剩余已释锁文件应被清理干净
	funlock(extLF)
	_ = extLF.Close()
	if err := live.Close(); err != nil {
		t.Fatalf("关闭活跃 SeenTracker 失败: %v", err)
	}
	CleanupStaleSeenFiles(staleDir)
	for _, gone := range []string{lockedDB, lockedLock, liveDBPath, liveLockPath} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("释放锁后文件 %s 应被清理: %v", gone, err)
		}
	}
}

func TestTaskRevisionsTombstonesAndMetadataIndex(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// task_revisions 单调递增
	for want := int64(1); want <= 3; want++ {
		got, err := st.NextTaskRevision(ctx, "t1")
		if err != nil || got != want {
			t.Fatalf("NextTaskRevision(t1) 第 %d 次=%d err=%v", want, got, err)
		}
	}
	if rev, err := st.GetTaskRevision(ctx, "t1"); err != nil || rev != 3 {
		t.Fatalf("GetTaskRevision(t1)=%d err=%v, want 3", rev, err)
	}
	if rev, err := st.NextTaskRevision(ctx, "t2"); err != nil || rev != 1 {
		t.Fatalf("独立任务 revision 应从 1 开始: %d err=%v", rev, err)
	}

	if err := st.BatchUpsertFiles(ctx, []FileRecord{
		{TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm", FileID: "fid-a", FileSize: 100, ModTime: 50},
		{TaskID: "t1", SrcPath: "/src/b.mkv", StrmPath: "/dst/b.strm"},
		{TaskID: "t2", SrcPath: "/src/c.mkv", StrmPath: "/dst2/c.strm"},
	}); err != nil {
		t.Fatal(err)
	}

	// DeleteFileAndRecordTombstone 原子删索引 + 写墓碑
	tomb := Tombstone{
		TaskID: "t1", SrcPath: "/src/a.mkv", SourceType: "local",
		DeletedRev: 7, DeletedAt: 1234, FileID: "fid-a", FileSize: 100, ModTime: 50,
	}
	deleted, err := st.DeleteFileAndRecordTombstone(ctx, tomb)
	if err != nil || !deleted {
		t.Fatalf("DeleteFileAndRecordTombstone 失败: deleted=%v err=%v", deleted, err)
	}
	if rec, err := st.GetFile(ctx, "t1", "/src/a.mkv"); err != nil || rec != nil {
		t.Fatalf("删除后索引应消失: rec=%+v err=%v", rec, err)
	}
	if rec, _ := st.GetFile(ctx, "t1", "/src/b.mkv"); rec == nil {
		t.Fatal("同任务其他记录不应被误删")
	}
	tombs, err := st.GetTombstonesBySrcPaths(ctx, "t1", []string{"/src/a.mkv"})
	if err != nil {
		t.Fatalf("GetTombstonesBySrcPaths 失败: %v", err)
	}
	gotTomb, ok := tombs["/src/a.mkv"]
	if !ok || gotTomb.SourceType != "local" || gotTomb.DeletedRev != 7 || gotTomb.DeletedAt != 1234 ||
		gotTomb.FileID != "fid-a" || gotTomb.FileSize != 100 || gotTomb.ModTime != 50 {
		t.Fatalf("墓碑字段错误: ok=%v tomb=%+v", ok, gotTomb)
	}
	if deleted, err := st.DeleteFileAndRecordTombstone(ctx, Tombstone{TaskID: "t1", SrcPath: "/src/none.mkv", DeletedRev: 8}); err != nil || deleted {
		t.Fatalf("不存在的索引删除应返回 false 且无错误: deleted=%v err=%v", deleted, err)
	}

	// metadata_index 失败态 -> 成功态自动清零 attempt/last_error
	failedMeta := MetadataRecord{
		TaskID: "t1", RelPath: "a.nfo", DstPath: "/dst/a.nfo", FileID: "nfo-1",
		Scope: MetaScopeFile, OwnerRelPath: "a", OwnerFileID: "fid-a",
		SrcSize: 10, SrcModTime: 20, DstSize: 12, DstMtimeNS: 34, ContentHash: 99,
		Status: MetaStatusFailed, Attempt: 2, LastError: "download boom", SeenRev: 1, UpdatedAt: 100,
	}
	if err := st.BatchUpsertMetadata(ctx, []MetadataRecord{failedMeta}); err != nil {
		t.Fatalf("写入失败态 metadata 失败: %v", err)
	}
	metaMap, err := st.GetMetadataByRelPaths(ctx, "t1", []string{"a.nfo"})
	if err != nil {
		t.Fatalf("GetMetadataByRelPaths 失败: %v", err)
	}
	gotMeta := metaMap["a.nfo"]
	if gotMeta.Status != MetaStatusFailed || gotMeta.Attempt != 2 || gotMeta.LastError != "download boom" ||
		gotMeta.OwnerRelPath != "a" || gotMeta.OwnerFileID != "fid-a" || gotMeta.ContentHash != 99 {
		t.Fatalf("失败态 metadata 字段错误: %+v", gotMeta)
	}
	syncedMeta := failedMeta
	syncedMeta.Status = MetaStatusSynced
	syncedMeta.Attempt = 5
	syncedMeta.LastError = "stale-error"
	syncedMeta.DstSize = 20
	syncedMeta.DstMtimeNS = 40
	syncedMeta.SeenRev = 2
	syncedMeta.UpdatedAt = 200
	if err := st.BatchUpsertMetadata(ctx, []MetadataRecord{syncedMeta}); err != nil {
		t.Fatalf("写入成功态 metadata 失败: %v", err)
	}
	metaMap, _ = st.GetMetadataByRelPaths(ctx, "t1", []string{"a.nfo"})
	gotMeta = metaMap["a.nfo"]
	if gotMeta.Status != MetaStatusSynced || gotMeta.Attempt != 0 || gotMeta.LastError != "" ||
		gotMeta.DstSize != 20 || gotMeta.DstMtimeNS != 40 || gotMeta.SeenRev != 2 || gotMeta.UpdatedAt != 200 {
		t.Fatalf("synced 应自动清零 attempt/last_error: %+v", gotMeta)
	}

	// 补齐 t2 的各类新表数据以验证 DeleteTasksData / PurgeAll 清理范围
	if err := st.UpsertTombstone(ctx, Tombstone{TaskID: "t2", SrcPath: "/src/c.mkv", DeletedRev: 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.BatchUpsertMetadata(ctx, []MetadataRecord{{TaskID: "t2", RelPath: "c.nfo", DstPath: "/dst2/c.nfo"}}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGDriveState(ctx, GDriveState{TaskID: "t1", ChangeToken: "tok-t1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGDriveState(ctx, GDriveState{TaskID: "t2", ChangeToken: "tok-t2"}); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceGDriveFolders(ctx, "t1", map[string]string{"fold-1": "Dir1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceGDriveFolders(ctx, "t2", map[string]string{"fold-2": "Dir2"}); err != nil {
		t.Fatal(err)
	}

	taskTables := []string{"file_index", "task_revisions", "file_tombstones", "metadata_index", "gdrive_state", "gdrive_folders"}
	countByTask := func(tbl, taskID string) int {
		t.Helper()
		var n int
		if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tbl+` WHERE task_id = ?`, taskID).Scan(&n); err != nil {
			t.Fatalf("统计 %s 失败: %v", tbl, err)
		}
		return n
	}
	if err := st.DeleteTasksData(ctx, []string{"t1"}); err != nil {
		t.Fatalf("DeleteTasksData(t1) 失败: %v", err)
	}
	for _, tbl := range taskTables {
		if n := countByTask(tbl, "t1"); n != 0 {
			t.Fatalf("DeleteTasksData 后 %s 仍残留 t1 的 %d 行", tbl, n)
		}
		if n := countByTask(tbl, "t2"); n != 1 {
			t.Fatalf("DeleteTasksData 误删 t2 的 %s 数据: 剩余 %d 行", tbl, n)
		}
	}
	if rev, err := st.NextTaskRevision(ctx, "t1"); err != nil || rev != 1 {
		t.Fatalf("任务数据删除后 revision 应重新从 1 开始: rev=%d err=%v", rev, err)
	}
	if _, err := st.SaveHistory(ctx, ScanHistory{
		TaskID: "t2", TaskName: "T2", TriggerType: "manual", ScanMode: "full",
		Status: "success", StartedAt: 1, FinishedAt: 2,
	}, 10); err != nil {
		t.Fatal(err)
	}

	if err := st.PurgeAll(ctx); err != nil {
		t.Fatalf("PurgeAll 失败: %v", err)
	}
	for _, tbl := range append(taskTables, "scan_history") {
		var n int
		if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tbl).Scan(&n); err != nil {
			t.Fatalf("PurgeAll 后统计 %s 失败: %v", tbl, err)
		}
		if n != 0 {
			t.Fatalf("PurgeAll 后 %s 仍残留 %d 行", tbl, n)
		}
	}
}

func TestRevisionGuardsPreventOutOfOrderDeleteAndUpsert(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// 1. 先有 rev=10 的新写入，旧 rev=9 删除必须被拒绝（不得删索引也不得写墓碑）
	if err := st.UpsertFileAndClearTombstone(ctx, FileRecord{
		TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm",
		FileSize: 200, ModTime: 1000, SeenRev: 10,
	}); err != nil {
		t.Fatalf("UpsertFileAndClearTombstone(rev=10) 失败: %v", err)
	}
	deleted, err := st.DeleteFileAndRecordTombstone(ctx, Tombstone{
		TaskID: "t1", SrcPath: "/src/a.mkv", SourceType: "local",
		DeletedRev: 9, FileSize: 100, ModTime: 900,
	})
	if err != nil || deleted {
		t.Fatalf("旧 rev=9 删除不得删除 rev=10 的记录: deleted=%v err=%v", deleted, err)
	}
	rec, err := st.GetFile(ctx, "t1", "/src/a.mkv")
	if err != nil || rec == nil || rec.SeenRev != 10 {
		t.Fatalf("rev=10 索引应完好保留: rec=%+v err=%v", rec, err)
	}
	tombs, err := st.GetTombstonesBySrcPaths(ctx, "t1", []string{"/src/a.mkv"})
	if err != nil || len(tombs) != 0 {
		t.Fatalf("被拒绝的旧删除不得写入墓碑: tombs=%+v err=%v", tombs, err)
	}

	// 2. 新 rev=11 删除成功并写入墓碑；随后旧 rev=10 的 UpsertFileAndClearTombstone 必须被墓碑拦截
	deleted, err = st.DeleteFileAndRecordTombstone(ctx, Tombstone{
		TaskID: "t1", SrcPath: "/src/a.mkv", SourceType: "local",
		DeletedRev: 11, FileSize: 200, ModTime: 1000,
	})
	if err != nil || !deleted {
		t.Fatalf("新 rev=11 删除应成功: deleted=%v err=%v", deleted, err)
	}
	if err := st.UpsertFileAndClearTombstone(ctx, FileRecord{
		TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm",
		FileSize: 200, ModTime: 1000, SeenRev: 10,
	}); err != nil {
		t.Fatalf("旧 rev=10 upsert 返回错误: %v", err)
	}
	if rec, _ := st.GetFile(ctx, "t1", "/src/a.mkv"); rec != nil {
		t.Fatalf("旧 rev=10 upsert 不得复活 rev=11 已删记录: %+v", rec)
	}
	tombs, _ = st.GetTombstonesBySrcPaths(ctx, "t1", []string{"/src/a.mkv"})
	if tb, ok := tombs["/src/a.mkv"]; !ok || tb.DeletedRev != 11 {
		t.Fatalf("rev=11 墓碑不得被旧 upsert 清除: %+v", tombs)
	}

	// 3. 新 rev=12 的 UpsertFileAndClearTombstone 在单事务内写入索引并清除 rev=11 墓碑
	if err := st.UpsertFileAndClearTombstone(ctx, FileRecord{
		TaskID: "t1", SrcPath: "/src/a.mkv", StrmPath: "/dst/a.strm",
		FileSize: 300, ModTime: 2000, SeenRev: 12,
	}); err != nil {
		t.Fatalf("新 rev=12 upsert 失败: %v", err)
	}
	rec, _ = st.GetFile(ctx, "t1", "/src/a.mkv")
	if rec == nil || rec.SeenRev != 12 || rec.FileSize != 300 {
		t.Fatalf("rev=12 索引未生效: %+v", rec)
	}
	tombs, _ = st.GetTombstonesBySrcPaths(ctx, "t1", []string{"/src/a.mkv"})
	if len(tombs) != 0 {
		t.Fatalf("rev=12 upsert 应原子清除旧墓碑: %+v", tombs)
	}
}

func TestMigrateEmptyV1ToV2(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "empty-v1.db")

	legacy, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	const ddl = `
CREATE TABLE file_index (
	task_id    TEXT NOT NULL,
	src_path   TEXT NOT NULL,
	strm_path  TEXT NOT NULL,
	file_id    TEXT NOT NULL DEFAULT '',
	file_size  INTEGER NOT NULL DEFAULT 0,
	mod_time   INTEGER NOT NULL DEFAULT 0,
	last_seen  INTEGER NOT NULL DEFAULT 0,
	miss_count INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (task_id, src_path)
)`
	if _, err := legacy.ExecContext(ctx, ddl); err != nil {
		_ = legacy.Close()
		t.Fatal(err)
	}
	if _, err := legacy.ExecContext(ctx, `PRAGMA user_version = 0`); err != nil {
		_ = legacy.Close()
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("空 v1 表迁移到 v2 失败（COALESCE 缺失回归）: %v", err)
	}
	defer func() { _ = st.Close() }()

	var ver int
	if err := st.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil || ver != CurrentSchemaVersion {
		t.Fatalf("迁移后 user_version=%d err=%v, want %d", ver, err, CurrentSchemaVersion)
	}
	if _, err := os.Stat(dbPath + ".v1.bak"); err != nil {
		t.Fatalf("空 v1 迁移应保留 .v1.bak 备份: %v", err)
	}
}

func TestDeleteTombstonesByRevAndOrphanLockGrace(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// H3: DeleteTombstonesByRev 按精确 deleted_rev 删除，绝不误删期间新写入的更高版本墓碑
	if err := st.UpsertTombstone(ctx, Tombstone{TaskID: "t1", SrcPath: "/src/a.mkv", DeletedRev: 5}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertTombstone(ctx, Tombstone{TaskID: "t1", SrcPath: "/src/b.mkv", DeletedRev: 5}); err != nil {
		t.Fatal(err)
	}
	// 模拟并发：/src/a.mkv 再次被删除，墓碑升至 rev=9
	if err := st.UpsertTombstone(ctx, Tombstone{TaskID: "t1", SrcPath: "/src/a.mkv", DeletedRev: 9}); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteTombstonesByRev(ctx, "t1", map[string]int64{
		"/src/a.mkv": 5,
		"/src/b.mkv": 5,
	}); err != nil {
		t.Fatal(err)
	}
	tombs, err := st.GetTombstonesBySrcPaths(ctx, "t1", []string{"/src/a.mkv", "/src/b.mkv"})
	if err != nil {
		t.Fatal(err)
	}
	if tb, ok := tombs["/src/a.mkv"]; !ok || tb.DeletedRev != 9 {
		t.Fatalf("高版本新墓碑 rev=9 被误删: %+v", tombs)
	}
	if _, ok := tombs["/src/b.mkv"]; ok {
		t.Fatalf("匹配的旧版本墓碑 rev=5 应已清除: %+v", tombs)
	}

	// M8: 新鲜孤儿 .db.lock 不得被抢删，超宽限期的孤儿 .db.lock 才可清理
	dir := t.TempDir()
	freshOrphan := filepath.Join(dir, "strmsync-seen-fresh.db.lock")
	agedOrphan := filepath.Join(dir, "strmsync-seen-aged.db.lock")
	if err := os.WriteFile(freshOrphan, []byte("1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(agedOrphan, []byte("2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-5 * time.Minute)
	if err := os.Chtimes(agedOrphan, past, past); err != nil {
		t.Fatal(err)
	}
	CleanupStaleSeenFiles(dir)
	if _, err := os.Stat(freshOrphan); err != nil {
		t.Fatalf("宽限期内新鲜孤儿锁文件不得被抢删: %v", err)
	}
	if _, err := os.Stat(agedOrphan); !os.IsNotExist(err) {
		t.Fatalf("超宽限期孤儿锁文件应被清理: %v", err)
	}
}

func TestRound3StoreIndexesAndFolderAmbiguity(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// M4: 验证 owner_file_id 与 LOWER(strm_path) 查询命中专用局部索引（非整表/整任务扫描）
	explainPlan := func(q string, args ...any) string {
		t.Helper()
		rows, err := st.reader().QueryContext(ctx, "EXPLAIN QUERY PLAN "+q, args...)
		if err != nil {
			t.Fatalf("EXPLAIN QUERY PLAN 失败: %v", err)
		}
		defer rows.Close()
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		return strings.Join(details, " | ")
	}
	planOwnerFID := explainPlan(
		`SELECT `+metaSelectCols+` FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_file_id = ?`,
		"t1", "fid-1",
	)
	if !strings.Contains(planOwnerFID, "idx_metadata_index_task_owner_fid") {
		t.Fatalf("owner_file_id 查询未命中局部索引 idx_metadata_index_task_owner_fid: %s", planOwnerFID)
	}
	planOwnerRel := explainPlan(
		`SELECT `+metaSelectCols+` FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_rel_path = ?`,
		"t1", "Show/ep01",
	)
	if !strings.Contains(planOwnerRel, "idx_metadata_index_task_owner_rel") {
		t.Fatalf("owner_rel_path 查询未命中专用局部索引 idx_metadata_index_task_owner_rel: %s", planOwnerRel)
	}
	planStrmCI := explainPlan(
		`SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND strm_key = ? AND gc_status = 'active'`,
		"t1", StrmKeyHash("/dst/Movie.strm"),
	)
	if !strings.Contains(planStrmCI, "idx_file_index_task_strm_key") {
		t.Fatalf("Unicode 大小写折叠 strm_key 查询未命中局部索引 idx_file_index_task_strm_key: %s", planStrmCI)
	}
	planFindActiveKeys := explainPlan(
		`SELECT strm_path FROM file_index WHERE task_id = ? AND gc_status = 'active' AND strm_key IN (?)`,
		"t1", StrmKeyHash("/dst/Movie.strm"),
	)
	if !strings.Contains(planFindActiveKeys, "idx_file_index_task_strm_key") {
		t.Fatalf("FindActiveStrmKeys 查询未命中局部索引 idx_file_index_task_strm_key: %s", planFindActiveKeys)
	}

	// H3: NormalizePathKey / ListFilesByStrmPathCI / FindActiveStrmKeys / HasOtherActiveFileWithStrmPath 验证真实 Unicode Case Folding（Σ/ς、ﬀ/ff、ß/SS、Ä/ä、NFD/NFC）
	if err := st.BatchUpsertFiles(ctx, []FileRecord{
		{TaskID: "t1", SrcPath: "/src/Movie.mkv", StrmPath: "/dst/Movie.strm", FileID: "fid-1"},
		{TaskID: "t1", SrcPath: "/src/Ä.mkv", StrmPath: "/dst/Ä.strm", FileID: "fid-u"},
		{TaskID: "t1", SrcPath: "/src/Σ.mkv", StrmPath: "/dst/Σ.strm", FileID: "fid-sigma"},
		{TaskID: "t1", SrcPath: "/src/ﬀ.mkv", StrmPath: "/dst/ﬀ.strm", FileID: "fid-lig"},
		{TaskID: "t1", SrcPath: "/src/ß.mkv", StrmPath: "/dst/ß.strm", FileID: "fid-eszett"},
	}); err != nil {
		t.Fatal(err)
	}
	casesCheck := []struct {
		query  string
		wantID string
		desc   string
	}{
		{"/dst/movie.strm", "fid-1", "ASCII 大小写"},
		{"/dst/ä.strm", "fid-u", "非 ASCII 大小写 Ä/ä"},
		{"/dst/a\u0308.strm", "fid-u", "NFD/NFC Ä vs a+U+0308"},
		{"/dst/ς.strm", "fid-sigma", "Unicode Case Folding Σ/ς"},
		{"/dst/FF.strm", "fid-lig", "Unicode Case Folding ﬀ/FF"},
		{"/dst/ss.strm", "fid-eszett", "Unicode Case Folding ß/ss"},
	}
	for _, tc := range casesCheck {
		got, err := st.ListFilesByStrmPathCI(ctx, "t1", tc.query)
		if err != nil || len(got) != 1 || got[0].FileID != tc.wantID {
			t.Fatalf("ListFilesByStrmPathCI(%s) 未命中 [%s]: got=%+v err=%v", tc.query, tc.desc, got, err)
		}
		shared, err := st.HasOtherActiveFileWithStrmPath(ctx, "t1", tc.query, "/src/other-deleted.mkv")
		if err != nil || !shared {
			t.Fatalf("HasOtherActiveFileWithStrmPath(%s) 应命中 [%s]: shared=%v err=%v", tc.query, tc.desc, shared, err)
		}
		activeKeys, err := st.FindActiveStrmKeys(ctx, "t1", []string{tc.query})
		if err != nil {
			t.Fatalf("FindActiveStrmKeys(%s) 失败: %v", tc.query, err)
		}
		if _, ok := activeKeys[NormalizePathKey(tc.query)]; !ok {
			t.Fatalf("FindActiveStrmKeys(%s) 应命中规范键 [%s]: keys=%v", tc.query, tc.desc, activeKeys)
		}
	}

	// B2/H3: HasAmbiguousGDriveFolderPath 检测 ASCII、NFD/NFC 与 Σ/ς、ﬀ/ff 目录歧义
	if err := st.ReplaceGDriveFolders(ctx, "t1", map[string]string{
		"f-a":   "Show",
		"f-b":   "show",
		"f-u1":  "Älbum",
		"f-u2":  "a\u0308lbum",
		"f-s1":  "Σhow",
		"f-s2":  "ςhow",
		"f-l1":  "ﬀilm",
		"f-l2":  "FFilm",
		"f-c":   "Unique",
	}); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{"f-a", "Show"},
		{"f-u1", "Älbum"},
		{"f-s1", "Σhow"},
		{"f-l1", "ﬀilm"},
	} {
		if ambig, err := st.HasAmbiguousGDriveFolderPath(ctx, "t1", pair[0], pair[1]); err != nil || !ambig {
			t.Fatalf("同名/折叠目录 %s(%s) 应判定为歧义: ambig=%v err=%v", pair[0], pair[1], ambig, err)
		}
	}
	if ambig, err := st.HasAmbiguousGDriveFolderPath(ctx, "t1", "f-c", "Unique"); err != nil || ambig {
		t.Fatalf("唯一目录 f-c 不应误报歧义: ambig=%v err=%v", ambig, err)
	}
}

func TestMigrateV2ToV3CompactStrmKeyHash(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v2_upgrade.db")

	// 手工构造包含冗余 idx_file_index_task_strm 与明文长路径 strm_key 的 v2 数据库
	raw, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	v2DDL := `
CREATE TABLE file_index (
	record_id     INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id       TEXT NOT NULL,
	src_path      TEXT NOT NULL,
	strm_path     TEXT NOT NULL,
	strm_key      TEXT NOT NULL DEFAULT '',
	file_id       TEXT NOT NULL DEFAULT '',
	file_size     INTEGER NOT NULL DEFAULT 0,
	mod_time      INTEGER NOT NULL DEFAULT 0,
	last_seen     INTEGER NOT NULL DEFAULT 0,
	miss_count    INTEGER NOT NULL DEFAULT 0,
	updated_at    INTEGER NOT NULL DEFAULT 0,
	seen_rev      INTEGER NOT NULL DEFAULT 0,
	strm_size     INTEGER NOT NULL DEFAULT 0,
	strm_mtime_ns INTEGER NOT NULL DEFAULT 0,
	content_hash  INTEGER NOT NULL DEFAULT 0,
	gc_status     TEXT NOT NULL DEFAULT 'active',
	gc_error      TEXT NOT NULL DEFAULT '',
	UNIQUE (task_id, src_path)
);
CREATE INDEX idx_file_index_task_strm     ON file_index (task_id, strm_path) WHERE gc_status = 'active';
CREATE INDEX idx_file_index_task_strm_key ON file_index (task_id, strm_key) WHERE gc_status = 'active';
INSERT INTO file_index (task_id, src_path, strm_path, strm_key, file_id) VALUES
	('t1', '/src/Σ.mkv', '/dst/Σ.strm', '/dst/σ.strm', 'fid-sigma'),
	('t1', '/src/ﬀ.mkv', '/dst/ﬀ.strm', '/dst/ff.strm', 'fid-lig');
PRAGMA user_version = 2;
`
	if _, err := raw.ExecContext(ctx, v2DDL); err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	_ = raw.Close()

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("v2->v3 迁移打开失败: %v", err)
	}
	defer st.Close()

	var ver int
	if err := st.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil || ver != CurrentSchemaVersion {
		t.Fatalf("v2->v3 迁移后 user_version=%d err=%v, want %d", ver, err, CurrentSchemaVersion)
	}
	var redundantIdx int
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_file_index_task_strm'`).Scan(&redundantIdx); err != nil || redundantIdx != 0 {
		t.Fatalf("冗余索引 idx_file_index_task_strm 必须被移除: count=%d err=%v", redundantIdx, err)
	}
	var storedKey string
	if err := st.db.QueryRowContext(ctx, `SELECT strm_key FROM file_index WHERE file_id='fid-sigma'`).Scan(&storedKey); err != nil || !strings.HasPrefix(storedKey, strmKeyHashPrefix) || len(storedKey) != 25 {
		t.Fatalf("strm_key 应已原地压缩为 25 字节 h1: 哈希，实际 %q (err=%v)", storedKey, err)
	}
	rows, err := st.ListFilesByStrmPathCI(ctx, "t1", "/dst/ς.strm")
	if err != nil || len(rows) != 1 || rows[0].FileID != "fid-sigma" {
		t.Fatalf("v3 紧凑哈希下 Σ/ς 大小写折叠查询失败: rows=%+v err=%v", rows, err)
	}
	hasOther, err := st.HasOtherActiveFileWithStrmPath(ctx, "t1", "/dst/FF.strm", "/src/other.mkv")
	if err != nil || !hasOther {
		t.Fatalf("v3 紧凑哈希下 ﬀ/FF HasOtherActiveFileWithStrmPath 失败: hasOther=%v err=%v", hasOther, err)
	}
	exactRows, err := st.ListFilesByStrmPath(ctx, "t1", "/dst/ﬀ.strm")
	if err != nil || len(exactRows) != 1 || exactRows[0].FileID != "fid-lig" {
		t.Fatalf("v3 下 ListFilesByStrmPath 复用紧凑索引精确查询失败: rows=%+v err=%v", exactRows, err)
	}
}
