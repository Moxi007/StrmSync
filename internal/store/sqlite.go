package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// FileRecord 表示已索引的一个源文件及其生成的 .strm 映射状态。
type FileRecord struct {
	TaskID    string `json:"task_id"`
	SrcPath   string `json:"src_path"`
	StrmPath  string `json:"strm_path"`
	FileID    string `json:"file_id,omitempty"`
	FileSize  int64  `json:"file_size"`
	ModTime   int64  `json:"mod_time"`
	LastSeen  int64  `json:"last_seen"`
	MissCount int    `json:"miss_count"`
	UpdatedAt int64  `json:"updated_at"`
}

// ScanHistory 记录每次扫描/重写/演练的执行摘要。
type ScanHistory struct {
	ID             int64  `json:"id"`
	TaskID         string `json:"task_id"`
	TaskName       string `json:"task_name"`
	TriggerType    string `json:"trigger_type"` // manual | cron | event | workflow | mcp
	ScanMode       string `json:"scan_mode"`    // full | incremental | rewrite | event
	DryRun         bool   `json:"dry_run"`
	Status         string `json:"status"` // success | warning | failed | canceled
	StartedAt      int64  `json:"started_at"`
	FinishedAt     int64  `json:"finished_at"`
	DurationMS     int64  `json:"duration_ms"`
	Processed      int64  `json:"processed"`
	Skipped        int64  `json:"skipped"`
	MetadataSynced int64  `json:"metadata_synced"`
	GCDeleted      int64  `json:"gc_deleted"`
	GCDirsDeleted  int64  `json:"gc_dirs_deleted"`
	Errors         int64  `json:"errors"`
	Summary        string `json:"summary,omitempty"`
}

// GDriveState 持久化单任务的 Google Drive Changes API 增量状态。
type GDriveState struct {
	TaskID       string `json:"task_id"`
	DriveID      string `json:"drive_id"`
	FolderID     string `json:"folder_id"`
	ChangeToken  string `json:"change_token"`
	LastFullScan int64  `json:"last_full_scan"`
	LastIncrScan int64  `json:"last_incr_scan"`
}

// StoreStats 汇总索引库关键统计。
type StoreStats struct {
	TotalFiles int64            `json:"total_files"`
	DBBytes    int64            `json:"db_bytes"`
	TaskCounts map[string]int64 `json:"task_counts"`
}

// Store 封装纯 Go SQLite WAL 状态库（支持批量事务与低内存分页游标）。
type Store struct {
	db     *sql.DB
	dbPath string
}

// Open 打开或创建 SQLite WAL 状态库并初始化表结构。
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("store: dbPath 不能为空")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("store: 创建数据库目录失败: %w", err)
	}
	dsn := dbPath + "?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-8000)&_pragma=foreign_keys(ON)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: 打开 SQLite 失败: %w", err)
	}
	// 单连接串行写避免 SQLITE_BUSY，同时由批量事务保证极高吞吐。
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &Store{db: db, dbPath: dbPath}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) migrate(ctx context.Context) error {
	const ddl = `
CREATE TABLE IF NOT EXISTS file_index (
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
);
CREATE INDEX IF NOT EXISTS idx_file_index_task_fileid ON file_index (task_id, file_id);
CREATE INDEX IF NOT EXISTS idx_file_index_task_seen   ON file_index (task_id, last_seen);

CREATE TABLE IF NOT EXISTS scan_history (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id         TEXT NOT NULL,
	task_name       TEXT NOT NULL,
	trigger_type    TEXT NOT NULL,
	scan_mode       TEXT NOT NULL,
	dry_run         INTEGER NOT NULL DEFAULT 0,
	status          TEXT NOT NULL,
	started_at      INTEGER NOT NULL,
	finished_at     INTEGER NOT NULL,
	duration_ms     INTEGER NOT NULL,
	processed       INTEGER NOT NULL DEFAULT 0,
	skipped         INTEGER NOT NULL DEFAULT 0,
	metadata_synced INTEGER NOT NULL DEFAULT 0,
	gc_deleted      INTEGER NOT NULL DEFAULT 0,
	gc_dirs_deleted INTEGER NOT NULL DEFAULT 0,
	errors          INTEGER NOT NULL DEFAULT 0,
	summary         TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_scan_history_started ON scan_history (started_at DESC);

CREATE TABLE IF NOT EXISTS gdrive_state (
	task_id        TEXT PRIMARY KEY,
	drive_id       TEXT NOT NULL DEFAULT '',
	folder_id      TEXT NOT NULL DEFAULT '',
	change_token   TEXT NOT NULL DEFAULT '',
	last_full_scan INTEGER NOT NULL DEFAULT 0,
	last_incr_scan INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS gdrive_folders (
	task_id   TEXT NOT NULL,
	folder_id TEXT NOT NULL,
	rel_path  TEXT NOT NULL,
	PRIMARY KEY (task_id, folder_id)
);
CREATE INDEX IF NOT EXISTS idx_gdrive_folders_task_rel ON gdrive_folders (task_id, rel_path);
`
	_, err := s.db.ExecContext(ctx, ddl)
	if err != nil {
		return fmt.Errorf("store: 初始化表结构失败: %w", err)
	}
	return nil
}

// Close 关闭数据库连接。
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// PurgeAll 清空全部插件索引与历史数据（供 plugin.data.reset Hook 调用）。
func (s *Store) PurgeAll(ctx context.Context) error {
	if s == nil || s.db == nil {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, tbl := range []string{"file_index", "scan_history", "gdrive_state", "gdrive_folders"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+tbl); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetFile 按 (taskID, srcPath) 查询单条索引记录，不存在时返回 (nil, nil)。
func (s *Store) GetFile(ctx context.Context, taskID, srcPath string) (*FileRecord, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at
FROM file_index WHERE task_id = ? AND src_path = ?`, taskID, srcPath)
	rec, err := scanFileRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return rec, err
}

// GetFileByID 按 (taskID, fileID) 查询 GDrive 文件索引记录。
func (s *Store) GetFileByID(ctx context.Context, taskID, fileID string) (*FileRecord, error) {
	if strings.TrimSpace(fileID) == "" {
		return nil, nil
	}
	row := s.db.QueryRowContext(ctx, `
SELECT task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at
FROM file_index WHERE task_id = ? AND file_id = ? LIMIT 1`, taskID, fileID)
	rec, err := scanFileRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return rec, err
}

// BatchUpsertFiles 在单个事务内批量插入或更新文件索引，并清零 miss_count。
func (s *Store) BatchUpsertFiles(ctx context.Context, records []FileRecord) error {
	if len(records) == 0 {
		return nil
	}
	now := time.Now().Unix()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO file_index (task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
ON CONFLICT(task_id, src_path) DO UPDATE SET
	strm_path  = excluded.strm_path,
	file_id    = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_index.file_id END,
	file_size  = excluded.file_size,
	mod_time   = excluded.mod_time,
	last_seen  = excluded.last_seen,
	miss_count = 0,
	updated_at = excluded.updated_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range records {
		upd := r.UpdatedAt
		if upd == 0 {
			upd = now
		}
		if _, err := stmt.ExecContext(ctx, r.TaskID, r.SrcPath, r.StrmPath, r.FileID, r.FileSize, r.ModTime, r.LastSeen, upd); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchTouchLastSeen 在单个事务内批量刷新未变更文件的 last_seen 并重置 miss_count=0。
func (s *Store) BatchTouchLastSeen(ctx context.Context, taskID string, srcPaths []string, lastSeen int64) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
UPDATE file_index SET last_seen = ?, miss_count = 0 WHERE task_id = ? AND src_path = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, p := range srcPaths {
		if _, err := stmt.ExecContext(ctx, lastSeen, taskID, p); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchIncrementMiss 在单个事务内批量递增未见计数。
func (s *Store) BatchIncrementMiss(ctx context.Context, taskID string, srcPaths []string) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
UPDATE file_index SET miss_count = miss_count + 1 WHERE task_id = ? AND src_path = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, p := range srcPaths {
		if _, err := stmt.ExecContext(ctx, taskID, p); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchIncrementMissIfStale 仅对仍早于 scanStart 的记录递增未见计数，防止覆盖实时事件刚刷新的记录。
func (s *Store) BatchIncrementMissIfStale(ctx context.Context, taskID string, srcPaths []string, scanStart int64) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
UPDATE file_index SET miss_count = miss_count + 1 WHERE task_id = ? AND src_path = ? AND last_seen < ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, p := range srcPaths {
		if _, err := stmt.ExecContext(ctx, taskID, p, scanStart); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteFileIfStale 仅在索引记录仍早于 scanStart 时删除，避免误删并发实时事件新写入的索引。
func (s *Store) DeleteFileIfStale(ctx context.Context, taskID, srcPath string, scanStart int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
DELETE FROM file_index WHERE task_id = ? AND src_path = ? AND last_seen < ?`, taskID, srcPath, scanStart)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// BatchDeleteFiles 在单个事务内批量删除文件索引记录。
func (s *Store) BatchDeleteFiles(ctx context.Context, taskID string, srcPaths []string) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `DELETE FROM file_index WHERE task_id = ? AND src_path = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, p := range srcPaths {
		if _, err := stmt.ExecContext(ctx, taskID, p); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteTaskData 删除已移除任务的全部索引与增量状态。
func (s *Store) DeleteTaskData(ctx context.Context, taskID string) error {
	return s.DeleteTasksData(ctx, []string{taskID})
}

// DeleteTasksData 在单个事务内原子删除多个任务的全部索引、增量状态与文件夹映射。
func (s *Store) DeleteTasksData(ctx context.Context, taskIDs []string) error {
	if len(taskIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, taskID := range taskIDs {
		if _, err := tx.ExecContext(ctx, `DELETE FROM file_index WHERE task_id = ?`, taskID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_state WHERE task_id = ?`, taskID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_folders WHERE task_id = ?`, taskID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// CountTaskFiles 返回指定任务当前索引的文件总数。
func (s *Store) CountTaskFiles(ctx context.Context, taskID string) (int64, error) {
	var cnt int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM file_index WHERE task_id = ?`, taskID).Scan(&cnt)
	return cnt, err
}

// IterateTaskFiles 按主键分页流式遍历任务文件，峰值内存恒为 O(pageSize)。
func (s *Store) IterateTaskFiles(ctx context.Context, taskID string, pageSize int, fn func(FileRecord) error) error {
	if pageSize <= 0 {
		pageSize = 1000
	}
	var lastSrc string
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := s.fetchFilePage(ctx, `
SELECT task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at
FROM file_index
WHERE task_id = ? AND src_path > ?
ORDER BY src_path ASC
LIMIT ?`, taskID, lastSrc, pageSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		for _, rec := range batch {
			if err := fn(rec); err != nil {
				return err
			}
			lastSrc = rec.SrcPath
		}
		if len(batch) < pageSize {
			return nil
		}
	}
}

// IterateStaleFiles 按主键分页流式遍历 last_seen < scanStart 的缺席记录（供安全 GC 使用）。
func (s *Store) IterateStaleFiles(ctx context.Context, taskID string, scanStart int64, pageSize int, fn func(FileRecord) error) error {
	if pageSize <= 0 {
		pageSize = 1000
	}
	var lastSrc string
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := s.fetchFilePage(ctx, `
SELECT task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at
FROM file_index
WHERE task_id = ? AND last_seen < ? AND src_path > ?
ORDER BY src_path ASC
LIMIT ?`, taskID, scanStart, lastSrc, pageSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		for _, rec := range batch {
			if err := fn(rec); err != nil {
				return err
			}
			lastSrc = rec.SrcPath
		}
		if len(batch) < pageSize {
			return nil
		}
	}
}

// ListFilesByPrefix 返回指定任务下 src_path 位于某目录前缀之下的文件列表（供目录移出/删除清理使用）。
func (s *Store) ListFilesByPrefix(ctx context.Context, taskID, dirPrefix string) ([]FileRecord, error) {
	prefix := strings.TrimRight(dirPrefix, "/")
	if prefix == "" {
		return nil, nil
	}
	low := prefix + "/"
	high := prefix + "0" // ASCII '/' (47) + 1 == '0' (48)，精确区间扫描免 LIKE 通配符转义问题
	return s.fetchFilePage(ctx, `
SELECT task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at
FROM file_index
WHERE task_id = ? AND (src_path = ? OR (src_path >= ? AND src_path < ?))
ORDER BY src_path ASC`, taskID, prefix, low, high)
}

func (s *Store) fetchFilePage(ctx context.Context, query string, args ...any) ([]FileRecord, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []FileRecord
	for rows.Next() {
		var r FileRecord
		if err := rows.Scan(
			&r.TaskID, &r.SrcPath, &r.StrmPath, &r.FileID,
			&r.FileSize, &r.ModTime, &r.LastSeen, &r.MissCount, &r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// SaveHistory 写入扫描历史并自动裁剪保留最近 maxKeep 条。
func (s *Store) SaveHistory(ctx context.Context, h ScanHistory, maxKeep int) (int64, error) {
	if maxKeep <= 0 {
		maxKeep = 500
	}
	dry := 0
	if h.DryRun {
		dry = 1
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO scan_history (
	task_id, task_name, trigger_type, scan_mode, dry_run, status,
	started_at, finished_at, duration_ms, processed, skipped,
	metadata_synced, gc_deleted, gc_dirs_deleted, errors, summary
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		h.TaskID, h.TaskName, h.TriggerType, h.ScanMode, dry, h.Status,
		h.StartedAt, h.FinishedAt, h.DurationMS, h.Processed, h.Skipped,
		h.MetadataSynced, h.GCDeleted, h.GCDirsDeleted, h.Errors, h.Summary,
	)
	if err != nil {
		return 0, err
	}
	id, _ := res.LastInsertId()
	_, _ = s.db.ExecContext(ctx, `
DELETE FROM scan_history WHERE id NOT IN (
	SELECT id FROM scan_history ORDER BY id DESC LIMIT ?
)`, maxKeep)
	return id, nil
}

// ClearHistory 清空全部扫描历史，或在提供 taskID 时仅清空指定任务的执行历史，返回删除条数。
func (s *Store) ClearHistory(ctx context.Context, taskID string) (int64, error) {
	tid := strings.TrimSpace(taskID)
	var (
		res sql.Result
		err error
	)
	if tid != "" {
		res, err = s.db.ExecContext(ctx, `DELETE FROM scan_history WHERE task_id = ?`, tid)
	} else {
		res, err = s.db.ExecContext(ctx, `DELETE FROM scan_history`)
	}
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// ListHistory 分页查询扫描历史（按时间倒序）。
func (s *Store) ListHistory(ctx context.Context, taskID string, page, pageSize int) ([]ScanHistory, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	offset := (page - 1) * pageSize

	var total int64
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(taskID) != "" {
		if err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM scan_history WHERE task_id = ?`, taskID).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.db.QueryContext(ctx, `
SELECT id, task_id, task_name, trigger_type, scan_mode, dry_run, status,
       started_at, finished_at, duration_ms, processed, skipped,
       metadata_synced, gc_deleted, gc_dirs_deleted, errors, summary
FROM scan_history WHERE task_id = ? ORDER BY id DESC LIMIT ? OFFSET ?`, taskID, pageSize, offset)
	} else {
		if err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM scan_history`).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.db.QueryContext(ctx, `
SELECT id, task_id, task_name, trigger_type, scan_mode, dry_run, status,
       started_at, finished_at, duration_ms, processed, skipped,
       metadata_synced, gc_deleted, gc_dirs_deleted, errors, summary
FROM scan_history ORDER BY id DESC LIMIT ? OFFSET ?`, pageSize, offset)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := make([]ScanHistory, 0, pageSize)
	for rows.Next() {
		var h ScanHistory
		var dry int
		if err := rows.Scan(
			&h.ID, &h.TaskID, &h.TaskName, &h.TriggerType, &h.ScanMode, &dry, &h.Status,
			&h.StartedAt, &h.FinishedAt, &h.DurationMS, &h.Processed, &h.Skipped,
			&h.MetadataSynced, &h.GCDeleted, &h.GCDirsDeleted, &h.Errors, &h.Summary,
		); err != nil {
			return nil, 0, err
		}
		h.DryRun = dry != 0
		out = append(out, h)
	}
	return out, total, rows.Err()
}

// LatestHistoryByTask 返回每个任务最近一次扫描历史记录。
func (s *Store) LatestHistoryByTask(ctx context.Context) (map[string]ScanHistory, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT h.id, h.task_id, h.task_name, h.trigger_type, h.scan_mode, h.dry_run, h.status,
       h.started_at, h.finished_at, h.duration_ms, h.processed, h.skipped,
       h.metadata_synced, h.gc_deleted, h.gc_dirs_deleted, h.errors, h.summary
FROM scan_history h
INNER JOIN (
	SELECT task_id, MAX(id) AS max_id FROM scan_history GROUP BY task_id
) latest ON h.id = latest.max_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]ScanHistory)
	for rows.Next() {
		var h ScanHistory
		var dry int
		if err := rows.Scan(
			&h.ID, &h.TaskID, &h.TaskName, &h.TriggerType, &h.ScanMode, &dry, &h.Status,
			&h.StartedAt, &h.FinishedAt, &h.DurationMS, &h.Processed, &h.Skipped,
			&h.MetadataSynced, &h.GCDeleted, &h.GCDirsDeleted, &h.Errors, &h.Summary,
		); err != nil {
			return nil, err
		}
		h.DryRun = dry != 0
		out[h.TaskID] = h
	}
	return out, rows.Err()
}

// GetGDriveState 读取指定任务的 GDrive 增量游标状态。
func (s *Store) GetGDriveState(ctx context.Context, taskID string) (*GDriveState, error) {
	var st GDriveState
	err := s.db.QueryRowContext(ctx, `
SELECT task_id, drive_id, folder_id, change_token, last_full_scan, last_incr_scan
FROM gdrive_state WHERE task_id = ?`, taskID).Scan(
		&st.TaskID, &st.DriveID, &st.FolderID, &st.ChangeToken, &st.LastFullScan, &st.LastIncrScan,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &st, nil
}

// SaveGDriveState 持久化指定任务的 GDrive 增量状态。
func (s *Store) SaveGDriveState(ctx context.Context, st GDriveState) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO gdrive_state (task_id, drive_id, folder_id, change_token, last_full_scan, last_incr_scan)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(task_id) DO UPDATE SET
	drive_id       = excluded.drive_id,
	folder_id      = excluded.folder_id,
	change_token   = excluded.change_token,
	last_full_scan = CASE WHEN excluded.last_full_scan > 0 THEN excluded.last_full_scan ELSE gdrive_state.last_full_scan END,
	last_incr_scan = CASE WHEN excluded.last_incr_scan > 0 THEN excluded.last_incr_scan ELSE gdrive_state.last_incr_scan END`,
		st.TaskID, st.DriveID, st.FolderID, st.ChangeToken, st.LastFullScan, st.LastIncrScan,
	)
	return err
}

// ClearGDriveState 清空指定任务的 GDrive 增量游标与文件夹映射（强制下次全量重扫）。
func (s *Store) ClearGDriveState(ctx context.Context, taskID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_state WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_folders WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	return tx.Commit()
}

// ReplaceGDriveFolders 在全量扫描无列举错误后原子替换指定任务的文件夹路径映射。
func (s *Store) ReplaceGDriveFolders(ctx context.Context, taskID string, folders map[string]string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_folders WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	if len(folders) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO gdrive_folders (task_id, folder_id, rel_path) VALUES (?, ?, ?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for fid, rel := range folders {
			rel = strings.Trim(rel, "/")
			if strings.TrimSpace(fid) == "" || rel == "" {
				continue
			}
			if _, err := stmt.ExecContext(ctx, taskID, fid, rel); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// UpsertGDriveFolders 批量插入或更新指定任务的文件夹路径映射。
func (s *Store) UpsertGDriveFolders(ctx context.Context, taskID string, folders map[string]string) error {
	if len(folders) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO gdrive_folders (task_id, folder_id, rel_path)
VALUES (?, ?, ?)
ON CONFLICT(task_id, folder_id) DO UPDATE SET rel_path = excluded.rel_path`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for fid, rel := range folders {
		rel = strings.Trim(rel, "/")
		if strings.TrimSpace(fid) == "" || rel == "" {
			continue
		}
		if _, err := stmt.ExecContext(ctx, taskID, fid, rel); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetGDriveFolder 按 (taskID, folderID) 查询已记录的相对目录路径。
func (s *Store) GetGDriveFolder(ctx context.Context, taskID, folderID string) (string, bool, error) {
	if strings.TrimSpace(folderID) == "" {
		return "", false, nil
	}
	var rel string
	err := s.db.QueryRowContext(ctx, `
SELECT rel_path FROM gdrive_folders WHERE task_id = ? AND folder_id = ?`, taskID, folderID).Scan(&rel)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return rel, true, nil
}

// DeleteGDriveFolderSubtree 删除指定文件夹及其全部子目录前缀映射。
func (s *Store) DeleteGDriveFolderSubtree(ctx context.Context, taskID, folderID, relPrefix string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if strings.TrimSpace(folderID) != "" {
		if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_folders WHERE task_id = ? AND folder_id = ?`, taskID, folderID); err != nil {
			return err
		}
	}
	prefix := strings.Trim(relPrefix, "/")
	if prefix != "" {
		low := prefix + "/"
		high := prefix + "0"
		if _, err := tx.ExecContext(ctx, `
DELETE FROM gdrive_folders WHERE task_id = ? AND (rel_path = ? OR (rel_path >= ? AND rel_path < ?))`,
			taskID, prefix, low, high); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetStats 返回索引总数、各任务条数与数据库磁盘占用。
func (s *Store) GetStats(ctx context.Context) (*StoreStats, error) {
	stats := &StoreStats{TaskCounts: make(map[string]int64)}
	rows, err := s.db.QueryContext(ctx, `SELECT task_id, COUNT(*) FROM file_index GROUP BY task_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var tid string
		var cnt int64
		if err := rows.Scan(&tid, &cnt); err != nil {
			return nil, err
		}
		stats.TaskCounts[tid] = cnt
		stats.TotalFiles += cnt
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if fi, err := os.Stat(s.dbPath); err == nil {
		stats.DBBytes = fi.Size()
	}
	return stats, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanFileRow(row rowScanner) (*FileRecord, error) {
	var r FileRecord
	if err := row.Scan(
		&r.TaskID, &r.SrcPath, &r.StrmPath, &r.FileID,
		&r.FileSize, &r.ModTime, &r.LastSeen, &r.MissCount, &r.UpdatedAt,
	); err != nil {
		return nil, err
	}
	return &r, nil
}
