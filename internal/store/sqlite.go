package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
	_ "modernc.org/sqlite"
)

var pathKeyFolderPool = sync.Pool{
	New: func() any {
		c := cases.Fold()
		return &c
	},
}

// NormalizePathKey 生成全局统一的 Unicode NFC + 完整 Unicode Case Folding（cases.Fold）规范碰撞键，
// 等价折叠 ASCII 大小写、非 ASCII 大小写（Ä/ä）、NFD/NFC 及 Σ/ς、ﬀ/ff、ß/SS 等多字符折叠碰撞。
func NormalizePathKey(p string) string {
	if p == "" {
		return ""
	}
	asciiOnly := true
	hasUpper := false
	for i := 0; i < len(p); i++ {
		b := p[i]
		if b >= 0x80 {
			asciiOnly = false
			break
		}
		if b >= 'A' && b <= 'Z' {
			hasUpper = true
		}
	}
	if asciiOnly {
		if !hasUpper {
			return p
		}
		return strings.ToLower(p)
	}
	c := pathKeyFolderPool.Get().(*cases.Caser)
	folded := norm.NFC.String(c.String(norm.NFC.String(p)))
	pathKeyFolderPool.Put(c)
	return folded
}

const strmKeyHashPrefix = "h1:"

// StrmKeyHash 对规范化路径键（Unicode NFC + Case Folding）计算紧凑 128-bit 哈希（"h1:" + 22 字符 base64url = 25 字节），
// 显著压缩 file_index.strm_key 列与 idx_file_index_task_strm_key B-tree 索引体积（~75% 空间节省）；
// 所有查询路径仍以精确 NormalizePathKey 二次校验，杜绝任何理论哈希碰撞风险。
func StrmKeyHash(p string) string {
	normKey := NormalizePathKey(p)
	if normKey == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(normKey))
	return strmKeyHashPrefix + base64.RawURLEncoding.EncodeToString(sum[:16])
}

const (
	// CurrentSchemaVersion 标识当前插件支持与自动迁移到的 SQLite 模式版本（v3：紧凑 strm_key 哈希 + 去除冗余 idx_file_index_task_strm）。
	CurrentSchemaVersion = 3

	GCStatusActive   = "active"
	GCStatusDeleting = "deleting"

	MetaScopeFile = "file"
	MetaScopeDir  = "dir"

	MetaStatusPending  = "pending"
	MetaStatusSynced   = "synced"
	MetaStatusFailed   = "failed"
	MetaStatusDeleting = "deleting"
)

// FileRecord 表示已索引的一个源文件及其生成的 .strm 映射状态。
type FileRecord struct {
	RecordID    int64  `json:"record_id,omitempty"`
	TaskID      string `json:"task_id"`
	SrcPath     string `json:"src_path"`
	StrmPath    string `json:"strm_path"`
	FileID      string `json:"file_id,omitempty"`
	FileSize    int64  `json:"file_size"`
	ModTime     int64  `json:"mod_time"`
	LastSeen    int64  `json:"last_seen"`
	MissCount   int    `json:"miss_count"`
	UpdatedAt   int64  `json:"updated_at"`
	SeenRev     int64  `json:"seen_rev,omitempty"`
	StrmSize    int64  `json:"strm_size,omitempty"`
	StrmMtimeNS int64  `json:"strm_mtime_ns,omitempty"`
	ContentHash uint64 `json:"content_hash,omitempty"`
	GCStatus    string `json:"gc_status,omitempty"`
	GCError     string `json:"gc_error,omitempty"`
}

// Tombstone 记录被显式删除文件的身份指纹与本地单调版本，防止旧扫描或 FUSE 过期缓存复活已删记录。
type Tombstone struct {
	TaskID        string `json:"task_id"`
	SrcPath       string `json:"src_path"`
	SourceType    string `json:"source_type"` // local | gdrive
	DeletedRev    int64  `json:"deleted_rev"`
	DeletedAt     int64  `json:"deleted_at"`
	ProviderToken string `json:"provider_token,omitempty"` // 严格不透明的 GDrive 游标，不参与大小比较
	FileID        string `json:"file_id,omitempty"`
	FileSize      int64  `json:"file_size"`
	ModTime       int64  `json:"mod_time"`
}

// MetadataRecord 独立追踪伴生元数据文件（字幕/NFO/海报）的归属与同步/清理状态，绝不污染视频主索引。
type MetadataRecord struct {
	RecordID     int64  `json:"record_id,omitempty"`
	TaskID       string `json:"task_id"`
	RelPath      string `json:"rel_path"`
	DstPath      string `json:"dst_path"`
	FileID       string `json:"file_id,omitempty"`
	Scope        string `json:"scope"` // file | dir
	OwnerRelPath string `json:"owner_rel_path,omitempty"`
	OwnerFileID  string `json:"owner_file_id,omitempty"`
	SrcSize      int64  `json:"src_size"`
	SrcModTime   int64  `json:"src_mod_time"`
	DstSize      int64  `json:"dst_size"`
	DstMtimeNS   int64  `json:"dst_mtime_ns"`
	ContentHash  uint64 `json:"content_hash,omitempty"`
	Status       string `json:"status"` // pending | synced | failed | deleting
	Attempt      int    `json:"attempt"`
	LastError    string `json:"last_error,omitempty"`
	SeenRev      int64  `json:"seen_rev,omitempty"`
	UpdatedAt    int64  `json:"updated_at"`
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

// Store 封装纯 Go SQLite WAL 状态库：读写连接池分离、有界内存预算、原子 v1→v2 迁移与多行批量事务。
type Store struct {
	db     *sql.DB // 单写连接池（MaxOpenConns=1）
	readDB *sql.DB // 并发只读连接池（query_only=ON，受 512MB 预算限制）
	dbPath string
}

// Open 打开或创建 SQLite WAL 状态库；单连接独占完成版本校验、备份与原子迁移后，再启动只读连接池。
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("store: dbPath 不能为空")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("store: 创建数据库目录失败: %w", err)
	}

	writeDSN := dbPath + "?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-8000)&_pragma=mmap_size(33554432)&_pragma=foreign_keys(ON)"
	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, fmt.Errorf("store: 打开 SQLite 写连接失败: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)

	s := &Store{db: writeDB, dbPath: dbPath}
	if err := s.migrate(ctx); err != nil {
		_ = writeDB.Close()
		return nil, err
	}

	readConns := min(4, max(2, runtime.NumCPU()))
	readDSN := dbPath + "?_pragma=query_only(ON)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-8000)&_pragma=mmap_size(33554432)"
	readDB, err := sql.Open("sqlite", readDSN)
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: 打开 SQLite 读连接池失败: %w", err)
	}
	readDB.SetMaxOpenConns(readConns)
	readDB.SetMaxIdleConns(readConns)
	s.readDB = readDB
	return s, nil
}

func (s *Store) reader() *sql.DB {
	if s.readDB != nil {
		return s.readDB
	}
	return s.db
}

const commonTablesDDL = `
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

CREATE TABLE IF NOT EXISTS task_revisions (
	task_id     TEXT PRIMARY KEY,
	current_rev INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS file_tombstones (
	task_id        TEXT NOT NULL,
	src_path       TEXT NOT NULL,
	source_type    TEXT NOT NULL DEFAULT 'local',
	deleted_rev    INTEGER NOT NULL DEFAULT 0,
	deleted_at     INTEGER NOT NULL DEFAULT 0,
	provider_token TEXT NOT NULL DEFAULT '',
	file_id        TEXT NOT NULL DEFAULT '',
	file_size      INTEGER NOT NULL DEFAULT 0,
	mod_time       INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (task_id, src_path)
);

CREATE TABLE IF NOT EXISTS metadata_index (
	record_id      INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id        TEXT NOT NULL,
	rel_path       TEXT NOT NULL,
	dst_path       TEXT NOT NULL,
	file_id        TEXT NOT NULL DEFAULT '',
	scope          TEXT NOT NULL DEFAULT 'file',
	owner_rel_path TEXT NOT NULL DEFAULT '',
	owner_file_id  TEXT NOT NULL DEFAULT '',
	src_size       INTEGER NOT NULL DEFAULT 0,
	src_mod_time   INTEGER NOT NULL DEFAULT 0,
	dst_size       INTEGER NOT NULL DEFAULT 0,
	dst_mtime_ns   INTEGER NOT NULL DEFAULT 0,
	content_hash   INTEGER NOT NULL DEFAULT 0,
	status         TEXT NOT NULL DEFAULT 'synced',
	attempt        INTEGER NOT NULL DEFAULT 0,
	last_error     TEXT NOT NULL DEFAULT '',
	seen_rev       INTEGER NOT NULL DEFAULT 0,
	updated_at     INTEGER NOT NULL DEFAULT 0,
	UNIQUE (task_id, rel_path)
);
DROP INDEX IF EXISTS idx_metadata_index_task_owner;
CREATE INDEX IF NOT EXISTS idx_metadata_index_task_owner_rel ON metadata_index (task_id, owner_rel_path) WHERE scope = 'file';
CREATE INDEX IF NOT EXISTS idx_metadata_index_task_owner_fid ON metadata_index (task_id, owner_file_id) WHERE scope = 'file';
CREATE INDEX IF NOT EXISTS idx_metadata_index_task_dst       ON metadata_index (task_id, dst_path);
CREATE INDEX IF NOT EXISTS idx_metadata_index_task_rid       ON metadata_index (task_id, record_id);
CREATE INDEX IF NOT EXISTS idx_metadata_index_task_deleting  ON metadata_index (task_id, record_id) WHERE status = 'deleting';
`

const fileIndexV2DDL = `
CREATE TABLE IF NOT EXISTS file_index (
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
CREATE INDEX IF NOT EXISTS idx_file_index_task_rid      ON file_index (task_id, record_id);
CREATE INDEX IF NOT EXISTS idx_file_index_task_fileid   ON file_index (task_id, file_id);
CREATE INDEX IF NOT EXISTS idx_file_index_task_strm_key ON file_index (task_id, strm_key) WHERE gc_status = 'active';
CREATE INDEX IF NOT EXISTS idx_file_index_task_deleting ON file_index (task_id, record_id) WHERE gc_status = 'deleting';
`

func (s *Store) ensureFileIndexStrmKey(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(file_index)`)
	if err != nil {
		return err
	}
	hasCol := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if sErr := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); sErr != nil {
			_ = rows.Close()
			return sErr
		}
		if name == "strm_key" {
			hasCol = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	// O(1) 快速路径：若 v3 列与紧凑局部索引均已齐备且冗余旧索引不存在，跳过全表回填扫描
	if hasCol {
		var hasKeyIdx, hasOldIdx int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_file_index_task_strm_key'`).Scan(&hasKeyIdx); err == nil && hasKeyIdx == 1 {
			if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('idx_file_index_task_strm', 'idx_file_index_task_strm_ci')`).Scan(&hasOldIdx); err == nil && hasOldIdx == 0 {
				return nil
			}
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: 开启 strm_key 补齐事务失败: %w", err)
	}
	defer tx.Rollback()
	if !hasCol {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE file_index ADD COLUMN strm_key TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("store: 追加 strm_key 列失败: %w", err)
		}
	}
	if err := backfillStrmKeys(ctx, tx); err != nil {
		return err
	}
	const ensureIdx = `
DROP INDEX IF EXISTS idx_file_index_task_strm_ci;
DROP INDEX IF EXISTS idx_file_index_task_strm;
CREATE INDEX IF NOT EXISTS idx_file_index_task_strm_key ON file_index (task_id, strm_key) WHERE gc_status = 'active';
`
	if _, err := tx.ExecContext(ctx, ensureIdx); err != nil {
		return fmt.Errorf("store: 创建 strm_key 局部索引失败: %w", err)
	}
	return tx.Commit()
}

// SlowMigrationRowThreshold 标识需要后台异步迁移以规避宿主 5 秒 Init 握手的存量 file_index 行数阈值（测试可覆写）。
var SlowMigrationRowThreshold = 5000

// NeedsSlowMigration 以只读单连接在毫秒级判断存量库是否需要耗时的表重建/大批量回填迁移（>5000 行），
// 同时在 Init 握手期立即拒绝 user_version 高于插件支持版本的降级启动。
func NeedsSlowMigration(ctx context.Context, dbPath string) (bool, error) {
	if strings.TrimSpace(dbPath) == "" {
		return false, errors.New("store: dbPath 不能为空")
	}
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	roDSN := dbPath + "?_pragma=query_only(ON)&_pragma=busy_timeout(2000)"
	db, err := sql.Open("sqlite", roDSN)
	if err != nil {
		return false, fmt.Errorf("store: 只读探测数据库版本失败: %w", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	var userVer int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVer); err != nil {
		return false, fmt.Errorf("store: 读取 user_version 失败: %w", err)
	}
	if userVer > CurrentSchemaVersion {
		return false, fmt.Errorf("store: 数据库版本 (v%d) 高于当前插件支持版本 (v%d)，已拒绝降级启动以保护数据", userVer, CurrentSchemaVersion)
	}
	if userVer == CurrentSchemaVersion {
		return false, nil
	}
	var tbl string
	err = db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='file_index'`).Scan(&tbl)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: 探测 file_index 表失败: %w", err)
	}
	threshold := SlowMigrationRowThreshold
	if threshold < 0 {
		threshold = 0
	}
	var cnt int
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT 1 FROM file_index LIMIT %d)`, threshold+1)).Scan(&cnt); err != nil {
		return false, fmt.Errorf("store: 探测 file_index 规模失败: %w", err)
	}
	return cnt > threshold, nil
}

type sqlQueryExecer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

func backfillStrmKeys(ctx context.Context, qe sqlQueryExecer) error {
	updStmt, err := qe.PrepareContext(ctx, `UPDATE file_index SET strm_key = ? WHERE record_id = ?`)
	if err != nil {
		return fmt.Errorf("store: 预编译回填 strm_key 语句失败: %w", err)
	}
	defer updStmt.Close()

	type pair struct {
		rid  int64
		path string
	}
	var lastRID int64
	for {
		rows, err := qe.QueryContext(ctx, `
SELECT record_id, strm_path FROM file_index
WHERE record_id > ? AND strm_path != '' AND (strm_key = '' OR strm_key NOT LIKE 'h1:%')
ORDER BY record_id ASC
LIMIT 2000`, lastRID)
		if err != nil {
			return fmt.Errorf("store: 扫描待回填 strm_key 失败: %w", err)
		}
		var batch []pair
		for rows.Next() {
			var p pair
			if sErr := rows.Scan(&p.rid, &p.path); sErr != nil {
				_ = rows.Close()
				return sErr
			}
			batch = append(batch, p)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
		if len(batch) == 0 {
			return nil
		}
		for _, p := range batch {
			if _, err := updStmt.ExecContext(ctx, StrmKeyHash(p.path), p.rid); err != nil {
				return fmt.Errorf("store: 回填 strm_key 失败: %w", err)
			}
			lastRID = p.rid
		}
	}
}

func (s *Store) migrate(ctx context.Context) error {
	var userVer int
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVer); err != nil {
		return fmt.Errorf("store: 读取 user_version 失败: %w", err)
	}
	if userVer > CurrentSchemaVersion {
		return fmt.Errorf("store: 数据库版本 (v%d) 高于当前插件支持版本 (v%d)，已拒绝降级启动以保护数据", userVer, CurrentSchemaVersion)
	}
	if userVer == CurrentSchemaVersion {
		// 确保幂等增量列与局部索引存在（不触碰表数据）
		if _, err := s.db.ExecContext(ctx, commonTablesDDL); err != nil {
			return fmt.Errorf("store: 校验表结构失败: %w", err)
		}
		if err := s.ensureFileIndexStrmKey(ctx); err != nil {
			return err
		}
		return nil
	}
	if userVer == 2 {
		// v2 -> v3 原地原子升级：移除冗余 idx_file_index_task_strm 并将 strm_key 压缩为 128-bit 紧凑哈希
		if _, err := s.db.ExecContext(ctx, commonTablesDDL); err != nil {
			return fmt.Errorf("store: v2->v3 校验公共表失败: %w", err)
		}
		if err := s.migrateV2ToV3(ctx); err != nil {
			return err
		}
		return nil
	}

	// 检查是否存在存量 v1 file_index 表
	var existingName string
	err := s.db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='file_index'`).Scan(&existingName)
	hasLegacyFileIndex := err == nil && existingName == "file_index"
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store: 检查存量表结构失败: %w", err)
	}

	if hasLegacyFileIndex {
		return s.migrateV1ToV2(ctx)
	}

	// 全新数据库直接初始化 v2 结构
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: 开启初始化事务失败: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, fileIndexV2DDL+commonTablesDDL); err != nil {
		return fmt.Errorf("store: 初始化 v2 表结构失败: %w", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, CurrentSchemaVersion)); err != nil {
		return fmt.Errorf("store: 写入 user_version 失败: %w", err)
	}
	return tx.Commit()
}

// migrateV2ToV3 在单事务内将 v2 数据库原地升级到 v3：删除冗余路径索引并将 strm_key 压缩为紧凑哈希。
func (s *Store) migrateV2ToV3(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(file_index)`)
	if err != nil {
		return err
	}
	hasCol := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if sErr := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); sErr != nil {
			_ = rows.Close()
			return sErr
		}
		if name == "strm_key" {
			hasCol = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: 开启 v2->v3 迁移事务失败: %w", err)
	}
	defer tx.Rollback()

	if !hasCol {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE file_index ADD COLUMN strm_key TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("store: v2->v3 追加 strm_key 列失败: %w", err)
		}
	}
	// 先删除旧索引再批量改写 strm_key，避免改写期间反复更新旧长路径 B-tree 索引
	if _, err := tx.ExecContext(ctx, `
DROP INDEX IF EXISTS idx_file_index_task_strm_ci;
DROP INDEX IF EXISTS idx_file_index_task_strm;
DROP INDEX IF EXISTS idx_file_index_task_strm_key;
`); err != nil {
		return fmt.Errorf("store: v2->v3 清理旧索引失败: %w", err)
	}
	if err := backfillStrmKeys(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_file_index_task_strm_key ON file_index (task_id, strm_key) WHERE gc_status = 'active'`); err != nil {
		return fmt.Errorf("store: v2->v3 创建紧凑 strm_key 索引失败: %w", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, CurrentSchemaVersion)); err != nil {
		return fmt.Errorf("store: v2->v3 更新 user_version 失败: %w", err)
	}
	return tx.Commit()
}

// migrateV1ToV2 在单连接独占阶段执行 WAL 一致性备份、完整性校验、双 fsync 与原子表重建迁移。
func (s *Store) migrateV1ToV2(ctx context.Context) error {
	// 1. WAL checkpoint(TRUNCATE) 确保 WAL 帧完全刷入主库
	var busy, logFrames, checkpointed int
	if err := s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("store: 迁移前 WAL checkpoint 失败: %w", err)
	}
	if busy != 0 || checkpointed < logFrames {
		return fmt.Errorf("store: 迁移前 WAL checkpoint 未完成 (busy=%d log=%d checkpointed=%d)", busy, logFrames, checkpointed)
	}

	// 2. 使用 VACUUM INTO 生成自包含、合入 WAL 的单一一致性备份文件
	bakPath := s.dbPath + ".v1.bak"
	bakTmp := bakPath + ".tmp"
	_ = os.Remove(bakTmp)
	escapedBakTmp := strings.ReplaceAll(bakTmp, `'`, `''`)
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(`VACUUM INTO '%s'`, escapedBakTmp)); err != nil {
		_ = os.Remove(bakTmp)
		return fmt.Errorf("store: 生成迁移前一致性备份失败: %w", err)
	}

	// 3. 在单独打开的连接上对备份文件执行 quick_check 完整性校验
	if err := verifySQLiteBackup(ctx, bakTmp); err != nil {
		_ = os.Remove(bakTmp)
		return fmt.Errorf("store: 迁移前备份完整性校验失败: %w", err)
	}

	// 4. fsync 备份文件 -> 原子 Rename -> fsync 父目录
	if err := fsyncFile(bakTmp); err != nil {
		_ = os.Remove(bakTmp)
		return fmt.Errorf("store: 刷盘备份文件失败: %w", err)
	}
	if err := os.Rename(bakTmp, bakPath); err != nil {
		_ = os.Remove(bakTmp)
		return fmt.Errorf("store: 原子落盘备份文件失败: %w", err)
	}
	if err := fsyncDir(filepath.Dir(bakPath)); err != nil {
		return fmt.Errorf("store: 刷盘备份目录失败: %w", err)
	}

	// 5. 单事务 BEGIN IMMEDIATE 原子重建 file_index 并逐项硬校验
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: 获取独占迁移连接失败: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("store: 开启迁移独占事务失败: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	const createV2Tmp = `
CREATE TABLE file_index_v2 (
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
);`
	if _, err := conn.ExecContext(ctx, createV2Tmp); err != nil {
		return fmt.Errorf("store: 创建 file_index_v2 失败: %w", err)
	}

	// 1:1 完整保留现有全部 9 列，按稳定顺序分配 record_id
	const copySQL = `
INSERT INTO file_index_v2 (
	task_id, src_path, strm_path, strm_key, file_id, file_size,
	mod_time, last_seen, miss_count, updated_at,
	seen_rev, strm_size, strm_mtime_ns, content_hash, gc_status, gc_error
)
SELECT
	task_id, src_path, strm_path, '', file_id, file_size,
	mod_time, last_seen, miss_count, updated_at,
	0, 0, 0, 0, 'active', ''
FROM file_index
ORDER BY task_id ASC, src_path ASC;`
	if _, err := conn.ExecContext(ctx, copySQL); err != nil {
		return fmt.Errorf("store: 拷贝 file_index 数据失败: %w", err)
	}

	// 同事务硬校验：总行数、唯一键计数、非空 file_id 数、文件体积总和必须 100% 一致
	type tableCheck struct {
		rows       int64
		uniqKeys   int64
		nonEmptyID int64
		sumSize    int64
	}
	queryCheck := func(tbl string) (tableCheck, error) {
		var tc tableCheck
		q := fmt.Sprintf(`
SELECT
	COUNT(*),
	COUNT(DISTINCT task_id || char(0) || src_path),
	COALESCE(SUM(CASE WHEN file_id != '' THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(file_size), 0)
FROM %s`, tbl)
		err := conn.QueryRowContext(ctx, q).Scan(&tc.rows, &tc.uniqKeys, &tc.nonEmptyID, &tc.sumSize)
		return tc, err
	}
	oldCheck, err := queryCheck("file_index")
	if err != nil {
		return fmt.Errorf("store: 校验旧表统计失败: %w", err)
	}
	newCheck, err := queryCheck("file_index_v2")
	if err != nil {
		return fmt.Errorf("store: 校验新表统计失败: %w", err)
	}
	if oldCheck != newCheck {
		return fmt.Errorf("store: 迁移数据校验不一致，已回滚 (old=%+v new=%+v)", oldCheck, newCheck)
	}

	const swapAndIndex = `
DROP TABLE file_index;
ALTER TABLE file_index_v2 RENAME TO file_index;
`
	if _, err := conn.ExecContext(ctx, swapAndIndex); err != nil {
		return fmt.Errorf("store: 切换表名失败: %w", err)
	}
	if err := backfillStrmKeys(ctx, conn); err != nil {
		return err
	}
	const rebuildV2Indexes = `
CREATE INDEX IF NOT EXISTS idx_file_index_task_rid      ON file_index (task_id, record_id);
CREATE INDEX IF NOT EXISTS idx_file_index_task_fileid   ON file_index (task_id, file_id);
CREATE INDEX IF NOT EXISTS idx_file_index_task_strm_key ON file_index (task_id, strm_key) WHERE gc_status = 'active';
CREATE INDEX IF NOT EXISTS idx_file_index_task_deleting ON file_index (task_id, record_id) WHERE gc_status = 'deleting';
`
	if _, err := conn.ExecContext(ctx, rebuildV2Indexes+commonTablesDDL); err != nil {
		return fmt.Errorf("store: 重建索引失败: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `
INSERT OR IGNORE INTO task_revisions (task_id, current_rev)
SELECT DISTINCT task_id, 0 FROM file_index`); err != nil {
		return fmt.Errorf("store: 初始化存量任务 revision 失败: %w", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, CurrentSchemaVersion)); err != nil {
		return fmt.Errorf("store: 更新 user_version 失败: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return fmt.Errorf("store: 提交迁移事务失败: %w", err)
	}
	committed = true
	return nil
}

func verifySQLiteBackup(ctx context.Context, path string) error {
	dsn := path + "?_pragma=query_only(ON)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var result string
	if err := db.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&result); err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(result), "ok") {
		return fmt.Errorf("quick_check 返回异常: %s", result)
	}
	return nil
}

func fsyncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// Close 关闭读写数据库连接池（保持底层 *sql.DB 句柄非 nil，确保关闭后的调用返回标准 sql: database is closed 错误而非空指针）。
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	var firstErr error
	if s.readDB != nil {
		if err := s.readDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PurgeAll 清空全部插件索引、历史、版本、墓碑与伴生记录（供 plugin.data.reset Hook 调用）。
func (s *Store) PurgeAll(ctx context.Context) error {
	if s == nil || s.db == nil {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, tbl := range []string{
		"file_index", "scan_history", "gdrive_state", "gdrive_folders",
		"task_revisions", "file_tombstones", "metadata_index",
	} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+tbl); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// NextTaskRevision 在单事务内原子递增并返回该任务的单调 revision（绝不依赖系统时钟）。
func (s *Store) NextTaskRevision(ctx context.Context, taskID string) (int64, error) {
	var rev int64
	err := s.db.QueryRowContext(ctx, `
INSERT INTO task_revisions (task_id, current_rev)
VALUES (?, 1)
ON CONFLICT(task_id) DO UPDATE SET current_rev = current_rev + 1
RETURNING current_rev`, taskID).Scan(&rev)
	return rev, err
}

// GetTaskRevision 查询指定任务当前已分配的最大 revision（不存在时返回 0）。
func (s *Store) GetTaskRevision(ctx context.Context, taskID string) (int64, error) {
	var rev int64
	err := s.reader().QueryRowContext(ctx, `SELECT current_rev FROM task_revisions WHERE task_id = ?`, taskID).Scan(&rev)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return rev, err
}

const fileSelectCols = `record_id, task_id, src_path, strm_path, file_id, file_size, mod_time, last_seen, miss_count, updated_at, seen_rev, strm_size, strm_mtime_ns, content_hash, gc_status, gc_error`

// GetFile 按 (taskID, srcPath) 查询单条索引记录，不存在时返回 (nil, nil)。
func (s *Store) GetFile(ctx context.Context, taskID, srcPath string) (*FileRecord, error) {
	row := s.reader().QueryRowContext(ctx, `SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND src_path = ?`, taskID, srcPath)
	rec, err := scanFileRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return rec, err
}

// GetFilesBySrcPaths 批量查询多个 src_path 的索引记录（走只读连接池，显著降低热路径查询次数）。
func (s *Store) GetFilesBySrcPaths(ctx context.Context, taskID string, srcPaths []string) (map[string]FileRecord, error) {
	out := make(map[string]FileRecord, len(srcPaths))
	if len(srcPaths) == 0 {
		return out, nil
	}
	const chunk = 500
	for off := 0; off < len(srcPaths); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(len(fileSelectCols) + 64 + len(part)*2)
		sb.WriteString("SELECT ")
		sb.WriteString(fileSelectCols)
		sb.WriteString(" FROM file_index WHERE task_id = ? AND src_path IN (")
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		rows, err := s.reader().QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, sErr := scanFileRow(rows)
			if sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			out[rec.SrcPath] = *rec
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// GetFileByID 按 (taskID, fileID) 查询 GDrive 文件索引记录。
func (s *Store) GetFileByID(ctx context.Context, taskID, fileID string) (*FileRecord, error) {
	if strings.TrimSpace(fileID) == "" {
		return nil, nil
	}
	row := s.reader().QueryRowContext(ctx, `SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND file_id = ? LIMIT 1`, taskID, fileID)
	rec, err := scanFileRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return rec, err
}

// BatchUpsertFiles 在单个事务内复用意图预编译语句批量插入或更新文件索引（附带 seen_rev 防旧覆盖守卫并重置 gc_status='active'）。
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
INSERT INTO file_index (
	task_id, src_path, strm_path, strm_key, file_id, file_size, mod_time, last_seen,
	miss_count, updated_at, seen_rev, strm_size, strm_mtime_ns, content_hash, gc_status, gc_error
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, 'active', '')
ON CONFLICT(task_id, src_path) DO UPDATE SET
	strm_path     = excluded.strm_path,
	strm_key      = excluded.strm_key,
	file_id       = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_index.file_id END,
	file_size     = excluded.file_size,
	mod_time      = excluded.mod_time,
	last_seen     = excluded.last_seen,
	miss_count    = 0,
	updated_at    = excluded.updated_at,
	seen_rev      = CASE WHEN excluded.seen_rev > file_index.seen_rev THEN excluded.seen_rev ELSE file_index.seen_rev END,
	strm_size     = CASE WHEN excluded.strm_size > 0 THEN excluded.strm_size ELSE file_index.strm_size END,
	strm_mtime_ns = CASE WHEN excluded.strm_mtime_ns > 0 THEN excluded.strm_mtime_ns ELSE file_index.strm_mtime_ns END,
	content_hash  = CASE WHEN excluded.content_hash != 0 THEN excluded.content_hash ELSE file_index.content_hash END,
	gc_status     = 'active',
	gc_error      = ''
WHERE file_index.seen_rev <= excluded.seen_rev`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range records {
		upd := r.UpdatedAt
		if upd == 0 {
			upd = now
		}
		if _, err := stmt.ExecContext(ctx,
			r.TaskID, r.SrcPath, r.StrmPath, StrmKeyHash(r.StrmPath), r.FileID, r.FileSize, r.ModTime, r.LastSeen,
			upd, r.SeenRev, r.StrmSize, r.StrmMtimeNS, int64(r.ContentHash),
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchUpsertFilesSafeWithTombstone 在单事务内跳过已被更高 revision 删除（file_tombstones.deleted_rev > seen_rev）的路径并批量写库。
func (s *Store) BatchUpsertFilesSafeWithTombstone(ctx context.Context, records []FileRecord) error {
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
INSERT INTO file_index (
	task_id, src_path, strm_path, strm_key, file_id, file_size, mod_time, last_seen,
	miss_count, updated_at, seen_rev, strm_size, strm_mtime_ns, content_hash, gc_status, gc_error
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, 'active', ''
WHERE NOT EXISTS (
	SELECT 1 FROM file_tombstones t
	WHERE t.task_id = ? AND t.src_path = ? AND t.deleted_rev > ?
)
ON CONFLICT(task_id, src_path) DO UPDATE SET
	strm_path     = excluded.strm_path,
	strm_key      = excluded.strm_key,
	file_id       = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_index.file_id END,
	file_size     = excluded.file_size,
	mod_time      = excluded.mod_time,
	last_seen     = excluded.last_seen,
	miss_count    = 0,
	updated_at    = excluded.updated_at,
	seen_rev      = CASE WHEN excluded.seen_rev > file_index.seen_rev THEN excluded.seen_rev ELSE file_index.seen_rev END,
	strm_size     = CASE WHEN excluded.strm_size > 0 THEN excluded.strm_size ELSE file_index.strm_size END,
	strm_mtime_ns = CASE WHEN excluded.strm_mtime_ns > 0 THEN excluded.strm_mtime_ns ELSE file_index.strm_mtime_ns END,
	content_hash  = CASE WHEN excluded.content_hash != 0 THEN excluded.content_hash ELSE file_index.content_hash END,
	gc_status     = 'active',
	gc_error      = ''
WHERE file_index.seen_rev <= excluded.seen_rev`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range records {
		upd := r.UpdatedAt
		if upd == 0 {
			upd = now
		}
		if _, err := stmt.ExecContext(ctx,
			r.TaskID, r.SrcPath, r.StrmPath, StrmKeyHash(r.StrmPath), r.FileID, r.FileSize, r.ModTime, r.LastSeen,
			upd, r.SeenRev, r.StrmSize, r.StrmMtimeNS, int64(r.ContentHash),
			r.TaskID, r.SrcPath, r.SeenRev,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchTouchLastSeen 在单个事务内批量刷新未变更文件的 last_seen 并重置 miss_count=0（保留兼容，稳态全量扫描改由 SeenTracker 免写）。
func (s *Store) BatchTouchLastSeen(ctx context.Context, taskID string, srcPaths []string, lastSeen int64) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const chunk = 400
	for off := 0; off < len(srcPaths); off += chunk {
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(96 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET last_seen = ?, miss_count = 0 WHERE task_id = ? AND src_path IN (`)
		args := make([]any, 0, len(part)+2)
		args = append(args, lastSeen, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchResetMissByRecordIDs 仅对 miss_count > 0 但本轮重新出现的记录清零 miss_count（稳态未变且 miss_count==0 零写盘）。
func (s *Store) BatchResetMissByRecordIDs(ctx context.Context, taskID string, recordIDs []int64) error {
	if len(recordIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const chunk = 500
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(96 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET miss_count = 0, gc_status = 'active', gc_error = '' WHERE task_id = ? AND record_id IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, id)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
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

	const chunk = 400
	for off := 0; off < len(srcPaths); off += chunk {
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(80 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET miss_count = miss_count + 1 WHERE task_id = ? AND src_path IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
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

	const chunk = 400
	for off := 0; off < len(srcPaths); off += chunk {
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(100 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET miss_count = miss_count + 1 WHERE task_id = ? AND last_seen < ? AND src_path IN (`)
		args := make([]any, 0, len(part)+2)
		args = append(args, taskID, scanStart)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// BatchIncrementMissByRecordIDs 按稳定 record_id 批量递增缺席记录的 miss_count（严格校验 seen_rev < scanRev 且 last_seen < scanStart）。
func (s *Store) BatchIncrementMissByRecordIDs(ctx context.Context, taskID string, recordIDs []int64, scanRev, scanStart int64) error {
	if len(recordIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const chunk = 400
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(128 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET miss_count = miss_count + 1 WHERE task_id = ?`)
		args := make([]any, 0, len(part)+3)
		args = append(args, taskID)
		if scanRev > 0 {
			sb.WriteString(` AND seen_rev < ?`)
			args = append(args, scanRev)
		}
		if scanStart > 0 {
			sb.WriteString(` AND last_seen < ?`)
			args = append(args, scanStart)
		}
		sb.WriteString(` AND record_id IN (`)
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, id)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MarkFilesDeletingIDs 在显式事务内仅用 UPDATE ... RETURNING record_id 标记待删记录，避免冗余整行回读。
func (s *Store) MarkFilesDeletingIDs(ctx context.Context, taskID string, recordIDs []int64, scanRev, scanStart int64) (map[int64]struct{}, error) {
	marked := make(map[int64]struct{}, len(recordIDs))
	if len(recordIDs) == 0 {
		return marked, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	const chunk = 200
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]

		var cond strings.Builder
		args := make([]any, 0, len(part)+3)
		cond.WriteString(`task_id = ?`)
		args = append(args, taskID)
		if scanRev > 0 {
			cond.WriteString(` AND seen_rev < ?`)
			args = append(args, scanRev)
		}
		if scanStart > 0 {
			cond.WriteString(` AND last_seen < ?`)
			args = append(args, scanStart)
		}
		cond.WriteString(` AND record_id IN (`)
		for i, id := range part {
			if i > 0 {
				cond.WriteByte(',')
			}
			cond.WriteByte('?')
			args = append(args, id)
		}
		cond.WriteByte(')')

		rows, err := tx.QueryContext(ctx, `UPDATE file_index SET gc_status = 'deleting', gc_error = '' WHERE `+cond.String()+` RETURNING record_id`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rid int64
			if sErr := rows.Scan(&rid); sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			marked[rid] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return marked, nil
}

// MarkFilesDeleting 在显式事务内将满足版本守卫的候选记录置为 gc_status='deleting'，返回实际进入 deleting 状态的记录。
func (s *Store) MarkFilesDeleting(ctx context.Context, taskID string, recordIDs []int64, scanRev, scanStart int64) ([]FileRecord, error) {
	if len(recordIDs) == 0 {
		return nil, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var marked []FileRecord
	const chunk = 200
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]

		var cond strings.Builder
		args := make([]any, 0, len(part)+3)
		cond.WriteString(`task_id = ?`)
		args = append(args, taskID)
		if scanRev > 0 {
			cond.WriteString(` AND seen_rev < ?`)
			args = append(args, scanRev)
		}
		if scanStart > 0 {
			cond.WriteString(` AND last_seen < ?`)
			args = append(args, scanStart)
		}
		cond.WriteString(` AND record_id IN (`)
		for i, id := range part {
			if i > 0 {
				cond.WriteByte(',')
			}
			cond.WriteByte('?')
			args = append(args, id)
		}
		cond.WriteByte(')')

		if _, err := tx.ExecContext(ctx, `UPDATE file_index SET gc_status = 'deleting', gc_error = '' WHERE `+cond.String(), args...); err != nil {
			return nil, err
		}
		rows, err := tx.QueryContext(ctx, `SELECT `+fileSelectCols+` FROM file_index WHERE gc_status = 'deleting' AND `+cond.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, sErr := scanFileRow(rows)
			if sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			marked = append(marked, *rec)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return marked, nil
}

// FinalizeDeletedFiles 在显式事务内对物理删除成功的记录执行带完整状态/版本守卫的最终 DELETE，并对失败项保留 gc_status='deleting' 及错误原因。
func (s *Store) FinalizeDeletedFiles(ctx context.Context, taskID string, deletedIDs []int64, failedErrs map[int64]string, scanRev, scanStart int64) error {
	if len(deletedIDs) == 0 && len(failedErrs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if len(deletedIDs) > 0 {
		var delSQL strings.Builder
		delSQL.WriteString(`DELETE FROM file_index WHERE task_id = ? AND record_id = ? AND gc_status = 'deleting'`)
		if scanRev > 0 {
			delSQL.WriteString(` AND seen_rev < ?`)
		}
		if scanStart > 0 {
			delSQL.WriteString(` AND last_seen < ?`)
		}
		stmt, err := tx.PrepareContext(ctx, delSQL.String())
		if err != nil {
			return err
		}
		for _, id := range deletedIDs {
			args := []any{taskID, id}
			if scanRev > 0 {
				args = append(args, scanRev)
			}
			if scanStart > 0 {
				args = append(args, scanStart)
			}
			if _, err := stmt.ExecContext(ctx, args...); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}

	if len(failedErrs) > 0 {
		stmt, err := tx.PrepareContext(ctx, `UPDATE file_index SET gc_error = ? WHERE task_id = ? AND record_id = ? AND gc_status = 'deleting'`)
		if err != nil {
			return err
		}
		for id, msg := range failedErrs {
			if _, err := stmt.ExecContext(ctx, msg, taskID, id); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}

	return tx.Commit()
}

// RevertFilesActive 将跳过（如命中 MP 原生 STRM 保护）的记录恢复为 gc_status='active'。
func (s *Store) RevertFilesActive(ctx context.Context, taskID string, recordIDs []int64) error {
	if len(recordIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const chunk = 400
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(96 + len(part)*2)
		sb.WriteString(`UPDATE file_index SET gc_status = 'active', gc_error = '' WHERE task_id = ? AND gc_status = 'deleting' AND record_id IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, id)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListDeletingFiles 通过局部索引 O(1) 读取崩溃残留或重试中的 deleting 记录。
func (s *Store) ListDeletingFiles(ctx context.Context, taskID string, limit int) ([]FileRecord, error) {
	if limit <= 0 {
		limit = 500
	}
	return s.fetchFilePage(ctx, `SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND gc_status = 'deleting' ORDER BY record_id ASC LIMIT ?`, taskID, limit)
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

	const chunk = 400
	for off := 0; off < len(srcPaths); off += chunk {
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(72 + len(part)*2)
		sb.WriteString(`DELETE FROM file_index WHERE task_id = ? AND src_path IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// UpsertFileAndClearTombstone 在单事务内原子写入单文件事件索引并清理不高于该 revision 的墓碑：
// 若存在更高 revision 的删除墓碑（deleted_rev > seen_rev）或更新的文件索引（seen_rev > excluded.seen_rev），禁止旧事件覆盖或复活。
func (s *Store) UpsertFileAndClearTombstone(ctx context.Context, r FileRecord) error {
	now := time.Now().Unix()
	upd := r.UpdatedAt
	if upd == 0 {
		upd = now
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO file_index (
	task_id, src_path, strm_path, strm_key, file_id, file_size, mod_time, last_seen,
	miss_count, updated_at, seen_rev, strm_size, strm_mtime_ns, content_hash, gc_status, gc_error
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, 'active', ''
WHERE NOT EXISTS (
	SELECT 1 FROM file_tombstones t
	WHERE t.task_id = ? AND t.src_path = ? AND t.deleted_rev > ?
)
ON CONFLICT(task_id, src_path) DO UPDATE SET
	strm_path     = excluded.strm_path,
	strm_key      = excluded.strm_key,
	file_id       = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_index.file_id END,
	file_size     = excluded.file_size,
	mod_time      = excluded.mod_time,
	last_seen     = excluded.last_seen,
	miss_count    = 0,
	updated_at    = excluded.updated_at,
	seen_rev      = CASE WHEN excluded.seen_rev > file_index.seen_rev THEN excluded.seen_rev ELSE file_index.seen_rev END,
	strm_size     = CASE WHEN excluded.strm_size > 0 THEN excluded.strm_size ELSE file_index.strm_size END,
	strm_mtime_ns = CASE WHEN excluded.strm_mtime_ns > 0 THEN excluded.strm_mtime_ns ELSE file_index.strm_mtime_ns END,
	content_hash  = CASE WHEN excluded.content_hash != 0 THEN excluded.content_hash ELSE file_index.content_hash END,
	gc_status     = 'active',
	gc_error      = ''
WHERE file_index.seen_rev <= excluded.seen_rev`,
		r.TaskID, r.SrcPath, r.StrmPath, StrmKeyHash(r.StrmPath), r.FileID, r.FileSize, r.ModTime, r.LastSeen,
		upd, r.SeenRev, r.StrmSize, r.StrmMtimeNS, int64(r.ContentHash),
		r.TaskID, r.SrcPath, r.SeenRev,
	); err != nil {
		return err
	}

	if r.SeenRev > 0 {
		if _, err := tx.ExecContext(ctx, `
DELETE FROM file_tombstones
WHERE task_id = ? AND src_path = ? AND deleted_rev <= ?`,
			r.TaskID, r.SrcPath, r.SeenRev,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteFileAndRecordTombstone 在单事务内按 revision 守卫原子删除索引记录并写入身份指纹墓碑：
// 当 tomb.DeletedRev > 0 且 file_index 已存在更高 seen_rev 时直接拒绝旧删除，禁止误删新事件结果或污染墓碑。
func (s *Store) DeleteFileAndRecordTombstone(ctx context.Context, tomb Tombstone) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	if tomb.DeletedRev > 0 {
		var curSeenRev int64
		err := tx.QueryRowContext(ctx,
			`SELECT seen_rev FROM file_index WHERE task_id = ? AND src_path = ?`,
			tomb.TaskID, tomb.SrcPath,
		).Scan(&curSeenRev)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
		if err == nil && curSeenRev > tomb.DeletedRev {
			return false, nil
		}
	}

	var res sql.Result
	if tomb.DeletedRev > 0 {
		res, err = tx.ExecContext(ctx,
			`DELETE FROM file_index WHERE task_id = ? AND src_path = ? AND seen_rev <= ?`,
			tomb.TaskID, tomb.SrcPath, tomb.DeletedRev,
		)
	} else {
		res, err = tx.ExecContext(ctx,
			`DELETE FROM file_index WHERE task_id = ? AND src_path = ?`,
			tomb.TaskID, tomb.SrcPath,
		)
	}
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()

	if tomb.SourceType == "" {
		tomb.SourceType = "local"
	}
	if tomb.DeletedAt == 0 {
		tomb.DeletedAt = time.Now().Unix()
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO file_tombstones (
	task_id, src_path, source_type, deleted_rev, deleted_at, provider_token, file_id, file_size, mod_time
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
	SELECT 1 FROM file_index f
	WHERE f.task_id = ? AND f.src_path = ? AND f.seen_rev > ?
)
ON CONFLICT(task_id, src_path) DO UPDATE SET
	source_type    = excluded.source_type,
	deleted_rev    = excluded.deleted_rev,
	deleted_at     = excluded.deleted_at,
	provider_token = CASE WHEN excluded.provider_token != '' THEN excluded.provider_token ELSE file_tombstones.provider_token END,
	file_id        = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_tombstones.file_id END,
	file_size      = excluded.file_size,
	mod_time       = excluded.mod_time
WHERE file_tombstones.deleted_rev <= excluded.deleted_rev`,
		tomb.TaskID, tomb.SrcPath, tomb.SourceType, tomb.DeletedRev, tomb.DeletedAt,
		tomb.ProviderToken, tomb.FileID, tomb.FileSize, tomb.ModTime,
		tomb.TaskID, tomb.SrcPath, tomb.DeletedRev,
	); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return n > 0, nil
}

// UpsertTombstone 单独写入或更新删除事件墓碑。
func (s *Store) UpsertTombstone(ctx context.Context, tomb Tombstone) error {
	if tomb.SourceType == "" {
		tomb.SourceType = "local"
	}
	if tomb.DeletedAt == 0 {
		tomb.DeletedAt = time.Now().Unix()
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO file_tombstones (
	task_id, src_path, source_type, deleted_rev, deleted_at, provider_token, file_id, file_size, mod_time
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(task_id, src_path) DO UPDATE SET
	source_type    = excluded.source_type,
	deleted_rev    = CASE WHEN excluded.deleted_rev > file_tombstones.deleted_rev THEN excluded.deleted_rev ELSE file_tombstones.deleted_rev END,
	deleted_at     = excluded.deleted_at,
	provider_token = CASE WHEN excluded.provider_token != '' THEN excluded.provider_token ELSE file_tombstones.provider_token END,
	file_id        = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE file_tombstones.file_id END,
	file_size      = excluded.file_size,
	mod_time       = excluded.mod_time`,
		tomb.TaskID, tomb.SrcPath, tomb.SourceType, tomb.DeletedRev, tomb.DeletedAt,
		tomb.ProviderToken, tomb.FileID, tomb.FileSize, tomb.ModTime,
	)
	return err
}

// GetTombstonesBySrcPaths 批量查询指定源路径集合的墓碑（走只读连接池）。
func (s *Store) GetTombstonesBySrcPaths(ctx context.Context, taskID string, srcPaths []string) (map[string]Tombstone, error) {
	out := make(map[string]Tombstone)
	if len(srcPaths) == 0 {
		return out, nil
	}
	const chunk = 500
	for off := 0; off < len(srcPaths); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(160 + len(part)*2)
		sb.WriteString(`SELECT task_id, src_path, source_type, deleted_rev, deleted_at, provider_token, file_id, file_size, mod_time FROM file_tombstones WHERE task_id = ? AND src_path IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		rows, err := s.reader().QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var t Tombstone
			if err := rows.Scan(&t.TaskID, &t.SrcPath, &t.SourceType, &t.DeletedRev, &t.DeletedAt, &t.ProviderToken, &t.FileID, &t.FileSize, &t.ModTime); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[t.SrcPath] = t
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListTaskTombstones 列出指定任务的所有墓碑（用于全量扫描后按新鲜度规则收敛清理）。
func (s *Store) ListTaskTombstones(ctx context.Context, taskID string) ([]Tombstone, error) {
	rows, err := s.reader().QueryContext(ctx, `
SELECT task_id, src_path, source_type, deleted_rev, deleted_at, provider_token, file_id, file_size, mod_time
FROM file_tombstones WHERE task_id = ? ORDER BY src_path ASC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Tombstone
	for rows.Next() {
		var t Tombstone
		if err := rows.Scan(&t.TaskID, &t.SrcPath, &t.SourceType, &t.DeletedRev, &t.DeletedAt, &t.ProviderToken, &t.FileID, &t.FileSize, &t.ModTime); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// DeleteTombstones 批量清除已确认过时或已合法重建的墓碑记录。
func (s *Store) DeleteTombstones(ctx context.Context, taskID string, srcPaths []string) error {
	if len(srcPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const chunk = 400
	for off := 0; off < len(srcPaths); off += chunk {
		end := min(off+chunk, len(srcPaths))
		part := srcPaths[off:end]
		var sb strings.Builder
		sb.Grow(80 + len(part)*2)
		sb.WriteString(`DELETE FROM file_tombstones WHERE task_id = ? AND src_path IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListFilesByStrmPathCI 按 Go 侧 Unicode NFC + 全 Unicode 大小写规范键查询映射到同一物理 strm_path 的全部活跃文件记录（命中 idx_file_index_task_strm_key 并做精确二次核验）。
func (s *Store) ListFilesByStrmPathCI(ctx context.Context, taskID, strmPath string) ([]FileRecord, error) {
	if strings.TrimSpace(strmPath) == "" {
		return nil, nil
	}
	wantNorm := NormalizePathKey(strmPath)
	hashKey := StrmKeyHash(strmPath)
	rows, err := s.reader().QueryContext(ctx,
		`SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND strm_key = ? AND gc_status = 'active'`,
		taskID, hashKey,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FileRecord
	for rows.Next() {
		rec, sErr := scanFileRow(rows)
		if sErr != nil {
			return nil, sErr
		}
		if NormalizePathKey(rec.StrmPath) == wantNorm {
			out = append(out, *rec)
		}
	}
	return out, rows.Err()
}

// ListFilesByStrmPath 查询指定任务中映射到同一物理 strm_path 的全部活跃文件记录（复用紧凑索引 idx_file_index_task_strm_key 并精确匹配 strm_path）。
func (s *Store) ListFilesByStrmPath(ctx context.Context, taskID, strmPath string) ([]FileRecord, error) {
	if strings.TrimSpace(strmPath) == "" {
		return nil, nil
	}
	rows, err := s.reader().QueryContext(ctx,
		`SELECT `+fileSelectCols+` FROM file_index WHERE task_id = ? AND strm_key = ? AND strm_path = ? AND gc_status = 'active'`,
		taskID, StrmKeyHash(strmPath), strmPath,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FileRecord
	for rows.Next() {
		rec, sErr := scanFileRow(rows)
		if sErr != nil {
			return nil, sErr
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

// FindActiveStrmKeys 按紧凑规范碰撞键 strm_key 批量查询仍被其他 gc_status='active' 记录占用的集合（命中局部索引 idx_file_index_task_strm_key，返回精确 NormalizePathKey 集合），
// 防止大小写不敏感或 NFC/NFD 差异文件系统上 GC 误删共享物理 STRM。
func (s *Store) FindActiveStrmKeys(ctx context.Context, taskID string, strmPaths []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	if len(strmPaths) == 0 {
		return out, nil
	}
	uniq := make(map[string]struct{}, len(strmPaths))
	keys := make([]string, 0, len(strmPaths))
	for _, p := range strmPaths {
		hk := StrmKeyHash(p)
		if hk == "" {
			continue
		}
		if _, seen := uniq[hk]; seen {
			continue
		}
		uniq[hk] = struct{}{}
		keys = append(keys, hk)
	}
	if len(keys) == 0 {
		return out, nil
	}
	const chunk = 400
	for off := 0; off < len(keys); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(keys))
		part := keys[off:end]
		var sb strings.Builder
		sb.Grow(96 + len(part)*2)
		sb.WriteString(`SELECT strm_path FROM file_index WHERE task_id = ? AND gc_status = 'active' AND strm_key IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, k := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, k)
		}
		sb.WriteByte(')')
		rows, err := s.db.QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var p string
			if sErr := rows.Scan(&p); sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			if nk := NormalizePathKey(p); nk != "" {
				out[nk] = struct{}{}
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// HasOtherActiveFileWithStrmPath 按紧凑规范碰撞键 strm_key 判断是否存在除 excludeSrcPath 之外的活跃索引仍指向同一目标 STRM（精确二次校验防止任何理论哈希碰撞）。
func (s *Store) HasOtherActiveFileWithStrmPath(ctx context.Context, taskID, strmPath, excludeSrcPath string) (bool, error) {
	wantNorm := NormalizePathKey(strmPath)
	hashKey := StrmKeyHash(strmPath)
	if strings.TrimSpace(hashKey) == "" {
		return false, nil
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT strm_path FROM file_index
WHERE task_id = ? AND strm_key = ? AND src_path != ? AND gc_status = 'active'`,
		taskID, hashKey, excludeSrcPath)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var p string
		if sErr := rows.Scan(&p); sErr != nil {
			return false, sErr
		}
		if NormalizePathKey(p) == wantNorm {
			return true, nil
		}
	}
	return false, rows.Err()
}

// DeleteTombstonesByRev 按每条墓碑读取时的精确 deleted_rev 批量删除，绝不误删期间并发写入的更高版本新墓碑。
func (s *Store) DeleteTombstonesByRev(ctx context.Context, taskID string, revByPath map[string]int64) error {
	if len(revByPath) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `DELETE FROM file_tombstones WHERE task_id = ? AND src_path = ? AND deleted_rev = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for srcPath, delRev := range revByPath {
		if _, err := stmt.ExecContext(ctx, taskID, srcPath, delRev); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteTombstoneIfRevLE 仅在墓碑版本 <= maxRev 时删除，避免误删并发新产生的删除墓碑。
func (s *Store) DeleteTombstoneIfRevLE(ctx context.Context, taskID, srcPath string, maxRev int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM file_tombstones WHERE task_id = ? AND src_path = ? AND deleted_rev <= ?`, taskID, srcPath, maxRev)
	return err
}

const metaSelectCols = `record_id, task_id, rel_path, dst_path, file_id, scope, owner_rel_path, owner_file_id, src_size, src_mod_time, dst_size, dst_mtime_ns, content_hash, status, attempt, last_error, seen_rev, updated_at`

// GetMetadataByRelPaths 批量查询伴生元数据索引（走只读连接池）。
func (s *Store) GetMetadataByRelPaths(ctx context.Context, taskID string, relPaths []string) (map[string]MetadataRecord, error) {
	out := make(map[string]MetadataRecord, len(relPaths))
	if len(relPaths) == 0 {
		return out, nil
	}
	const chunk = 500
	for off := 0; off < len(relPaths); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(relPaths))
		part := relPaths[off:end]
		var sb strings.Builder
		sb.Grow(len(metaSelectCols) + 64 + len(part)*2)
		sb.WriteString("SELECT ")
		sb.WriteString(metaSelectCols)
		sb.WriteString(" FROM metadata_index WHERE task_id = ? AND rel_path IN (")
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		rows, err := s.reader().QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, sErr := scanMetadataRow(rows)
			if sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			out[rec.RelPath] = *rec
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// BatchUpsertMetadata 批量写入或更新伴生元数据状态（同步成功后自动清零历史 failed/attempt/last_error）。
func (s *Store) BatchUpsertMetadata(ctx context.Context, records []MetadataRecord) error {
	if len(records) == 0 {
		return nil
	}
	now := time.Now().Unix()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const rowsPerStmt = 50
	for off := 0; off < len(records); off += rowsPerStmt {
		end := min(off+rowsPerStmt, len(records))
		part := records[off:end]
		var sb strings.Builder
		sb.Grow(640 + len(part)*48)
		sb.WriteString(`INSERT INTO metadata_index (
	task_id, rel_path, dst_path, file_id, scope, owner_rel_path, owner_file_id,
	src_size, src_mod_time, dst_size, dst_mtime_ns, content_hash,
	status, attempt, last_error, seen_rev, updated_at
) VALUES `)
		args := make([]any, 0, len(part)*17)
		for i, r := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
			scope := r.Scope
			if scope == "" {
				scope = MetaScopeFile
			}
			status := r.Status
			if status == "" {
				status = MetaStatusSynced
			}
			upd := r.UpdatedAt
			if upd == 0 {
				upd = now
			}
			args = append(args,
				r.TaskID, r.RelPath, r.DstPath, r.FileID, scope, r.OwnerRelPath, r.OwnerFileID,
				r.SrcSize, r.SrcModTime, r.DstSize, r.DstMtimeNS, int64(r.ContentHash),
				status, r.Attempt, r.LastError, r.SeenRev, upd,
			)
		}
		sb.WriteString(`
ON CONFLICT(task_id, rel_path) DO UPDATE SET
	dst_path       = excluded.dst_path,
	file_id        = CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE metadata_index.file_id END,
	scope          = excluded.scope,
	owner_rel_path = CASE WHEN excluded.owner_rel_path != '' THEN excluded.owner_rel_path ELSE metadata_index.owner_rel_path END,
	owner_file_id  = CASE WHEN excluded.owner_file_id != '' THEN excluded.owner_file_id ELSE metadata_index.owner_file_id END,
	src_size       = excluded.src_size,
	src_mod_time   = excluded.src_mod_time,
	dst_size       = excluded.dst_size,
	dst_mtime_ns   = excluded.dst_mtime_ns,
	content_hash   = excluded.content_hash,
	status         = excluded.status,
	attempt        = CASE WHEN excluded.status = 'synced' THEN 0 ELSE excluded.attempt END,
	last_error     = CASE WHEN excluded.status = 'synced' THEN '' ELSE excluded.last_error END,
	seen_rev       = CASE WHEN excluded.seen_rev > metadata_index.seen_rev THEN excluded.seen_rev ELSE metadata_index.seen_rev END,
	updated_at     = excluded.updated_at
WHERE metadata_index.seen_rev <= excluded.seen_rev`)

		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteMetadataByOwnerAndScope 清理指定文件级 owner 对应的伴生索引记录（拆分单列局部索引删除，仅删 scope='file'）。
func (s *Store) DeleteMetadataByOwnerAndScope(ctx context.Context, taskID, ownerRelPath, ownerFileID string) error {
	ownerRelPath = strings.TrimSpace(ownerRelPath)
	ownerFileID = strings.TrimSpace(ownerFileID)
	if ownerRelPath == "" && ownerFileID == "" {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if ownerRelPath != "" {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_rel_path = ?`,
			taskID, ownerRelPath); err != nil {
			return err
		}
	}
	if ownerFileID != "" {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_file_id = ?`,
			taskID, ownerFileID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteMetadataByDstPaths 在物理删除关联伴生文件后按 dst_path 同步清理 metadata_index。
func (s *Store) DeleteMetadataByDstPaths(ctx context.Context, taskID string, dstPaths []string) error {
	if len(dstPaths) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const chunk = 400
	for off := 0; off < len(dstPaths); off += chunk {
		end := min(off+chunk, len(dstPaths))
		part := dstPaths[off:end]
		var sb strings.Builder
		sb.Grow(72 + len(part)*2)
		sb.WriteString(`DELETE FROM metadata_index WHERE task_id = ? AND dst_path IN (`)
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListDeletingMetadata 通过局部索引 O(1) 读取处于 deleting 状态的伴生记录以便崩溃恢复。
func (s *Store) ListDeletingMetadata(ctx context.Context, taskID string, limit int) ([]MetadataRecord, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.reader().QueryContext(ctx, `SELECT `+metaSelectCols+` FROM metadata_index WHERE task_id = ? AND status = 'deleting' ORDER BY record_id ASC LIMIT ?`, taskID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MetadataRecord
	for rows.Next() {
		rec, sErr := scanMetadataRow(rows)
		if sErr != nil {
			return nil, sErr
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

// ListMetadataByDstPaths 按物理目标路径集合查询伴生索引记录（用于 GC 状态机标记与归属校验）。
func (s *Store) ListMetadataByDstPaths(ctx context.Context, taskID string, dstPaths []string) ([]MetadataRecord, error) {
	if len(dstPaths) == 0 {
		return nil, nil
	}
	var out []MetadataRecord
	const chunk = 400
	for off := 0; off < len(dstPaths); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(dstPaths))
		part := dstPaths[off:end]
		var sb strings.Builder
		sb.Grow(len(metaSelectCols) + 64 + len(part)*2)
		sb.WriteString("SELECT ")
		sb.WriteString(metaSelectCols)
		sb.WriteString(" FROM metadata_index WHERE task_id = ? AND dst_path IN (")
		args := make([]any, 0, len(part)+1)
		args = append(args, taskID)
		for i, p := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, p)
		}
		sb.WriteByte(')')
		rows, err := s.db.QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			rec, sErr := scanMetadataRow(rows)
			if sErr != nil {
				_ = rows.Close()
				return nil, sErr
			}
			out = append(out, *rec)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListFileScopedMetadataByOwners 批量查询多个文件级视频 owner 归属的伴生记录（用于 GC 小批单次查询，避免逐条 SQL 往返）。
func (s *Store) ListFileScopedMetadataByOwners(ctx context.Context, taskID string, ownerStems, ownerFileIDs []string) ([]MetadataRecord, error) {
	if len(ownerStems) == 0 && len(ownerFileIDs) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{})
	var out []MetadataRecord
	queryByCol := func(col string, vals []string) error {
		const chunk = 400
		for off := 0; off < len(vals); off += chunk {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(off+chunk, len(vals))
			part := vals[off:end]
			var sb strings.Builder
			sb.Grow(len(metaSelectCols) + 80 + len(part)*2)
			sb.WriteString("SELECT ")
			sb.WriteString(metaSelectCols)
			sb.WriteString(" FROM metadata_index WHERE task_id = ? AND scope = 'file' AND ")
			sb.WriteString(col)
			sb.WriteString(" IN (")
			args := make([]any, 0, len(part)+1)
			args = append(args, taskID)
			for i, v := range part {
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteByte('?')
				args = append(args, v)
			}
			sb.WriteByte(')')
			rows, err := s.db.QueryContext(ctx, sb.String(), args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				rec, sErr := scanMetadataRow(rows)
				if sErr != nil {
					_ = rows.Close()
					return sErr
				}
				if _, dup := seen[rec.RecordID]; !dup {
					seen[rec.RecordID] = struct{}{}
					out = append(out, *rec)
				}
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			_ = rows.Close()
		}
		return nil
	}
	if len(ownerStems) > 0 {
		if err := queryByCol("owner_rel_path", ownerStems); err != nil {
			return nil, err
		}
	}
	if len(ownerFileIDs) > 0 {
		if err := queryByCol("owner_file_id", ownerFileIDs); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ListFileScopedMetadataByOwner 查询指定文件级视频 owner 归属的伴生元数据记录（拆分单列索引查询并按 record_id 去重，避免 OR 退化整任务扫描）。
func (s *Store) ListFileScopedMetadataByOwner(ctx context.Context, taskID, ownerRelPath, ownerFileID string) ([]MetadataRecord, error) {
	ownerRelPath = strings.TrimSpace(ownerRelPath)
	ownerFileID = strings.TrimSpace(ownerFileID)
	if ownerRelPath == "" && ownerFileID == "" {
		return nil, nil
	}
	seen := make(map[int64]struct{})
	var out []MetadataRecord
	runQuery := func(q string, args ...any) error {
		rows, err := s.db.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			rec, sErr := scanMetadataRow(rows)
			if sErr != nil {
				return sErr
			}
			if _, dup := seen[rec.RecordID]; !dup {
				seen[rec.RecordID] = struct{}{}
				out = append(out, *rec)
			}
		}
		return rows.Err()
	}
	if ownerRelPath != "" {
		if err := runQuery(
			`SELECT `+metaSelectCols+` FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_rel_path = ?`,
			taskID, ownerRelPath,
		); err != nil {
			return nil, err
		}
	}
	if ownerFileID != "" {
		if err := runQuery(
			`SELECT `+metaSelectCols+` FROM metadata_index WHERE task_id = ? AND scope = 'file' AND owner_file_id = ?`,
			taskID, ownerFileID,
		); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MarkMetadataDeletingIDs 在单事务内将满足版本守卫的伴生记录置为 status='deleting' 并返回实际标记的 record_id 集合。
func (s *Store) MarkMetadataDeletingIDs(ctx context.Context, taskID string, recordIDs []int64, maxSeenRev int64) (map[int64]struct{}, error) {
	marked := make(map[int64]struct{}, len(recordIDs))
	if len(recordIDs) == 0 {
		return marked, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	const chunk = 400
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(160 + len(part)*2)
		sb.WriteString(`UPDATE metadata_index SET status = 'deleting' WHERE task_id = ?`)
		args := make([]any, 0, len(part)+2)
		args = append(args, taskID)
		if maxSeenRev > 0 {
			sb.WriteString(` AND seen_rev < ?`)
			args = append(args, maxSeenRev)
		}
		sb.WriteString(` AND record_id IN (`)
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, id)
		}
		sb.WriteString(`) RETURNING record_id`)
		rows, err := tx.QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rid int64
			if err := rows.Scan(&rid); err != nil {
				_ = rows.Close()
				return nil, err
			}
			marked[rid] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return marked, nil
}

// MarkMetadataDeleting 将指定伴生记录置为 status='deleting'。
func (s *Store) MarkMetadataDeleting(ctx context.Context, taskID string, recordIDs []int64, maxSeenRev int64) error {
	if len(recordIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const chunk = 400
	for off := 0; off < len(recordIDs); off += chunk {
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(128 + len(part)*2)
		sb.WriteString(`UPDATE metadata_index SET status = 'deleting' WHERE task_id = ?`)
		args := make([]any, 0, len(part)+2)
		args = append(args, taskID)
		if maxSeenRev > 0 {
			sb.WriteString(` AND seen_rev < ?`)
			args = append(args, maxSeenRev)
		}
		sb.WriteString(` AND record_id IN (`)
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, id)
		}
		sb.WriteByte(')')
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// FinalizeDeletedMetadata 在物理删除伴生文件后按完整状态与版本条件清理 metadata_index。
func (s *Store) FinalizeDeletedMetadata(ctx context.Context, taskID string, deletedIDs []int64, failedErrs map[int64]string, maxSeenRev int64) error {
	if len(deletedIDs) == 0 && len(failedErrs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if len(deletedIDs) > 0 {
		q := `DELETE FROM metadata_index WHERE task_id = ? AND record_id = ? AND status = 'deleting'`
		if maxSeenRev > 0 {
			q += ` AND seen_rev < ?`
		}
		stmt, err := tx.PrepareContext(ctx, q)
		if err != nil {
			return err
		}
		for _, id := range deletedIDs {
			args := []any{taskID, id}
			if maxSeenRev > 0 {
				args = append(args, maxSeenRev)
			}
			if _, err := stmt.ExecContext(ctx, args...); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}
	if len(failedErrs) > 0 {
		stmt, err := tx.PrepareContext(ctx, `UPDATE metadata_index SET last_error = ? WHERE task_id = ? AND record_id = ? AND status = 'deleting'`)
		if err != nil {
			return err
		}
		for id, msg := range failedErrs {
			if _, err := stmt.ExecContext(ctx, msg, taskID, id); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}
	return tx.Commit()
}

// DeleteTaskData 删除已移除任务的全部索引、增量状态、版本、墓碑与伴生记录。
func (s *Store) DeleteTaskData(ctx context.Context, taskID string) error {
	return s.DeleteTasksData(ctx, []string{taskID})
}

// DeleteTasksData 在单个事务内原子删除多个任务的全部索引、增量状态、文件夹映射、版本、墓碑与伴生记录。
func (s *Store) DeleteTasksData(ctx context.Context, taskIDs []string) error {
	if len(taskIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	tables := []string{
		"file_index", "gdrive_state", "gdrive_folders",
		"task_revisions", "file_tombstones", "metadata_index",
	}
	for _, taskID := range taskIDs {
		for _, tbl := range tables {
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+tbl+` WHERE task_id = ?`, taskID); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// CountTaskFiles 返回指定任务当前索引的文件总数（走只读连接池）。
func (s *Store) CountTaskFiles(ctx context.Context, taskID string) (int64, error) {
	var cnt int64
	err := s.reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM file_index WHERE task_id = ?`, taskID).Scan(&cnt)
	return cnt, err
}

// IterateTaskFiles 按 src_path 分页流式遍历任务文件，峰值内存恒为 O(pageSize)。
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
SELECT `+fileSelectCols+`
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

// IterateTaskFilesByRecordID 利用 (task_id, record_id) 复合索引顺序流式遍历任务文件（供 Bitset 缺席差集 GC 使用）。
func (s *Store) IterateTaskFilesByRecordID(ctx context.Context, taskID string, pageSize int, fn func([]FileRecord) error) error {
	if pageSize <= 0 {
		pageSize = 2000
	}
	var lastRID int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := s.fetchFilePage(ctx, `
SELECT `+fileSelectCols+`
FROM file_index
WHERE task_id = ? AND record_id > ?
ORDER BY record_id ASC
LIMIT ?`, taskID, lastRID, pageSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := fn(batch); err != nil {
			return err
		}
		lastRID = batch[len(batch)-1].RecordID
		if len(batch) < pageSize {
			return nil
		}
	}
}

// IterateStaleFiles 按主键分页流式遍历 last_seen < scanStart 的缺席记录（兼容旧 GC 调用方）。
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
SELECT `+fileSelectCols+`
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
SELECT `+fileSelectCols+`
FROM file_index
WHERE task_id = ? AND (src_path = ? OR (src_path >= ? AND src_path < ?))
ORDER BY src_path ASC`, taskID, prefix, low, high)
}

func (s *Store) fetchFilePage(ctx context.Context, query string, args ...any) ([]FileRecord, error) {
	rows, err := s.reader().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []FileRecord
	for rows.Next() {
		rec, err := scanFileRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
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

// ListHistory 分页查询扫描历史（按时间倒序，走只读连接池）。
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
		if err = s.reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM scan_history WHERE task_id = ?`, taskID).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.reader().QueryContext(ctx, `
SELECT id, task_id, task_name, trigger_type, scan_mode, dry_run, status,
       started_at, finished_at, duration_ms, processed, skipped,
       metadata_synced, gc_deleted, gc_dirs_deleted, errors, summary
FROM scan_history WHERE task_id = ? ORDER BY id DESC LIMIT ? OFFSET ?`, taskID, pageSize, offset)
	} else {
		if err = s.reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM scan_history`).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.reader().QueryContext(ctx, `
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

// LatestHistoryByTask 返回每个任务最近一次扫描历史记录（走只读连接池）。
func (s *Store) LatestHistoryByTask(ctx context.Context) (map[string]ScanHistory, error) {
	rows, err := s.reader().QueryContext(ctx, `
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

// GetGDriveState 读取指定任务的 GDrive 增量游标状态（走只读连接池）。
func (s *Store) GetGDriveState(ctx context.Context, taskID string) (*GDriveState, error) {
	var st GDriveState
	err := s.reader().QueryRowContext(ctx, `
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

// ReplaceGDriveFolders 在全量扫描无列举错误后原子替换指定任务的文件夹路径映射（多行批量插入）。
func (s *Store) ReplaceGDriveFolders(ctx context.Context, taskID string, folders map[string]string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM gdrive_folders WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	if err := insertGDriveFoldersTx(ctx, tx, taskID, folders, false); err != nil {
		return err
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
	if err := insertGDriveFoldersTx(ctx, tx, taskID, folders, true); err != nil {
		return err
	}
	return tx.Commit()
}

func insertGDriveFoldersTx(ctx context.Context, tx *sql.Tx, taskID string, folders map[string]string, upsert bool) error {
	if len(folders) == 0 {
		return nil
	}
	type pair struct{ id, rel string }
	items := make([]pair, 0, len(folders))
	for fid, rel := range folders {
		fid = strings.TrimSpace(fid)
		rel = strings.Trim(rel, "/")
		if fid == "" || rel == "" {
			continue
		}
		items = append(items, pair{id: fid, rel: rel})
	}
	const chunk = 250
	for off := 0; off < len(items); off += chunk {
		end := min(off+chunk, len(items))
		part := items[off:end]
		var sb strings.Builder
		sb.Grow(128 + len(part)*12)
		sb.WriteString(`INSERT INTO gdrive_folders (task_id, folder_id, rel_path) VALUES `)
		args := make([]any, 0, len(part)*3)
		for i, it := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?)`)
			args = append(args, taskID, it.id, it.rel)
		}
		if upsert {
			sb.WriteString(` ON CONFLICT(task_id, folder_id) DO UPDATE SET rel_path = excluded.rel_path`)
		}
		if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

// GetGDriveFolder 按 (taskID, folderID) 查询已记录的相对目录路径（走只读连接池）。
func (s *Store) GetGDriveFolder(ctx context.Context, taskID, folderID string) (string, bool, error) {
	if strings.TrimSpace(folderID) == "" {
		return "", false, nil
	}
	var rel string
	err := s.reader().QueryRowContext(ctx, `
SELECT rel_path FROM gdrive_folders WHERE task_id = ? AND folder_id = ?`, taskID, folderID).Scan(&rel)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return rel, true, nil
}

// LoadAllGDriveFolders 一次性预加载指定任务的全部已记录目录映射（供增量扫描消除串行 files.get）。
func (s *Store) LoadAllGDriveFolders(ctx context.Context, taskID string) (map[string]string, error) {
	rows, err := s.reader().QueryContext(ctx, `SELECT folder_id, rel_path FROM gdrive_folders WHERE task_id = ?`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var fid, rel string
		if err := rows.Scan(&fid, &rel); err != nil {
			return nil, err
		}
		out[fid] = rel
	}
	return out, rows.Err()
}

// HasAmbiguousGDriveFolderPath 在 Go 侧使用 Unicode NFC + 全 Unicode 大小写折叠检查 gdrive_folders 是否存在其他 folder_id 与 relPath 同名（修复 B2/H3）。
func (s *Store) HasAmbiguousGDriveFolderPath(ctx context.Context, taskID, folderID, relPath string) (bool, error) {
	want := NormalizePathKey(strings.Trim(relPath, "/"))
	if want == "" {
		return false, nil
	}
	rows, err := s.reader().QueryContext(ctx, `
SELECT rel_path FROM gdrive_folders
WHERE task_id = ? AND folder_id != ?`, taskID, folderID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var rel string
		if sErr := rows.Scan(&rel); sErr != nil {
			return false, sErr
		}
		if NormalizePathKey(strings.Trim(rel, "/")) == want {
			return true, nil
		}
	}
	return false, rows.Err()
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

// GetStats 返回索引总数、各任务条数与数据库磁盘占用（走只读连接池，绝不阻塞写事务）。
func (s *Store) GetStats(ctx context.Context) (*StoreStats, error) {
	stats := &StoreStats{TaskCounts: make(map[string]int64)}
	rows, err := s.reader().QueryContext(ctx, `SELECT task_id, COUNT(*) FROM file_index GROUP BY task_id`)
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
	var hash int64
	if err := row.Scan(
		&r.RecordID, &r.TaskID, &r.SrcPath, &r.StrmPath, &r.FileID,
		&r.FileSize, &r.ModTime, &r.LastSeen, &r.MissCount, &r.UpdatedAt,
		&r.SeenRev, &r.StrmSize, &r.StrmMtimeNS, &hash, &r.GCStatus, &r.GCError,
	); err != nil {
		return nil, err
	}
	r.ContentHash = uint64(hash)
	return &r, nil
}

func scanMetadataRow(row rowScanner) (*MetadataRecord, error) {
	var r MetadataRecord
	var hash int64
	if err := row.Scan(
		&r.RecordID, &r.TaskID, &r.RelPath, &r.DstPath, &r.FileID,
		&r.Scope, &r.OwnerRelPath, &r.OwnerFileID,
		&r.SrcSize, &r.SrcModTime, &r.DstSize, &r.DstMtimeNS,
		&hash, &r.Status, &r.Attempt, &r.LastError, &r.SeenRev, &r.UpdatedAt,
	); err != nil {
		return nil, err
	}
	r.ContentHash = uint64(hash)
	return &r, nil
}
