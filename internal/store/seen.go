package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const (
	defaultSeenMaxMemBytes = 4 << 20 // 4 MiB 硬上限
	seenChunkBits          = 12      // 每块覆盖 4096 个连续 record_id (64 * 64 bits = 512 字节)
	seenChunkWords         = 64
	seenChunkApproxBytes   = 576 // 512B 数组 + Go map bucket 摊销开销
	seenSpillBatchSize     = 2000
	seenScratchFilePrefix  = "strmsync-seen-"
	seenScratchLockSuffix  = ".lock"
)

var (
	activeSeenMu         sync.Mutex
	activeSeenPaths      = make(map[string]struct{})
	staleLocklessSeenAge = 10 * time.Minute
	staleOrphanLockAge   = time.Minute
)

func registerActiveSeenPath(path string) {
	clean := filepath.Clean(path)
	activeSeenMu.Lock()
	activeSeenPaths[clean] = struct{}{}
	activeSeenMu.Unlock()
}

func unregisterActiveSeenPath(path string) {
	clean := filepath.Clean(path)
	activeSeenMu.Lock()
	delete(activeSeenPaths, clean)
	activeSeenMu.Unlock()
}

func isActiveSeenPath(path string) bool {
	clean := filepath.Clean(path)
	activeSeenMu.Lock()
	_, ok := activeSeenPaths[clean]
	activeSeenMu.Unlock()
	return ok
}

// SeenTracker 维护单次全量扫描已观测到的稳定 record_id 集合：
// - 正常情况使用内存分块位图（100 万连续 ID 仅占 ~140 KB，主库零 WAL 写放大）；
// - 超过 4 MiB 内存上限时自动转储至 tempDir 下本次扫描专属临时辅助库，并持有独立租约锁文件防并发实例误删。
type SeenTracker struct {
	mu          sync.Mutex
	tempDir     string
	maxMemBytes int
	chunks      map[uint64]*[seenChunkWords]uint64

	spilled     bool
	scratchPath string
	lockPath    string
	lockFile    *os.File
	scratchDB   *sql.DB
	pending     []int64
}

// NewSeenTracker 创建有界已见记录追踪器；maxMemBytes <= 0 时默认 4 MiB。
func NewSeenTracker(tempDir string, maxMemBytes int) *SeenTracker {
	if maxMemBytes <= 0 {
		maxMemBytes = defaultSeenMaxMemBytes
	}
	return &SeenTracker{
		tempDir:     strings.TrimSpace(tempDir),
		maxMemBytes: maxMemBytes,
		chunks:      make(map[uint64]*[seenChunkWords]uint64, 64),
	}
}

func removeScratchSidecars(dbPath string) {
	_ = os.Remove(dbPath)
	_ = os.Remove(dbPath + "-journal")
	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")
}

// CleanupStaleSeenFiles 安全清理已退出进程遗留在 tempDir 中的临时辅助库文件：
// - 在不支持跨进程文件锁的平台上保守跳过，避免无法探测活跃实例时误删；
// - 跳过本进程仍活跃的 SeenTracker 路径；
// - 对带 .lock 租约文件的辅助库，仅在成功获得非阻塞排他 flock（确认持有进程已退出）并校验 inode 一致后清理；
// - 对无 .lock 的旧版遗留文件，仅在超过安全宽限期（默认 10 分钟）且可获排他锁时清理，避免伤及其他活跃实例。
func CleanupStaleSeenFiles(tempDir string) {
	if !supportsCrossProcessFlock {
		return
	}
	dir := strings.TrimSpace(tempDir)
	if dir == "" {
		dir = os.TempDir()
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	now := time.Now()
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, seenScratchFilePrefix) {
			continue
		}
		fullPath := filepath.Join(dir, name)

		// 1. 处理辅助库文件 (*.db)
		if strings.HasSuffix(name, ".db") {
			if isActiveSeenPath(fullPath) {
				continue
			}
			lockPath := fullPath + seenScratchLockSuffix
			lf, lErr := os.OpenFile(lockPath, os.O_RDWR, 0)
			if lErr == nil {
				if !tryClaimStaleLock(lf) {
					// 仍有活跃实例持有租约锁，禁止删除
					_ = lf.Close()
					continue
				}
				if !isActiveSeenPath(fullPath) && sameFilePath(lf, lockPath) {
					removeScratchSidecars(fullPath)
					_ = os.Remove(lockPath)
				}
				funlock(lf)
				_ = lf.Close()
				continue
			}
			if !os.IsNotExist(lErr) {
				continue
			}
			// 无伴生锁文件的遗留库：仅清理超过宽限期且未锁定的陈旧文件
			fi, iErr := de.Info()
			if iErr != nil || now.Sub(fi.ModTime()) < staleLocklessSeenAge {
				continue
			}
			df, dErr := os.OpenFile(fullPath, os.O_RDWR, 0)
			if dErr != nil {
				continue
			}
			if tryClaimStaleLock(df) {
				if !isActiveSeenPath(fullPath) && sameFilePath(df, fullPath) {
					removeScratchSidecars(fullPath)
				}
				funlock(df)
			}
			_ = df.Close()
			continue
		}

		// 2. 清理已无对应 .db 且超过宽限期的孤儿锁文件 (*.db.lock)，防止抢删刚 CreateTemp 尚未 flock 的新实例锁
		if strings.HasSuffix(name, ".db"+seenScratchLockSuffix) {
			dbPath := strings.TrimSuffix(fullPath, seenScratchLockSuffix)
			if isActiveSeenPath(dbPath) {
				continue
			}
			fi, iErr := de.Info()
			if iErr != nil || now.Sub(fi.ModTime()) < staleOrphanLockAge {
				continue
			}
			if _, statErr := os.Stat(dbPath); statErr == nil {
				continue
			}
			lf, lErr := os.OpenFile(fullPath, os.O_RDWR, 0)
			if lErr != nil {
				continue
			}
			if tryClaimStaleLock(lf) {
				if !isActiveSeenPath(dbPath) && sameFilePath(lf, fullPath) {
					if _, statErr := os.Stat(dbPath); os.IsNotExist(statErr) {
						_ = os.Remove(fullPath)
					}
				}
				funlock(lf)
			}
			_ = lf.Close()
		}
	}
}

// Mark 登记单个已见 record_id。
func (t *SeenTracker) Mark(recordID int64) error {
	if t == nil || recordID <= 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.markLocked(recordID)
}

// MarkBatch 批量登记已见 record_id。
func (t *SeenTracker) MarkBatch(recordIDs []int64) error {
	if t == nil || len(recordIDs) == 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range recordIDs {
		if id <= 0 {
			continue
		}
		if err := t.markLocked(id); err != nil {
			return err
		}
	}
	return nil
}

func (t *SeenTracker) markLocked(recordID int64) error {
	if t.spilled {
		t.pending = append(t.pending, recordID)
		if len(t.pending) >= seenSpillBatchSize {
			return t.flushPendingLocked()
		}
		return nil
	}

	uid := uint64(recordID)
	key := uid >> seenChunkBits
	chunk, ok := t.chunks[key]
	if !ok {
		if (len(t.chunks)+1)*seenChunkApproxBytes > t.maxMemBytes {
			if err := t.spillToScratchLocked(); err != nil {
				return err
			}
			t.pending = append(t.pending, recordID)
			return nil
		}
		chunk = new([seenChunkWords]uint64)
		t.chunks[key] = chunk
	}
	offset := uid & ((1 << seenChunkBits) - 1)
	chunk[offset>>6] |= 1 << (offset & 63)
	return nil
}

// Spilled 返回是否已触发 4 MiB 上限转储至独立临时辅助库（供观测与单测校验）。
func (t *SeenTracker) Spilled() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.spilled
}

func (t *SeenTracker) spillToScratchLocked() error {
	dir := t.tempDir
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("seen: 创建临时目录失败: %w", err)
	}
	// 先创建并持有排他租约锁文件（*.db.lock），加锁后校验路径仍指向原 inode（防孤儿清理抢删），再生成 *.db
	var lockFile *os.File
	var lockPath string
	for attempt := 0; attempt < 5; attempt++ {
		lf, err := os.CreateTemp(dir, seenScratchFilePrefix+"*.db"+seenScratchLockSuffix)
		if err != nil {
			return fmt.Errorf("seen: 创建临时辅助库锁文件失败: %w", err)
		}
		lp := lf.Name()
		if lockOwnedFile(lf) && sameFilePath(lf, lp) {
			lockFile = lf
			lockPath = lp
			break
		}
		funlock(lf)
		_ = lf.Close()
		_ = os.Remove(lp)
	}
	if lockFile == nil {
		return fmt.Errorf("seen: 获取临时辅助库租约锁并验证 inode 失败")
	}
	_, _ = lockFile.WriteString(strconv.Itoa(os.Getpid()) + "\n")

	path := strings.TrimSuffix(lockPath, seenScratchLockSuffix)
	registerActiveSeenPath(path)

	cleanupOnErr := func(db *sql.DB) {
		if db != nil {
			_ = db.Close()
		}
		removeScratchSidecars(path)
		_ = os.Remove(lockPath)
		funlock(lockFile)
		_ = lockFile.Close()
		unregisterActiveSeenPath(path)
	}

	dsn := path + "?_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)&_pragma=cache_size(-4000)&_pragma=temp_store(FILE)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		cleanupOnErr(nil)
		return fmt.Errorf("seen: 打开临时辅助库失败: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.Exec(`CREATE TABLE seen (rid INTEGER PRIMARY KEY) WITHOUT ROWID`); err != nil {
		cleanupOnErr(db)
		return fmt.Errorf("seen: 初始化临时辅助表失败: %w", err)
	}

	// 将现有内存位图全部转储到临时辅助库
	batch := make([]int64, 0, seenSpillBatchSize)
	for key, chunk := range t.chunks {
		base := key << seenChunkBits
		for wIdx, word := range chunk {
			if word == 0 {
				continue
			}
			for b := uint64(0); b < 64; b++ {
				if word&(1<<b) != 0 {
					batch = append(batch, int64(base+uint64(wIdx)*64+b))
					if len(batch) >= seenSpillBatchSize {
						if err := insertSeenIDs(db, batch); err != nil {
							cleanupOnErr(db)
							return err
						}
						batch = batch[:0]
					}
				}
			}
		}
	}
	if len(batch) > 0 {
		if err := insertSeenIDs(db, batch); err != nil {
			cleanupOnErr(db)
			return err
		}
	}

	t.scratchPath = path
	t.lockPath = lockPath
	t.lockFile = lockFile
	t.scratchDB = db
	t.chunks = nil // 立即释放 Go 堆内存
	t.pending = make([]int64, 0, seenSpillBatchSize)
	t.spilled = true
	return nil
}

func (t *SeenTracker) flushPendingLocked() error {
	if !t.spilled || len(t.pending) == 0 {
		return nil
	}
	if err := insertSeenIDs(t.scratchDB, t.pending); err != nil {
		return err
	}
	t.pending = t.pending[:0]
	return nil
}

func insertSeenIDs(db *sql.DB, ids []int64) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const chunk = 500
	for off := 0; off < len(ids); off += chunk {
		end := min(off+chunk, len(ids))
		part := ids[off:end]
		var sb strings.Builder
		sb.Grow(32 + len(part)*4)
		sb.WriteString("INSERT OR IGNORE INTO seen (rid) VALUES ")
		args := make([]any, len(part))
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("(?)")
			args[i] = id
		}
		if _, err := tx.Exec(sb.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Has 判断单个 record_id 是否在本轮扫描中出现。
func (t *SeenTracker) Has(recordID int64) (bool, error) {
	if t == nil || recordID <= 0 {
		return false, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.spilled {
		uid := uint64(recordID)
		chunk, ok := t.chunks[uid>>seenChunkBits]
		if !ok {
			return false, nil
		}
		offset := uid & ((1 << seenChunkBits) - 1)
		return (chunk[offset>>6] & (1 << (offset & 63))) != 0, nil
	}
	if err := t.flushPendingLocked(); err != nil {
		return false, err
	}
	var one int
	err := t.scratchDB.QueryRow(`SELECT 1 FROM seen WHERE rid = ?`, recordID).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// FilterAbsent 从候选 record_id 切片中筛出未在 SeenTracker 出现过的 ID（GC 批查）。
func (t *SeenTracker) FilterAbsent(ctx context.Context, recordIDs []int64) ([]int64, error) {
	if t == nil || len(recordIDs) == 0 {
		return recordIDs, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.spilled {
		absent := make([]int64, 0, len(recordIDs)/16+1)
		for _, id := range recordIDs {
			if id <= 0 {
				continue
			}
			uid := uint64(id)
			chunk, ok := t.chunks[uid>>seenChunkBits]
			if !ok {
				absent = append(absent, id)
				continue
			}
			offset := uid & ((1 << seenChunkBits) - 1)
			if (chunk[offset>>6] & (1 << (offset & 63))) == 0 {
				absent = append(absent, id)
			}
		}
		return absent, nil
	}

	if err := t.flushPendingLocked(); err != nil {
		return nil, err
	}
	present := make(map[int64]struct{}, len(recordIDs))
	const chunk = 500
	for off := 0; off < len(recordIDs); off += chunk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(off+chunk, len(recordIDs))
		part := recordIDs[off:end]
		var sb strings.Builder
		sb.Grow(32 + len(part)*2)
		sb.WriteString("SELECT rid FROM seen WHERE rid IN (")
		args := make([]any, len(part))
		for i, id := range part {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args[i] = id
		}
		sb.WriteByte(')')
		rows, err := t.scratchDB.QueryContext(ctx, sb.String(), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rid int64
			if err := rows.Scan(&rid); err != nil {
				_ = rows.Close()
				return nil, err
			}
			present[rid] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	absent := make([]int64, 0)
	for _, id := range recordIDs {
		if _, ok := present[id]; !ok {
			absent = append(absent, id)
		}
	}
	return absent, nil
}

// Close 释放内存并在持有租约锁期间安全删除临时辅助库及锁文件。
func (t *SeenTracker) Close() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.chunks = nil
	t.pending = nil
	var closeErr error
	if t.scratchDB != nil {
		closeErr = t.scratchDB.Close()
		t.scratchDB = nil
	}
	scratchPath := t.scratchPath
	if scratchPath != "" {
		removeScratchSidecars(scratchPath)
		t.scratchPath = ""
	}
	if t.lockPath != "" {
		_ = os.Remove(t.lockPath)
		t.lockPath = ""
	}
	if t.lockFile != nil {
		funlock(t.lockFile)
		_ = t.lockFile.Close()
		t.lockFile = nil
	}
	if scratchPath != "" {
		unregisterActiveSeenPath(scratchPath)
	}
	return closeErr
}
