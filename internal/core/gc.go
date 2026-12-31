package core

import (
	"container/heap"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/store"
)

// GCResult 汇总单次安全垃圾回收的执行结果。
type GCResult struct {
	DeletedStrm     int64
	DeletedMetadata int64
	DeletedDirs     int64
	BumpedMiss      int64
	SkippedNativeMP int64
	Bypassed        bool
	BypassReason    string
	Errors          []error
}

var companionSuffixes = []string{
	"-poster", "-fanart", "-banner", "-thumb", "-landscape", "-clearart", "-logo", "-disc", "-clearlogo", "-backdrop",
}

const gcMiniBatchLimit = 64

// RunSafeGC 执行统一单遍安全垃圾回收（兼容无 SeenTracker 的直接调用与存量单测）。
func RunSafeGC(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	scanStart int64,
	dryRun bool,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (*GCResult, error) {
	return RunSafeGCWithLock(ctx, st, task, scanStart, dryRun, nil, log, onDeleted)
}

// RunSafeGCWithLock 支持与实时事件路径共享任务级读写锁，在删除每批过期记录前二次核验其未被事件刷新。
func RunSafeGCWithLock(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	scanStart int64,
	dryRun bool,
	taskMu *sync.RWMutex,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (*GCResult, error) {
	return RunSafeGCWithSeen(ctx, st, task, 0, scanStart, nil, dryRun, taskMu, log, onDeleted)
}

// RunSafeGCWithSeen 基于稳定 record_id SeenTracker + revision 守卫 + active->deleting->deleted 崩溃可恢复状态机执行安全 GC：
// 1. 先收敛上次崩溃遗留的 gc_status='deleting' 记录；
// 2. 缺席发现：有 SeenTracker 时通过 (task_id, record_id) 顺序流式差集发现缺席，无 SeenTracker 时兼容 IterateStaleFiles；
// 3. 连续未见阈值：未达 miss_threshold 按 record_id 显式事务批量递增 miss_count；
// 4. 大面积误删保护：totalRecords >= 10 且超 max_delete_ratio 自动熔断；
// 5. 按目录聚合小批次（≤64条/批），每小批全程持有 taskMu.Lock() 完成 复核 -> deleting -> os.Remove -> 条件 DELETE；
// 6. 同目录伴生仅 ReadDir 一次消除 O(K²)，孤儿目录清理采用深度最大堆消除 O(D²)。
func RunSafeGCWithSeen(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	scanRev int64,
	scanStart int64,
	seen *store.SeenTracker,
	dryRun bool,
	taskMu *sync.RWMutex,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (*GCResult, error) {
	res := &GCResult{}
	if task == nil || st == nil {
		return res, nil
	}
	if !task.GC.DeleteInvalidStrm {
		return res, nil
	}

	dstRoot := config.CleanPosixPath(task.Dst)
	metaExtSet := buildAllowedMetaExtSet(task.AllCompanionExtensions())

	// 0. 崩溃恢复：优先收敛此前遗留的 gc_status='deleting' 记录（仅非 dryRun）
	if !dryRun {
		recoverDeletingFiles(ctx, st, task, dstRoot, scanRev, scanStart, taskMu, metaExtSet, log, onDeleted, res)
		recoverDeletingMetadata(ctx, st, task, dstRoot, scanRev, taskMu, res)
	}

	totalRecords, err := st.CountTaskFiles(ctx, task.ID)
	if err != nil {
		return res, fmt.Errorf("统计任务索引数失败: %w", err)
	}
	if totalRecords == 0 {
		return res, nil
	}

	missThreshold := task.GC.MissThreshold
	if missThreshold <= 0 {
		missThreshold = 1
	}
	maxDeleteRatio := task.GC.MaxDeleteRatio
	if maxDeleteRatio <= 0 || maxDeleteRatio > 1.0 {
		maxDeleteRatio = config.DefaultGCMaxDeleteRatio
	}

	var toBumpIDs []int64
	var toDelete []store.FileRecord

	classifyAbsent := func(rec store.FileRecord) {
		if scanRev > 0 && rec.SeenRev >= scanRev {
			return
		}
		if scanStart > 0 && rec.LastSeen >= scanStart {
			return
		}
		if rec.MissCount+1 < missThreshold {
			toBumpIDs = append(toBumpIDs, rec.RecordID)
		} else {
			toDelete = append(toDelete, rec)
		}
	}

	if seen != nil {
		err = st.IterateTaskFilesByRecordID(ctx, task.ID, 2000, func(page []store.FileRecord) error {
			ids := make([]int64, len(page))
			byID := make(map[int64]store.FileRecord, len(page))
			for i, rec := range page {
				ids[i] = rec.RecordID
				byID[rec.RecordID] = rec
			}
			absentIDs, fErr := seen.FilterAbsent(ctx, ids)
			if fErr != nil {
				return fErr
			}
			for _, id := range absentIDs {
				classifyAbsent(byID[id])
			}
			return nil
		})
	} else {
		err = st.IterateStaleFiles(ctx, task.ID, scanStart, 1000, func(rec store.FileRecord) error {
			classifyAbsent(rec)
			return nil
		})
	}
	if err != nil {
		return res, fmt.Errorf("遍历缺席索引失败: %w", err)
	}

	// 非 dryRun 时仅对满足版本守卫的缺席记录批量递增 miss_count
	if len(toBumpIDs) > 0 && !dryRun {
		if taskMu != nil {
			taskMu.Lock()
		}
		bumpErr := st.BatchIncrementMissByRecordIDs(ctx, task.ID, toBumpIDs, scanRev, scanStart)
		if taskMu != nil {
			taskMu.Unlock()
		}
		if bumpErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("更新未见计数失败: %w", bumpErr))
		} else {
			res.BumpedMiss = int64(len(toBumpIDs))
		}
	} else {
		res.BumpedMiss = int64(len(toBumpIDs))
	}

	if len(toDelete) == 0 {
		return res, nil
	}

	// 大面积误删保护（当索引总量 >= 10 且删除比例超阈值时熔断；小库 < 10 允许正常清理）
	if totalRecords >= 10 {
		ratio := float64(len(toDelete)) / float64(totalRecords)
		if ratio > maxDeleteRatio {
			res.Bypassed = true
			res.BypassReason = fmt.Sprintf(
				"触发大面积删除保护：待删 %d / 总数 %d (%.1f%% > 阈值 %.1f%%)，已中止 GC",
				len(toDelete), totalRecords, ratio*100, maxDeleteRatio*100,
			)
			if log != nil {
				log.Log("WARN", res.BypassReason, map[string]any{"task": task.Name})
			}
			return res, nil
		}
	}

	if dryRun {
		res.DeletedStrm = int64(len(toDelete))
		return res, nil
	}

	// 按父目录排序后拼装 ≤64 条的小批次（可合并相邻小目录减少 WAL 事务数）；每小批全程持 taskMu.Lock()
	sort.Slice(toDelete, func(i, j int) bool {
		di, dj := filepath.Dir(toDelete[i].StrmPath), filepath.Dir(toDelete[j].StrmPath)
		if di != dj {
			return di < dj
		}
		return toDelete[i].StrmPath < toDelete[j].StrmPath
	})

	var deletedPaths []string
	for off := 0; off < len(toDelete); off += gcMiniBatchLimit {
		if ctx.Err() != nil {
			break
		}
		end := min(off+gcMiniBatchLimit, len(toDelete))
		batchDeleted := executeGCMiniBatch(ctx, st, task, dstRoot, toDelete[off:end], scanRev, scanStart, taskMu, metaExtSet, log, res)
		for _, p := range batchDeleted {
			deletedPaths = append(deletedPaths, p)
			if onDeleted != nil {
				onDeleted(p)
			}
		}
	}

	if (task.GC.DeleteInvalidMetadata || task.GC.CleanEmptyDirs) && len(deletedPaths) > 0 {
		if taskMu != nil {
			taskMu.Lock()
		}
		orphanMetaDel, dirsDel, dirErrs := cleanupOrphanDirsTracked(
			ctx, st, task.ID, dstRoot, deletedPaths, scanRev,
			task.GC.DeleteInvalidMetadata,
			task.GC.CleanEmptyDirs,
			task.AllCompanionExtensions(),
		)
		if taskMu != nil {
			taskMu.Unlock()
		}
		res.DeletedMetadata += orphanMetaDel
		res.DeletedDirs += dirsDel
		res.Errors = append(res.Errors, dirErrs...)
	}

	return res, nil
}

// deleteTrackedMetadataRecords 按 status='deleting' -> os.Remove -> FinalizeDeletedMetadata 崩溃可恢复状态机删除一批已追踪伴生记录。
func deleteTrackedMetadataRecords(
	ctx context.Context,
	st *store.Store,
	taskID, dstRoot string,
	recs []store.MetadataRecord,
	maxSeenRev int64,
) (removedCount int64, removedPaths map[string]struct{}, errs []error) {
	removedPaths = make(map[string]struct{}, len(recs))
	if st == nil || len(recs) == 0 {
		return 0, removedPaths, nil
	}
	var ids []int64
	validRecs := make([]store.MetadataRecord, 0, len(recs))
	for _, r := range recs {
		if r.RecordID <= 0 || r.DstPath == "" {
			continue
		}
		cleanDst := config.CleanPosixPath(r.DstPath)
		if !config.PathSameOrUnder(cleanDst, dstRoot) || cleanDst == dstRoot {
			errs = append(errs, fmt.Errorf("安全拦截：拒绝删除越界伴生路径 %s", r.DstPath))
			continue
		}
		ids = append(ids, r.RecordID)
		validRecs = append(validRecs, r)
	}
	if len(ids) == 0 {
		return 0, removedPaths, errs
	}
	marked, err := st.MarkMetadataDeletingIDs(ctx, taskID, ids, maxSeenRev)
	if err != nil {
		return 0, removedPaths, append(errs, fmt.Errorf("标记待删伴生索引失败: %w", err))
	}
	if len(marked) == 0 {
		return 0, removedPaths, errs
	}

	var deletedIDs []int64
	failedErrs := make(map[int64]string)
	for _, r := range validRecs {
		if _, ok := marked[r.RecordID]; !ok {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		if rErr := os.Remove(r.DstPath); rErr != nil && !os.IsNotExist(rErr) {
			failedErrs[r.RecordID] = rErr.Error()
			errs = append(errs, fmt.Errorf("删除伴生文件失败 (%s): %w", r.DstPath, rErr))
			continue
		} else if rErr == nil {
			removedCount++
		}
		deletedIDs = append(deletedIDs, r.RecordID)
		removedPaths[config.CleanPosixPath(r.DstPath)] = struct{}{}
	}
	if fErr := st.FinalizeDeletedMetadata(ctx, taskID, deletedIDs, failedErrs, maxSeenRev); fErr != nil {
		errs = append(errs, fmt.Errorf("提交伴生索引删除失败: %w", fErr))
	}
	return removedCount, removedPaths, errs
}

// executeGCMiniBatch 在单小批内全程持有 taskMu.Lock() 执行：
// 1. MarkFilesDeletingIDs (active -> deleting，RETURNING record_id，带 seen_rev / last_seen 守卫)
// 2. 同目录单次 ReadDir 缓存 + 逐条安全护栏检查 + os.Remove + 关联伴生清理
// 3. RevertFilesActive (原生 STRM/越界保护恢复) + FinalizeDeletedFiles (带 gc_status='deleting' 条件 DELETE)
func executeGCMiniBatch(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	dstRoot string,
	batch []store.FileRecord,
	scanRev int64,
	scanStart int64,
	taskMu *sync.RWMutex,
	metaExtSet map[string]bool,
	log *pluginsdk.Logger,
	res *GCResult,
) []string {
	if taskMu != nil {
		taskMu.Lock()
		defer taskMu.Unlock()
	}

	ids := make([]int64, len(batch))
	for i, r := range batch {
		ids[i] = r.RecordID
	}
	markedIDs, err := st.MarkFilesDeletingIDs(ctx, task.ID, ids, scanRev, scanStart)
	if err != nil {
		res.Errors = append(res.Errors, fmt.Errorf("标记待删索引失败: %w", err))
		return nil
	}
	if len(markedIDs) == 0 {
		return nil
	}

	// 按目录缓存 ReadDir 结果，确保同目录仅扫描一次（O(K)）
	dirEntriesCache := make(map[string][]os.DirEntry)
	removedNamesByDir := make(map[string]map[string]struct{})
	getDirEntries := func(dir string) ([]os.DirEntry, map[string]struct{}) {
		if !task.GC.DeleteInvalidMetadata || dir == "" || dir == "." {
			return nil, nil
		}
		if entries, ok := dirEntriesCache[dir]; ok {
			return entries, removedNamesByDir[dir]
		}
		var entries []os.DirEntry
		if f, oErr := os.Open(dir); oErr == nil {
			entries, _ = f.ReadDir(-1)
			_ = f.Close()
		}
		dirEntriesCache[dir] = entries
		rm := make(map[string]struct{})
		removedNamesByDir[dir] = rm
		return entries, rm
	}

	var deletedIDs []int64
	var revertIDs []int64
	failedErrs := make(map[int64]string)
	var deletedPaths []string
	srcRoot := config.CleanPosixPath(task.Src)

	// 批量查一次仍被其他 gc_status='active' 记录占用的物理 STRM（因为 markedIDs 已置 deleting，单次索引批查即可）
	markedStrmPaths := make([]string, 0, len(markedIDs))
	ownerStems := make([]string, 0, len(markedIDs))
	ownerFileIDs := make([]string, 0, len(markedIDs))
	ownerStemByRID := make(map[int64]string, len(markedIDs))
	for _, cur := range batch {
		if _, ok := markedIDs[cur.RecordID]; !ok {
			continue
		}
		if cur.StrmPath != "" {
			markedStrmPaths = append(markedStrmPaths, cur.StrmPath)
		}
		if task.GC.DeleteInvalidMetadata {
			if rel, rErr := filepath.Rel(srcRoot, cur.SrcPath); rErr == nil {
				relSlash := filepath.ToSlash(rel)
				stem := strings.TrimSuffix(relSlash, filepath.Ext(relSlash))
				if stem != "" {
					ownerStemByRID[cur.RecordID] = stem
					ownerStems = append(ownerStems, stem)
				}
			}
			if cur.FileID != "" {
				ownerFileIDs = append(ownerFileIDs, cur.FileID)
			}
		}
	}
	sharedStrmKeys, shErr := st.FindActiveStrmKeys(ctx, task.ID, markedStrmPaths)
	if shErr != nil {
		markedList := make([]int64, 0, len(markedIDs))
		for id := range markedIDs {
			markedList = append(markedList, id)
		}
		_ = st.RevertFilesActive(ctx, task.ID, markedList)
		res.Errors = append(res.Errors, fmt.Errorf("批量检查共享 STRM 归属失败: %w", shErr))
		return nil
	}

	// 单次批量查询本小批所有视频的文件级伴生归属（消除每文件 1 次 SQLite 往返）
	ownedMetaByStem := make(map[string][]store.MetadataRecord)
	ownedMetaByFID := make(map[string][]store.MetadataRecord)
	if task.GC.DeleteInvalidMetadata && (len(ownerStems) > 0 || len(ownerFileIDs) > 0) {
		allOwned, mErr := st.ListFileScopedMetadataByOwners(ctx, task.ID, ownerStems, ownerFileIDs)
		if mErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("批量查询文件级伴生归属失败: %w", mErr))
		} else {
			for _, mr := range allOwned {
				if mr.OwnerRelPath != "" {
					ownedMetaByStem[mr.OwnerRelPath] = append(ownedMetaByStem[mr.OwnerRelPath], mr)
				}
				if mr.OwnerFileID != "" {
					ownedMetaByFID[mr.OwnerFileID] = append(ownedMetaByFID[mr.OwnerFileID], mr)
				}
			}
		}
	}

	for _, cur := range batch {
		if _, ok := markedIDs[cur.RecordID]; !ok {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		strmPath := cur.StrmPath
		if strmPath == "" {
			deletedIDs = append(deletedIDs, cur.RecordID)
			continue
		}
		if !config.PathSameOrUnder(strmPath, dstRoot) || config.CleanPosixPath(strmPath) == dstRoot {
			revertIDs = append(revertIDs, cur.RecordID)
			res.Errors = append(res.Errors, fmt.Errorf("安全拦截：拒绝删除越界路径 %s", strmPath))
			continue
		}
		// 若仍有其他活跃源路径映射到同一规范碰撞键 strm_key（含大小写或 NFC/Unicode 折叠等价），仅删失效索引，绝不误删共用物理 STRM
		if _, shared := sharedStrmKeys[store.NormalizePathKey(strmPath)]; shared {
			deletedIDs = append(deletedIDs, cur.RecordID)
			continue
		}
		nativeState, nErr := InspectNativeMPStrmFile(strmPath)
		switch nativeState {
		case NativeStrmIsNative:
			revertIDs = append(revertIDs, cur.RecordID)
			res.SkippedNativeMP++
			if log != nil {
				log.Log("WARN", "检测到 MoviePilot 原生重定向 STRM，GC 已自动保护跳过", map[string]any{
					"task":      task.Name,
					"strm_path": strmPath,
				})
			}
			continue
		case NativeStrmUnknown:
			revertIDs = append(revertIDs, cur.RecordID)
			res.Errors = append(res.Errors, fmt.Errorf("无法读取目标 STRM 以核验原生保护状态，已跳过删除 (%s): %w", strmPath, nErr))
			continue
		}
		if rErr := os.Remove(strmPath); rErr != nil && !os.IsNotExist(rErr) {
			failedErrs[cur.RecordID] = rErr.Error()
			res.Errors = append(res.Errors, fmt.Errorf("删除失效 STRM 失败 (%s): %w", strmPath, rErr))
			continue
		}
		deletedIDs = append(deletedIDs, cur.RecordID)
		res.DeletedStrm++
		deletedPaths = append(deletedPaths, strmPath)

		dir := filepath.Dir(strmPath)
		if task.GC.DeleteInvalidMetadata {
			entries, rmSet := getDirEntries(dir)
			if rmSet != nil {
				rmSet[filepath.Base(strmPath)] = struct{}{}
			}
			// 1) 优先按预查的 metadata_index scope='file' + owner 归属，且进入 deleting 前与磁盘清理共用兄弟 STRM 最长精确基名保护（修复 B3）
			trackedRemoved := make(map[string]struct{})
			var ownedMetas []store.MetadataRecord
			seenMetaID := make(map[int64]struct{})
			if stem := ownerStemByRID[cur.RecordID]; stem != "" {
				for _, mr := range ownedMetaByStem[stem] {
					if _, dup := seenMetaID[mr.RecordID]; !dup {
						seenMetaID[mr.RecordID] = struct{}{}
						ownedMetas = append(ownedMetas, mr)
					}
				}
			}
			if cur.FileID != "" {
				for _, mr := range ownedMetaByFID[cur.FileID] {
					if _, dup := seenMetaID[mr.RecordID]; !dup {
						seenMetaID[mr.RecordID] = struct{}{}
						ownedMetas = append(ownedMetas, mr)
					}
				}
			}
			if len(ownedMetas) > 0 {
				filteredOwned, fErr := filterOwnedMetadataAgainstSiblings(dir, strmPath, ownedMetas, entries, rmSet)
				if fErr != nil {
					res.Errors = append(res.Errors, fmt.Errorf("校验伴生兄弟 STRM 归属失败 (%s): %w", dir, fErr))
				} else if len(filteredOwned) > 0 {
					cnt, rmPaths, mErrs := deleteTrackedMetadataRecords(ctx, st, task.ID, dstRoot, filteredOwned, scanRev)
					res.DeletedMetadata += cnt
					res.Errors = append(res.Errors, mErrs...)
					for p := range rmPaths {
						trackedRemoved[p] = struct{}{}
					}
				}
			}

			// 2) 兼容磁盘上未入库的历史文件级伴生，但严格避开其他兄弟 .strm 的更精确归属与已入库 dir 级伴生
			if len(entries) > 0 {
				for p := range trackedRemoved {
					if filepath.Dir(p) == config.CleanPosixPath(dir) {
						rmSet[filepath.Base(p)] = struct{}{}
					}
				}
				n, _, compErrs := deleteRelatedCompanionsFromEntries(ctx, st, task.ID, dstRoot, dir, strmPath, entries, rmSet, metaExtSet, scanRev)
				res.DeletedMetadata += n
				res.Errors = append(res.Errors, compErrs...)
			}
		}
	}

	if len(revertIDs) > 0 {
		if rErr := st.RevertFilesActive(ctx, task.ID, revertIDs); rErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("恢复受保护索引状态失败: %w", rErr))
		}
	}
	if len(deletedIDs) > 0 || len(failedErrs) > 0 {
		if fErr := st.FinalizeDeletedFiles(ctx, task.ID, deletedIDs, failedErrs, scanRev, scanStart); fErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("批量提交失效索引删除失败: %w", fErr))
		}
	}
	return deletedPaths
}

func recoverDeletingFiles(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	dstRoot string,
	scanRev int64,
	scanStart int64,
	taskMu *sync.RWMutex,
	metaExtSet map[string]bool,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
	res *GCResult,
) {
	leftovers, err := st.ListDeletingFiles(ctx, task.ID, 500)
	if err != nil || len(leftovers) == 0 {
		return
	}
	for off := 0; off < len(leftovers); off += gcMiniBatchLimit {
		end := min(off+gcMiniBatchLimit, len(leftovers))
		deleted := executeGCMiniBatch(ctx, st, task, dstRoot, leftovers[off:end], scanRev, scanStart, taskMu, metaExtSet, log, res)
		for _, p := range deleted {
			if onDeleted != nil {
				onDeleted(p)
			}
		}
	}
}

func recoverDeletingMetadata(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	dstRoot string,
	scanRev int64,
	taskMu *sync.RWMutex,
	res *GCResult,
) {
	if taskMu != nil {
		taskMu.Lock()
		defer taskMu.Unlock()
	}
	leftovers, err := st.ListDeletingMetadata(ctx, task.ID, 500)
	if err != nil {
		res.Errors = append(res.Errors, fmt.Errorf("查询残留待删伴生索引失败: %w", err))
		return
	}
	if len(leftovers) == 0 {
		return
	}
	cnt, _, errs := deleteTrackedMetadataRecords(ctx, st, task.ID, dstRoot, leftovers, scanRev)
	res.DeletedMetadata += cnt
	res.Errors = append(res.Errors, errs...)
}

// DeleteSingleEntry 安全删除单条已索引源路径对应的 .strm 文件、伴生文件与索引记录（兼容旧签名）。
func DeleteSingleEntry(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	srcPath string,
	dryRun bool,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (deleted bool, err error) {
	return DeleteSingleEntryWithRev(ctx, st, task, srcPath, 0, "", dryRun, log, onDeleted)
}

// DeleteSingleEntryWithRev 在安全删除单条索引与 .strm 的同时写入身份指纹 tombstone 并联动清理文件级 metadata_index。
func DeleteSingleEntryWithRev(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	srcPath string,
	eventRev int64,
	providerToken string,
	dryRun bool,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (deleted bool, err error) {
	return DeleteSingleEntryWithFallback(ctx, st, task, srcPath, nil, eventRev, providerToken, dryRun, log, onDeleted)
}

// DeleteSingleEntryWithFallback 安全删除单条源路径对应的 .strm、关联伴生与索引记录，并写入 tombstone：
// - 若数据库尚无记录但调用方传入了从在途 dbBatcher 剔除的 fallbackRec（确认由本插件刚写入），安全清理其 STRM 并写入完整指纹墓碑；
// - 若既无索引也无 fallbackRec，绝不触碰磁盘物理文件，但在 eventRev > 0 时仍写入删除屏障墓碑，防止在途扫描/pendingVideos 重新生成已删文件；
// - 若存在更高 seen_rev 记录（rec.SeenRev > eventRev），直接拒绝过期删除，不碰磁盘也不写墓碑。
func DeleteSingleEntryWithFallback(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	srcPath string,
	fallbackRec *store.FileRecord,
	eventRev int64,
	providerToken string,
	dryRun bool,
	log *pluginsdk.Logger,
	onDeleted func(strmPath string),
) (deleted bool, err error) {
	if task == nil || st == nil {
		return false, nil
	}
	rec, err := st.GetFile(ctx, task.ID, srcPath)
	if err != nil {
		return false, err
	}
	if rec == nil && fallbackRec != nil {
		rc := *fallbackRec
		rec = &rc
	}
	if rec == nil {
		if !dryRun && eventRev > 0 {
			// 未确认托管的物理文件绝不删除，但必须写入删除屏障墓碑阻止在途扫描/pendingVideos 复活
			if _, tErr := st.DeleteFileAndRecordTombstone(ctx, store.Tombstone{
				TaskID:        task.ID,
				SrcPath:       srcPath,
				SourceType:    task.SourceType,
				DeletedRev:    eventRev,
				ProviderToken: providerToken,
			}); tErr != nil {
				return false, tErr
			}
		}
		return false, nil
	}
	if eventRev > 0 && rec.SeenRev > eventRev {
		return false, nil
	}
	strmPath := rec.StrmPath
	if strmPath == "" {
		return false, nil
	}
	dstRoot := config.CleanPosixPath(task.Dst)
	if !config.PathSameOrUnder(strmPath, dstRoot) || config.CleanPosixPath(strmPath) == dstRoot {
		return false, fmt.Errorf("安全拦截：拒绝删除越界路径 %s", strmPath)
	}
	nativeState, nErr := InspectNativeMPStrmFile(strmPath)
	switch nativeState {
	case NativeStrmIsNative:
		if log != nil {
			log.Log("WARN", "检测到 MoviePilot 原生重定向 STRM，拒绝联动删除", map[string]any{"strm_path": strmPath})
		}
		return false, nil
	case NativeStrmUnknown:
		return false, fmt.Errorf("无法读取目标 STRM 以核验原生保护状态，拒绝删除 (%s): %w", strmPath, nErr)
	}
	if dryRun {
		return true, nil
	}

	shared, shErr := st.HasOtherActiveFileWithStrmPath(ctx, task.ID, strmPath, rec.SrcPath)
	if shErr != nil {
		return false, shErr
	}

	metaMaxRev := int64(0)
	if eventRev > 0 {
		metaMaxRev = eventRev + 1
	}

	removed := false
	var firstCompErr error
	if task.GC.DeleteInvalidStrm && !shared {
		if rErr := os.Remove(strmPath); rErr == nil {
			removed = true
		} else if !os.IsNotExist(rErr) {
			return false, rErr
		}
		if task.GC.DeleteInvalidMetadata {
			dir := filepath.Dir(strmPath)
			var dirEntries []os.DirEntry
			if f, oErr := os.Open(dir); oErr == nil {
				dirEntries, _ = f.ReadDir(-1)
				_ = f.Close()
			}
			alreadyRm := map[string]struct{}{filepath.Base(strmPath): {}}
			trackedRemoved := make(map[string]struct{})
			var ownerStem string
			if rel, rErr := filepath.Rel(config.CleanPosixPath(task.Src), rec.SrcPath); rErr == nil {
				relSlash := filepath.ToSlash(rel)
				ownerStem = strings.TrimSuffix(relSlash, filepath.Ext(relSlash))
			}
			if ownedMetas, mErr := st.ListFileScopedMetadataByOwner(ctx, task.ID, ownerStem, rec.FileID); mErr != nil {
				firstCompErr = mErr
			} else if len(ownedMetas) > 0 {
				filteredOwned, fErr := filterOwnedMetadataAgainstSiblings(dir, strmPath, ownedMetas, dirEntries, alreadyRm)
				if fErr != nil {
					firstCompErr = fErr
				} else if len(filteredOwned) > 0 {
					_, rmSet, mErrs := deleteTrackedMetadataRecords(ctx, st, task.ID, dstRoot, filteredOwned, metaMaxRev)
					for p := range rmSet {
						trackedRemoved[p] = struct{}{}
					}
					if len(mErrs) > 0 && firstCompErr == nil {
						firstCompErr = mErrs[0]
					}
				}
			}
			_, _, cErrs := deleteRelatedCompanionsWithPaths(ctx, st, task.ID, dstRoot, strmPath, task.AllCompanionExtensions(), trackedRemoved, metaMaxRev)
			if len(cErrs) > 0 && firstCompErr == nil {
				firstCompErr = cErrs[0]
			}
		}
		if task.GC.DeleteInvalidMetadata || task.GC.CleanEmptyDirs {
			_, _, dErrs := cleanupOrphanDirsTracked(
				ctx, st, task.ID, dstRoot, []string{strmPath}, metaMaxRev,
				task.GC.DeleteInvalidMetadata,
				task.GC.CleanEmptyDirs,
				task.AllCompanionExtensions(),
			)
			if len(dErrs) > 0 && firstCompErr == nil {
				firstCompErr = dErrs[0]
			}
		}
	}

	if eventRev > 0 {
		if _, err := st.DeleteFileAndRecordTombstone(ctx, store.Tombstone{
			TaskID:        task.ID,
			SrcPath:       rec.SrcPath,
			SourceType:    task.SourceType,
			DeletedRev:    eventRev,
			ProviderToken: providerToken,
			FileID:        rec.FileID,
			FileSize:      rec.FileSize,
			ModTime:       rec.ModTime,
		}); err != nil {
			return removed, err
		}
	} else {
		if err := st.BatchDeleteFiles(ctx, task.ID, []string{rec.SrcPath}); err != nil {
			return removed, err
		}
	}

	if removed && onDeleted != nil {
		onDeleted(strmPath)
	}
	return removed, firstCompErr
}

func buildAllowedMetaExtSet(allowedExts []string) map[string]bool {
	source := allowedExts
	if len(source) == 0 {
		source = config.DefaultCompanionExtensions
	}
	extSet := make(map[string]bool, len(source))
	for _, e := range source {
		low := strings.ToLower(strings.TrimSpace(e))
		if low == "" || low == ".strm" {
			continue
		}
		if !strings.HasPrefix(low, ".") {
			low = "." + low
		}
		extSet[low] = true
	}
	return extSet
}

// collectRemainingStrmBases 收集目录内除当前待删 strmPath 及 alreadyRemoved 之外所有存活 .strm 的小写基名。
func collectRemainingStrmBases(strmFileName string, entries []os.DirEntry, alreadyRemoved map[string]struct{}) []string {
	var bases []string
	for _, d := range entries {
		if d.IsDir() {
			continue
		}
		n := d.Name()
		if n == strmFileName {
			continue
		}
		if _, gone := alreadyRemoved[n]; gone {
			continue
		}
		if strings.EqualFold(filepath.Ext(n), ".strm") {
			b := store.NormalizePathKey(strings.TrimSuffix(n, filepath.Ext(n)))
			if b != "" {
				bases = append(bases, b)
			}
		}
	}
	return bases
}

// isOwnedByMoreSpecificSibling 判断候选伴生基名是否归属于目录内更长/更精确匹配的存活兄弟 .strm（如 Show.en.strm > Show.strm）。
func isOwnedByMoreSpecificSibling(deletingStrmBase, candidateBase string, remainingStrmBases []string) bool {
	for _, other := range remainingStrmBases {
		if other != deletingStrmBase && len(other) > len(deletingStrmBase) && isCompanionForBase(other, candidateBase) {
			return true
		}
	}
	return false
}

// filterOwnedMetadataAgainstSiblings 在将数据库归属伴生标记为 deleting 前，使用与磁盘清理一致的最长精确基名保护过滤掉归属兄弟 STRM 的条目（修复 B3）。
func filterOwnedMetadataAgainstSiblings(
	dir, strmPath string,
	owned []store.MetadataRecord,
	entries []os.DirEntry,
	alreadyRemoved map[string]struct{},
) ([]store.MetadataRecord, error) {
	if len(owned) == 0 {
		return nil, nil
	}
	cleanDir := config.CleanPosixPath(dir)
	dirCache := map[string][]os.DirEntry{}
	if len(entries) > 0 {
		dirCache[cleanDir] = entries
	}
	getEntries := func(targetDir string) ([]os.DirEntry, error) {
		cd := config.CleanPosixPath(targetDir)
		if cached, ok := dirCache[cd]; ok {
			return cached, nil
		}
		f, err := os.Open(cd)
		if err != nil {
			if os.IsNotExist(err) {
				dirCache[cd] = nil
				return nil, nil
			}
			return nil, err
		}
		des, rErr := f.ReadDir(-1)
		_ = f.Close()
		if rErr != nil {
			return nil, rErr
		}
		dirCache[cd] = des
		return des, nil
	}

	strmFileName := filepath.Base(strmPath)
	strmBase := store.NormalizePathKey(strings.TrimSuffix(strmFileName, filepath.Ext(strmFileName)))
	out := make([]store.MetadataRecord, 0, len(owned))
	for _, mr := range owned {
		if mr.DstPath == "" {
			continue
		}
		metaDir := config.CleanPosixPath(filepath.Dir(mr.DstPath))
		des, err := getEntries(metaDir)
		if err != nil {
			return nil, err
		}
		var rmMap map[string]struct{}
		if metaDir == cleanDir {
			rmMap = alreadyRemoved
		}
		siblings := collectRemainingStrmBases(strmFileName, des, rmMap)
		metaName := filepath.Base(mr.DstPath)
		candBase := store.NormalizePathKey(strings.TrimSuffix(metaName, filepath.Ext(metaName)))
		if strmBase != "" && isOwnedByMoreSpecificSibling(strmBase, candBase, siblings) {
			continue
		}
		out = append(out, mr)
	}
	return out, nil
}

func deleteRelatedCompanionsFromEntries(
	ctx context.Context,
	st *store.Store,
	taskID, dstRoot, dir, strmPath string,
	entries []os.DirEntry,
	alreadyRemoved map[string]struct{},
	extSet map[string]bool,
	maxSeenRev int64,
) (int64, []string, []error) {
	strmFileName := filepath.Base(strmPath)
	strmBase := store.NormalizePathKey(strings.TrimSuffix(strmFileName, filepath.Ext(strmFileName)))
	if strmBase == "" {
		return 0, nil, nil
	}

	// 收集同目录剩余活跃 .strm 基名，防止删 Show.strm 时误删属于 Show.S01E01.strm / Show.en.strm 的伴生文件
	remainingStrmBases := collectRemainingStrmBases(strmFileName, entries, alreadyRemoved)

	var candidatePaths []string
	candidateNames := make(map[string]string)
	symlinkCandidates := make(map[string]bool)
	for _, d := range entries {
		if d.IsDir() {
			continue
		}
		isSymlink := d.Type()&os.ModeSymlink != 0
		name := d.Name()
		if _, gone := alreadyRemoved[name]; gone {
			continue
		}
		ext := strings.ToLower(filepath.Ext(name))
		if ext == ".strm" || !extSet[ext] {
			continue
		}
		base := store.NormalizePathKey(strings.TrimSuffix(name, filepath.Ext(name)))
		if !isCompanionForBase(strmBase, base) {
			continue
		}
		if isOwnedByMoreSpecificSibling(strmBase, base, remainingStrmBases) {
			continue
		}
		full := config.CleanPosixPath(filepath.Join(dir, name))
		candidatePaths = append(candidatePaths, full)
		candidateNames[full] = name
		if isSymlink {
			symlinkCandidates[full] = true
		}
	}

	if len(candidatePaths) == 0 {
		return 0, nil, nil
	}

	// 核对 metadata_index：查询失败时严格 fail-closed 保留全部候选文件，严禁降级为无保护物理删除（修复 H5）
	var trackedFileRecs []store.MetadataRecord
	trackedByDst := make(map[string]store.MetadataRecord)
	if st != nil && taskID != "" {
		recs, err := st.ListMetadataByDstPaths(ctx, taskID, candidatePaths)
		if err != nil {
			return 0, nil, []error{fmt.Errorf("查询伴生归属索引失败，已跳过清理以防越权删除: %w", err)}
		}
		for _, r := range recs {
			clean := config.CleanPosixPath(r.DstPath)
			trackedByDst[clean] = r
			if r.Scope != store.MetaScopeDir {
				trackedFileRecs = append(trackedFileRecs, r)
			}
		}
	}

	var deleted int64
	var removedPaths []string
	var errs []error

	if len(trackedFileRecs) > 0 {
		cnt, rmSet, mErrs := deleteTrackedMetadataRecords(ctx, st, taskID, dstRoot, trackedFileRecs, maxSeenRev)
		deleted += cnt
		errs = append(errs, mErrs...)
		for p := range rmSet {
			removedPaths = append(removedPaths, p)
			if name, ok := candidateNames[p]; ok {
				alreadyRemoved[name] = struct{}{}
			}
		}
	}

	for _, full := range candidatePaths {
		if _, tracked := trackedByDst[full]; tracked {
			continue
		}
		// 未经 metadata_index 登记的外部符号链接绝不删除
		if symlinkCandidates[full] {
			continue
		}
		if rErr := os.Remove(full); rErr == nil {
			deleted++
			alreadyRemoved[candidateNames[full]] = struct{}{}
			removedPaths = append(removedPaths, full)
		} else if !os.IsNotExist(rErr) {
			errs = append(errs, fmt.Errorf("删除伴生文件失败 (%s): %w", full, rErr))
		}
	}
	return deleted, removedPaths, errs
}

func deleteRelatedCompanionsWithPaths(
	ctx context.Context,
	st *store.Store,
	taskID, dstRoot, strmPath string,
	allowedExts []string,
	preRemoved map[string]struct{},
	maxSeenRev int64,
) (int64, []string, []error) {
	dir := filepath.Dir(strmPath)
	f, err := os.Open(dir)
	if err != nil {
		return 0, nil, nil
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return 0, nil, nil
	}
	alreadyRemoved := map[string]struct{}{
		filepath.Base(strmPath): {},
	}
	cleanDir := config.CleanPosixPath(dir)
	for p := range preRemoved {
		if filepath.Dir(p) == cleanDir {
			alreadyRemoved[filepath.Base(p)] = struct{}{}
		}
	}
	return deleteRelatedCompanionsFromEntries(ctx, st, taskID, dstRoot, dir, strmPath, entries, alreadyRemoved, buildAllowedMetaExtSet(allowedExts), maxSeenRev)
}

func isCompanionForBase(strmBase, candidateBase string) bool {
	if candidateBase == strmBase {
		return true
	}
	if !strings.HasPrefix(candidateBase, strmBase) {
		return false
	}
	rest := candidateBase[len(strmBase):]
	// 支持多语字幕后缀，如 movie.zh-cn.srt / movie.chs.ass
	if strings.HasPrefix(rest, ".") {
		return true
	}
	for _, suf := range companionSuffixes {
		if rest == suf {
			return true
		}
	}
	return false
}

// dirDepthItem 用于最大堆按路径深度降序（同深度字典序升序）逐层自底向上清理目录，复杂度 O(D log D)。
type dirDepthItem struct {
	path  string
	depth int
}

type dirDepthHeap []dirDepthItem

func (h dirDepthHeap) Len() int { return len(h) }
func (h dirDepthHeap) Less(i, j int) bool {
	if h[i].depth != h[j].depth {
		return h[i].depth > h[j].depth
	}
	return h[i].path < h[j].path
}
func (h dirDepthHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *dirDepthHeap) Push(x any)   { *h = append(*h, x.(dirDepthItem)) }
func (h *dirDepthHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// cleanupOrphanDirsTracked 从已删除 STRM 所在目录自底向上清理孤儿目录级元数据与空目录（最大堆 O(D log D)）：
//   - 严格限定在 dstRoot 之内且绝不触碰 dstRoot 本身；
//   - 仅当目录内无其他子目录、无 .strm、无符号链接、无非元数据文件时，才在 deleteOrphanMeta=true 时按 metadata_index deleting 状态机清理伴生；
//   - 按最深目录优先逐层向上，确保兄弟子目录全部清理后再检查共享父目录。
func cleanupOrphanDirsTracked(
	ctx context.Context,
	st *store.Store,
	taskID string,
	dstRoot string,
	deletedFiles []string,
	maxSeenRev int64,
	deleteOrphanMeta bool,
	cleanEmptyDirs bool,
	allowedExts []string,
) (metaRemoved int64, dirsRemoved int64, errs []error) {
	if !deleteOrphanMeta && !cleanEmptyDirs {
		return 0, 0, nil
	}
	cleanRoot := config.CleanPosixPath(dstRoot)
	if cleanRoot == "" {
		return 0, 0, nil
	}
	var extSet map[string]bool
	if deleteOrphanMeta {
		extSet = buildAllowedMetaExtSet(allowedExts)
	}

	inQueue := make(map[string]struct{})
	pq := &dirDepthHeap{}
	heap.Init(pq)
	enqueue := func(d string) {
		if !config.PathSameOrUnder(d, cleanRoot) || d == cleanRoot {
			return
		}
		if _, exists := inQueue[d]; exists {
			return
		}
		inQueue[d] = struct{}{}
		heap.Push(pq, dirDepthItem{path: d, depth: strings.Count(d, "/")})
	}

	for _, f := range deletedFiles {
		enqueue(config.CleanPosixPath(filepath.Dir(f)))
	}

	emptiedDirs := make(map[string]bool)
	var isTrackedEmptyDir func(dir string) bool
	isTrackedEmptyDir = func(dir string) bool {
		if !emptiedDirs[dir] {
			return false
		}
		f, err := os.Open(dir)
		if err != nil {
			return false
		}
		sub, err := f.ReadDir(-1)
		_ = f.Close()
		if err != nil {
			return false
		}
		for _, sd := range sub {
			if sd.Type()&os.ModeSymlink != 0 || !sd.IsDir() {
				return false
			}
			if !isTrackedEmptyDir(config.CleanPosixPath(filepath.Join(dir, sd.Name()))) {
				return false
			}
		}
		return true
	}

	for pq.Len() > 0 {
		if ctx.Err() != nil {
			return metaRemoved, dirsRemoved, errs
		}
		cur := heap.Pop(pq).(dirDepthItem).path
		delete(inQueue, cur)

		if !config.PathSameOrUnder(cur, cleanRoot) || cur == cleanRoot {
			continue
		}

		f, err := os.Open(cur)
		if err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, err)
			}
			continue
		}
		entries, err := f.ReadDir(-1)
		_ = f.Close()
		if err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, err)
			}
			continue
		}

		var metaCandidates []string
		symlinkCandidates := make(map[string]bool)
		hasBlocker := false

		for _, d := range entries {
			name := d.Name()
			fullPath := config.CleanPosixPath(filepath.Join(cur, name))

			if d.Type()&os.ModeSymlink != 0 {
				if !deleteOrphanMeta {
					hasBlocker = true
					break
				}
				ext := strings.ToLower(filepath.Ext(name))
				if ext == "" || ext == ".strm" || !extSet[ext] {
					hasBlocker = true
					break
				}
				metaCandidates = append(metaCandidates, fullPath)
				symlinkCandidates[fullPath] = true
				continue
			}
			if d.IsDir() {
				if !cleanEmptyDirs && isTrackedEmptyDir(fullPath) {
					continue
				}
				hasBlocker = true
				break
			}
			if !deleteOrphanMeta {
				hasBlocker = true
				break
			}
			ext := strings.ToLower(filepath.Ext(name))
			if ext == "" || ext == ".strm" || !extSet[ext] {
				hasBlocker = true
				break
			}
			fi, iErr := d.Info()
			if iErr != nil || !fi.Mode().IsRegular() {
				hasBlocker = true
				break
			}
			metaCandidates = append(metaCandidates, fullPath)
		}

		if hasBlocker {
			continue
		}

		// 若候选伴生在 metadata_index 中已被更新版本刷新则视为阻断；
		// 符号链接候选必须全部已在 metadata_index 登记（外部未知软链一律阻断，严禁误删）。
		trackedByDst := make(map[string]store.MetadataRecord)
		var trackedToDelete []store.MetadataRecord
		if st != nil && taskID != "" && len(metaCandidates) > 0 {
			if recs, lErr := st.ListMetadataByDstPaths(ctx, taskID, metaCandidates); lErr != nil {
				errs = append(errs, lErr)
				continue
			} else {
				for _, r := range recs {
					clean := config.CleanPosixPath(r.DstPath)
					trackedByDst[clean] = r
					if maxSeenRev > 0 && r.SeenRev >= maxSeenRev {
						hasBlocker = true
						break
					}
					trackedToDelete = append(trackedToDelete, r)
				}
			}
		} else if len(symlinkCandidates) > 0 {
			hasBlocker = true
		}
		if !hasBlocker && len(symlinkCandidates) > 0 {
			for symPath := range symlinkCandidates {
				if _, tracked := trackedByDst[symPath]; !tracked {
					hasBlocker = true
					break
				}
			}
		}
		if hasBlocker {
			continue
		}

		removeFailed := false
		if len(trackedToDelete) > 0 {
			cnt, _, mErrs := deleteTrackedMetadataRecords(ctx, st, taskID, cleanRoot, trackedToDelete, maxSeenRev)
			metaRemoved += cnt
			if len(mErrs) > 0 {
				errs = append(errs, mErrs...)
				removeFailed = true
			}
		}
		for _, p := range metaCandidates {
			if ctx.Err() != nil {
				return metaRemoved, dirsRemoved, errs
			}
			if _, tracked := trackedByDst[p]; tracked {
				continue
			}
			if rErr := os.Remove(p); rErr != nil {
				if !os.IsNotExist(rErr) {
					errs = append(errs, rErr)
					removeFailed = true
				}
			} else {
				metaRemoved++
			}
		}
		if removeFailed {
			continue
		}

		if cleanEmptyDirs {
			if rErr := os.Remove(cur); rErr != nil {
				if !os.IsNotExist(rErr) {
					errs = append(errs, rErr)
				}
				continue
			}
			dirsRemoved++
		} else {
			emptiedDirs[cur] = true
		}

		enqueue(config.CleanPosixPath(filepath.Dir(cur)))
	}

	return metaRemoved, dirsRemoved, errs
}
