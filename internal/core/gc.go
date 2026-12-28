package core

import (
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

// RunSafeGC 执行统一单遍安全垃圾回收（三层护栏 + MP 原生 STRM 识别保护）：
// 1. 异常熔断：仅在 FullScan 且 ListErrors == 0 且未取消时允许执行；
// 2. 连续未见阈值：未达 miss_threshold 仅批量递增 miss_count；
// 3. 大面积误删保护：超出 max_delete_ratio 自动中止删除并报警；
// 4. 边界与共生保护：严格校验 PathSameOrUnder(strmPath, task.Dst) 并跳过任何 MP 原生 /redirect/ STRM。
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

// RunSafeGCWithLock 支持与实时事件路径共享任务级读写锁，在删除每条过期记录前二次核验其未被事件刷新。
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
	res := &GCResult{}
	if task == nil || st == nil {
		return res, nil
	}
	if !task.GC.DeleteInvalidStrm {
		return res, nil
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

	var toBump []string
	var toDelete []store.FileRecord

	err = st.IterateStaleFiles(ctx, task.ID, scanStart, 1000, func(rec store.FileRecord) error {
		if rec.MissCount+1 < missThreshold {
			toBump = append(toBump, rec.SrcPath)
		} else {
			toDelete = append(toDelete, rec)
		}
		return nil
	})
	if err != nil {
		return res, fmt.Errorf("遍历缺席索引失败: %w", err)
	}

	// 非 dryRun 时仅对仍早于 scanStart 的记录批量递增 miss_count，避免覆盖实时事件新刷新的记录。
	if len(toBump) > 0 && !dryRun {
		if taskMu != nil {
			taskMu.Lock()
		}
		bumpErr := st.BatchIncrementMissIfStale(ctx, task.ID, toBump, scanStart)
		if taskMu != nil {
			taskMu.Unlock()
		}
		if bumpErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("更新未见计数失败: %w", bumpErr))
		} else {
			res.BumpedMiss = int64(len(toBump))
		}
	} else {
		res.BumpedMiss = int64(len(toBump))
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

	dstRoot := config.CleanPosixPath(task.Dst)
	var deletedPaths []string

	for _, rec := range toDelete {
		if ctx.Err() != nil {
			break
		}
		var deletedPath string
		func() {
			if taskMu != nil {
				taskMu.Lock()
				defer taskMu.Unlock()
			}
			// 在锁内二次确认该索引未被并发实时事件重新写入或删除
			cur, gErr := st.GetFile(ctx, task.ID, rec.SrcPath)
			if gErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("复核失效索引失败 (%s): %w", rec.SrcPath, gErr))
				return
			}
			if cur == nil || cur.LastSeen >= scanStart {
				return
			}
			strmPath := cur.StrmPath
			if strmPath == "" {
				if _, dErr := st.DeleteFileIfStale(ctx, task.ID, cur.SrcPath, scanStart); dErr != nil {
					res.Errors = append(res.Errors, fmt.Errorf("清理空路径失效索引失败 (%s): %w", cur.SrcPath, dErr))
				}
				return
			}
			if !config.PathSameOrUnder(strmPath, dstRoot) || config.CleanPosixPath(strmPath) == dstRoot {
				res.Errors = append(res.Errors, fmt.Errorf("安全拦截：拒绝删除越界路径 %s", strmPath))
				return
			}
			if IsNativeMPStrmFile(strmPath) {
				res.SkippedNativeMP++
				if log != nil {
					log.Log("WARN", "检测到 MoviePilot 原生重定向 STRM，GC 已自动保护跳过", map[string]any{
						"task":      task.Name,
						"strm_path": strmPath,
					})
				}
				return
			}
			if err := os.Remove(strmPath); err != nil && !os.IsNotExist(err) {
				res.Errors = append(res.Errors, fmt.Errorf("删除失效 STRM 失败 (%s): %w", strmPath, err))
				return
			}
			if _, dErr := st.DeleteFileIfStale(ctx, task.ID, cur.SrcPath, scanStart); dErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("清理失效索引失败 (%s): %w", cur.SrcPath, dErr))
				return
			}
			res.DeletedStrm++
			deletedPath = strmPath
			if task.GC.DeleteInvalidMetadata {
				res.DeletedMetadata += deleteRelatedCompanions(strmPath, task.MetadataExtensions)
			}
		}()
		if deletedPath != "" {
			deletedPaths = append(deletedPaths, deletedPath)
			if onDeleted != nil {
				onDeleted(deletedPath)
			}
		}
	}

	if task.GC.CleanEmptyDirs && len(deletedPaths) > 0 {
		if taskMu != nil {
			taskMu.Lock()
		}
		dirsDel, dirErrs := cleanEmptyParentDirs(ctx, dstRoot, deletedPaths)
		if taskMu != nil {
			taskMu.Unlock()
		}
		res.DeletedDirs = dirsDel
		res.Errors = append(res.Errors, dirErrs...)
	}

	return res, nil
}

// DeleteSingleEntry 安全删除单条已索引源路径对应的 .strm 文件、伴生文件与索引记录（供增量删除与 download.file_deleted 事件使用）。
// 严格以任务索引记录为唯一删除依据：未在 file_index 中记录的路径直接跳过，避免删除非视频或非本插件托管的 STRM。
func DeleteSingleEntry(
	ctx context.Context,
	st *store.Store,
	task *config.TaskConfig,
	srcPath string,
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
	if rec == nil {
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
	if IsNativeMPStrmFile(strmPath) {
		if log != nil {
			log.Log("WARN", "检测到 MoviePilot 原生重定向 STRM，拒绝联动删除", map[string]any{"strm_path": strmPath})
		}
		return false, nil
	}
	if dryRun {
		return true, nil
	}
	removed := false
	if task.GC.DeleteInvalidStrm {
		if rErr := os.Remove(strmPath); rErr == nil {
			removed = true
		} else if !os.IsNotExist(rErr) {
			return false, rErr
		}
		if task.GC.DeleteInvalidMetadata {
			deleteRelatedCompanions(strmPath, task.MetadataExtensions)
		}
		if task.GC.CleanEmptyDirs {
			_, _ = cleanEmptyParentDirs(ctx, dstRoot, []string{strmPath})
		}
	}
	if rec != nil {
		if err := st.BatchDeleteFiles(ctx, task.ID, []string{rec.SrcPath}); err != nil {
			return removed, err
		}
	}
	if removed && onDeleted != nil {
		onDeleted(strmPath)
	}
	return removed, nil
}

func deleteRelatedCompanions(strmPath string, allowedExts []string) int64 {
	dir := filepath.Dir(strmPath)
	strmBase := strings.ToLower(strings.TrimSuffix(filepath.Base(strmPath), filepath.Ext(strmPath)))
	if strmBase == "" {
		return 0
	}
	extSet := make(map[string]bool, len(allowedExts))
	for _, e := range allowedExts {
		extSet[strings.ToLower(e)] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var deleted int64
	for _, d := range entries {
		if d.IsDir() {
			continue
		}
		name := d.Name()
		ext := strings.ToLower(filepath.Ext(name))
		if ext == ".strm" || !extSet[ext] {
			continue
		}
		base := strings.ToLower(strings.TrimSuffix(name, filepath.Ext(name)))
		if isCompanionForBase(strmBase, base) {
			if os.Remove(filepath.Join(dir, name)) == nil {
				deleted++
			}
		}
	}
	return deleted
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

func cleanEmptyParentDirs(ctx context.Context, dstRoot string, deletedFiles []string) (int64, []error) {
	cleanRoot := config.CleanPosixPath(dstRoot)
	dirSet := make(map[string]struct{})
	for _, f := range deletedFiles {
		d := config.CleanPosixPath(filepath.Dir(f))
		if config.PathSameOrUnder(d, cleanRoot) && d != cleanRoot {
			dirSet[d] = struct{}{}
		}
	}
	dirs := make([]string, 0, len(dirSet))
	for d := range dirSet {
		dirs = append(dirs, d)
	}
	// 由深到浅排序清理
	sort.Slice(dirs, func(i, j int) bool {
		return strings.Count(dirs[i], "/") > strings.Count(dirs[j], "/")
	})

	var removed int64
	var errs []error
	for _, d := range dirs {
		cur := d
		for config.PathSameOrUnder(cur, cleanRoot) && cur != cleanRoot {
			if ctx.Err() != nil {
				return removed, errs
			}
			entries, err := os.ReadDir(cur)
			if err != nil {
				if !os.IsNotExist(err) {
					errs = append(errs, err)
				}
				break
			}
			if len(entries) > 0 {
				break
			}
			if err := os.Remove(cur); err != nil {
				if !os.IsNotExist(err) {
					errs = append(errs, err)
				}
				break
			}
			removed++
			cur = config.CleanPosixPath(filepath.Dir(cur))
		}
	}
	return removed, errs
}
