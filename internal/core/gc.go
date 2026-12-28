package core

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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

	if (task.GC.DeleteInvalidMetadata || task.GC.CleanEmptyDirs) && len(deletedPaths) > 0 {
		if taskMu != nil {
			taskMu.Lock()
		}
		orphanMetaDel, dirsDel, dirErrs := cleanupOrphanDirs(
			ctx, dstRoot, deletedPaths,
			task.GC.DeleteInvalidMetadata,
			task.GC.CleanEmptyDirs,
			task.MetadataExtensions,
		)
		if taskMu != nil {
			taskMu.Unlock()
		}
		res.DeletedMetadata += orphanMetaDel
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
		if task.GC.DeleteInvalidMetadata || task.GC.CleanEmptyDirs {
			_, _, _ = cleanupOrphanDirs(
				ctx, dstRoot, []string{strmPath},
				task.GC.DeleteInvalidMetadata,
				task.GC.CleanEmptyDirs,
				task.MetadataExtensions,
			)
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

func buildAllowedMetaExtSet(allowedExts []string) map[string]bool {
	source := allowedExts
	if len(source) == 0 {
		source = config.DefaultMetadataExtensions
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

func deleteRelatedCompanions(strmPath string, allowedExts []string) int64 {
	dir := filepath.Dir(strmPath)
	strmBase := strings.ToLower(strings.TrimSuffix(filepath.Base(strmPath), filepath.Ext(strmPath)))
	if strmBase == "" {
		return 0
	}
	extSet := buildAllowedMetaExtSet(allowedExts)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var deleted int64
	for _, d := range entries {
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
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

// cleanupOrphanDirs 从已删除 STRM 所在目录自底向上清理孤儿目录级元数据（如 poster.jpg / fanart.jpg / tvshow.nfo / movie.nfo）与空目录：
//   - 严格限定在 dstRoot 之内且绝不触碰 dstRoot 本身；
//   - 仅当目录内无其他子目录、无 .strm、无符号链接、无非元数据文件时，才在 deleteOrphanMeta=true 时删除剩余元数据文件；
//   - 按当前最深目录优先逐层向上，确保兄弟子目录全部清理后再检查共享父目录（如多季剧集的剧根目录）。
func cleanupOrphanDirs(
	ctx context.Context,
	dstRoot string,
	deletedFiles []string,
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

	pending := make(map[string]struct{})
	for _, f := range deletedFiles {
		d := config.CleanPosixPath(filepath.Dir(f))
		if config.PathSameOrUnder(d, cleanRoot) && d != cleanRoot {
			pending[d] = struct{}{}
		}
	}

	// 在 cleanEmptyDirs=false 模式下仅信任本轮已清空且确实无任何文件的受追踪子树目录，绝不扫描无关兄弟目录。
	emptiedDirs := make(map[string]bool)
	var isTrackedEmptyDir func(dir string) bool
	isTrackedEmptyDir = func(dir string) bool {
		if !emptiedDirs[dir] {
			return false
		}
		sub, err := os.ReadDir(dir)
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

	for len(pending) > 0 {
		if ctx.Err() != nil {
			return metaRemoved, dirsRemoved, errs
		}
		var cur string
		maxDepth := -1
		for d := range pending {
			depth := strings.Count(d, "/")
			if depth > maxDepth || (depth == maxDepth && d < cur) {
				maxDepth = depth
				cur = d
			}
		}
		delete(pending, cur)

		if !config.PathSameOrUnder(cur, cleanRoot) || cur == cleanRoot {
			continue
		}

		entries, err := os.ReadDir(cur)
		if err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, err)
			}
			continue
		}

		var metaCandidates []string
		hasBlocker := false

		for _, d := range entries {
			name := d.Name()
			fullPath := config.CleanPosixPath(filepath.Join(cur, name))

			if d.Type()&os.ModeSymlink != 0 {
				hasBlocker = true
				break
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

		removeFailed := false
		for _, p := range metaCandidates {
			if ctx.Err() != nil {
				return metaRemoved, dirsRemoved, errs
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

		parent := config.CleanPosixPath(filepath.Dir(cur))
		if config.PathSameOrUnder(parent, cleanRoot) && parent != cleanRoot {
			pending[parent] = struct{}{}
		}
	}

	return metaRemoved, dirsRemoved, errs
}
