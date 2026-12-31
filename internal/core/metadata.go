package core

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
)

var dirLevelMetaBases = map[string]bool{
	"tvshow":      true,
	"movie":       true,
	"poster":      true,
	"fanart":      true,
	"banner":      true,
	"landscape":   true,
	"clearart":    true,
	"clearlogo":   true,
	"logo":        true,
	"disc":        true,
	"backdrop":    true,
	"folder":      true,
	"thumb":       true,
	"season-all":  true,
	"season-spec": true,
}

// ClassifyCompanionScope 区分伴生文件的归属范围：目录级（tvshow.nfo / poster.jpg 等）或文件级（与视频同干名）。
func ClassifyCompanionScope(relPath string) (scope string, ownerRel string) {
	clean := strings.TrimLeft(strings.ReplaceAll(relPath, `\`, "/"), "/")
	dir := path.Dir(clean)
	if dir == "." {
		dir = ""
	}
	base := path.Base(clean)
	ext := path.Ext(base)
	stem := strings.ToLower(strings.TrimSuffix(base, ext))

	if dirLevelMetaBases[stem] || strings.HasPrefix(stem, "season") && (strings.Contains(stem, "-poster") || strings.Contains(stem, "-fanart") || strings.Contains(stem, "-banner") || strings.Contains(stem, "-thumb")) {
		return store.MetaScopeDir, dir
	}
	// 剥离已知多语字幕段（movie.zh-cn.srt -> movie）或图片后缀（movie-poster.jpg -> movie）以计算归属干名
	ownerStem := stripCompanionDecorators(strings.TrimSuffix(base, ext))
	if dir == "" {
		return store.MetaScopeFile, ownerStem
	}
	return store.MetaScopeFile, dir + "/" + ownerStem
}

func stripCompanionDecorators(stem string) string {
	low := strings.ToLower(stem)
	for _, suf := range companionSuffixes {
		if strings.HasSuffix(low, suf) && len(stem) > len(suf) {
			return stem[:len(stem)-len(suf)]
		}
	}
	// 若存在 .zh-cn / .chs / .eng 等短语言段，尝试提取主干名（最多剥一层短后缀）
	if idx := strings.LastIndexByte(stem, '.'); idx > 0 && len(stem)-idx <= 8 {
		tail := strings.ToLower(stem[idx+1:])
		if isLikelyLangTag(tail) {
			return stem[:idx]
		}
	}
	return stem
}

func isLikelyLangTag(tag string) bool {
	if tag == "" || len(tag) > 7 {
		return false
	}
	switch tag {
	case "zh", "zh-cn", "zh-tw", "zh-hk", "chs", "cht", "sc", "tc", "en", "eng", "ja", "jpn", "ko", "kor", "fr", "de", "es", "default", "forced", "sdh", "hi", "cc":
		return true
	}
	return false
}

// IsMetadataMatch 判断文件名是否命中任务的元数据或字幕扩展名白名单且未被黑名单排除。
func IsMetadataMatch(task *config.TaskConfig, filename string) bool {
	if task == nil || !task.HasCompanionSync() {
		return false
	}
	return CompileTaskPlan(task).MatchesMetadata(filename)
}

// ResolveCompanionMode 解析伴生文件应采用的同步方式（copy / symlink）。
// 若任务已启用对应分组则严格按该分组配置；若调用方在未开启开关时直接单文件调用（如单测），则按元数据默认方式兜底。
func ResolveCompanionMode(task *config.TaskConfig, filename string) string {
	if task == nil {
		return config.MetadataModeCopy
	}
	plan := CompileTaskPlan(task)
	if matched, mode := plan.CompanionMode(filename); matched {
		return mode
	}
	base := path.Base(strings.ReplaceAll(filename, `\`, "/"))
	ext := lowerExtASCII(path.Ext(base))
	if _, ok := plan.SubExts[ext]; ok && task.SyncSubtitles {
		return plan.SubMode
	}
	return task.EffectiveMetadataMode()
}

// SyncCompanionSymlinkTracked 创建或增量校验单个伴生文件的软链接（支持本地与所有直连数据源）。
// 当目标文件系统不支持符号链接或原子替换失败时，返回 fallbackCopy=true，由调用方按源类型回退本地复制或远程下载。
func (w *Writer) SyncCompanionSymlinkTracked(
	task *config.TaskConfig,
	linkTarget, relPath, fileID string,
	srcSize, srcModTime int64,
	existing *store.MetadataRecord,
	dryRun bool,
) (synced bool, dstPath string, dstSize int64, dstMtimeNS int64, fallbackCopy bool, err error) {
	dstPath, err = ComputeCompanionPath(task, relPath)
	if err != nil {
		return false, "", 0, 0, false, err
	}
	linkTarget = strings.TrimSpace(linkTarget)
	if linkTarget == "" || strings.ContainsAny(linkTarget, "\r\n\x00") {
		return false, dstPath, 0, 0, true, fmt.Errorf("无效的伴生软链接目标路径: %q", linkTarget)
	}
	if fi, statErr := os.Lstat(dstPath); statErr == nil {
		if !task.MetadataOverwrite {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), false, nil
		}
		isSymlink := fi.Mode()&os.ModeSymlink != 0
		modeMatches := false
		if isSymlink {
			if target, rErr := os.Readlink(dstPath); rErr == nil && target == linkTarget {
				modeMatches = true
			}
		}
		if modeMatches && existing != nil && existing.Status == store.MetaStatusSynced &&
			existing.FileID == fileID &&
			(srcSize == 0 || existing.SrcSize == srcSize) &&
			(srcModTime == 0 || existing.SrcModTime == srcModTime) &&
			existing.DstSize == fi.Size() && existing.DstMtimeNS == fi.ModTime().UnixNano() {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), false, nil
		}
	}
	if dryRun {
		return true, dstPath, srcSize, 0, false, nil
	}
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return false, dstPath, 0, 0, false, err
	}
	tmpLink := filepath.Join(dir, nextTempName())
	sErr := os.Symlink(linkTarget, tmpLink)
	if sErr != nil && os.IsNotExist(sErr) {
		w.InvalidateDir(dir)
		if mkErr := w.EnsureDir(dir); mkErr == nil {
			sErr = os.Symlink(linkTarget, tmpLink)
		}
	}
	if sErr != nil {
		return false, dstPath, 0, 0, true, sErr
	}
	if rErr := os.Rename(tmpLink, dstPath); rErr != nil {
		_ = os.Remove(tmpLink)
		return false, dstPath, 0, 0, true, rErr
	}
	if fi, lErr := os.Lstat(dstPath); lErr == nil {
		return true, dstPath, fi.Size(), fi.ModTime().UnixNano(), false, nil
	}
	return true, dstPath, 0, 0, false, nil
}

// SyncLocalCompanionFile 同步单个本地伴生元数据/字幕文件（支持 copy 原子写入与 symlink 回退 copy）。
func (w *Writer) SyncLocalCompanionFile(task *config.TaskConfig, srcFile, relPath string, dryRun bool) (synced bool, err error) {
	synced, _, _, _, err = w.SyncLocalCompanionFileTracked(task, srcFile, relPath, 0, 0, nil, dryRun)
	return synced, err
}

// SyncLocalCompanionFileTracked 在支持 metadata_index 增量跳过的前提下同步单个本地伴生文件。
func (w *Writer) SyncLocalCompanionFileTracked(
	task *config.TaskConfig,
	srcFile, relPath string,
	srcSize, srcModTime int64,
	existing *store.MetadataRecord,
	dryRun bool,
) (synced bool, dstPath string, dstSize int64, dstMtimeNS int64, err error) {
	wantSymlink := ResolveCompanionMode(task, relPath) == config.MetadataModeSymlink
	if wantSymlink {
		linkTarget := CompileTaskPlan(task).ResolveCompanionSymlinkTarget(srcFile)
		var fallback bool
		synced, dstPath, dstSize, dstMtimeNS, fallback, err = w.SyncCompanionSymlinkTracked(
			task, linkTarget, relPath, "", srcSize, srcModTime, existing, dryRun,
		)
		if !fallback {
			return synced, dstPath, dstSize, dstMtimeNS, err
		}
		// 跨分区或挂载不支持软链/原子替换失败时保留原文件并回退原子复制
	}
	dstPath, err = ComputeCompanionPath(task, relPath)
	if err != nil {
		return false, "", 0, 0, err
	}
	if fi, statErr := os.Lstat(dstPath); statErr == nil {
		if !task.MetadataOverwrite {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), nil
		}
		isSymlink := fi.Mode()&os.ModeSymlink != 0
		if !isSymlink && existing != nil && existing.Status == store.MetaStatusSynced &&
			srcSize > 0 && existing.SrcSize == srcSize && existing.SrcModTime == srcModTime &&
			existing.DstSize == fi.Size() && existing.DstMtimeNS == fi.ModTime().UnixNano() {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), nil
		}
	}
	if dryRun {
		return true, dstPath, srcSize, 0, nil
	}
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return false, dstPath, 0, 0, err
	}
	dstSize, dstMtimeNS, err = w.WriteStreamAtomicStat(dstPath, func(dst io.Writer) error {
		in, oErr := os.Open(srcFile)
		if oErr != nil {
			return oErr
		}
		defer in.Close()
		_, cErr := io.Copy(dst, in)
		return cErr
	}, 0o644)
	if err != nil {
		return false, dstPath, 0, 0, fmt.Errorf("复制伴生文件失败 (%s): %w", dstPath, err)
	}
	return true, dstPath, dstSize, dstMtimeNS, nil
}

// SyncLocalDirCompanions 扫描某个本地视频所在目录并同步其伴生文件（供单文件事件 / 刮削事件复用）。
func (w *Writer) SyncLocalDirCompanions(task *config.TaskConfig, srcDir string, dryRun bool) (synced int64, errs []error) {
	if task == nil || !task.HasCompanionSync() {
		return 0, nil
	}
	f, err := os.Open(srcDir)
	if err != nil {
		return 0, []error{err}
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return 0, []error{err}
	}
	plan := CompileTaskPlan(task)
	for _, d := range entries {
		if d.IsDir() {
			continue
		}
		name := d.Name()
		if !plan.MatchesMetadata(name) {
			continue
		}
		fullSrc := filepath.Join(srcDir, name)
		rel, rErr := filepath.Rel(task.Src, fullSrc)
		if rErr != nil {
			continue
		}
		ok, sErr := w.SyncLocalCompanionFile(task, fullSrc, filepath.ToSlash(rel), dryRun)
		if sErr != nil {
			errs = append(errs, sErr)
		} else if ok {
			synced++
		}
	}
	return synced, errs
}

// SyncRemoteCompanionFile 通过远程下载器（如 GDrive API）流式原子下载伴生文件。
func (w *Writer) SyncRemoteCompanionFile(ctx context.Context, dl source.MetadataDownloader, task *config.TaskConfig, fileID, relPath string, dryRun bool) (synced bool, err error) {
	synced, _, _, _, err = w.SyncRemoteCompanionFileTracked(ctx, dl, task, fileID, relPath, 0, 0, nil, dryRun)
	return synced, err
}

// MaxRemoteCompanionBytes 为远程伴生元数据下载的单文件全局硬上限（默认 64 MiB），防止异常远端耗尽目标磁盘。
var MaxRemoteCompanionBytes int64 = 64 << 20

type limitedCompanionWriter struct {
	dst     io.Writer
	limit   int64
	written int64
}

func (lw *limitedCompanionWriter) Write(p []byte) (int, error) {
	if lw.written+int64(len(p)) > lw.limit {
		return 0, fmt.Errorf("伴生文件下载体积超过限制 (%d 字节)", lw.limit)
	}
	n, err := lw.dst.Write(p)
	lw.written += int64(n)
	return n, err
}

// SyncRemoteCompanionFileTracked 支持基于 metadata_index 跳过未变更远程伴生文件的流式原子下载。
func (w *Writer) SyncRemoteCompanionFileTracked(
	ctx context.Context,
	dl source.MetadataDownloader,
	task *config.TaskConfig,
	fileID, relPath string,
	srcSize, srcModTime int64,
	existing *store.MetadataRecord,
	dryRun bool,
) (synced bool, dstPath string, dstSize int64, dstMtimeNS int64, err error) {
	if dl == nil || strings.TrimSpace(fileID) == "" {
		return false, "", 0, 0, nil
	}
	dstPath, err = ComputeCompanionPath(task, relPath)
	if err != nil {
		return false, "", 0, 0, err
	}
	hardMax := MaxRemoteCompanionBytes
	if hardMax <= 0 {
		hardMax = 64 << 20
	}
	if srcSize > hardMax {
		return false, dstPath, 0, 0, fmt.Errorf("伴生文件声明体积 (%d 字节) 超过安全上限 (%d 字节)", srcSize, hardMax)
	}
	if fi, statErr := os.Lstat(dstPath); statErr == nil {
		if !task.MetadataOverwrite {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), nil
		}
		if fi.Mode().IsRegular() && existing != nil && existing.Status == store.MetaStatusSynced &&
			existing.FileID == fileID &&
			(srcSize == 0 || existing.SrcSize == srcSize) &&
			(srcModTime == 0 || existing.SrcModTime == srcModTime) &&
			existing.DstSize == fi.Size() && existing.DstMtimeNS == fi.ModTime().UnixNano() {
			return false, dstPath, fi.Size(), fi.ModTime().UnixNano(), nil
		}
	}
	if dryRun {
		return true, dstPath, srcSize, 0, nil
	}
	writeLimit := hardMax
	if srcSize > 0 && srcSize < writeLimit {
		writeLimit = srcSize
	}
	dstSize, dstMtimeNS, err = w.WriteStreamAtomicStat(dstPath, func(dst io.Writer) error {
		lw := &limitedCompanionWriter{dst: dst, limit: writeLimit}
		return dl.DownloadFile(ctx, fileID, lw)
	}, 0o644)
	if err != nil {
		return false, dstPath, 0, 0, fmt.Errorf("下载伴生文件失败 (%s): %w", dstPath, err)
	}
	return true, dstPath, dstSize, dstMtimeNS, nil
}
