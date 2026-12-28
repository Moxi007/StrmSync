package core

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

// IsMetadataMatch 判断文件名是否命中任务的伴生元数据扩展名白名单且未被黑名单排除。
func IsMetadataMatch(task *config.TaskConfig, filename string) bool {
	if task == nil || !task.SyncMetadata {
		return false
	}
	base := filepath.Base(filename)
	ext := strings.ToLower(filepath.Ext(base))
	if ext == "" || ext == ".strm" {
		return false
	}
	matched := false
	for _, allowed := range task.MetadataExtensions {
		if strings.EqualFold(ext, allowed) {
			matched = true
			break
		}
	}
	if !matched {
		return false
	}
	lowerBase := strings.ToLower(base)
	for _, kw := range task.MetadataBlacklist {
		if kw != "" && strings.Contains(lowerBase, strings.ToLower(kw)) {
			return false
		}
	}
	return true
}

// SyncLocalCompanionFile 同步单个本地伴生元数据文件（支持 copy 原子写入与 symlink 回退 copy）。
func (w *Writer) SyncLocalCompanionFile(task *config.TaskConfig, srcFile, relPath string, dryRun bool) (synced bool, err error) {
	dstPath, err := ComputeCompanionPath(task, relPath)
	if err != nil {
		return false, err
	}
	if !task.MetadataOverwrite {
		if _, statErr := os.Lstat(dstPath); statErr == nil {
			return false, nil
		}
	}
	if dryRun {
		return true, nil
	}
	if err := w.EnsureDir(filepath.Dir(dstPath)); err != nil {
		return false, err
	}
	if task.MetadataMode == config.MetadataModeSymlink {
		_ = os.Remove(dstPath)
		if err := os.Symlink(srcFile, dstPath); err == nil {
			return true, nil
		}
		// 跨分区或挂载不支持软链时回退原子复制
	}
	err = w.WriteStreamAtomic(dstPath, func(dst io.Writer) error {
		in, oErr := os.Open(srcFile)
		if oErr != nil {
			return oErr
		}
		defer in.Close()
		_, cErr := io.Copy(dst, in)
		return cErr
	}, 0o644)
	if err != nil {
		return false, fmt.Errorf("复制伴生文件失败 (%s): %w", dstPath, err)
	}
	return true, nil
}

// SyncLocalDirCompanions 扫描某个本地视频所在目录并同步其伴生文件（如字幕/NFO/海报）。
func (w *Writer) SyncLocalDirCompanions(task *config.TaskConfig, srcDir string, dryRun bool) (synced int64, errs []error) {
	if task == nil || !task.SyncMetadata {
		return 0, nil
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return 0, []error{err}
	}
	for _, d := range entries {
		if d.IsDir() {
			continue
		}
		name := d.Name()
		if !IsMetadataMatch(task, name) {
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
	if dl == nil || strings.TrimSpace(fileID) == "" {
		return false, nil
	}
	dstPath, err := ComputeCompanionPath(task, relPath)
	if err != nil {
		return false, err
	}
	if !task.MetadataOverwrite {
		if _, statErr := os.Lstat(dstPath); statErr == nil {
			return false, nil
		}
	}
	if dryRun {
		return true, nil
	}
	err = w.WriteStreamAtomic(dstPath, func(dst io.Writer) error {
		return dl.DownloadFile(ctx, fileID, dst)
	}, 0o644)
	if err != nil {
		return false, fmt.Errorf("下载伴生文件失败 (%s): %w", dstPath, err)
	}
	return true, nil
}
