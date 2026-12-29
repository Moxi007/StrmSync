package core

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/refresher"
	"github.com/Moxi007/StrmSync/internal/store"
)

var (
	rfc3986Unreserved [256]bool
	tmpNamePrefix     string
	tmpNameSeq        atomic.Uint64
)

func init() {
	for c := 'a'; c <= 'z'; c++ {
		rfc3986Unreserved[c] = true
	}
	for c := 'A'; c <= 'Z'; c++ {
		rfc3986Unreserved[c] = true
	}
	for c := '0'; c <= '9'; c++ {
		rfc3986Unreserved[c] = true
	}
	rfc3986Unreserved['-'] = true
	rfc3986Unreserved['_'] = true
	rfc3986Unreserved['.'] = true
	rfc3986Unreserved['~'] = true

	var seed [4]byte
	_, _ = rand.Read(seed[:])
	tmpNamePrefix = hex.EncodeToString(seed[:])
}

func nextTempName() string {
	n := tmpNameSeq.Add(1)
	return ".strmsync-" + tmpNamePrefix + "-" + strconv.FormatUint(n, 36) + ".tmp"
}

// Writer 提供原子 .strm 写入、零分配 RFC 3986 URL 编码、保 mtime 比对及 MP 原生 STRM 识别。
type Writer struct {
	dirCache sync.Map
}

func NewWriter() *Writer {
	return &Writer{}
}

// ClearDirCache 清空单轮扫描的目录存在缓存。
func (w *Writer) ClearDirCache() {
	w.dirCache.Range(func(k, _ any) bool {
		w.dirCache.Delete(k)
		return true
	})
}

// ComputeStrmPath 根据任务 dst 与相对路径计算 .strm 输出路径，并强制校验结果严格位于 task.Dst 内。
func ComputeStrmPath(task *config.TaskConfig, relPath string) (string, error) {
	if task == nil || strings.TrimSpace(task.Dst) == "" {
		return "", errors.New("输出目录未配置")
	}
	cleanRel, err := validateRelPath(relPath, "无效相对路径", "相对路径包含非法穿越段 '..'")
	if err != nil {
		return "", err
	}
	ext := path.Ext(cleanRel)
	baseNoExt := strings.TrimSuffix(cleanRel, ext)
	if baseNoExt == "" {
		return "", fmt.Errorf("无法推导 .strm 文件名: %q", relPath)
	}
	dstRoot := config.CleanPosixPath(task.Dst)
	target := filepath.Join(dstRoot, filepath.FromSlash(baseNoExt+".strm"))
	cleanTarget := config.CleanPosixPath(target)
	if !pathSameOrUnderClean(cleanTarget, dstRoot) || cleanTarget == dstRoot {
		return "", fmt.Errorf("目标路径越界: %s", target)
	}
	return target, nil
}

// ComputeCompanionPath 根据任务 dst 与相对路径计算伴生文件输出路径，强制校验在 task.Dst 内。
func ComputeCompanionPath(task *config.TaskConfig, relPath string) (string, error) {
	if task == nil || strings.TrimSpace(task.Dst) == "" {
		return "", errors.New("输出目录未配置")
	}
	cleanRel, err := validateRelPath(relPath, "无效伴生相对路径", "伴生相对路径包含非法穿越段 '..'")
	if err != nil {
		return "", err
	}
	dstRoot := config.CleanPosixPath(task.Dst)
	target := filepath.Join(dstRoot, filepath.FromSlash(cleanRel))
	cleanTarget := config.CleanPosixPath(target)
	if !pathSameOrUnderClean(cleanTarget, dstRoot) || cleanTarget == dstRoot {
		return "", fmt.Errorf("伴生路径越界: %s", target)
	}
	return target, nil
}

// RenderContent 按任务配置生成 .strm 文件内容（支持 local/url 模式、RFC 3986 编码与最长前缀路径映射）。
func RenderContent(task *config.TaskConfig, srcPath, relPath string) (string, error) {
	if task == nil {
		return "", errors.New("任务配置为空")
	}
	var content string
	switch task.Mode {
	case config.ModeURL:
		cleanRel := strings.TrimLeft(strings.ReplaceAll(relPath, `\`, "/"), "/")
		encoded := EscapeRFC3986Path(cleanRel)
		prefix := strings.TrimRight(strings.TrimSpace(task.URLPrefix), "/")
		content = prefix + "/" + encoded
	default:
		content = strings.ReplaceAll(srcPath, `\`, "/")
	}
	if len(task.PathMappings) > 0 {
		content = refresher.ApplyPathMappings(content, task.PathMappings)
	}
	// 防止多行注入
	if strings.ContainsAny(content, "\r\n\x00") {
		return "", errors.New("生成的 STRM 内容包含非法控制字符")
	}
	return content, nil
}

// EscapeRFC3986Path 单遍零冗余分配执行严格 RFC 3986 §2.3 百分号编码（保留 '/'，空格编为 %20，非安全字节编为大写 %XX）。
func EscapeRFC3986Path(relPath string) string {
	extra := 0
	hasBackslash := false
	for i := 0; i < len(relPath); i++ {
		c := relPath[i]
		if c == '/' || rfc3986Unreserved[c] {
			continue
		}
		if c == '\\' {
			hasBackslash = true
			continue
		}
		extra += 2
	}
	if extra == 0 && !hasBackslash {
		return relPath
	}

	const hexChars = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(relPath) + extra)
	for i := 0; i < len(relPath); i++ {
		c := relPath[i]
		if c == '/' || rfc3986Unreserved[c] {
			b.WriteByte(c)
		} else if c == '\\' {
			b.WriteByte('/')
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[c>>4])
			b.WriteByte(hexChars[c&0x0f])
		}
	}
	return b.String()
}

// WriteAtomic 原子写入 .strm 文件：
// 1. 目标不存在时直接跳过 os.ReadFile，避免冷启动无效 ENOENT 读取；
// 2. 若目标文件已存在且内容完全一致，跳过写盘并保留原 mtime（返回 written=false）；
// 3. 始终通过同目录临时文件 + os.Rename 原子替换，绝不直写最终路径导致 Emby 读到半文件。
func (w *Writer) WriteAtomic(dstPath, content string, dryRun bool) (written bool, err error) {
	written, _, _, err = w.WriteAtomicChecked(dstPath, content, 0, nil, false, dryRun)
	return written, err
}

// ErrNativeMPStrmProtected 表示目标路径已被 MoviePilot 原生重定向 STRM 占用，禁止覆盖。
var ErrNativeMPStrmProtected = errors.New("安全拦截：目标文件为 MoviePilot 原生重定向 STRM，拒绝覆盖")

// WriteAtomicChecked 在 WriteAtomic 基础上支持可信本地高精度文件系统的三元（size + mtime_ns + content_hash）免读快路径。
// 不可信文件系统（FUSE/SMB/NFS/FAT）或 strict_verify 时一律回退 os.ReadFile 逐字节比对；
// 对磁盘已存在的 MoviePilot 原生重定向 STRM 始终硬拦截拒绝覆盖。
func (w *Writer) WriteAtomicChecked(
	dstPath, content string,
	contentHash uint64,
	cached *store.FileRecord,
	trustedFS bool,
	dryRun bool,
) (written bool, strmSize int64, strmMtimeNS int64, err error) {
	want := []byte(content)
	fi, statErr := os.Stat(dstPath)
	if statErr == nil {
		diskSize := fi.Size()
		diskMtimeNS := fi.ModTime().UnixNano()
		if trustedFS && cached != nil && contentHash != 0 &&
			cached.ContentHash == contentHash &&
			cached.StrmSize == diskSize &&
			cached.StrmMtimeNS == diskMtimeNS {
			return false, diskSize, diskMtimeNS, nil
		}
		existing, rErr := os.ReadFile(dstPath)
		if rErr != nil {
			if !os.IsNotExist(rErr) {
				// 既有文件不可读时按 fail-closed 拒绝覆盖，防止绕过 MP 原生重定向 STRM 保护
				return false, diskSize, diskMtimeNS, fmt.Errorf("读取既有目标 STRM 失败（无法核验是否原生重定向文件，拒绝覆盖）(%s): %w", dstPath, rErr)
			}
		} else {
			if isNativeMPStrmBytes(existing) {
				return false, diskSize, diskMtimeNS, fmt.Errorf("%w (%s)", ErrNativeMPStrmProtected, dstPath)
			}
			if bytes.Equal(existing, want) {
				return false, diskSize, diskMtimeNS, nil
			}
		}
	}
	if dryRun {
		return true, int64(len(want)), 0, nil
	}
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return false, 0, 0, fmt.Errorf("创建目标目录失败 (%s): %w", dir, err)
	}
	size, mtimeNS, err := writeFileAtomicStat(dstPath, want, 0o644)
	if err != nil && errors.Is(err, os.ErrNotExist) {
		// 目录可能被 GC 清理或外部删除：失效目录缓存并重建目录后重试一次
		w.InvalidateDir(dir)
		if mkErr := w.EnsureDir(dir); mkErr != nil {
			return false, 0, 0, fmt.Errorf("重建目标目录失败 (%s): %w", dir, mkErr)
		}
		size, mtimeNS, err = writeFileAtomicStat(dstPath, want, 0o644)
	}
	if err != nil {
		return false, 0, 0, err
	}
	return true, size, mtimeNS, nil
}

// InvalidateDir 清除指定目录的缓存条目（用于目录被 GC 清理或遭遇 ENOENT 时自动重建）。
func (w *Writer) InvalidateDir(dir string) {
	if w == nil || dir == "" {
		return
	}
	w.dirCache.Delete(filepath.Clean(dir))
}

// EnsureDir 带轻量缓存与指数退避重试的目录创建（处理挂载盘/网络存储偶发 I/O 抖动）。
func (w *Writer) EnsureDir(dir string) error {
	clean := filepath.Clean(dir)
	if _, ok := w.dirCache.Load(clean); ok {
		return nil
	}
	var lastErr error
	backoff := 80 * time.Millisecond
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(backoff)
			backoff *= 2
		}
		if err := os.MkdirAll(clean, 0o755); err != nil {
			lastErr = err
			continue
		}
		w.dirCache.Store(clean, struct{}{})
		return nil
	}
	return lastErr
}

func writeFileAtomicStat(dstPath string, data []byte, perm os.FileMode) (size int64, mtimeNS int64, err error) {
	dir := filepath.Dir(dstPath)
	tmpPath := filepath.Join(dir, nextTempName())

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil {
		return 0, 0, fmt.Errorf("创建临时文件失败: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, 0, fmt.Errorf("写入临时文件失败: %w", err)
	}
	if fi, sErr := f.Stat(); sErr == nil {
		size = fi.Size()
		mtimeNS = fi.ModTime().UnixNano()
	} else {
		size = int64(len(data))
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, fmt.Errorf("关闭临时文件失败: %w", err)
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, fmt.Errorf("原子替换文件失败: %w", err)
	}
	return size, mtimeNS, nil
}

// WriteStreamAtomic 将流式内容原子写入目标文件（供 GDrive 元数据流式下载与本地复制复用）。
func (w *Writer) WriteStreamAtomic(dstPath string, copyFn func(dst io.Writer) error, perm os.FileMode) error {
	_, _, err := w.WriteStreamAtomicStat(dstPath, copyFn, perm)
	return err
}

// WriteStreamAtomicStat 在原子流式落盘的同时返回写入后文件的 size 与 mtime_ns。
func (w *Writer) WriteStreamAtomicStat(dstPath string, copyFn func(dst io.Writer) error, perm os.FileMode) (size int64, mtimeNS int64, err error) {
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return 0, 0, err
	}
	tmpPath := filepath.Join(dir, nextTempName())

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil && errors.Is(err, os.ErrNotExist) {
		w.InvalidateDir(dir)
		if mkErr := w.EnsureDir(dir); mkErr != nil {
			return 0, 0, mkErr
		}
		f, err = os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	}
	if err != nil {
		return 0, 0, err
	}
	if err := copyFn(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, 0, err
	}
	if fi, sErr := f.Stat(); sErr == nil {
		size = fi.Size()
		mtimeNS = fi.ModTime().UnixNano()
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return 0, 0, err
	}
	return size, mtimeNS, nil
}

func isNativeMPStrmBytes(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	if len(data) > 512 {
		data = data[:512]
	}
	line := strings.ToLower(strings.TrimSpace(string(data)))
	if !strings.HasPrefix(line, "http://") && !strings.HasPrefix(line, "https://") {
		return false
	}
	for _, marker := range []string{
		"/redirect/p/",
		"/redirect/s/u115/",
		"/redirect/s/u139/",
		"/redirect/share/",
	} {
		if strings.Contains(line, marker) {
			return true
		}
	}
	if strings.Contains(line, "/redirect/") && (strings.Contains(line, "pick_code=") || strings.Contains(line, "sig=")) {
		return true
	}
	return false
}

// NativeStrmState 表示目标 .strm 的三态安全识别结果（严格区分不存在、非原生、原生、不可读未知）。
type NativeStrmState int

const (
	NativeStrmAbsent NativeStrmState = iota
	NativeStrmNotNative
	NativeStrmIsNative
	NativeStrmUnknown // 读取/打开失败，按 fail-closed 禁止覆盖与删除
)

// InspectNativeMPStrmFile 以三态语义检测目标 .strm 是否属于 MoviePilot 原生重定向 STRM。
func InspectNativeMPStrmFile(strmPath string) (NativeStrmState, error) {
	f, err := os.Open(strmPath)
	if err != nil {
		if os.IsNotExist(err) {
			return NativeStrmAbsent, nil
		}
		return NativeStrmUnknown, err
	}
	defer f.Close()
	var buf [512]byte
	n, rErr := f.Read(buf[:])
	if rErr != nil && !errors.Is(rErr, io.EOF) {
		return NativeStrmUnknown, rErr
	}
	if n <= 0 {
		return NativeStrmNotNative, nil
	}
	if isNativeMPStrmBytes(buf[:n]) {
		return NativeStrmIsNative, nil
	}
	return NativeStrmNotNative, nil
}

// IsNativeMPStrmFile 识别目标 .strm 是否属于 MoviePilot-Neo-Go 原生 115 / 移动云盘 / 分享直挂生成的重定向文件。
// 命中时 StrmSync 的任何 GC/清理逻辑均必须硬拦截跳过，绝不误伤原生 STRM。
func IsNativeMPStrmFile(strmPath string) bool {
	state, _ := InspectNativeMPStrmFile(strmPath)
	return state == NativeStrmIsNative
}
