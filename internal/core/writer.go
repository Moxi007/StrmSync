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
	"strings"
	"sync"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/refresher"
)

// Writer 提供原子 .strm 写入、RFC 3986 URL 编码、保 mtime 比对及 MP 原生 STRM 识别。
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
	cleanRel := strings.TrimLeft(strings.ReplaceAll(strings.TrimSpace(relPath), `\`, "/"), "/")
	if cleanRel == "" || strings.ContainsRune(cleanRel, '\x00') {
		return "", fmt.Errorf("无效相对路径: %q", relPath)
	}
	for _, seg := range strings.Split(cleanRel, "/") {
		if seg == ".." {
			return "", fmt.Errorf("相对路径包含非法穿越段 '..': %q", relPath)
		}
	}
	ext := path.Ext(cleanRel)
	baseNoExt := strings.TrimSuffix(cleanRel, ext)
	if baseNoExt == "" {
		return "", fmt.Errorf("无法推导 .strm 文件名: %q", relPath)
	}
	dstRoot := config.CleanPosixPath(task.Dst)
	target := filepath.Join(dstRoot, filepath.FromSlash(baseNoExt+".strm"))
	if !config.PathSameOrUnder(target, dstRoot) || config.CleanPosixPath(target) == dstRoot {
		return "", fmt.Errorf("目标路径越界: %s", target)
	}
	return target, nil
}

// ComputeCompanionPath 根据任务 dst 与相对路径计算伴生文件输出路径，强制校验在 task.Dst 内。
func ComputeCompanionPath(task *config.TaskConfig, relPath string) (string, error) {
	if task == nil || strings.TrimSpace(task.Dst) == "" {
		return "", errors.New("输出目录未配置")
	}
	cleanRel := strings.TrimLeft(strings.ReplaceAll(strings.TrimSpace(relPath), `\`, "/"), "/")
	if cleanRel == "" || strings.ContainsRune(cleanRel, '\x00') {
		return "", fmt.Errorf("无效伴生相对路径: %q", relPath)
	}
	for _, seg := range strings.Split(cleanRel, "/") {
		if seg == ".." {
			return "", fmt.Errorf("伴生相对路径包含非法穿越段 '..': %q", relPath)
		}
	}
	dstRoot := config.CleanPosixPath(task.Dst)
	target := filepath.Join(dstRoot, filepath.FromSlash(cleanRel))
	if !config.PathSameOrUnder(target, dstRoot) || config.CleanPosixPath(target) == dstRoot {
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

// EscapeRFC3986Path 对相对路径按段执行严格 RFC 3986 §2.3 百分号编码（保留 '/'，空格编码为 %20，+ / & / [] / 中文均编为大写 %XX）。
func EscapeRFC3986Path(relPath string) string {
	norm := strings.ReplaceAll(relPath, `\`, "/")
	segs := strings.Split(norm, "/")
	for i, seg := range segs {
		if seg == "" {
			continue
		}
		segs[i] = escapeRFC3986Segment(seg)
	}
	return strings.Join(segs, "/")
}

func escapeRFC3986Segment(seg string) string {
	const hexChars = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(seg) * 2)
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[c>>4])
			b.WriteByte(hexChars[c&0x0f])
		}
	}
	return b.String()
}

// WriteAtomic 原子写入 .strm 文件：
// 1. 若目标文件已存在且内容完全一致，跳过写盘并保留原 mtime（返回 written=false）；
// 2. dryRun=true 时仅返回是否需要写入，不产生磁盘副作用；
// 3. 写入同目录临时文件后 os.Rename 原子替换，避免 Emby 读到截断内容。
func (w *Writer) WriteAtomic(dstPath, content string, dryRun bool) (written bool, err error) {
	want := []byte(content)
	if existing, rErr := os.ReadFile(dstPath); rErr == nil {
		if bytes.Equal(existing, want) {
			return false, nil
		}
	}
	if dryRun {
		return true, nil
	}
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return false, fmt.Errorf("创建目标目录失败 (%s): %w", dir, err)
	}
	if err := writeFileAtomic(dstPath, want, 0o644); err != nil {
		return false, err
	}
	return true, nil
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

func writeFileAtomic(dstPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dstPath)
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmpPath := filepath.Join(dir, ".strmsync-"+hex.EncodeToString(rnd[:])+".tmp")

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil {
		return fmt.Errorf("创建临时文件失败: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("写入临时文件失败: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("关闭临时文件失败: %w", err)
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("原子替换文件失败: %w", err)
	}
	return nil
}

// WriteStreamAtomic 将流式内容原子写入目标文件（供 GDrive 元数据流式下载与本地复制复用）。
func (w *Writer) WriteStreamAtomic(dstPath string, copyFn func(dst io.Writer) error, perm os.FileMode) error {
	dir := filepath.Dir(dstPath)
	if err := w.EnsureDir(dir); err != nil {
		return err
	}
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmpPath := filepath.Join(dir, ".strmsync-"+hex.EncodeToString(rnd[:])+".tmp")

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if err := copyFn(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// IsNativeMPStrmFile 识别目标 .strm 是否属于 MoviePilot-Neo-Go 原生 115 / 移动云盘 / 分享直挂生成的重定向文件。
// 命中时 StrmSync 的任何 GC/清理逻辑均必须硬拦截跳过，绝不误伤原生 STRM。
func IsNativeMPStrmFile(strmPath string) bool {
	f, err := os.Open(strmPath)
	if err != nil {
		return false
	}
	defer f.Close()
	buf := make([]byte, 4096)
	n, _ := f.Read(buf)
	if n <= 0 {
		return false
	}
	line := strings.ToLower(strings.TrimSpace(string(buf[:n])))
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
