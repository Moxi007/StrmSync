package source

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
)

// MaxRemoteDownloadBytes 为远端伴生元数据下载的单文件硬上限（64 MiB），防止异常/恶意服务端返回超大流耗尽磁盘。
var MaxRemoteDownloadBytes int64 = 64 << 20

// CopyBounded 流式拷贝响应体到 w，严格保证向 w 最多写入 maxBytes 字节（超限时只探测不写出第 maxBytes+1 字节）。
func CopyBounded(w io.Writer, r io.Reader, maxBytes int64) (int64, error) {
	if maxBytes <= 0 {
		maxBytes = MaxRemoteDownloadBytes
	}
	n, err := io.Copy(w, io.LimitReader(r, maxBytes))
	if err != nil {
		return n, err
	}
	if n == maxBytes {
		var extra [1]byte
		for {
			m, pErr := r.Read(extra[:])
			if m > 0 {
				return n, fmt.Errorf("远端文件下载体积超过安全上限 (%d 字节)", maxBytes)
			}
			if errors.Is(pErr, io.EOF) {
				break
			}
			if pErr != nil {
				return n, pErr
			}
		}
	}
	return n, nil
}

var inlineHTTPURLRe = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

// SanitizeURL 剥离 URL（含畸形 URL）中的 userinfo、query 参数（如 sign/token 临时签名）与 fragment，仅保留安全 scheme://host/path。
func SanitizeURL(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
		clean := *u
		clean.User = nil
		clean.RawQuery = ""
		clean.ForceQuery = false
		clean.Fragment = ""
		clean.RawFragment = ""
		return clean.String()
	}
	// 畸形 URL 回退清理：先截断 query 与 fragment，再剥离 authority 中的 userinfo@，并移除控制字符
	s := raw
	if idx := strings.IndexAny(s, "?#"); idx >= 0 {
		s = s[:idx]
	}
	if sep := strings.Index(s, "://"); sep >= 0 {
		rest := s[sep+3:]
		slashIdx := strings.IndexByte(rest, '/')
		authority := rest
		pathPart := ""
		if slashIdx >= 0 {
			authority = rest[:slashIdx]
			pathPart = rest[slashIdx:]
		}
		if atIdx := strings.LastIndexByte(authority, '@'); atIdx >= 0 {
			authority = authority[atIdx+1:]
		}
		s = s[:sep+3] + authority + pathPart
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// SanitizeURLsInText 对文本中出现的任意 http(s) URL 剥离 userinfo、query 与 fragment。
func SanitizeURLsInText(msg string) string {
	if msg == "" || !strings.Contains(msg, "://") {
		return msg
	}
	return inlineHTTPURLRe.ReplaceAllStringFunc(msg, func(matched string) string {
		trimmed := strings.TrimRight(matched, ".,;:)]}")
		suffix := matched[len(trimmed):]
		return SanitizeURL(trimmed) + suffix
	})
}

// SanitizeNetError 对网络错误（尤其是 *url.Error 携带的签名直链）及所有配置凭据执行统一脱敏。
func SanitizeNetError(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue != nil {
		safeURL := SanitizeURL(ue.URL)
		inner := ""
		if ue.Err != nil {
			inner = SanitizeNetError(ue.Err, secrets...)
		}
		msg := fmt.Sprintf("%s %q: %s", ue.Op, safeURL, inner)
		return RedactSecrets(SanitizeURLsInText(msg), secrets...)
	}
	return RedactSecrets(SanitizeURLsInText(err.Error()), secrets...)
}

// RedactSecrets 对错误消息或日志文本执行凭据脱敏（覆盖明文、Basic Auth 编码及 Bearer 形式）。
func RedactSecrets(msg string, secrets ...string) string {
	if msg == "" {
		return ""
	}
	out := msg
	for _, s := range secrets {
		if s == "" {
			continue
		}
		out = strings.ReplaceAll(out, s, "***")
	}
	return out
}

// BasicAuthToken 返回 HTTP Basic Auth 的 base64 串，用于错误消息脱敏。
func BasicAuthToken(user, pass string) string {
	if user == "" && pass == "" {
		return ""
	}
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
}

// EntryFilter 预编译单次扫描所需的视频/伴生扩展名、排除关键词与伴生黑名单集合，避免热路径重复分配。
type EntryFilter struct {
	VideoExts     map[string]bool
	MetaExts      map[string]bool
	ExcludeKWs    []string
	MetaBlacklist []string
	MinSize       int64
	SyncMetadata  bool
}

// NewEntryFilter 基于任务配置预编译过滤规则。
func NewEntryFilter(task *config.TaskConfig) *EntryFilter {
	f := &EntryFilter{
		VideoExts:    make(map[string]bool),
		MetaExts:     make(map[string]bool),
		MinSize:      task.MinFileSizeBytes(),
		SyncMetadata: task.SyncMetadata,
	}
	exts := task.Extensions
	if len(exts) == 0 {
		exts = config.DefaultVideoExtensions
	}
	for _, raw := range exts {
		for _, part := range strings.Split(raw, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			f.VideoExts[ext] = true
		}
	}
	mExts := task.MetadataExtensions
	if len(mExts) == 0 {
		mExts = config.DefaultMetadataExtensions
	}
	for _, raw := range mExts {
		for _, part := range strings.Split(raw, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			f.MetaExts[ext] = true
		}
	}
	for _, kw := range task.ExcludeKeywords {
		if k := strings.ToLower(strings.TrimSpace(kw)); k != "" {
			f.ExcludeKWs = append(f.ExcludeKWs, k)
		}
	}
	for _, kw := range task.MetadataBlacklist {
		if k := strings.ToLower(strings.TrimSpace(kw)); k != "" {
			f.MetaBlacklist = append(f.MetaBlacklist, k)
		}
	}
	return f
}

// MatchDirExcluded 判断相对目录路径是否命中排除关键词。
func (f *EntryFilter) MatchDirExcluded(relDir string) bool {
	if len(f.ExcludeKWs) == 0 || relDir == "" {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(relDir, `\`, "/"))
	for _, kw := range f.ExcludeKWs {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

// ClassifyFile 判定远端文件条目是视频、伴生元数据还是应忽略项。
func (f *EntryFilter) ClassifyFile(name, relPath string, size int64) (isVideo, isMeta bool) {
	ext := strings.ToLower(path.Ext(name))
	if ext == "" {
		return false, false
	}
	if f.VideoExts[ext] {
		if f.MatchDirExcluded(relPath) {
			return false, false
		}
		if f.MinSize > 0 && size > 0 && size < f.MinSize {
			return false, false
		}
		return true, false
	}
	if f.SyncMetadata && f.MetaExts[ext] {
		if f.MatchDirExcluded(relPath) {
			return false, false
		}
		lowerName := strings.ToLower(name)
		for _, kw := range f.MetaBlacklist {
			if strings.Contains(lowerName, kw) {
				return false, false
			}
		}
		return false, true
	}
	return false, false
}

// ValidateRemoteName 校验远端 API 返回的单个文件名或目录名，拒绝路径穿越与控制字符。
func ValidateRemoteName(name string) error {
	if name == "" || name == "." || name == ".." {
		return fmt.Errorf("远端条目名称非法: %q", name)
	}
	if strings.ContainsAny(name, "/\\\x00\r\n") {
		return fmt.Errorf("远端条目名称包含非法分隔或控制字符: %q", name)
	}
	return nil
}

// ValidateRemoteRelPath 校验远端递归返回的多段相对路径，保留合法前后空格并逐段拒绝路径穿越与非法控制字符。
func ValidateRemoteRelPath(raw string) (string, error) {
	p := strings.Trim(strings.ReplaceAll(raw, `\`, "/"), "/")
	if p == "" {
		return "", errors.New("远端相对路径为空")
	}
	if strings.ContainsAny(p, "\x00\r\n") {
		return "", fmt.Errorf("远端相对路径包含控制字符: %q", raw)
	}
	parts := strings.Split(p, "/")
	clean := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("远端相对路径包含非法路径段: %q", raw)
		}
		clean = append(clean, seg)
	}
	return strings.Join(clean, "/"), nil
}

// JoinRelPath 安全拼接两段 POSIX 相对路径。
func JoinRelPath(dir, name string) string {
	dir = strings.Trim(strings.ReplaceAll(dir, `\`, "/"), "/")
	name = strings.Trim(strings.ReplaceAll(name, `\`, "/"), "/")
	if dir == "" {
		return name
	}
	if name == "" {
		return dir
	}
	return dir + "/" + name
}

// JoinVirtualSrc 将规范化的 task.Src 与相对路径拼为完整虚拟 POSIX 源路径。
func JoinVirtualSrc(srcRoot, rel string) string {
	root := config.CleanPosixPath(srcRoot)
	rel = strings.Trim(strings.ReplaceAll(rel, `\`, "/"), "/")
	if rel == "" {
		return root
	}
	if root == "/" {
		return "/" + rel
	}
	return root + "/" + rel
}

// CanonicalCollisionKey 按最终落盘目标路径与外部提供的规范化折叠函数生成碰撞键。
func CanonicalCollisionKey(relPath string, isMeta bool, normFn func(string) string) string {
	if isMeta {
		return normFn(relPath)
	}
	stem := strings.TrimSuffix(relPath, path.Ext(relPath))
	return normFn(stem) + ".strm"
}

// ResolvePrefixMapping 按最长路径边界前缀匹配虚拟源路径对应的根映射；若存在等长歧义映射则 fail-closed 返回 ok=false。
func ResolvePrefixMapping[T any](srcPath string, items []T, getLocal func(T) string) (matched T, subRel string, ok bool) {
	cleanSrc := config.CleanPosixPath(srcPath)
	bestLen := -1
	ambiguous := false
	for _, item := range items {
		lp := config.CleanPosixPath(getLocal(item))
		if lp == "" {
			continue
		}
		if !config.PathSameOrUnder(cleanSrc, lp) {
			continue
		}
		if len(lp) > bestLen {
			bestLen = len(lp)
			matched = item
			ok = true
			ambiguous = false
			if cleanSrc == lp {
				subRel = ""
			} else if lp == "/" {
				subRel = strings.TrimPrefix(cleanSrc, "/")
			} else {
				subRel = strings.TrimPrefix(cleanSrc, lp+"/")
			}
		} else if len(lp) == bestLen {
			ambiguous = true
		}
	}
	if ambiguous {
		var zero T
		return zero, "", false
	}
	return matched, subRel, ok
}

// ParseRFC3339Unix 解析远端 API 常见的 RFC3339 / ISO8601 时间戳为 Unix 秒。
func ParseRFC3339Unix(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.Unix()
		}
	}
	return 0
}

// NewSafeHTTPClient 创建带连接池与跨主机凭据剥离重定向策略的 HTTP 客户端。
func NewSafeHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("重定向次数过多（超过 10 次）")
			}
			scheme := strings.ToLower(req.URL.Scheme)
			if scheme != "http" && scheme != "https" {
				return fmt.Errorf("拒绝重定向至非 HTTP(S) 协议: %s", req.URL.Scheme)
			}
			if len(via) > 0 {
				prev := via[0].URL
				if !strings.EqualFold(prev.Host, req.URL.Host) || !strings.EqualFold(prev.Scheme, req.URL.Scheme) {
					req.Header.Del("Authorization")
					req.Header.Del("Proxy-Authorization")
					req.Header.Del("Cookie")
				}
			}
			return nil
		},
	}
}
