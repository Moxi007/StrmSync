package core

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

type compiledMapping struct {
	from string
	to   string
}

// CompiledTaskPlan 在单次任务执行前预编译过滤规则、路径映射、最小体积与文件系统能力，
// 彻底消除热路径上的每文件正则解析、重复路径清洗与线性切片扫描。
type CompiledTaskPlan struct {
	Task            *config.TaskConfig
	SrcRoot         string
	DstRoot         string
	URLPrefix       string
	MinBytes        int64
	VideoExts       map[string]struct{}
	SyncMeta        bool
	MetaExts        map[string]struct{}
	MetaMode        string
	SyncSub         bool
	SubExts         map[string]struct{}
	SubMode         string
	ExcludeKeywords []string
	MetaBlacklist   []string
	PathMappings    []compiledMapping // 已按 len(from) 降序排列，首命中即最长前缀
	TrustedDstFS    bool              // statfs 识别可信本地高精度 FS 且未开启 StrictVerify
	TrustedSrcFS    bool              // 本地数据源且源目录位于 statfs 可信本地 POSIX FS
}

// CompileTaskPlan 预编译单任务执行计划。
func CompileTaskPlan(task *config.TaskConfig) *CompiledTaskPlan {
	if task == nil {
		return &CompiledTaskPlan{}
	}
	srcRoot := config.CleanPosixPath(task.Src)
	dstRoot := config.CleanPosixPath(task.Dst)

	p := &CompiledTaskPlan{
		Task:            task,
		SrcRoot:         srcRoot,
		DstRoot:         dstRoot,
		URLPrefix:       strings.TrimRight(strings.TrimSpace(task.URLPrefix), "/"),
		MinBytes:        task.MinFileSizeBytes(),
		VideoExts:       buildLowerExtSet(task.Extensions),
		SyncMeta:        task.SyncMetadata,
		MetaExts:        buildLowerExtSet(task.EffectiveMetadataExtensions()),
		MetaMode:        task.EffectiveMetadataMode(),
		SyncSub:         task.SyncSubtitles,
		SubExts:         buildLowerExtSet(task.EffectiveSubtitleExtensions()),
		SubMode:         task.EffectiveSubtitleMode(),
		ExcludeKeywords: buildLowerKeywords(task.ExcludeKeywords),
		MetaBlacklist:   buildLowerKeywords(task.MetadataBlacklist),
		PathMappings:    compileMappings(task.PathMappings),
		TrustedDstFS:    !task.StrictVerify && isTrustedLocalFS(dstRoot),
		TrustedSrcFS:    task.SourceType == config.SourceTypeLocal && isTrustedLocalFS(srcRoot),
	}
	return p
}

func buildLowerExtSet(exts []string) map[string]struct{} {
	out := make(map[string]struct{}, len(exts))
	for _, raw := range exts {
		e := strings.ToLower(strings.TrimSpace(raw))
		if e == "" || e == ".strm" {
			continue
		}
		if !strings.HasPrefix(e, ".") {
			e = "." + e
		}
		out[e] = struct{}{}
	}
	return out
}

func buildLowerKeywords(kws []string) []string {
	if len(kws) == 0 {
		return nil
	}
	out := make([]string, 0, len(kws))
	for _, kw := range kws {
		low := strings.ToLower(strings.TrimSpace(kw))
		if low != "" {
			out = append(out, low)
		}
	}
	return out
}

func compileMappings(in []config.PathMapping) []compiledMapping {
	if len(in) == 0 {
		return nil
	}
	out := make([]compiledMapping, 0, len(in))
	for _, m := range in {
		from := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(m.From), `\`, "/"), "/")
		if from == "" {
			continue
		}
		to := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(m.To), `\`, "/"), "/")
		out = append(out, compiledMapping{from: from, to: to})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return len(out[i].from) > len(out[j].from)
	})
	return out
}

// ApplyPathMappings 使用预排序最长前缀映射表替换路径前缀（零额外字符串清洗分配）。
func (p *CompiledTaskPlan) ApplyPathMappings(rawPath string) string {
	if len(p.PathMappings) == 0 || rawPath == "" {
		return rawPath
	}
	norm := rawPath
	if strings.IndexByte(norm, '\\') >= 0 {
		norm = strings.ReplaceAll(norm, `\`, "/")
	}
	for _, m := range p.PathMappings {
		if norm == m.from {
			return m.to
		}
		if len(norm) > len(m.from) && norm[len(m.from)] == '/' && strings.HasPrefix(norm, m.from) {
			return m.to + norm[len(m.from):]
		}
	}
	return rawPath
}

// MatchesVideo 检查视频条目是否满足扩展名、最小体积和排除词过滤（零正则分配）。
func (p *CompiledTaskPlan) MatchesVideo(entry source.Entry) bool {
	if p == nil || p.Task == nil || entry.IsMetadata {
		return false
	}
	ext := lowerExtASCII(path.Ext(entry.RelPath))
	if ext == "" || ext == ".strm" {
		return false
	}
	if _, ok := p.VideoExts[ext]; !ok {
		return false
	}
	if p.MinBytes > 0 && entry.Size > 0 && entry.Size < p.MinBytes {
		return false
	}
	if len(p.ExcludeKeywords) > 0 {
		lowerPath := strings.ToLower(entry.RelPath)
		for _, kw := range p.ExcludeKeywords {
			if strings.Contains(lowerPath, kw) {
				return false
			}
		}
	}
	return true
}

// CompanionMode 判定伴生文件是否命中启用中的字幕或元数据白名单（且未被黑名单排除），
// 并返回应执行的同步方式（copy / symlink）。扩展名重叠时优先按字幕分组规则处理。
func (p *CompiledTaskPlan) CompanionMode(filename string) (bool, string) {
	if p == nil || p.Task == nil || (!p.SyncMeta && !p.SyncSub) {
		return false, ""
	}
	base := path.Base(strings.ReplaceAll(filename, `\`, "/"))
	ext := lowerExtASCII(path.Ext(base))
	if ext == "" || ext == ".strm" {
		return false, ""
	}
	if len(p.MetaBlacklist) > 0 {
		lowerBase := strings.ToLower(base)
		for _, kw := range p.MetaBlacklist {
			if strings.Contains(lowerBase, kw) {
				return false, ""
			}
		}
	}
	if p.SyncSub {
		if _, ok := p.SubExts[ext]; ok {
			return true, p.SubMode
		}
	}
	if p.SyncMeta {
		if _, ok := p.MetaExts[ext]; ok {
			return true, p.MetaMode
		}
	}
	return false, ""
}

// MatchesMetadata 检查伴生文件名是否命中元数据或字幕白名单且未被黑名单排除。
func (p *CompiledTaskPlan) MatchesMetadata(filename string) bool {
	ok, _ := p.CompanionMode(filename)
	return ok
}

// ResolveCompanionSymlinkTarget 计算伴生软链接应指向的目标路径：
// 规范化源路径，并在 PathMappings 命中且映射结果仍为合法 POSIX 绝对路径时应用路径映射。
func (p *CompiledTaskPlan) ResolveCompanionSymlinkTarget(srcPath string) string {
	norm := strings.TrimSpace(srcPath)
	if strings.IndexByte(norm, '\\') >= 0 {
		norm = strings.ReplaceAll(norm, `\`, "/")
	}
	if p != nil && len(p.PathMappings) > 0 && norm != "" {
		mapped := p.ApplyPathMappings(norm)
		if strings.HasPrefix(mapped, "/") && !strings.ContainsAny(mapped, "\r\n\x00") {
			return mapped
		}
	}
	return norm
}

// ComputeStrmPath 使用预清洗的 DstRoot 计算并校验 .strm 目标路径。
func (p *CompiledTaskPlan) ComputeStrmPath(relPath string) (string, error) {
	if p == nil || p.DstRoot == "" {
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
	target := filepath.Join(p.DstRoot, filepath.FromSlash(baseNoExt+".strm"))
	cleanTarget := config.CleanPosixPath(target)
	if !pathSameOrUnderClean(cleanTarget, p.DstRoot) || cleanTarget == p.DstRoot {
		return "", fmt.Errorf("目标路径越界: %s", target)
	}
	return target, nil
}

// ComputeCompanionPath 使用预清洗的 DstRoot 计算并校验伴生文件目标路径。
func (p *CompiledTaskPlan) ComputeCompanionPath(relPath string) (string, error) {
	if p == nil || p.DstRoot == "" {
		return "", errors.New("输出目录未配置")
	}
	cleanRel, err := validateRelPath(relPath, "无效伴生相对路径", "伴生相对路径包含非法穿越段 '..'")
	if err != nil {
		return "", err
	}
	target := filepath.Join(p.DstRoot, filepath.FromSlash(cleanRel))
	cleanTarget := config.CleanPosixPath(target)
	if !pathSameOrUnderClean(cleanTarget, p.DstRoot) || cleanTarget == p.DstRoot {
		return "", fmt.Errorf("伴生路径越界: %s", target)
	}
	return target, nil
}

// RenderContent 按预编译配置渲染 .strm 内容。
func (p *CompiledTaskPlan) RenderContent(srcPath, relPath string) (string, error) {
	if p == nil || p.Task == nil {
		return "", errors.New("任务配置为空")
	}
	var content string
	switch p.Task.Mode {
	case config.ModeURL:
		cleanRel := relPath
		if strings.IndexByte(cleanRel, '\\') >= 0 {
			cleanRel = strings.ReplaceAll(cleanRel, `\`, "/")
		}
		cleanRel = strings.TrimLeft(cleanRel, "/")
		content = p.URLPrefix + "/" + EscapeRFC3986Path(cleanRel)
	default:
		if strings.IndexByte(srcPath, '\\') >= 0 {
			content = strings.ReplaceAll(srcPath, `\`, "/")
		} else {
			content = srcPath
		}
	}
	if len(p.PathMappings) > 0 {
		content = p.ApplyPathMappings(content)
	}
	if strings.ContainsAny(content, "\r\n\x00") {
		return "", errors.New("生成的 STRM 内容包含非法控制字符")
	}
	return content, nil
}

// HashContent 计算 .strm 文本内容的确定性 64 位非零摘要（标准库 SHA-256 截断，零外部依赖、跨重启/平台一致）。
func HashContent(content string) uint64 {
	sum := sha256.Sum256([]byte(content))
	h := binary.LittleEndian.Uint64(sum[:8])
	if h == 0 {
		return 1 // 保留 0 表示历史未记录摘要
	}
	return h
}

func validateRelPath(relPath, emptyLabel, dotdotLabel string) (string, error) {
	s := strings.TrimSpace(relPath)
	if strings.IndexByte(s, '\\') >= 0 {
		s = strings.ReplaceAll(s, `\`, "/")
	}
	s = strings.TrimLeft(s, "/")
	if s == "" || strings.IndexByte(s, '\x00') >= 0 {
		return "", fmt.Errorf("%s: %q", emptyLabel, relPath)
	}
	// 无分配段扫描拒绝 ".."
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == '/' {
			if i-start == 2 && s[start] == '.' && s[start+1] == '.' {
				return "", fmt.Errorf("%s: %q", dotdotLabel, relPath)
			}
			start = i + 1
		}
	}
	return s, nil
}

func pathSameOrUnderClean(cleanTarget, cleanRoot string) bool {
	if cleanTarget == "" || cleanRoot == "" {
		return false
	}
	if cleanTarget == cleanRoot {
		return true
	}
	if cleanRoot == "/" {
		return strings.HasPrefix(cleanTarget, "/")
	}
	return len(cleanTarget) > len(cleanRoot) && cleanTarget[len(cleanRoot)] == '/' && strings.HasPrefix(cleanTarget, cleanRoot)
}

func lowerExtASCII(ext string) string {
	for i := 0; i < len(ext); i++ {
		if ext[i] >= 'A' && ext[i] <= 'Z' {
			return strings.ToLower(ext)
		}
	}
	return ext
}
