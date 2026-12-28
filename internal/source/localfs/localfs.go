package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
)

// Provider 实现本地挂载盘（rclone / CloudDrive2 / OpenList / SMB）的流式扫描驱动。
type Provider struct {
	log *pluginsdk.Logger
}

// NewProvider 创建本地文件系统数据源驱动。
func NewProvider(log *pluginsdk.Logger) *Provider {
	return &Provider{log: log}
}

// Name 返回数据源类型标识。
func (p *Provider) Name() string {
	return config.SourceTypeLocal
}

type dirNode struct {
	path string
	rel  string
}

// Scan 以迭代 DFS 流式遍历任务源目录，绝不一性把全量文件装入内存切片。
func (p *Provider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{FullScan: true, ScanMode: "full"}
	if task == nil {
		return summary, errors.New("localfs: 任务配置为空")
	}
	if emit == nil {
		return summary, errors.New("localfs: emit 回调不能为空")
	}

	cleanSrc := config.CleanPosixPath(task.Src)
	if cleanSrc == "" {
		return summary, errors.New("localfs: 源目录未配置")
	}
	rootPath := filepath.Clean(filepath.FromSlash(cleanSrc))

	fi, err := os.Stat(rootPath)
	if err != nil {
		return summary, fmt.Errorf("本地源目录不存在或不可访问 (%s): %w", cleanSrc, err)
	}
	if !fi.IsDir() {
		return summary, fmt.Errorf("本地源路径不是目录: %s", cleanSrc)
	}

	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	minBytes := task.MinFileSizeBytes()
	follow := task.FollowSymlinks

	visited := make(map[string]bool)
	if follow {
		if realRoot, evalErr := filepath.EvalSymlinks(rootPath); evalErr == nil {
			visited[filepath.Clean(realRoot)] = true
		}
	}

	stack := []dirNode{{path: rootPath, rel: ""}}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		entries, readErr := os.ReadDir(node.path)
		if readErr != nil {
			summary.ListErrors++
			if p.log != nil {
				p.log.Log("WARN", "本地目录读取失败，已跳过该目录", map[string]any{
					"dir":   config.CleanPosixPath(node.path),
					"error": readErr.Error(),
				})
			}
			continue
		}

		for _, de := range entries {
			if err := ctx.Err(); err != nil {
				return summary, err
			}
			name := de.Name()
			fullPath := filepath.Join(node.path, name)
			relPath := filepath.Join(node.rel, name)
			relSlash := filepath.ToSlash(relPath)

			if de.Type()&os.ModeSymlink != 0 {
				targetInfo, statErr := os.Stat(fullPath) // 跟随符号链接获取目标元数据
				if statErr != nil {
					// 悬空符号链接直接跳过，不影响整棵树
					continue
				}
				if targetInfo.IsDir() {
					if !follow {
						// 未开启跟随符号链接时忽略符号链接目录
						continue
					}
					if matchesExcludeKeyword(relSlash, task.ExcludeKeywords) {
						continue
					}
					real, evalErr := filepath.EvalSymlinks(fullPath)
					if evalErr != nil {
						summary.ListErrors++
						if p.log != nil {
							p.log.Log("WARN", "解析符号链接目录失败，已跳过", map[string]any{
								"path":  config.CleanPosixPath(fullPath),
								"error": evalErr.Error(),
							})
						}
						continue
					}
					real = filepath.Clean(real)
					if visited[real] {
						continue
					}
					visited[real] = true
					stack = append(stack, dirNode{path: fullPath, rel: relPath})
					continue
				}
				// 指向普通文件的符号链接按文件处理
				if !targetInfo.Mode().IsRegular() {
					continue
				}
				if !extAllowed(name, videoExts) {
					continue
				}
				if minBytes > 0 && targetInfo.Size() > 0 && targetInfo.Size() < minBytes {
					continue
				}
				entry := source.Entry{
					Kind:    source.KindUpsert,
					SrcPath: config.CleanPosixPath(fullPath),
					RelPath: relSlash,
					Size:    targetInfo.Size(),
					ModTime: targetInfo.ModTime().Unix(),
				}
				if err := emit(entry); err != nil {
					return summary, err
				}
				summary.ScannedEntries++
				continue
			}

			if de.IsDir() {
				if matchesExcludeKeyword(relSlash, task.ExcludeKeywords) {
					continue
				}
				realPath := filepath.Clean(fullPath)
				if follow {
					if real, evalErr := filepath.EvalSymlinks(fullPath); evalErr == nil {
						realPath = filepath.Clean(real)
					}
					if visited[realPath] {
						continue
					}
					visited[realPath] = true
				}
				stack = append(stack, dirNode{path: fullPath, rel: relPath})
				continue
			}

			info, infoErr := de.Info()
			if infoErr != nil {
				summary.ListErrors++
				if p.log != nil {
					p.log.Log("WARN", "读取本地文件信息失败，已跳过", map[string]any{
						"path":  config.CleanPosixPath(fullPath),
						"error": infoErr.Error(),
					})
				}
				continue
			}
			if !info.Mode().IsRegular() {
				continue
			}
			if !extAllowed(name, videoExts) {
				continue
			}
			if minBytes > 0 && info.Size() > 0 && info.Size() < minBytes {
				continue
			}
			entry := source.Entry{
				Kind:    source.KindUpsert,
				SrcPath: config.CleanPosixPath(fullPath),
				RelPath: relSlash,
				Size:    info.Size(),
				ModTime: info.ModTime().Unix(),
			}
			if err := emit(entry); err != nil {
				return summary, err
			}
			summary.ScannedEntries++
		}
	}

	return summary, nil
}

func buildExtSet(in, fallback []string) map[string]bool {
	src := in
	if len(src) == 0 {
		src = fallback
	}
	out := make(map[string]bool, len(src))
	for _, raw := range src {
		for _, part := range strings.Split(raw, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			out[ext] = true
		}
	}
	if len(out) == 0 {
		for _, raw := range fallback {
			ext := strings.ToLower(strings.TrimSpace(raw))
			if ext != "" {
				if !strings.HasPrefix(ext, ".") {
					ext = "." + ext
				}
				out[ext] = true
			}
		}
	}
	return out
}

func extAllowed(name string, exts map[string]bool) bool {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == "" || ext == ".strm" {
		return false
	}
	return exts[ext]
}

func matchesExcludeKeyword(relPath string, keywords []string) bool {
	if len(keywords) == 0 {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(relPath, `\`, "/"))
	for _, kw := range keywords {
		k := strings.ToLower(strings.TrimSpace(kw))
		if k != "" && strings.Contains(lower, k) {
			return true
		}
	}
	return false
}
